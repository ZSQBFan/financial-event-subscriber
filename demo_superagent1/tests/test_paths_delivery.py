from __future__ import annotations

import copy
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database, content_hash, stable_id
from demo_superagent1.flow.handoff import _validate_message_paths, create_handoff, receive_handoff
from demo_superagent1.flow.ledger import (handoff_payload_hash, handoff_result_fingerprint,
                                        set_stage, validate_handoff_paths)
from demo_superagent1.flow.scheduler import run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import load_paths, replace_path, save_path


class PathDeliveryTests(unittest.TestCase):
    def source(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        db = Database(directory / 'source.sqlite')
        self.addCleanup(db.close)
        message = {'id': 'm', 'origin': 'test', 'etype': 'article', 'title': 'A B C', 'body': 'A B C evidence'}
        with db.transaction() as conn:
            conn.execute('INSERT INTO messages VALUES(?,?,?,?,?,?,?,?,?,?)',
                         ('m', 'test', 'article', message['title'], message['body'],
                          json.dumps(message), content_hash(message), 'pending', 1, 'now'))
            ids = {}
            for name in ('A', 'B', 'C'):
                conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                             (name, 'object', '[]', name, name, 'active', 'test', 'now', None))
                ids[name] = ensure_object(conn, name)
        set_stage(db, 'm', 'tagger', 'completed', result={'tags': [], 'proposals': []})
        set_stage(db, 'm', 'route', 'completed', result={'proposal_count': 0})
        return db, message, ids

    def save(self, db, ids, names=('A', 'B', 'C'), path_id='article-path'):
        with db.transaction() as conn:
            save_path(conn, 'm', {'path_id': path_id, 'why': 'article evidence', 'nodes': [
                {'object_id': ids[name], 'name': name, 'quote': name} for name in names]}, source='test')

    def routed_path(self, db, proposal_id='proposal', ticket_id='ticket', path_id='article-path'):
        with db.transaction() as conn:
            conn.execute('INSERT INTO tag_proposals VALUES (?,?,?,?,?,?,?,?,?)',
                         (proposal_id, 'C', 'object', 'article evidence', 'C', 'tagger', 'pending', '{}', 'now'))
            conn.execute('INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,'
                         'last_activity_at,research_body,decision_json,completed_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                         (ticket_id, 'tag_review', 'queued', 'Review C', 'review', 'C', 'object',
                          'now', 'now', '', None, None))
            conn.execute('INSERT INTO ticket_evidence VALUES (?,?,?,?,?,?)',
                         (ticket_id, 'm', proposal_id, 'C', 'article evidence', 'now'))
            for name in ('A', 'B', 'C'):
                conn.execute('INSERT INTO message_tags VALUES (?,?,?,?,?,?,?)',
                             ('m', name, 'test', 'article evidence', name, proposal_id, None))
        self.save(db, {'A': db.one("SELECT id FROM object_nodes WHERE tag_name='A'")['id'],
                       'B': db.one("SELECT id FROM object_nodes WHERE tag_name='B'")['id'],
                       'C': db.one("SELECT id FROM object_nodes WHERE tag_name='C'")['id']}, path_id=path_id)

    def payload(self):
        result = {
            'message_id': 'm', 'schema_version': '1.2', 'status': 'tagged',
            'tags': [{'tag_name': 'A'}], 'unresolved': [],
            'tag_paths': [{'path_id': 'p', 'why': 'article', 'nodes': [
                {'object_id': 'obj-a', 'name': 'A', 'quote': 'A'}]}],
        }
        result['result_fingerprint'] = content_hash(result)
        result.update(revision=1, supersedes=None)
        result['payload_hash'] = content_hash(result)
        result['event_id'] = stable_id('event', 'm', 1, result['payload_hash'])
        return result

    def test_sink_rejects_path_direct_set_mismatch(self):
        with TemporaryDirectory() as directory:
            payload = {
                'event_id': 'event-invalid', 'message_id': 'm', 'schema_version': '1.2',
                'tags': [{'tag_name': 'A'}],
                'tag_paths': [{'path_id': 'p', 'why': 'article', 'nodes': [
                    {'object_id': 'obj-b', 'name': 'B', 'quote': 'B'}]}],
            }
            with self.assertRaisesRegex(ValueError, 'path.*direct|direct.*path'):
                sqlite_delivery(Path(directory) / 'sink.sqlite', payload)

    def test_sink_rejects_changed_path_evidence_with_stale_fingerprint(self):
        with TemporaryDirectory() as directory:
            payload = self.payload()
            payload['tag_paths'][0]['nodes'][0]['quote'] = 'different evidence'
            with self.assertRaisesRegex(ValueError, 'fingerprint|hash'):
                sqlite_delivery(Path(directory) / 'sink.sqlite', payload)

    def test_sink_acceptance_is_idempotent_for_same_path_payload(self):
        with TemporaryDirectory() as directory:
            sink = Path(directory) / 'sink.sqlite'
            payload = self.payload()
            self.assertFalse(sqlite_delivery(sink, payload)['duplicate'])
            self.assertTrue(sqlite_delivery(sink, copy.deepcopy(payload))['duplicate'])

    def test_sink_requires_a_ready_tagged_payload(self):
        with TemporaryDirectory() as directory:
            payload = self.payload()
            payload['status'] = 'needs_review'
            payload['result_fingerprint'] = handoff_result_fingerprint(payload)
            payload['payload_hash'] = handoff_payload_hash(payload)
            payload['event_id'] = stable_id('event', 'm', 1, payload['payload_hash'])
            with self.assertRaisesRegex(ValueError, 'not ready'):
                sqlite_delivery(Path(directory) / 'sink.sqlite', payload)

    def test_handoff_contains_article_paths_and_new_schema(self):
        db, message, ids = self.source()
        self.save(db, ids)
        payload = create_handoff(db, message)
        self.assertEqual(payload['schema_version'], '1.2')
        self.assertEqual(payload['tag_paths'], load_paths(db, 'm'))
        self.assertFalse(receive_handoff(db, payload['event_id'])['idempotent'])
        self.assertTrue(receive_handoff(db, payload['event_id'])['idempotent'])

    def test_mixed_handoff_paths_cover_only_direct_object_tags(self):
        payload = self.payload()
        payload['tags'] = [{'tag_name': 'A', 'kind': 'object'},
                           {'tag_name': 'Theme', 'kind': 'theme'}]

        validate_handoff_paths(payload)

    def test_non_object_direct_tag_cannot_authorize_an_object_path(self):
        payload = self.payload()
        payload['tags'] = [{'tag_name': 'A', 'kind': 'theme'}]

        with self.assertRaisesRegex(ValueError, 'path nodes differ from direct object tags'):
            validate_handoff_paths(payload)

    def test_live_path_validation_joins_kind_for_mixed_legacy_tags(self):
        db, message, ids = self.source()
        with db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         ('Theme', 'theme', '[]', 'Theme', 'Theme', 'active', 'test', 'now', None))
            conn.execute('INSERT INTO message_tags VALUES(?,?,?,?,?,?,?)',
                         ('m', 'Theme', 'test', 'theme evidence', 'Theme', None, None))
        self.save(db, ids, names=('A',))

        _validate_message_paths(db, message['id'])

    def test_paths_require_consistent_bijection_between_ids_and_names(self):
        for same_id in (True, False):
            with self.subTest(same_id=same_id):
                payload = self.payload()
                node = {'object_id': 'obj-a' if same_id else 'obj-other',
                        'name': 'B' if same_id else 'A', 'quote': 'A'}
                payload['tag_paths'].append({'path_id': 'p2', 'why': 'second path', 'nodes': [node]})
                if same_id:
                    payload['tags'].append({'tag_name': 'B'})
                with self.assertRaisesRegex(ValueError, 'reference|identity'):
                    validate_handoff_paths(payload)

    def test_duplicate_direct_tags_are_rejected(self):
        payload = self.payload()
        payload['tags'].append({'tag_name': 'A'})
        with self.assertRaisesRegex(ValueError, 'duplicate direct'):
            validate_handoff_paths(payload)

    def test_direct_tag_names_require_nonempty_text(self):
        for name in (42, ['A'], ' '):
            with self.subTest(name=name):
                payload = self.payload()
                payload['tags'] = [{'tag_name': name}]
                with self.assertRaisesRegex(ValueError, 'invalid direct'):
                    validate_handoff_paths(payload)

    def test_open_path_ticket_keeps_handoff_from_ready_status(self):
        db, message, _ = self.source()
        self.routed_path(db)
        payload = create_handoff(db, message)
        self.assertIsNone(payload)
        self.assertEqual(db.one("SELECT status FROM messages WHERE id='m'")[0], 'waiting_review')

    def test_same_endpoint_quote_requires_each_paths_own_evidence(self):
        db, message, ids = self.source()
        self.routed_path(db)
        first = {'name': 'C', 'kind': 'object', 'quote': 'C', 'path': load_paths(db, 'm')[0]}
        second = copy.deepcopy(first)
        second['path']['path_id'] = 'independent-path'
        second['path']['nodes'] = second['path']['nodes'][1:]
        with db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='completed' WHERE id='ticket'")
            conn.execute("UPDATE tag_proposals SET raw_json=? WHERE id='proposal'", (json.dumps(first),))
        set_stage(db, 'm', 'tagger', 'completed', result={'tags': [], 'proposals': [first, second]})
        self.assertIsNone(create_handoff(db, message))
        self.assertEqual(db.one("SELECT status FROM messages WHERE id='m'")[0], 'needs_review')
        with db.transaction() as conn:
            conn.execute('INSERT INTO tag_proposals VALUES (?,?,?,?,?,?,?,?,?)',
                         ('p2', 'C', 'object', 'article evidence', 'C', 'tagger', 'approved', json.dumps(second), 'now'))
            conn.execute('INSERT INTO ticket_evidence VALUES (?,?,?,?,?,?)',
                         ('ticket', 'm', 'p2', 'C', 'article evidence', 'now'))
        self.assertIsNotNone(create_handoff(db, message))

    def test_path_change_creates_revision_but_directory_change_does_not(self):
        db, message, ids = self.source()
        self.save(db, ids)
        first = create_handoff(db, message)
        with db.transaction() as conn:
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (ids['C'], ids['A'], 'directory-only'))
        same = create_handoff(db, message)
        self.assertEqual(same['event_id'], first['event_id'])
        with db.transaction() as conn:
            replace_path(conn, 'm', {'path_id': 'article-path', 'why': 'article evidence',
                                      'nodes': [{'object_id': ids['A'], 'name': 'A', 'quote': 'A'},
                                                {'object_id': ids['C'], 'name': 'C', 'quote': 'C'},
                                                {'object_id': ids['B'], 'name': 'B', 'quote': 'B'}]},
                         source='test')
        second = create_handoff(db, message)
        self.assertEqual(second['tags'], first['tags'])
        self.assertEqual(second['revision'], first['revision'] + 1)
        self.assertNotEqual(second['event_id'], first['event_id'])
        self.assertEqual(second['supersedes'], first['event_id'])
        self.assertEqual(db.one('SELECT count(*) FROM handoffs')[0], 2)

    def test_handoff_blocks_invalid_live_path_references_and_direct_union(self):
        for corruption in ('missing-direct', 'inactive', 'quote'):
            with self.subTest(corruption=corruption):
                db, message, ids = self.source()
                self.save(db, ids)
                with db.transaction() as conn:
                    if corruption == 'missing-direct':
                        conn.execute("DELETE FROM message_tags WHERE tag_name='B'")
                    elif corruption == 'inactive':
                        conn.execute("UPDATE tags SET status='inactive' WHERE name='B'")
                    else:
                        conn.execute("UPDATE message_tag_path_nodes SET quote='fabricated' WHERE name='B'")
                self.assertIsNone(create_handoff(db, message))
                self.assertEqual(db.one("SELECT status FROM messages WHERE id='m'")[0], 'needs_review')

    def test_receive_rejects_stale_paths_before_refresh(self):
        db, message, ids = self.source()
        self.save(db, ids)
        first = create_handoff(db, message)
        self.save(db, ids, names=('B', 'C'), path_id='second-path')
        with self.assertRaisesRegex(ValueError, 'not ready'):
            receive_handoff(db, first['event_id'])

    def test_receive_rejects_superseded_event(self):
        db, message, ids = self.source()
        self.save(db, ids)
        first = create_handoff(db, message)
        self.save(db, ids, names=('B', 'C'), path_id='second-path')
        second = create_handoff(db, message)
        with self.assertRaisesRegex(ValueError, 'not ready'):
            receive_handoff(db, first['event_id'])
        self.assertFalse(receive_handoff(db, second['event_id'])['idempotent'])

    def test_scheduler_delivers_path_revision_once_after_restart(self):
        db, message, ids = self.source()
        self.save(db, ids)
        create_handoff(db, message)
        sink = Path(db.path).with_name('sink.sqlite')
        deliver = lambda payload: sqlite_delivery(sink, payload)
        first = run_pipeline(db, ModelAdapter('fake'), deliver, poll_interval=.01)
        self.assertEqual(first['delivered'], 1)
        self.save(db, ids, names=('B', 'C'), path_id='second-path')
        revised = run_pipeline(db, ModelAdapter('fake'), deliver, poll_interval=.01)
        self.assertEqual(revised['delivered'], 1)
        repeated = run_pipeline(db, ModelAdapter('fake'), deliver, poll_interval=.01)
        self.assertEqual(repeated['delivery_attempts'], 0)
        self.assertEqual(db.one('SELECT count(*) FROM handoffs')[0], 2)
        self.assertEqual(db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 2)



if __name__ == '__main__':
    unittest.main()
