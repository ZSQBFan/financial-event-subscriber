"""Deterministic persistence and hard ordering checks for proposal chains."""
from contextlib import closing
import json
import unittest

from demo_superagent1.db import Database, now
from demo_superagent1.flow import chains
from demo_superagent1.flow.routing import InvalidAttach
from demo_superagent1.flow.review import ReviewCoordinator, _snapshot
from demo_superagent1.flow.review import review_batch
from demo_superagent1.model import ModelAdapter


class ChainStoreTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))

    def register(self, mid, name=None):
        item = {'name': name or mid, 'kind': 'theme', 'quote': mid, 'scope_hint': 'scope'}
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                         'VALUES(?,?,?,?,?,?,?,?)', (mid, 'fixture', 'event', mid, '',
                          json.dumps({'id': mid, 'title': mid}), mid, now()))
            conn.execute("INSERT INTO pipeline_inbox(message_id,payload_json,payload_hash,status,updated_at) "
                         "VALUES(?,'{}',?,'running',?)", (mid, mid, now()))
            conn.execute("INSERT INTO tagger_handoffs(message_id,status,created_at) VALUES(?,'pending',?)", (mid, now()))
            chains.register(conn, mid, [item])
        return item

    def test_registration_claim_and_retry_keep_identity_and_sequence(self):
        item = self.register('A')
        with self.db.transaction() as conn:
            chains.register(conn, 'A', [item, item])
        first = chains.claim_route(self.db)
        self.assertEqual(chains.route_id('A', item), first['tid'])
        self.assertIsNone(chains.claim_route(self.db))
        self.assertEqual('pending', chains.message_state(self.db, 'A'))
        chains.fail_route(self.db, first['tid'], first['token'], 'network')
        self.assertEqual('failed', chains.message_state(self.db, 'A'))
        chains.recover(self.db, True)
        retried = chains.claim_route(self.db)
        self.assertNotEqual(first['token'], retried['token'])
        self.assertEqual(1, chains.get_proposal(self.db, first['tid'])['seq'])
        with self.assertRaises(InvalidAttach):
            chains.commit_route(self.db, 'A', item, first['token'], 'new', None, 7, [])
        chains.commit_route(self.db, 'A', item, retried['token'], 'new', None, 7, [])
        self.assertEqual('completed', chains.message_state(self.db, 'A'))
        self.assertEqual(1, self.db.one('SELECT COUNT(*) FROM tickets')[0])

    def claim(self, mid):
        item = self.register(mid)
        claim = chains.claim_route(self.db)
        self.assertEqual(mid, claim['mid'])
        return item, claim

    def commit(self, item, claim, action='new', target=None):
        chains.commit_route(self.db, claim['mid'], item, claim['token'], action, target, 7, [])

    def test_forward_reference_moves_whole_successor_segment_and_resolves_detail(self):
        x, cx = self.claim('X')
        self.commit(x, cx)
        a, ca = self.claim('A')
        b, cb = self.claim('B')
        chains.record_inspection(self.db, 'B', b, ca['tid'])
        self.commit(b, cb, 'group', ca['tid'])
        self.assertEqual([], self.db.all('SELECT * FROM ticket_inspections'))
        self.commit(a, ca, 'group', cx['tid'])
        rows = self.db.all('SELECT tid,chain_id,group_id FROM proposal_routes ORDER BY chain_position')
        self.assertEqual([cx['tid'], ca['tid'], cb['tid']], [row['tid'] for row in rows])
        self.assertEqual(1, len({row['chain_id'] for row in rows}))
        self.assertEqual(1, len({row['group_id'] for row in rows}))
        self.assertEqual([(cb['tid'], ca['tid'])], [tuple(row) for row in self.db.all('SELECT * FROM ticket_inspections')])
        self.assertEqual(3, self.db.one('SELECT COUNT(*) FROM ticket_evidence')[0])

    def test_reverse_pending_and_same_chain_references_are_invalid(self):
        a, ca = self.claim('A')
        b = self.register('B')
        with self.assertRaises(InvalidAttach):
            self.commit(a, ca, 'group', chains.route_id('B', b))
        cb = chains.claim_route(self.db)
        with self.assertRaises(InvalidAttach):
            self.commit(a, ca, 'group', cb['tid'])
        self.commit(b, cb, 'group', ca['tid'])
        with self.assertRaises(InvalidAttach):
            self.commit(a, ca, 'group', cb['tid'])

    def test_chain_review_gate_waits_for_routing_and_prior_normal_settlement(self):
        a, ca = self.claim('A')
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        self.assertFalse(chains.review_eligible(self.db, cb['tid']))
        self.commit(a, ca)
        self.assertTrue(chains.review_eligible(self.db, ca['tid']))
        self.assertFalse(chains.review_eligible(self.db, cb['tid']))
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='running' WHERE id=?", (ca['tid'],))
        self.assertFalse(chains.review_eligible(self.db, cb['tid']))
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='failed',decision_json='{}' WHERE id=?", (ca['tid'],))
        self.assertTrue(chains.review_eligible(self.db, cb['tid']))
        with self.db.transaction() as conn:
            conn.execute("UPDATE proposal_routes SET state='failed' WHERE tid=?", (ca['tid'],))
        self.assertFalse(chains.review_eligible(self.db, cb['tid']))
        with self.db.transaction() as conn:
            conn.execute("UPDATE proposal_routes SET state='routed' WHERE tid=?", (ca['tid'],))
            conn.execute("UPDATE tickets SET status='completed' WHERE id=?", (ca['tid'],))
        self.assertTrue(chains.review_eligible(self.db, cb['tid']))

    def test_review_coordinator_rejects_unrouted_chain_member(self):
        item, claim = self.claim('not-routed')
        with self.db.transaction() as conn:
            chains._insert_ticket(conn, claim['tid'], 'not-routed', item, None)
        coordinator = ReviewCoordinator(self.db, ModelAdapter('fake'))
        ticket = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (claim['tid'],)))
        self.assertIsNone(coordinator.claim(ticket))

    def test_running_head_snapshot_is_stable_when_only_tail_is_appended(self):
        a, ca = self.claim('A')
        self.commit(a, ca)
        coordinator = ReviewCoordinator(self.db, ModelAdapter('fake'))
        ticket = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (ca['tid'],)))
        self.assertIsNotNone(coordinator.claim(ticket))
        before = _snapshot(self.db, ca['tid'])
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        after = _snapshot(self.db, ca['tid'])
        self.assertEqual(before.version, after.version)
        self.assertEqual(before.core_checkpoint_version, after.core_checkpoint_version)

    def test_legacy_minimal_raw_json_is_recovered_without_changing_ticket_identity(self):
        a, ca = self.claim('A')
        self.commit(a, ca)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tag_proposals SET raw_json='{}'")
            conn.execute('DELETE FROM proposal_routes')
        chains.recover(self.db)
        row = chains.get_proposal(self.db, ca['tid'])
        self.assertEqual('routed', row['state'])
        self.assertEqual(a['name'], row['item']['name'])

    def test_sync_batch_revisits_earlier_created_successor(self):
        a, ca = self.claim('A')
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        self.commit(a, ca)
        output = review_batch(self.db, ModelAdapter('fake'), concurrency=1)
        self.assertEqual([ca['tid'], cb['tid']], [row['ticket_id'] for row in output])

    def test_formal_legacy_target_without_registration_remains_attachable(self):
        a, ca = self.claim('A')
        self.commit(a, ca)
        with self.db.transaction() as conn:
            conn.execute('DELETE FROM proposal_routes')
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        self.assertEqual(chains.get_proposal(self.db, ca['tid'])['chain_id'],
                         chains.get_proposal(self.db, cb['tid'])['chain_id'])

    def test_legacy_group_with_stale_running_successor_can_recover_head(self):
        a, ca = self.claim('A')
        self.commit(a, ca)
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='running'")
            conn.execute("INSERT INTO review_claims SELECT id,'stale' FROM tickets")
            conn.execute('DELETE FROM proposal_routes')
        chains.recover(self.db)
        self.assertTrue(chains.review_eligible(self.db, ca['tid']))
        self.assertFalse(chains.review_eligible(self.db, cb['tid']))

    def test_real_group_research_change_invalidates_running_review(self):
        a, ca = self.claim('A')
        self.commit(a, ca)
        b, cb = self.claim('B')
        self.commit(b, cb, 'group', ca['tid'])
        coordinator = ReviewCoordinator(self.db, ModelAdapter('fake'))
        ticket = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (ca['tid'],)))
        claim = coordinator.claim(ticket)
        prepared = coordinator.prepare_serial(claim)
        with self.db.transaction() as conn:
            conn.execute("UPDATE ticket_groups SET research_body='New verified research'")
        changed = _snapshot(self.db, ca['tid'])
        self.assertNotEqual(prepared.snapshot.version, changed.version)
        result = coordinator.commit(claim, prepared)
        self.assertEqual(1, result['conflicts'])
        self.assertEqual('completed', self.db.one('SELECT status FROM tickets WHERE id=?', (ca['tid'],))['status'])

    def test_sync_route_is_visible_as_started_before_commit_and_failure_is_persisted(self):
        a = self.register('A')
        chains.start_sync_route(self.db, 'A', a)
        row = chains.get_proposal(self.db, chains.route_id('A', a))
        self.assertEqual('routing', row['state'])
        self.assertIsNotNone(row['seq'])
        b, cb = self.claim('B')
        self.assertTrue(next(row for row in chains.pool(self.db, 'B', b) if row['mid'] == 'A')['eligible'])
        chains.fail_route(self.db, chains.route_id('A', a), None, 'sync failed')
        self.assertEqual('failed', chains.message_state(self.db, 'A'))


if __name__ == '__main__':
    unittest.main()
