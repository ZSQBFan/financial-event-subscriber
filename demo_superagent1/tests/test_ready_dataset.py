"""Replay Chinese Tagger Ready cases across competing catalogue commits."""
from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import run_pipeline
from demo_superagent1.flow.dual_final_gate import dual_catalog_fingerprint
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.dual_worker import catalog_request_fingerprint
from demo_superagent1.flow.handoff import receive_handoff
from demo_superagent1.flow.intake import intake_steps, prepare_tagger
from demo_superagent1.flow.ledger import _payload_fingerprint, stage_row
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import apply_placement, ensure_object, load_object_index, query_messages
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import approve_article
from scripts.sa1_replay import seed_catalogue


DATA = Path(__file__).resolve().parents[1] / 'testdata' / 'tagger_ready'
MESSAGES = {row['id']: row for row in (
    json.loads(line) for line in (DATA / 'messages.jsonl').read_text(encoding='utf-8').splitlines()
)}
SCENARIOS = json.loads((DATA / 'scenarios.json').read_text(encoding='utf-8'))


def change_catalogue(db, change):
    """Commit a competing catalogue writer between preparation and intake."""
    if change is None:
        return
    ids = {row['name']: row['id'] for row in load_object_index(db)}
    with db.transaction() as conn:
        if change['kind'] == 'metadata':
            conn.execute('UPDATE tags SET scope_hint=? WHERE name=?',
                         (change['scope'], change['name']))
        elif change['kind'] == 'aliases':
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?',
                         (json.dumps(change['aliases'], ensure_ascii=False), change['name']))
        elif change['kind'] == 'parents':
            apply_placement(conn, ids[change['name']],
                            {'parent_ids': [ids[name] for name in change['parents']]}, 'fixture-change')
        elif change['kind'] == 'add':
            node = change['node']
            conn.execute('''INSERT INTO tags(name,kind,aliases_json,one_liner,scope_hint,status,
                            created_by,created_at) VALUES (?,'object',?,?,?,'active','fixture',
                            '1970-01-01T00:00:00Z')''',
                         (node['name'], json.dumps(node.get('aliases', []), ensure_ascii=False),
                          node['scope'], node['scope']))
            node_id = ensure_object(conn, node['name'])
            apply_placement(conn, node_id,
                            {'parent_ids': [ids[name] for name in node.get('parents', [])]},
                            'fixture-change')
        else:
            raise AssertionError(f"Unknown fixture change: {change['kind']}")


class OfflineDirectoryModel:
    """Replace only the model boundary, retaining real directory tools and gates."""

    def __init__(self, db, scenario):
        self.db = db
        self.scenario = scenario
        self.tagger_calls = 0

    def request(self, prompt, context, *, stage=None, local_tool=None, **kwargs):
        if stage != 'tagger':
            raise AssertionError(f'Unexpected model stage: {stage}')
        self.tagger_calls += 1
        case = self.scenario
        ids = {row['name']: row['id'] for row in load_object_index(self.db)}
        trace = []
        for specification in case['tools']:
            name = specification['name']
            arguments = ({'queries': specification['queries']} if name == 'object_lookup' else
                         {'parent_ids': [ids[parent] for parent in specification['parent_names']]})
            trace.append({'name': name, 'arguments': arguments,
                          'result': local_tool(name, arguments)})
        tag = case.get('after_tag') if self.tagger_calls > 1 else None
        tag = tag or case.get('tag')
        if tag and case.get('after_tag') and self.tagger_calls > 1:
            arguments = {'queries': [tag]}
            trace.append({'name': 'object_lookup', 'arguments': arguments,
                          'result': local_tool('object_lookup', arguments)})
        tags = [{'object_id': ids[tag], 'quote': case['quote']}] if tag else []
        proposals = []
        if case.get('proposal') and not tag:
            proposals.append({'name': case['proposal'], 'quote': case['quote'],
                              'scope_hint': context['message']['body'],
                              'suggested_parent_ids': [ids[name] for name in case.get('suggested_parents', [])]})
        recorded_trace = trace
        if case.get('trace') == 'missing':
            recorded_trace = None
        elif case.get('trace') == 'malformed':
            recorded_trace = [{'name': 'unknown_fixture_tool', 'arguments': {}, 'result': {}}]
        return ModelResult({'tags': tags, 'proposals': proposals}, 'live', 'offline-fixture',
                           prompt, 0, tool_calls=recorded_trace, requests=[])


class ReadyDatasetTests(unittest.TestCase):
    def test_dataset_provenance_and_quote_integrity(self):
        self.assertEqual(len({case['id'] for case in SCENARIOS}), len(SCENARIOS))
        self.assertEqual({case['message'] for case in SCENARIOS}, set(MESSAGES))
        for case in SCENARIOS:
            with self.subTest(case=case['id']):
                message = MESSAGES[case['message']]
                self.assertEqual(message['origin'], 'synthetic')
                self.assertTrue(any(case['quote'] in message[field] for field in ('title', 'body')))
                self.assertIn(case['expected']['tagger_calls'], (1, 2))

    def test_prepared_results_against_competing_catalogue_commits(self):
        for case in SCENARIOS:
            with self.subTest(case=case['id']):
                self.run_scenario(case)

    def run_scenario(self, case):
        with TemporaryDirectory() as directory, closing(Database(Path(directory) / 'source.sqlite')) as db:
            if case.get('catalogue') != 'empty':
                seed_catalogue(db, (DATA / 'catalogue.json').read_bytes())
            model = ModelAdapter('live', taxonomy=case.get('taxonomy', 'hierarchical'))
            fixture = OfflineDirectoryModel(db, case)
            message = MESSAGES[case['message']]
            store = DualTicketStore(db)
            with patch.object(model, 'request', side_effect=fixture.request):
                prepared = prepare_tagger(model, message, load_object_index(db))
                change_catalogue(db, case['change'])
                catalogue = load_object_index(db)
                tagger_version = _payload_fingerprint(catalogue)
                catalog_fingerprint = dual_catalog_fingerprint(db)
                # Feed the actual prepared future result into the same intake stage used by Pipeline.
                result = run_inline(intake_steps(db, message, model, prepared=prepared, dual_store=store))
                duplicate = run_inline(intake_steps(db, message, model, dual_store=store))
                self.assertEqual(duplicate['status'], 'already_processed')
                self.assertEqual(duplicate['processing_status'], result['status'])
                self.assert_business_result(db, model, message, result, case, catalog_fingerprint, catalogue)
            self.assertEqual(fixture.tagger_calls, case['expected']['tagger_calls'],
                             f"{case['id']}: expected reuse/retag count")
            conflicts = db.all("SELECT output_json FROM query_audit WHERE message_id=? "
                               "AND operation='tagger_snapshot_conflict'", (message['id'],))
            expected_retags = case['expected']['tagger_calls'] - 1
            self.assertEqual([json.loads(row[0]) for row in conflicts],
                             [{'current': tagger_version, 'action': 'retag'}] * expected_retags)
            self.assertEqual([], db.all('PRAGMA foreign_key_check'))

    def assert_business_result(self, db, model, message, result, case, catalog_fingerprint, catalogue):
        expected = case['expected']
        mid = message['id']
        # All typed paths stay provisional until AW and the Final Gate settle.
        self.assertEqual((result['status'], result['tags'], result['handoff']), ('waiting_review', [], None))
        for table in ('tickets', 'tag_proposals', 'ticket_evidence', 'message_tags', 'handoffs'):
            self.assertEqual(db.all(f'SELECT * FROM {table}'), [])
        self.assertEqual(load_paths(db, mid), [])
        route = json.loads(stage_row(db, mid, 'route')['result_json'])
        self.assertEqual(route['legacy_proposal_keys'], [])
        path_route, = route['typed_paths']

        # Reopen independently so the coordinator and its read tools must use persisted evidence.
        with closing(Database(db.path)) as reader:
            store = DualTicketStore(reader)
            aw = store.get(path_route['ticket_id'])
            self.assertEqual((aw['ticket_type'], aw['message_id'], aw['path_id'], aw['catalog_fingerprint']),
                             ('TAGGER_AW', mid, path_route['path_id'], catalog_fingerprint))
            checkpoint = aw['continuation']['checkpoint'] if expected.get('proposal') else aw['request']
            evidence, = checkpoint['evidence']
            node, = evidence['candidate']['path']['nodes']
            name = expected['tags'][0] if expected['tags'] else expected['proposal']
            self.assertEqual((node['name'], node['quote']), (name, case['quote']))
            self.assertEqual(evidence['quote'], case['quote'])
            ids = {row['name']: row['id'] for row in catalogue}
            dependencies = store.catalog_dependencies(aw['ticket_id'])
            if not expected['tags']:
                self.assertEqual(aw['state'], 'WAITING_CATALOG')
                self.assertIsNone(node.get('object_id'))
                self.assertEqual(node['scope_hint'], message['body'].strip())
                creation, *parents = dependencies
                self.assertEqual((creation['request']['operation'], creation['request']['name']), ('create', name))
                self.assertEqual([(row['request']['operation'], row['request']['parent_ref']) for row in parents],
                                 [('add_parent', ids[parent]) for parent in case.get('suggested_parents', [])])
                for cw in dependencies:
                    request = cw['request']
                    self.assertEqual((cw['ticket_type'], cw['state'], cw['parent_ticket_id'], cw['catalog_fingerprint']),
                                     ('TAGGER_CW', 'READY', None, catalog_fingerprint))
                    self.assertEqual((request['message_id'], request['path_id'], request['quote'], request['object_ref']),
                                     (mid, aw['path_id'], case['quote'], creation['request']['object_ref']))
                    self.assertEqual(cw['request_fingerprint'], catalog_request_fingerprint(request))
                self.assertEqual(load_object_index(reader), catalogue)
                return  # The dataset leaves new proposals pending, not implicitly approved.
            self.assertEqual(dependencies, [])
            self.assertEqual(aw['state'], 'READY')
            self.assertEqual(node['object_id'], ids[name])

            delivered = []
            response = ModelResult(approve_article(message), 'live', 'offline-fixture', '', 0)
            with patch.object(model, 'review_aw', return_value=response) as review:
                stats = run_pipeline(reader, model, lambda p: delivered.append(p) or {'event_id': p['event_id']},
                                     taggers=1, reviewers=1, poll_interval=.001)
            self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (0, 1), stats)
            review.assert_called_once()
            self.assertEqual(review.call_args.args[0].ticket_id, aw['ticket_id'])
            self.assertEqual(store.get(aw['ticket_id'])['state'], 'COMMITTED')
            self.assertEqual(load_object_index(reader), catalogue)
            handoff, = delivered
            self.assertEqual(receive_handoff(reader, handoff['event_id'])['result'], 'accepted')

        links = db.all('SELECT tag_name,quote FROM message_tags WHERE message_id=? ORDER BY tag_name',
                       (mid,))
        self.assertEqual([tuple(row) for row in links], [(name, case['quote'])])
        self.assertEqual(handoff['status'], 'tagged')
        self.assertEqual([[n['name'] for n in path['nodes']] for path in handoff['tag_paths']], [expected['tags']])
        self.assertEqual([(row['tag_name'], row['quote']) for row in handoff['tags']], [(name, case['quote'])])
        self.assertEqual(handoff['tag_paths'][0]['nodes'][0]['object_id'], ids[name])
        for field in ('ancestor', 'also_ancestor'):
            if field in expected:
                self.assertEqual([row['id'] for row in query_messages(db, ids[expected[field]], True)], [mid])
        if 'excluded_ancestor' in expected:
            self.assertEqual(query_messages(db, ids[expected['excluded_ancestor']], True), [])
        self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], 0)


if __name__ == '__main__':
    unittest.main()
