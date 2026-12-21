"""Replay Chinese Tagger Ready cases through the public intake entry points."""
from __future__ import annotations

import json
from pathlib import Path
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.handoff import receive_handoff, refresh_handoff
from demo_superagent1.flow.worker import apply_worker_decision
from demo_superagent1.flow.intake import ingest_message, prepare_tagger
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import apply_placement, ensure_object, load_object_index, query_messages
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
        if stage == 'router':
            return ModelResult({'action': 'new', 'ticket_id': None, 'reason': '独立离线夹具'},
                               'live', 'offline-fixture', prompt, 0)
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
        db = Database(':memory:')
        try:
            if case.get('catalogue') != 'empty':
                seed_catalogue(db, (DATA / 'catalogue.json').read_bytes())
            model = ModelAdapter('live', taxonomy=case.get('taxonomy', 'hierarchical'))
            fixture = OfflineDirectoryModel(db, case)
            message = MESSAGES[case['message']]
            with patch.object(model, 'request', side_effect=fixture.request):
                prepared = prepare_tagger(model, message, load_object_index(db))
                change_catalogue(db, case['change'])
                result = ingest_message(db, message, model, prepared=prepared)
                duplicate = ingest_message(db, message, model)
            self.assertEqual(duplicate['status'], 'already_processed')
            self.assertEqual(duplicate['processing_status'], result['status'])
            self.assert_business_result(db, message, result, case)
            self.assertEqual(fixture.tagger_calls, case['expected']['tagger_calls'],
                             f"{case['id']}: expected reuse/retag count")
        finally:
            db.close()

    def assert_business_result(self, db, message, result, case):
        expected = case['expected']
        partial = bool(expected['tags'] and expected['tags'][0] != expected['ancestor'])
        if partial:
            self.assertEqual(result['status'], 'waiting_review')
            self.assertEqual(result['tags'], [])
            self.assertIsNone(result['handoff'])
            ticket, = db.all('SELECT id,proposed_name FROM tickets')
            self.assertEqual(ticket['proposed_name'], expected['tags'][0])
            verdict = apply_worker_decision(db, ticket['id'], {
                'decision': 'approve', 'kind': 'object', 'tag_name': ticket['proposed_name'],
                'aliases': [], 'path_review': [], 'research_body': '原文仅支持已存在的子级。',
            })
            self.assertEqual(verdict['action'], 'attach')
        else:
            self.assertEqual(result['tags'], expected['tags'])
        links = db.all('SELECT tag_name,quote FROM message_tags WHERE message_id=? ORDER BY tag_name',
                       (message['id'],))
        self.assertEqual([(row['tag_name'], row['quote']) for row in links],
                         [(name, case['quote']) for name in expected['tags']])
        if expected['tags']:
            handoff = refresh_handoff(db, message['id']) if partial else result['handoff']
            self.assertEqual(handoff['status'], 'tagged')
            self.assertEqual([[node['name'] for node in path['nodes']] for path in handoff['tag_paths']],
                             [expected['tags']])
            self.assertEqual([(row['tag_name'], row['quote']) for row in handoff['tags']],
                             [(name, case['quote']) for name in expected['tags']])
            self.assertEqual(receive_handoff(db, handoff['event_id'])['result'], 'accepted')
            ids = {row['name']: row['id'] for row in load_object_index(db)}
            for field in ('ancestor', 'also_ancestor'):
                if field in expected:
                    self.assertEqual([row['id'] for row in query_messages(db, ids[expected[field]], True)],
                                     [message['id']])
            if 'excluded_ancestor' in expected:
                self.assertEqual(query_messages(db, ids[expected['excluded_ancestor']], True), [])
            self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], int(partial))
        else:
            self.assertEqual(result['status'], 'waiting_review')
            self.assertIsNone(result['handoff'])
            evidence, = db.all('''SELECT t.proposed_name,e.quote FROM tickets t
                                 JOIN ticket_evidence e ON e.ticket_id=t.id WHERE e.message_id=?''',
                              (message['id'],))
            self.assertEqual(tuple(evidence), (expected['proposal'], case['quote']))


if __name__ == '__main__':
    unittest.main()
