"""Real Router/Worker/persistent pipeline, with only HTTP replaced by a fixture."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import threading
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter
from demo_superagent1.tests.citation_fixture import fixture_citation, mock_fetch_trace


class InspectionPipelineTests(unittest.TestCase):
    def run_case(self, winner, *, merge=True):
        names = {'first': 'Direct liquid cooling', 'second': 'Chip liquid cooling'}
        if not merge:
            names['second'] = 'Rack cooling distribution'
        loser = 'second' if winner == 'first' else 'first'
        arrivals = threading.Barrier(2)
        committed = threading.Event()
        calls, delivered, continuations = [], [], []

        def approve(name):
            return {'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
                    'one_liner': name + ' definition', 'scope_hint': name + ' scope',
                    'research_body': name + ' research',
                    'external_citations': [fixture_citation('cooling', name)]}

        def send(url, key, body, **kwargs):
            # Parse the actual wire user messages, including Router continuations.
            contexts = [json.loads(row['content'].split('\n', 1)[1]) for row in body['messages']
                        if row.get('role') == 'user']
            context, initial = contexts[-1], contexts[0]
            stage = body['model']
            calls.append((stage, context))
            if stage == 'fixture-tagger':
                mid = context['message']['id']
                payload = {'tags': [], 'proposals': [{'name': names[mid], 'quote': names[mid],
                                                     'scope_hint': names[mid] + ' scope'}]}
            elif stage == 'fixture-router':
                candidates = context['pending_query_results']
                payload = ({'action': 'inspect_detail', 'ticket_id': candidates[0]['id']}
                           if candidates and 'detail' not in candidates[0] else {'action': 'new'})
            else:
                self.assertEqual(stage, 'fixture-worker')
                ticket = initial['ticket']
                mid = next(mid for mid, name in names.items() if name == ticket['proposed_name'])
                if 'changes' in context:
                    continuations.append((mid, context))
                    targets = context['changes'].get('inspection_targets', [])
                    self.assertEqual(len(targets), 1, 'late commit must receive the inspected outcome delta')
                    self.assertEqual(targets[0]['object']['name'], names[winner])
                    self.assertTrue(targets[0]['object']['id'])
                    self.assertEqual(targets[0]['object']['scope_hint'], names[winner] + ' scope')
                    self.assertNotIn('full_tag_index', context)
                    self.assertEqual(mid, loser)
                    payload = ({'action': 'revise', 'reason': 'Same cooling concept under a different name',
                                'decision': {**approve(names[mid]), 'decision': 'approve_with_changes',
                                             'change': 'merge_to_existing', 'merge_to_existing': names[winner]}}
                               if merge else {'action': 'keep', 'reason': 'Related equipment, distinct scope'})
                else:
                    arrivals.wait(5)  # Both real Worker requests must be in flight.
                    if mid == loser:
                        self.assertTrue(committed.wait(5), 'winner did not commit while the other request waited')
                    payload = approve(names[mid])
            return {'choices': [{'message': {'content': json.dumps(payload)}}]}, None, None

        with TemporaryDirectory() as folder:
            source, sink = Path(folder) / 'source.sqlite', Path(folder) / 'sink.sqlite'
            with closing(Database(source)) as db:
                for mid, name in names.items():
                    enqueue(db, {'id': mid, 'title': name})

                def deliver(payload):
                    receipt = sqlite_delivery(sink, payload)
                    delivered.append(payload)
                    if payload['message_id'] == winner:
                        committed.set()
                    return receipt

                model = ModelAdapter('live', model='fixture', api='openai-chat',
                                     base_url='https://model.example.test/v1',
                                     stage_overrides={stage: {'model': 'fixture-' + stage}
                                                      for stage in ('tagger', 'router', 'worker')})
                with patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True), \
                        patch.object(model, '_request_once', side_effect=send), mock_fetch_trace():
                    stats = run_pipeline(db, model, deliver, taggers=1, reviewers=2,
                                         batch_ordered=True, review_order='ready', poll_interval=.001)
                self.assertEqual(stats['review_failed'], 0)
                self.assertEqual(stats['reviews'], 2)
                self.assertEqual(stats['peak_review_jobs'], 2)
                self.assertEqual([stage for stage, _ in calls].count('fixture-router'), 3)
                self.assertEqual([stage for stage, _ in calls].count('fixture-worker'), 3)
                self.assertEqual(len(continuations), 1, 'semantic relation must force one incremental review')
                self.assertEqual(stats['delivered'], 2)
                tickets = {row['proposed_name']: row['id'] for row in db.all('SELECT * FROM tickets')}
                self.assertEqual([tuple(row) for row in db.all('SELECT * FROM ticket_inspections')],
                                 [(tickets[names['second']], tickets[names['first']])])
                self.assertTrue(all(row['group_id'] is None for row in db.all('SELECT group_id FROM tickets')))
                self.assertEqual(db.one('SELECT COUNT(*) FROM object_nodes')[0], 1 if merge else 2)
                tagged = {row['message_id']: row['tag_name'] for row in db.all('SELECT * FROM message_tags')}
                self.assertEqual(tagged, {mid: names[winner] if merge else name for mid, name in names.items()})
                self.assertEqual([row['message_id'] for row in delivered], [winner, loser])
                self.assertEqual(len({row['event_id'] for row in delivered}), 2)
                if merge:
                    decision = json.loads(db.one('SELECT decision_json FROM tickets WHERE id=?',
                                                 (tickets[names[loser]],))[0])
                    self.assertEqual(decision['change'], 'merge_to_existing')
                    self.assertEqual(decision['merge_to_existing'], names[winner])
                    self.assertTrue(all([tag['tag_name'] for tag in row['tags']] == [names[winner]]
                                        for row in delivered))
                before = {table: db.one(f'SELECT COUNT(*) FROM {table}')[0]
                          for table in ('tickets', 'worker_decisions', 'model_runs', 'handoffs', 'message_tags')}

            # Reopen the durable store and replay identical inbox inputs: no model or sink effect.
            with closing(Database(source)) as db:
                for mid, name in names.items():
                    enqueue(db, {'id': mid, 'title': name})
                with patch.object(model, '_request_once', side_effect=AssertionError('unexpected restart request')) as wire:
                    restart = run_pipeline(db, model, deliver, reviewers=2)
                wire.assert_not_called()
                self.assertEqual(restart['reviews'], 0)
                self.assertEqual(restart['delivery_attempts'], 0)
                self.assertEqual(before, {table: db.one(f'SELECT COUNT(*) FROM {table}')[0] for table in before})
            with closing(sqlite3.connect(sink)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM consumed_handoffs').fetchone()[0], 2)
            self.assertEqual(len(delivered), 2)

    def test_inspected_ticket_finishes_first_and_later_ticket_merges(self):
        self.run_case('first')

    def test_inspecting_ticket_finishes_first_and_reverse_link_merges(self):
        self.run_case('second')

    def test_related_ticket_keeps_independent_object_after_explicit_review(self):
        self.run_case('first', merge=False)
