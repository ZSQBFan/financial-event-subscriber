"""Check the actual Chat request sequence and recovery after a detail read."""
from contextlib import closing
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow import chains
from demo_superagent1.flow.routing import RouteError
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.chain_acceptance_fixture import (
    ChainAcceptanceFixture, ChainAcceptanceModel, message, proposal,
)
from demo_superagent1.tests.citation_fixture import fixture_citation, mock_fetch_trace


class InterruptedAfterRead(BaseException):
    pass


class ChainWireRecoveryTests(unittest.TestCase):
    def test_head_delivery_does_not_wait_for_another_messages_tail(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        fixture = self.enterContext(closing(ChainAcceptanceFixture(directory)))
        delivered = Event()

        def plan(item, incoming, context):
            if incoming['id'] == 'head':
                fixture.wait_for_route('tail', state='routed', action='group')
                return {'action': 'new'}
            target, = context['group_candidate_ids']
            return {'action': 'group', 'ticket_id': target}

        def review(ticket, evidence):
            if ticket['proposed_name'] == 'Rack':
                self.assertTrue(delivered.wait(5), 'head delivery waited for the tail to commit')

        def deliver(payload):
            receipt = sqlite_delivery(fixture.sink_path, payload)
            if payload['message_id'] == 'head':
                delivered.set()
            return receipt

        model = ChainAcceptanceModel({'head': [proposal('Chip')], 'tail': [proposal('Rack')]},
                                     plan=plan, review=review)
        fixture.enqueue(message('head', 'Chip'), message('tail', 'Rack'))
        stats = fixture.run(model, taggers=1, multiplier=1, router_concurrency=2, reviewers=1, deliver=deliver)
        self.assertEqual((stats['reviews'], stats['delivered']), (2, 2))
        self.assertEqual(fixture.db.one('SELECT count(DISTINCT chain_id) FROM proposal_routes')[0], 1)

    def test_first_error_survives_later_success_and_message_settlement(self):
        for kind, expected in [('transport_timeout', 'failed'), ('routing_semantic', 'needs_review')]:
            with self.subTest(kind=kind), TemporaryDirectory() as directory, \
                    closing(ChainAcceptanceFixture(Path(directory))) as fixture:
                def plan(item, incoming, context):
                    if item['name'] == 'Chip':
                        raise RouteError('fixture error', kind)
                    return {'action': 'new'}

                model = ChainAcceptanceModel({'m': [proposal('Chip'), proposal('Rack')]}, plan=plan)
                fixture.enqueue(message('m', 'Chip', 'Rack'))
                stats = fixture.run(model, router_concurrency=1, multiplier=1)
                self.assertEqual((stats['intake_failed'], stats['reviews']), (1, 0))
                self.assertEqual(fixture.db.one('SELECT status FROM messages')[0], expected)
                stage = fixture.db.one("SELECT error,result_json FROM stage_ledger WHERE stage='route'")
                self.assertIn('fixture error', stage['error'])
                details = json.loads(stage['result_json'])
                self.assertEqual(details['failure_kind'], kind)
                self.assertEqual(details['proposal']['name'], 'Chip')
                self.assertEqual(details['routed_proposals'], 1)
                self.assertEqual(fixture.db.one('SELECT count(*) FROM session_archives')[0], 1)

    def test_detail_audit_and_inspection_edge_commit_together(self):
        fixture = self.enterContext(closing(ChainAcceptanceFixture(Path(self.enterContext(TemporaryDirectory())))))

        def plan(item, incoming, context):
            if incoming['id'] == 'second':
                candidate, = context['pending_query_results']
                if 'detail' not in candidate:
                    return {'action': 'inspect_detail', 'ticket_id': candidate['id']}
            return {'action': 'new'}

        model = ChainAcceptanceModel({'first': [proposal('Chip')], 'second': [proposal('Rack')]}, plan=plan)
        fixture.enqueue(message('first', 'Chip'))
        self.assertEqual(fixture.run(model)['delivered'], 1)
        fixture.enqueue(message('second', 'Rack'))
        with patch.object(chains, '_record_inspection', side_effect=InterruptedAfterRead):
            with self.assertRaises(InterruptedAfterRead):
                fixture.run(model)
        count = "SELECT count(*) FROM query_audit WHERE operation='get_tag_review_ticket_detail'"
        self.assertEqual(fixture.db.one(count)[0], 0)
        self.assertEqual(fixture.run(model)['delivered'], 1)
        self.assertEqual(fixture.db.one(count)[0], 1)
        self.assertEqual(fixture.db.one('SELECT count(*) FROM ticket_inspections')[0], 1)

    def test_actual_router_attempts_obey_cap_with_a_long_message(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture'}, clear=True))
        names = [f'Chip{i}' for i in range(7)]
        model = ModelAdapter('live', model='fixture', api='openai-chat', base_url='https://fixture.invalid/v1')
        tag = ModelResult({'tags': [], 'proposals': [
            {'name': name, 'quote': name, 'scope_hint': name} for name in names
        ]}, 'fake', 'fixture', '', 0)
        self.enterContext(patch.object(model, 'tag', return_value=tag))
        self.enterContext(patch.object(model, 'review', side_effect=ModelAdapter('fake').review))
        for cap in (1, 2):
            barrier, lock = Barrier(cap, timeout=5), Lock()
            calls = active = peak = 0

            def transport(url, key, body, **kwargs):
                nonlocal calls, active, peak
                with lock:
                    calls += 1
                    active += 1
                    peak = max(active, peak)
                    first_wave = calls <= cap
                try:
                    if first_wave:
                        barrier.wait()
                    return {'choices': [{'message': {'content': '{"action":"new"}'}}]}, None, None
                finally:
                    with lock:
                        active -= 1

            with self.subTest(cap=cap), closing(Database(directory / f'db-{cap}.sqlite')) as db, \
                    patch.object(model, '_request_once', side_effect=transport):
                enqueue(db, {'id': 'long', 'title': ' '.join(names)})
                stats = run_pipeline(db, model, lambda p: sqlite_delivery(directory / f'sink-{cap}.sqlite', p),
                                     router_concurrency=cap, multiplier=2, router_window=1, poll_interval=.005)
                self.assertEqual((calls, peak, active), (len(names), cap, 0))
                self.assertEqual((stats['peak_router_requests'], stats['router_requests_in_flight']), (cap, 0))
                self.assertEqual((stats['peak_router_jobs'], stats['peak_router_tasks']), (1, 2 * cap))
                self.assertEqual((stats['reviews'], stats['delivered']), (len(names), 1))

    def test_restart_after_last_ticket_commit_before_message_settlement(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        source, sink = directory / 'db.sqlite', directory / 'sink.sqlite'
        model = ModelAdapter('fake')
        tag = ModelResult({'tags': [], 'proposals': [
            {'name': 'Rubin', 'quote': 'Rubin', 'scope_hint': 'Rubin'}]}, 'fake', 'fixture', '', 0)
        persist = chains.commit_route

        def interrupt(*args, **kwargs):
            persist(*args, **kwargs)
            raise InterruptedAfterRead

        def drain(db):
            return run_pipeline(db, model, lambda p: sqlite_delivery(sink, p), poll_interval=.005)

        with closing(Database(source)) as db:
            enqueue(db, {'id': 'restart', 'title': 'Rubin'})
            with patch.object(model, 'tag', return_value=tag), patch.object(chains, 'commit_route', interrupt):
                with self.assertRaises(InterruptedAfterRead):
                    drain(db)
            self.assertEqual(db.one('SELECT count(*) FROM ticket_evidence')[0], 1)
            self.assertEqual(db.one('SELECT count(*) FROM worker_decisions')[0], 0)

        with closing(Database(source)) as db, patch.object(model, 'tag') as tagger, \
                patch.object(model, 'plan_proposal') as router:
            stats = drain(db)
            tagger.assert_not_called()
            router.assert_not_called()
            self.assertEqual((stats['reviews'], stats['delivered']), (1, 1))
            self.assertEqual(db.one('SELECT status FROM pipeline_inbox')[0], 'completed')
            self.assertEqual(db.one('SELECT status FROM tagger_handoffs')[0], 'completed')
            self.assertEqual(drain(db)['delivery_attempts'], 0)
            for table in ('ticket_evidence', 'worker_decisions', 'handoff_delivery'):
                self.assertEqual(db.one(f'SELECT count(*) FROM {table}')[0], 1)

    def test_detail_persists_when_route_restarts_with_new(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        source, sink = directory / 'source.sqlite', directory / 'sink.sqlite'
        marker = 'original-evidence-317'
        route_calls = []
        tagged = []
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture'}, clear=True))
        model = ModelAdapter('live', model='fixture', api='openai-chat', base_url='https://fixture.invalid/v1',
                             stage_overrides={s: {'model': s} for s in ('tagger', 'router', 'worker')})

        def respond(url, key, body, **kwargs):
            users = [json.loads(m['content'].split('\n', 1)[1]) for m in body['messages'] if m['role'] == 'user']
            first, last = users[0], users[-1]
            if body['model'] == 'tagger':
                name = first['message']['title']
                tagged.append(name)
                payload = {'tags': [], 'proposals': [{'name': name, 'quote': name, 'scope_hint': name}]}
            elif body['model'] == 'router':
                payload = {'action': 'new'}
                if first['message']['id'] == 'second':
                    row, = last['pending_query_results']
                    route_calls.append((row, len(users)))
                    if len(route_calls) <= 2:
                        action = ('inspect_outline', 'inspect_detail')[len(route_calls)-1]
                        payload = {'action': action, 'ticket_id': row['id']}
                    elif len(route_calls) == 3:
                        raise InterruptedAfterRead
            else:
                name = first['ticket']['proposed_name']
                payload = {'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
                           'one_liner': name, 'scope_hint': name, 'research_body': name + ' research',
                           'external_citations': [fixture_citation('chain-wire', name)]}
            return {'choices': [{'message': {'content': json.dumps(payload)}}]}, None, None

        self.enterContext(patch.object(model, '_request_once', side_effect=respond))
        self.enterContext(mock_fetch_trace())

        def drain(db):
            return run_pipeline(db, model, lambda p: sqlite_delivery(sink, p), poll_interval=.005)

        with closing(Database(source)) as db:
            enqueue(db, {'id': 'first', 'title': 'Blackwell', 'body': marker})
            self.assertEqual(drain(db)['delivered'], 1)
            enqueue(db, {'id': 'second', 'title': 'Rubin'})
            with self.assertRaises(InterruptedAfterRead):
                drain(db)
            self.assertEqual([count for _, count in route_calls], [1, 2, 3])
            brief, outline, detail = (row for row, _ in route_calls)
            self.assertEqual(brief['status'], 'completed')
            self.assertNotIn('outline', brief)
            self.assertIn('outline', outline)
            self.assertNotIn(marker, json.dumps([brief, outline]))
            self.assertIn(marker, json.dumps(detail['detail']['evidence']))
            self.assertIn('Blackwell research', detail['detail']['research_body'])
            self.assertEqual(len({row['id'] for row, _ in route_calls}), 1)
        with closing(Database(source)) as db:
            self.assertEqual(drain(db)['delivered'], 1)
            self.assertEqual(drain(db)['delivery_attempts'], 0)
            self.assertEqual(tagged, ['Blackwell', 'Rubin'])
            self.assertEqual(len(route_calls), 4)
            self.assertEqual(db.one('SELECT count(*) FROM ticket_evidence')[0], 2)
            edges = db.all('''SELECT t.proposed_name, i.inspected_ticket_id FROM ticket_inspections i
                              JOIN tickets t ON i.ticket_id=t.id''')
            self.assertEqual([tuple(row) for row in edges], [('Rubin', brief['id'])])
            self.assertEqual(db.all('PRAGMA foreign_key_check'), [])
