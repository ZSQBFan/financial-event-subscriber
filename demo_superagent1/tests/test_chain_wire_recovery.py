"""Typed Router transport, failure isolation and durable recovery checkpoints."""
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
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, approve_article, article, existing, path, proposed, seed_object,
)
from demo_superagent1.tests.test_chain_acceptance import ConfirmingModel, result
from demo_superagent1.tests.test_inspection_pipeline import (
    chat_context, chat_reply, chat_tool, create_catalog_object, live_chat_model,
)


class InterruptedAfterRead(BaseException):
    pass


class ChainWireRecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.source, self.sink = directory / 'source.sqlite', directory / 'sink.sqlite'
        self.deliveries = []

    def deliver(self, payload):
        self.deliveries.append(payload)
        return sqlite_delivery(self.sink, payload)

    def run_pipeline(self, db, model, **kwargs):
        return run_pipeline(db, model, kwargs.pop('deliver', self.deliver), poll_interval=.001, **kwargs)

    def assert_no_legacy_object_work(self, db):
        for table in ('tickets', 'proposal_routes', 'ticket_inspections', 'ticket_evidence'):
            self.assertEqual(db.one(f'SELECT count(*) FROM {table}')[0], 0, table)
        self.assertEqual(db.all('PRAGMA foreign_key_check'), [])

    def test_head_delivery_does_not_wait_for_another_messages_grouped_tail(self):
        with closing(Database(self.source)) as db:
            chip, rack = seed_object(db, 'Chip'), seed_object(db, 'Rack')
            head_route, tail_entered, head_delivered = Event(), Event(), Event()

            class Model(ConfirmingModel):
                def tag(self, incoming, index, feedback=None):
                    if incoming['id'] == 'tail' and not head_route.wait(5):
                        raise AssertionError('head did not enter its CW Router')
                    return super().tag(incoming, index, feedback)

                def review_aw(self, ticket, message, context, previous_result=None):
                    if 'provisional_catalog_snapshot' in context:
                        if message['id'] == 'head':
                            if not tail_entered.wait(5):
                                raise AssertionError('tail AW did not start while head AW was active')
                        else:
                            tail_entered.set()
                            if not head_delivered.wait(5):
                                raise AssertionError('head delivery waited for the grouped tail AW')
                    return super().review_aw(ticket, message, context, previous_result)

            def route(request, incoming, routing, local_tool):
                if incoming['id'] == 'head':
                    head_route.set()
                    return result({'action': 'new'})
                target, = routing['group_candidate_ids']
                return result({'action': 'group', 'ticket_id': target})

            def deliver(payload):
                receipt = self.deliver(payload)
                if payload['message_id'] == 'head':
                    head_delivered.set()
                return receipt

            model = Model({'head': [path(existing(chip, 'Chip'))], 'tail': [path(existing(rack, 'Rack'))]},
                          needs_child=lambda *_: True, router=route)
            enqueue(db, article('head', 'Chip'))
            enqueue(db, article('tail', 'Rack'))
            stats = self.run_pipeline(db, model, taggers=2, reviewers=2, deliver=deliver)
            self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (0, 2),
                             (stats, [dict(row) for row in db.all("SELECT * FROM dual_tickets WHERE state='FAILED'")]))
            self.assertTrue(tail_entered.is_set())
            self.assertEqual([row['message_id'] for row in self.deliveries], ['head', 'tail'])
            head, tail = [dict(row) for row in db.all("SELECT * FROM dual_tickets WHERE worker_role='CW' ORDER BY rowid")]
            route = json.loads(tail['route_json'])
            self.assertEqual((route['action'], route['ticket_id']), ('group', head['ticket_id']))
            self.assertNotEqual(tail['parent_ticket_id'], head['parent_ticket_id'])
            self.assertEqual([row['nodes'][0]['name'] for row in load_paths(db, 'head') + load_paths(db, 'tail')],
                             ['Chip', 'Rack'])
            self.assert_no_legacy_object_work(db)

    def test_route_failure_survives_later_independent_success_and_message_settlement(self):
        for kind, error in [('transport', 'fixture transport timeout'),
                            ('semantic', 'CW research router selected an unavailable action')]:
            with self.subTest(kind=kind), closing(Database(self.source.with_name(f'{kind}.sqlite'))) as db:
                self.deliveries.clear()
                self.sink = self.sink.with_name(f'{kind}-sink.sqlite')
                chip, rack = seed_object(db, 'Chip'), seed_object(db, 'Rack')

                def route(request, incoming, routing, local_tool):
                    if incoming['id'] == 'bad':
                        return result(error=error) if kind == 'transport' else result({'action': 'inspect_detail'})
                    return result({'action': 'new'})

                model = ConfirmingModel({'bad': [path(existing(chip, 'Chip'))],
                                         'good': [path(existing(rack, 'Rack'))]},
                                        needs_child=lambda *_: True, router=route)
                enqueue(db, article('bad', 'Chip'))
                enqueue(db, article('good', 'Rack'))
                stats = self.run_pipeline(db, model, taggers=1, reviewers=1)
                self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (2, 1), stats)
                self.assertEqual(stats['duplicate_receipts'], 0)
                child = db.one("SELECT ticket_id,result_json FROM dual_tickets WHERE message_id='bad' AND worker_role='CW'")
                self.assertIn(error, json.loads(child['result_json'])['error'])
                parent = db.one("SELECT result_json FROM dual_tickets WHERE message_id='bad' AND worker_role='AW'")
                self.assertEqual(json.loads(parent['result_json'])['failed_catalog_ticket_id'], child['ticket_id'])
                bad_stage = db.one("SELECT status FROM stage_ledger WHERE message_id='bad' AND stage='worker'")
                self.assertEqual(bad_stage['status'], 'failed')
                self.assertEqual(load_paths(db, 'bad'), [])
                self.assertEqual([row['message_id'] for row in self.deliveries], ['good'])
                self.assertEqual([row['nodes'][0]['object_id'] for row in load_paths(db, 'good')], [rack])
                self.assert_no_legacy_object_work(db)

    def test_rejected_inspection_is_audited_but_never_creates_a_research_link(self):
        with closing(Database(self.source)) as db:
            chip, rack = seed_object(db, 'Chip'), seed_object(db, 'Rack')

            def route(request, incoming, routing, tool):
                if incoming['id'] == 'first':
                    return result({'action': 'new'})
                target, = routing['group_candidate_ids']
                match, = tool('search_cw_tickets', {'queries': [target]})['matches'][target]
                self.assertEqual(match['ticket_id'], target)
                self.assertEqual(routing['legal_actions'], ['new', 'attach', 'group'])
                return result({'action': 'inspect_detail', 'ticket_id': target})

            model = ConfirmingModel({'first': [path(existing(chip, 'Chip'))],
                                     'second': [path(existing(rack, 'Rack'))]},
                                    needs_child=lambda *_: True, router=route)
            enqueue(db, article('first', 'Chip'))
            self.assertEqual(self.run_pipeline(db, model)['delivered'], 1)
            enqueue(db, article('second', 'Rack'))
            self.assertEqual(self.run_pipeline(db, model)['delivered'], 0)
            audited = db.all("SELECT operation,output_json FROM query_audit WHERE message_id='second' "
                             "AND operation IN ('search_cw_tickets','cw_research_route') ORDER BY rowid")
            self.assertEqual([row['operation'] for row in audited], ['search_cw_tickets', 'cw_research_route'] * 2)
            for row in audited[1::2]:
                self.assertIn('unavailable action', json.loads(row['output_json'])['error'])
            child = db.one("SELECT route_json,state FROM dual_tickets WHERE message_id='second' AND worker_role='CW'")
            self.assertEqual((child['route_json'], child['state']), (None, 'FAILED'))
            self.assertEqual([row['message_id'] for row in self.deliveries], ['first'])
            self.assert_no_legacy_object_work(db)

    def test_actual_cw_router_attempts_obey_cap_with_a_long_message(self):
        names = [f'Chip{i}' for i in range(7)]
        known = 'Existing control'
        model = live_chat_model()
        for cap in (1, 2):
            # A single article serializes paths even when the transport cap is
            # higher. Cross-article slot sharing is covered by the queue tests.
            barrier, lock = Barrier(1, timeout=5), Lock()
            calls = active = peak = 0

            def transport(url, key, body, **kwargs):
                nonlocal calls, active, peak
                context = chat_context(body)
                if body['model'] == 'router':
                    with lock:
                        calls += 1
                        active += 1
                        peak = max(active, peak)
                        first_wave = calls <= cap
                    try:
                        if first_wave:
                            barrier.wait()
                        return chat_reply({'action': 'new'})
                    finally:
                        with lock:
                            active -= 1
                if context['ticket']['worker_role'] == 'CW':
                    return chat_reply(create_catalog_object(context['request']))
                if context['article_context']['path']['nodes'][0]['name'] == known:
                    return chat_reply(approve_article(context['message']))
                # Keep each unrelated CW proposal provisional so this request-cap
                # test does not introduce competing directory mutations.
                return chat_reply({'decision': 'reject'})

            env = {'LLM_API_KEY': 'fixture', 'LLM_DUAL_MODEL_CONCURRENCY': str(cap),
                   'LLM_CW_ROUTER_WINDOW': str(2 * cap)}
            with self.subTest(cap=cap), closing(Database(self.source.with_name(f'db-{cap}.sqlite'))) as db, \
                    patch.dict(os.environ, env, clear=True), \
                    patch.object(model, '_request_once', side_effect=transport):
                identity = seed_object(db, known)
                tagger = TypedPathsAcceptanceModel({'long': [path(proposed(name)) for name in names]
                                                   + [path(existing(identity, known))]})
                self.deliveries.clear()
                self.sink = self.sink.with_name(f'cap-{cap}-sink.sqlite')
                enqueue(db, article('long', *names, known))
                with patch.object(model, 'tag', side_effect=tagger.tag):
                    stats = self.run_pipeline(db, model, router_concurrency=cap, multiplier=2, router_window=1)
                self.assertEqual((calls, peak, active), (len(names), 1, 0))
                self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (0, 1), stats)
                self.assertEqual(stats['duplicate_receipts'], 0)
                self.assertEqual(db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW' "
                                        "AND state='PROVISIONAL_SNAPSHOT'")[0], len(names))
                self.assertEqual(db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' "
                                        "AND state='COMMITTED'")[0], len(names) + 1)
                self.assertEqual(db.one('SELECT count(*) FROM object_nodes')[0], 1)
                delivered, = self.deliveries
                self.assertEqual([row['tag_name'] for row in delivered['tags']], [known])
                self.assertEqual(delivered['tag_paths'], load_paths(db, 'long'))
                self.assert_no_legacy_object_work(db)

    def test_restart_after_last_cw_route_commit_before_article_settlement(self):
        persist = DualTicketStore.finish_route

        def interrupt(store, ticket_id, token, route):
            self.assertTrue(persist(store, ticket_id, token, route))
            raise InterruptedAfterRead

        with closing(Database(self.source)) as db:
            model = TypedPathsAcceptanceModel({'restart': [path(proposed('Rubin'))]},
                                               cw=lambda _, request, *_rest: create_catalog_object(request))
            enqueue(db, article('restart', 'Rubin'))
            with patch.object(DualTicketStore, 'finish_route', interrupt), self.assertRaises(InterruptedAfterRead):
                self.run_pipeline(db, model)
            row = db.one("SELECT ticket_id,state,route_json FROM dual_tickets WHERE worker_role='CW'")
            self.assertEqual(row['state'], 'ROUTED_CW')
            self.assertTrue(json.loads(row['route_json'])['model_run_id'])
            self.assertEqual(db.one('SELECT count(*) FROM object_nodes')[0], 0)
            self.assertEqual(load_paths(db, 'restart'), [])

        with closing(Database(self.source)) as db, patch.object(model, 'tag') as tagger, \
                patch.object(model, 'plan_cw_research') as router:
            stats = self.run_pipeline(db, model)
            tagger.assert_not_called()
            router.assert_not_called()
            self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (0, 1), stats)
            self.assertEqual(db.one('SELECT status FROM pipeline_inbox')[0], 'completed')
            self.assertEqual(self.run_pipeline(db, model)['delivery_attempts'], 0)
            for table in ('message_tag_paths', 'object_nodes', 'handoff_delivery', 'dual_catalog_dependencies'):
                self.assertEqual(db.one(f'SELECT count(*) FROM {table}')[0], 1)
            self.assertEqual(len(model.catalog_reviews), 1)
            self.assertEqual(len(model.article_reviews), 1)
            self.assert_no_legacy_object_work(db)

    def test_restart_repeats_uncommitted_cw_search_without_retaining_a_partial_route(self):
        marker = 'original-evidence-317'
        searched, tagged = [], []
        model = live_chat_model()
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture'}, clear=True))

        def transport(url, key, body, **kwargs):
            context = chat_context(body)
            mid = context['message']['id']
            if body['model'] == 'tagger':
                tagged.append(mid)
                return chat_reply({'paths': [path(proposed(context['message']['title']))]})
            if body['model'] == 'router':
                if mid == 'first':
                    return chat_reply({'action': 'new'})
                (candidate,) = context['pending_query_results']
                self.assertNotIn(marker, json.dumps(candidate))
                replies = [json.loads(row['content']) for row in body['messages'] if row['role'] == 'tool']
                if not replies:
                    return chat_tool('search_cw_tickets', {'queries': ['Blackwell']})
                self.assertEqual(replies[0]['matches']['Blackwell'], [candidate])
                searched.append(candidate['ticket_id'])
                if len(searched) == 1:
                    raise InterruptedAfterRead
                return chat_reply({'action': 'new'})
            if context['ticket']['worker_role'] == 'CW':
                return chat_reply(create_catalog_object(context['request']))
            return chat_reply(approve_article(context['message']))

        self.enterContext(patch.object(model, '_request_once', side_effect=transport))
        count = "SELECT count(*) FROM query_audit WHERE operation='search_cw_tickets' AND message_id='second'"
        with closing(Database(self.source)) as db:
            enqueue(db, {'id': 'first', 'title': 'Blackwell', 'body': marker})
            self.assertEqual(self.run_pipeline(db, model)['delivered'], 1)
            enqueue(db, article('second', 'Rubin'))
            with self.assertRaises(InterruptedAfterRead):
                self.run_pipeline(db, model)
            row = db.one("SELECT state,route_json FROM dual_tickets WHERE message_id='second' AND worker_role='CW'")
            self.assertEqual((row['state'], row['route_json']), ('RUNNING_CW_ROUTER', None))
            self.assertEqual(db.one(count)[0], 0)
            self.assertEqual(load_paths(db, 'second'), [])

        with closing(Database(self.source)) as db:
            self.assertEqual(self.run_pipeline(db, model)['delivered'], 1)
            self.assertEqual(self.run_pipeline(db, model)['delivery_attempts'], 0)
            self.assertEqual(tagged, ['first', 'second'])
            self.assertEqual(len(searched), 2)
            self.assertEqual(searched[0], searched[1])
            self.assertEqual(db.one(count)[0], 1)
            route = json.loads(db.one("SELECT route_json FROM dual_tickets WHERE message_id='second' "
                                     "AND worker_role='CW'")[0])
            self.assertEqual((route['action'], route['ticket_id']), ('new', None))
            self.assertEqual([row['message_id'] for row in self.deliveries], ['first', 'second'])
            self.assert_no_legacy_object_work(db)
