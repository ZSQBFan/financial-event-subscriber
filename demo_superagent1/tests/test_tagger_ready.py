"""Ready Tagger scheduling through the durable production entry."""
import json
import os
import sqlite3
import threading
import unittest
from concurrent.futures import Future
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow import intake, scheduler
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.scheduler import Pipeline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import load_paths


def _proposal_reply(message, *names):
    return ModelResult({'tags': [], 'proposals': [
        {'name': name, 'quote': message['title'], 'scope_hint': f'Scope of {name}'} for name in names
    ]}, 'fake', 'fixture', '', 0)


class _ReviewModel(ModelAdapter):
    """Exercise all typed queues without advancing the catalog snapshot between claims."""

    def __init__(self):
        super().__init__('fake')

    def tag(self, message, index, feedback=None):
        return _proposal_reply(message, message['title'])

    def review_aw(self, ticket_context, message, article_context, previous_result=None):
        return ModelResult({'decision': 'reject'}, 'fake', 'fixture', '', 0)


class TaggerReadyTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(folder / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.sink = folder / 'sink.sqlite'

    def _tickets(self, ticket_type, message_id=None):
        return self.db.all('''SELECT * FROM dual_tickets WHERE ticket_type=?
                              AND (? IS NULL OR message_id=?) ORDER BY rowid''',
                           (ticket_type, message_id, message_id))

    def _assert_no_legacy_routes(self):
        for table in ('tagger_handoffs', 'proposal_routes', 'tickets'):
            self.assertEqual(self.db.one(f'SELECT count(*) FROM {table}')[0], 0, table)

    def test_fast_tag_reaches_cw_router_while_slow_head_is_waiting(self):
        slow_started = threading.Event()
        fast_routed = threading.Event()
        for name in ('Slow', 'Fast'):
            enqueue(self.db, {'id': name, 'title': name})
        outer = self

        class Model(_ReviewModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Slow':
                    slow_started.set()
                    outer.assertTrue(fast_routed.wait(2), 'slow Tagger blocked ready routing')
                else:
                    outer.assertTrue(slow_started.wait(2))
                return super().tag(message, index, feedback)

            def plan_cw_research(self, request, message, routing, *, local_tool):
                if message['id'] == 'Fast':
                    fast_routed.set()
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

        stats = run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                             taggers=2, poll_interval=.01)
        self.assertTrue(fast_routed.is_set())
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual([(row['message_id'], row['state']) for row in self._tickets('TAGGER_CW')],
                         [('Fast', 'PROVISIONAL_SNAPSHOT'), ('Slow', 'PROVISIONAL_SNAPSHOT')])
        self._assert_no_legacy_routes()

    def test_restart_routes_in_persisted_typed_ready_order(self):
        class Interrupted(BaseException):
            pass

        for name in ('InputFirst', 'ReadyFirst'):
            enqueue(self.db, {'id': name, 'title': name})
        ready_checkpointed = threading.Event()
        set_stage = intake.set_stage
        outer = self

        def capture(db, mid, stage, status, **kwargs):
            result = set_stage(db, mid, stage, status, **kwargs)
            if mid == 'ReadyFirst' and stage == 'tagger' and status == 'completed':
                ready_checkpointed.set()
            return result

        class Model(_ReviewModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'InputFirst':
                    outer.assertTrue(ready_checkpointed.wait(2))
                return super().tag(message, index, feedback)

        def stop_before_route(pipeline):
            if len(outer._tickets('TAGGER_CW')) == 2:
                raise Interrupted
            return False

        with patch.object(intake, 'set_stage', side_effect=capture), \
                patch.object(Pipeline, '_schedule_dual', new=stop_before_route), self.assertRaises(Interrupted):
            run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                         taggers=2, poll_interval=.01)
        cw = self._tickets('TAGGER_CW')
        self.assertEqual([(row['message_id'], row['state']) for row in cw],
                         [('ReadyFirst', 'READY'), ('InputFirst', 'READY')])
        ids = [row['ticket_id'] for row in cw]
        path = self.db.path
        self.db.close()
        self.db = Database(path)
        self.addCleanup(self.db.close)
        resumed = _ReviewModel()
        routed = []
        plan = resumed.plan_cw_research

        def route(request, message, routing, *, local_tool):
            routed.append((message['id'], routing['ticket']['ticket_id']))
            return plan(request, message, routing, local_tool=local_tool)

        with patch.object(resumed, 'tag', side_effect=AssertionError('checkpoint must survive restart')), \
                patch.object(resumed, 'plan_cw_research', side_effect=route), \
                patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1'}):
            run_pipeline(self.db, resumed, lambda p: sqlite_delivery(self.sink, p),
                         review_order='fifo', poll_interval=.01)
        self.assertEqual(routed, list(zip(['ReadyFirst', 'InputFirst'], ids)))
        self.assertEqual([(row['ticket_id'], row['state']) for row in self._tickets('TAGGER_CW')],
                         [(ticket_id, 'PROVISIONAL_SNAPSHOT') for ticket_id in ids])
        self.assertEqual([row['state'] for row in self._tickets('TAGGER_AW')], ['COMMITTED'] * 2)
        self._assert_no_legacy_routes()

    def test_drain_keeps_result_that_becomes_ready_before_wait(self):
        enqueue(self.db, {'id': 'Empty', 'title': 'Empty'})
        finished = threading.Event()
        checked = set()
        done = Future.done
        outer = self

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                finished.set()
                return ModelResult({'tags': [], 'proposals': []}, 'fake', 'fixture', '', 0)

        def becomes_ready(future):
            if future not in checked:
                checked.add(future)
                outer.assertTrue(finished.wait(2))
                future.result(timeout=2)
                return False
            return done(future)

        with patch.object(Future, 'done', new=becomes_ready):
            stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                                 poll_interval=.01)
        self.assertEqual(stats['intake_completed'], 1)
        self.assertEqual(self.db.one('SELECT status FROM pipeline_inbox')[0], 'completed')

    def test_slow_cw_router_does_not_block_later_tagger_checkpoint(self):
        routing = threading.Event()
        checkpointed = threading.Event()
        for name in ('First', 'Later'):
            enqueue(self.db, {'id': name, 'title': name})
        outer = self
        set_stage = intake.set_stage

        def capture(db, mid, stage, status, **kwargs):
            result = set_stage(db, mid, stage, status, **kwargs)
            if mid == 'Later' and stage == 'tagger' and status == 'completed':
                checkpointed.set()
            return result

        class Model(_ReviewModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Later':
                    outer.assertTrue(routing.wait(2))
                return super().tag(message, index, feedback)

            def plan_cw_research(self, request, message, routing_context, *, local_tool):
                if message['id'] == 'First':
                    routing.set()
                    outer.assertTrue(checkpointed.wait(2), 'CW Router blocked later Tagger checkpoint')
                return super().plan_cw_research(request, message, routing_context, local_tool=local_tool)

        with patch.object(intake, 'set_stage', side_effect=capture):
            stats = run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, poll_interval=.01)
        self.assertTrue(checkpointed.is_set())
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual(stats['dual_ticket_failed_rows'], 0, stats)
        self.assertEqual([row['state'] for row in self._tickets('TAGGER_AW')], ['COMMITTED'] * 2)

    def test_cw_windows_bound_claims_without_blocking_durable_tagger_intake(self):
        backlog_persisted = threading.Event()
        waiting = []
        peaks = {'RUNNING_CW_ROUTER': 0, 'RUNNING_CW': 0}
        for number in range(8):
            name = f'Item{number}'
            enqueue(self.db, {'id': name, 'title': name})
        outer = self
        schedule = Pipeline._schedule_dual

        def capture(pipeline):
            progressed = schedule(pipeline)
            cw = outer._tickets('TAGGER_CW')
            states = [row['state'] for row in cw]
            for state in peaks:
                peaks[state] = max(peaks[state], states.count(state))
            if (len(cw) == 8 and all(state in states for state in (*peaks, 'ROUTED_CW'))
                    and not backlog_persisted.is_set()):
                waiting.extend((row['message_id'], row['state']) for row in cw)
                self.assertEqual(pipeline.stats['intake_completed'], 8)
                backlog_persisted.set()
            return progressed

        class Model(_ReviewModel):
            def plan_cw_research(self, request, message, routing, *, local_tool):
                if message['id'] == 'Item2':
                    outer.assertTrue(backlog_persisted.wait(2), 'CW Router backlog did not persist')
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

            def review_cw(self, ticket_context, request, message, catalog_context, previous_result=None):
                if message['id'] == 'Item0':
                    outer.assertTrue(backlog_persisted.wait(2), 'CW Worker backlog did not persist')
                return super().review_cw(ticket_context, request, message, catalog_context, previous_result)

        with patch.object(Pipeline, '_schedule_dual', new=capture), \
                patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1', 'LLM_CW_WORKER_WINDOW': '1'}):
            stats = run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=1, multiplier=2, router_window=1, review_order='fifo', poll_interval=.01)
        self.assertTrue(backlog_persisted.is_set())
        # The window bounds claimed work, not durable rows; waiting paths stay READY.
        self.assertCountEqual(waiting, [('Item0', 'RUNNING_CW'), ('Item1', 'ROUTED_CW'),
                                        ('Item2', 'RUNNING_CW_ROUTER'),
                                        *((f'Item{i}', 'READY') for i in range(3, 8))])
        self.assertEqual(peaks, {'RUNNING_CW_ROUTER': 1, 'RUNNING_CW': 1})
        self.assertEqual(stats['peak_intake_jobs'], 2)
        self.assertEqual(stats['intake_completed'], 8)
        self.assertEqual([row['state'] for row in self._tickets('TAGGER_CW')], ['PROVISIONAL_SNAPSHOT'] * 8)
        self.assertEqual([row['state'] for row in self._tickets('TAGGER_AW')], ['COMMITTED'] * 8)
        self._assert_no_legacy_routes()

    def test_no_proposal_finishes_while_cw_router_window_is_full(self):
        routing = threading.Event()
        skipped = threading.Event()
        for name in ('First', 'Empty'):
            enqueue(self.db, {'id': name, 'title': name})
        outer = self
        set_stage = intake.set_stage

        def capture(db, mid, stage, status, **kwargs):
            result = set_stage(db, mid, stage, status, **kwargs)
            if mid == 'Empty' and stage == 'worker' and status == 'completed':
                skipped.set()
            return result

        class Model(_ReviewModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Empty':
                    outer.assertTrue(routing.wait(2))
                    return _proposal_reply(message)
                return super().tag(message, index, feedback)

            def plan_cw_research(self, request, message, routing_context, *, local_tool):
                routing.set()
                outer.assertTrue(skipped.wait(2), 'empty message waited on the CW Router')
                return super().plan_cw_research(request, message, routing_context, local_tool=local_tool)

        with patch.object(intake, 'set_stage', side_effect=capture), \
                patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1'}):
            stats = run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, poll_interval=.01)
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE message_id='Empty'")[0], 0)
        self.assertEqual(self._tickets('TAGGER_CW', 'First')[0]['state'], 'PROVISIONAL_SNAPSHOT')
        self._assert_no_legacy_routes()

    def test_interrupted_cw_route_recovers_unsettled_dependency_before_aw(self):
        class Interrupted(BaseException):
            pass

        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES ('Anchor','object','[]','Anchor','Anchor','active','fixture','now',NULL)")
            anchor = ensure_object(conn, 'Anchor')
        enqueue(self.db, {'id': 'Mixed', 'title': 'Anchor First Second'})
        first_provisional = threading.Event()
        calls = []
        outer = self
        complete = Pipeline._complete_dual

        def capture(pipeline, executor):
            progressed = complete(pipeline, executor)
            if any(row['state'] == 'PROVISIONAL_SNAPSHOT' and json.loads(row['request_json'])['name'] == 'First'
                   for row in outer._tickets('TAGGER_CW', 'Mixed')):
                first_provisional.set()
            return progressed

        class Model(_ReviewModel):
            def tag(self, message, index, feedback=None):
                # First is a catalog dependency only; the already-known anchor
                # and the new terminal are the two nodes of the article path.
                path = {'why': 'The source connects Anchor and Second and mentions First.', 'nodes': [
                    {'object_id': anchor, 'quote': 'Anchor', 'catalog_requests': [
                        {'operation': 'create', 'object_ref': 'new:first', 'name': 'First',
                         'quote': 'First', 'reason': 'Source mentions First as a separate catalog entity.'}]},
                    {'name': 'Second', 'quote': 'Second', 'scope_hint': 'Scope of Second'}]}
                return ModelResult({'tags': [], 'proposals': [], 'paths': [path]}, 'fake', 'fixture', '', 0)

            def plan_cw_research(self, request, message, routing, *, local_tool):
                calls.append(('route', request['name']))
                if request['name'] == 'Second' and calls.count(('route', 'Second')) == 1:
                    outer.assertTrue(first_provisional.wait(2), 'first catalog dependency never settled')
                    raise Interrupted('fixture process exit before second CW route checkpoint')
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

            def review_cw(self, ticket_context, request, message, catalog_context, previous_result=None):
                calls.append(('cw', request['name']))
                return ModelResult({'decision': 'create', 'reason': 'Source identifies a separate component.',
                                    'name': request['name'], 'object_ref': request['object_ref'],
                                    'one_liner': f"Definition of {request['name']}",
                                    'scope_hint': f"Scope of {request['name']}", 'aliases': []},
                                   'fake', 'fixture', '', 0)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                requests = [entry['request'] for entry in article_context['provisional_catalog_snapshot']['dependencies']]
                calls.append(('aw', tuple(request['name'] for request in requests)))
                return ModelResult({'decision': 'approve'}, 'fake', 'fixture', '', 0)

        model = Model()
        with patch.object(Pipeline, '_complete_dual', new=capture), \
                patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1'}), self.assertRaises(Interrupted):
            run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        first, second = self._tickets('TAGGER_CW', 'Mixed')
        self.assertEqual((first['state'], second['state']), ('PROVISIONAL_SNAPSHOT', 'RUNNING_CW_ROUTER'))
        first_run = json.loads(first['route_json'])['model_run_id']
        aw, = self._tickets('TAGGER_AW', 'Mixed')
        self.assertEqual(aw['state'], 'WAITING_CATALOG')
        self.assertEqual(intake.stage_row(self.db, 'Mixed', 'worker')['status'], 'pending')
        self.assertEqual(load_paths(self.db, 'Mixed'), [])
        self.assertFalse(any(role == 'aw' for role, _ in calls))

        path = self.db.path
        self.db.close()
        self.db = Database(path)
        self.addCleanup(self.db.close)
        with patch.object(model, 'tag', side_effect=AssertionError('Tagger checkpoint lost')):
            resumed = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(calls[-3:], [('route', 'Second'), ('cw', 'Second'), ('aw', ('First', 'Second'))])
        self.assertEqual(calls.count(('route', 'First')), 1)
        self.assertEqual(calls.count(('cw', 'First')), 1)
        cw = self._tickets('TAGGER_CW', 'Mixed')
        self.assertEqual([r['ticket_id'] for r in cw], [first['ticket_id'], second['ticket_id']])
        self.assertEqual(json.loads(cw[0]['route_json'])['model_run_id'], first_run)
        self.assertEqual([r['state'] for r in cw], ['PROVISIONAL_SNAPSHOT'] * 2)
        committed, = self._tickets('TAGGER_AW', 'Mixed')
        self.assertEqual((committed['ticket_id'], committed['state']), (aw['ticket_id'], 'COMMITTED'),
                         committed['result_json'])
        saved, = load_paths(self.db, 'Mixed')
        self.assertEqual([node['name'] for node in saved['nodes']], ['Anchor', 'Second'])
        self.assertEqual(resumed['delivered'], 1, resumed)
        self._assert_no_legacy_routes()

    def test_cw_route_error_blocks_only_its_dependent_aw_across_restart(self):
        for name in ('Failed', 'Independent'):
            enqueue(self.db, {'id': name, 'title': name})
        reviewed = []

        class Model(_ReviewModel):
            def plan_cw_research(self, request, message, routing, *, local_tool):
                if message['id'] == 'Failed':
                    return ModelResult({}, 'fake', 'fixture', '', 0, error='fixture CW Router failure')
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                reviewed.append(message['id'])
                return super().review_aw(ticket_context, message, article_context, previous_result)

        model = Model()
        report = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(report['intake_completed'], 2)
        self.assertEqual(report['dual_ticket_failed_rows'], 2)
        self.assertEqual(reviewed, ['Independent'])
        cw, = self._tickets('TAGGER_CW', 'Failed')
        aw, = self._tickets('TAGGER_AW', 'Failed')
        self.assertEqual((cw['state'], aw['state']), ('FAILED', 'FAILED'))
        self.assertIsNone(cw['claim_token'])
        failure = json.loads(aw['result_json'])
        self.assertIn('fixture CW Router failure', failure['error'])
        self.assertEqual(failure['failed_catalog_ticket_id'], cw['ticket_id'])
        self.assertEqual(intake.stage_row(self.db, 'Failed', 'worker')['status'], 'failed')
        self.assertEqual(load_paths(self.db, 'Failed'), [])

        # Without retry_failed, the typed terminal failure remains untouched.
        with patch.object(model, 'plan_cw_research', wraps=model.plan_cw_research) as route:
            report = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p),
                                  poll_interval=.01)
        route.assert_not_called()
        self.assertEqual(report['dual_ticket_failed_rows'], 2)
        self.assertEqual(reviewed, ['Independent'])
        self.assertEqual(self._tickets('TAGGER_AW', 'Failed')[0]['result_json'], aw['result_json'])
        self._assert_no_legacy_routes()

    def test_synchronous_object_intake_leaves_queue_capacity_for_pipeline(self):
        model = _ReviewModel()
        message = {'id': 'Sync', 'title': 'Sync'}
        DualTicketStore(self.db)
        with self.assertRaisesRegex(ValueError, 'requires the persistent Pipeline dual store'):
            intake.ingest_message(self.db, message, model)
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_tickets')[0], 0)
        self.assertIsNone(intake.stage_row(self.db, 'Sync', 'manifest'))
        self.assertIsNone(intake.stage_row(self.db, 'Sync', 'route'))
        self._assert_no_legacy_routes()
        enqueue(self.db, message)
        stats = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(stats['intake_completed'], 1)
        self.assertEqual([r['state'] for r in self._tickets('TAGGER_AW', 'Sync')], ['COMMITTED'])

    def test_handoff_failure_rolls_back_tagger_manifest_and_direct_tags(self):
        DualTicketStore(self.db)
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         ('Seed', 'object', '[]', 'Seed', 'Seed', 'active', 'fixture', 'now', None))
            identity = ensure_object(conn, 'Seed')
            # Interrupt after scheduling both AWs and the CW dependency, and
            # after writing the Tagger and manifest stages, but before commit.
            conn.execute('''CREATE TRIGGER fail_tagger_handoff BEFORE INSERT ON stage_ledger
                            WHEN NEW.message_id='Atomic' AND NEW.stage='route' AND NEW.status='pending'
                            AND (SELECT count(*) FROM dual_tickets WHERE message_id=NEW.message_id)=3
                            AND (SELECT count(*) FROM dual_catalog_dependencies)=1
                            BEGIN SELECT RAISE(ABORT, 'fixture atomic handoff interruption'); END''')
        enqueue(self.db, {'id': 'Atomic', 'title': 'Seed Novel'})
        reply = ModelResult({'tags': [{'object_id': identity, 'quote': 'Seed'}], 'proposals': [
            {'name': 'Novel', 'quote': 'Novel', 'scope_hint': 'Novel'}]}, 'fake', 'fixture', '', 0)
        class Model(_ReviewModel):
            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                if article_context['path']['nodes'][-1].get('object_id') == identity:
                    return ModelResult({'decision': 'approve'}, 'fake', 'fixture', '', 0)
                return super().review_aw(ticket_context, message, article_context, previous_result)

        model = Model()
        with patch.object(model, 'tag', return_value=reply), \
                self.assertRaisesRegex(sqlite3.IntegrityError, 'fixture atomic handoff interruption'):
            run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(intake.stage_row(self.db, 'Atomic', 'tagger')['status'], 'running')
        self.assertIsNone(intake.stage_row(self.db, 'Atomic', 'manifest'))
        self.assertIsNone(intake.stage_row(self.db, 'Atomic', 'route'))
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(load_paths(self.db, 'Atomic'), [])
        for table in ('dual_tickets', 'dual_catalog_dependencies', 'handoffs'):
            self.assertEqual(self.db.one(f'SELECT count(*) FROM {table}')[0], 0, table)
        self._assert_no_legacy_routes()
        with self.db.transaction() as conn:
            conn.execute('DROP TRIGGER fail_tagger_handoff')
        with patch.object(model, 'tag', return_value=reply):
            stats = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(stats['intake_completed'], 1)
        self.assertEqual(intake.stage_row(self.db, 'Atomic', 'manifest')['status'], 'completed')
        self.assertEqual([r['state'] for r in self._tickets('TAGGER_AW', 'Atomic')], ['COMMITTED'] * 2)
        self.assertEqual(len(self._tickets('TAGGER_CW', 'Atomic')), 1)
        saved, = load_paths(self.db, 'Atomic')
        self.assertEqual([node['object_id'] for node in saved['nodes']], [identity])

    def test_async_retag_does_not_reserve_cw_router(self):
        for name in ('Retag', 'Other'):
            enqueue(self.db, {'id': name, 'title': name})
        retagging = threading.Event()
        other_routed = threading.Event()
        attempts = []
        outer = self
        prepare = intake.prepare_tagger

        routed_order = []

        class Model(_ReviewModel):
            def plan_cw_research(self, request, message, routing, *, local_tool):
                routed_order.append(message['id'])
                if message['id'] == 'Other':
                    other_routed.set()
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

        def prepare_with_old_snapshot(model, message, index):
            if message['id'] == 'Other':
                outer.assertTrue(retagging.wait(2))
            prepared = prepare(model, message, index)
            if message['id'] == 'Retag':
                attempts.append(message['id'])
                if len(attempts) == 1:
                    prepared.index_version = 'fixture-stale-directory'
                else:
                    retagging.set()
                    outer.assertTrue(other_routed.wait(2), 'retag held the CW Router while waiting')
            return prepared

        with patch.object(scheduler, 'prepare_tagger', side_effect=prepare_with_old_snapshot), \
                patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1'}):
            stats = run_pipeline(self.db, Model(), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, poll_interval=.01)
        self.assertGreaterEqual(len(attempts), 2)
        self.assertGreaterEqual(stats['tagger_retags'], 1)
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual(routed_order, ['Other', 'Retag'])
        self.assertEqual([row['state'] for row in self._tickets('TAGGER_CW')], ['PROVISIONAL_SNAPSHOT'] * 2)

    def test_invalid_router_window_is_checked_before_recovery_writes(self):
        enqueue(self.db, {'id': 'Existing', 'title': 'Existing'})
        with self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='running',attempts=1")
        with self.assertRaisesRegex(ValueError, 'positive integer'):
            run_pipeline(self.db, ModelAdapter('fake'), lambda p: sqlite_delivery(self.sink, p), router_window=0)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('running', 1))

    def test_invalid_router_configuration_is_checked_before_recovery_writes(self):
        enqueue(self.db, {'id': 'Existing', 'title': 'Existing'})
        with self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='running',attempts=1")
        with self.assertRaisesRegex(ValueError, 'positive integer'):
            run_pipeline(self.db, ModelAdapter('fake'), lambda p: sqlite_delivery(self.sink, p),
                         router_concurrency=0)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('running', 1))
        with self.assertRaisesRegex(ValueError, 'positive integer'):
            run_pipeline(self.db, ModelAdapter('fake'), lambda p: sqlite_delivery(self.sink, p),
                         router_concurrency=4, multiplier=0)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('running', 1))

    def test_single_message_keeps_all_typed_paths_beyond_cw_task_window(self):
        names = ('Many-A', 'Many-B', 'Many-C')
        reviewed = []

        class ManyProposals(_ReviewModel):
            def tag(self, message, index, feedback=None):
                return _proposal_reply(message, *names)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                reviewed.append((ticket_context.path_id, article_context['path']['nodes'][-1]['name']))
                return super().review_aw(ticket_context, message, article_context, previous_result)

        enqueue(self.db, {'id': 'Many', 'title': 'Many'})
        with patch.dict(os.environ, {'LLM_CW_ROUTER_WINDOW': '1', 'LLM_CW_WORKER_WINDOW': '1'}):
            stats = run_pipeline(self.db, ManyProposals(), lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)

        cw = self._tickets('TAGGER_CW', 'Many')
        self.assertCountEqual([json.loads(row['request_json'])['name'] for row in cw], names)
        self.assertEqual([row['state'] for row in cw], ['PROVISIONAL_SNAPSHOT'] * 3)
        aw = self._tickets('TAGGER_AW', 'Many')
        self.assertEqual([row['state'] for row in aw], ['COMMITTED'] * 3)
        self.assertEqual(len({row['path_id'] for row in aw}), 3)
        self.assertCountEqual(reviewed, [(row['path_id'], json.loads(row['request_json'])['name']) for row in cw])
        route = json.loads(intake.stage_row(self.db, 'Many', 'route')['result_json'])
        self.assertCountEqual(route['typed_paths'], [{'path_id': row['path_id'], 'ticket_id': row['ticket_id']}
                                                    for row in aw])
        self.assertEqual(len(self.db.all('''SELECT 1 FROM dual_catalog_dependencies d
            JOIN dual_tickets a ON a.ticket_id=d.aw_ticket_id JOIN dual_tickets c ON c.ticket_id=d.cw_ticket_id
            WHERE a.message_id='Many' AND a.path_id=c.path_id''')), 3)
        self.assertEqual(stats['intake_completed'], 1)
        self._assert_no_legacy_routes()
