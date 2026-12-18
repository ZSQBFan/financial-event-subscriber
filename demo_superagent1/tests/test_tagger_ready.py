"""Ready Tagger scheduling through the durable production entry."""
import threading
import unittest
import sqlite3
from concurrent.futures import Future
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.flow import intake
from demo_superagent1.flow import scheduler
from demo_superagent1.flow.scheduler import Pipeline
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object


class TaggerReadyTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(folder / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.sink = folder / 'sink.sqlite'

    def test_fast_tag_is_routed_while_slow_head_is_waiting(self):
        slow_started = threading.Event()
        fast_routed = threading.Event()
        for name in ('Slow', 'Fast'):
            enqueue(self.db, {'id': name, 'title': name})
        outer = self

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Slow':
                    slow_started.set()
                    outer.assertTrue(fast_routed.wait(2), 'slow Tagger blocked ready routing')
                else:
                    outer.assertTrue(slow_started.wait(2))
                name = message['title']
                return ModelResult({'tags': [], 'proposals': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}, 'fake', 'fixture', '', 0)

            def plan_proposal(self, proposal, message, context):
                if message['id'] == 'Fast':
                    fast_routed.set()
                return super().plan_proposal(proposal, message, context)

        stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                             taggers=2, poll_interval=.01)
        self.assertTrue(fast_routed.is_set())
        self.assertEqual(stats['intake_completed'], 2)

    def test_restart_routes_in_persisted_handoff_order(self):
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

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'InputFirst':
                    outer.assertTrue(ready_checkpointed.wait(2))
                name = message['title']
                return ModelResult({'tags': [], 'proposals': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}, 'fake', 'fixture', '', 0)

        def stop_before_route(pipeline, executor):
            if pipeline._router_jobs() == 2:
                raise Interrupted
            return False

        with patch.object(intake, 'set_stage', side_effect=capture), \
                patch.object(Pipeline, '_complete_router', new=stop_before_route), self.assertRaises(Interrupted):
            run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                         taggers=2, poll_interval=.01)
        order = [row[0] for row in self.db.all('SELECT message_id FROM tagger_handoffs ORDER BY sequence')]
        self.assertEqual(order, ['ReadyFirst', 'InputFirst'])
        path = self.db.path
        self.db.close()
        self.db = Database(path)
        self.addCleanup(self.db.close)
        resumed = ModelAdapter('fake')
        routed = []
        plan = resumed.plan_proposal

        def route(proposal, message, context):
            routed.append(message['id'])
            return plan(proposal, message, context)

        with patch.object(resumed, 'tag', side_effect=AssertionError('checkpoint must survive restart')), \
                patch.object(resumed, 'plan_proposal', side_effect=route):
            stats = run_pipeline(self.db, resumed, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(routed, order)
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual(stats['peak_router_jobs'], 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 2)
        self.assertEqual(stats['delivered'], 2)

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

    def test_slow_router_does_not_block_later_tagger_checkpoint(self):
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

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Later':
                    outer.assertTrue(routing.wait(2))
                name = message['title']
                return ModelResult({'tags': [], 'proposals': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}, 'fake', 'fixture', '', 0)

            def plan_proposal(self, proposal, message, context):
                if message['id'] == 'First':
                    routing.set()
                    outer.assertTrue(checkpointed.wait(2), 'Router blocked later Tagger checkpoint')
                return super().plan_proposal(proposal, message, context)

        with patch.object(intake, 'set_stage', side_effect=capture):
            stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, poll_interval=.01)
        self.assertTrue(checkpointed.is_set())
        self.assertEqual(stats['intake_completed'], 2)

    def test_router_window_backpressures_handoff_and_keeps_tagger_window_bounded(self):
        routing = threading.Event()
        saturated = threading.Event()
        started = []
        observed = []
        for number in range(8):
            name = f'Item{number}'
            enqueue(self.db, {'id': name, 'title': name})
        outer = self
        advance = Pipeline._complete_ready_taggers

        def capture(pipeline, executor):
            progressed = advance(pipeline, executor)
            if (pipeline._router_jobs() == 2 and len(pipeline.intake_jobs) == 2
                    and all(job[2].done() for job in pipeline.intake_jobs)):
                observed.append(len(started))
                saturated.set()
            return progressed

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                started.append(message['id'])
                name = message['title']
                return ModelResult({'tags': [], 'proposals': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}, 'fake', 'fixture', '', 0)

            def plan_proposal(self, proposal, message, context):
                if message['id'] == 'Item0':
                    routing.set()
                    outer.assertTrue(saturated.wait(2), 'handoff and Tagger windows did not fill independently')
                return super().plan_proposal(proposal, message, context)

        with patch.object(Pipeline, '_complete_ready_taggers', new=capture):
            stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=1, multiplier=2, router_window=2, poll_interval=.01)
        self.assertTrue(routing.is_set())
        self.assertEqual(observed[0], 4)
        self.assertEqual(stats['peak_router_jobs'], 2)
        self.assertEqual(stats['peak_intake_jobs'], 2)
        self.assertEqual(stats['intake_completed'], 8)

    def test_no_proposal_finishes_while_router_window_is_full(self):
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

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'Empty':
                    outer.assertTrue(routing.wait(2))
                    payload = {'tags': [], 'proposals': []}
                else:
                    payload = {'tags': [], 'proposals': [
                        {'name': 'First', 'quote': 'First', 'scope_hint': 'First'}]}
                return ModelResult(payload, 'fake', 'fixture', '', 0)

            def plan_proposal(self, proposal, message, context):
                routing.set()
                outer.assertTrue(skipped.wait(2), 'empty message consumed Router backlog capacity')
                return super().plan_proposal(proposal, message, context)

        with patch.object(intake, 'set_stage', side_effect=capture):
            stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, router_window=1, poll_interval=.01)
        self.assertEqual(stats['intake_completed'], 2)
        self.assertEqual(self.db.one("SELECT count(*) FROM tagger_handoffs WHERE message_id='Empty'")[0], 0)

    def test_partial_failed_route_waits_for_resume_before_review(self):
        enqueue(self.db, {'id': 'Mixed', 'title': 'First Second'})
        payload = {'tags': [], 'proposals': [
            {'name': name, 'quote': name, 'scope_hint': name} for name in ('First', 'Second')]}
        model = ModelAdapter('fake')
        route = intake._route_proposal

        def fail_second(db, mid, message, proposal, adapter):
            if proposal['name'] == 'Second':
                raise intake.RouteError('fixture routing interruption', 'routing_request_error')
            yield from route(db, mid, message, proposal, adapter)

        with patch.object(model, 'tag', return_value=ModelResult(payload, 'fake', 'fixture', '', 0)), \
                patch.object(intake, '_route_proposal', new=fail_second):
            failed = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(failed['intake_failed'], 1)
        self.assertEqual(failed['reviews'], 0)
        planned = []
        plan = model.plan_proposal

        def record(proposal, message, context):
            planned.append(proposal['name'])
            return plan(proposal, message, context)

        with patch.object(model, 'tag', side_effect=AssertionError('Tagger checkpoint lost')), \
                patch.object(model, 'plan_proposal', side_effect=record):
            resumed = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p),
                                   retry_failed=True, poll_interval=.01)
        self.assertEqual(set(planned), {'Second'})
        self.assertEqual(resumed['reviews'], 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 2)

    def test_synchronous_intake_does_not_reserve_pipeline_router_capacity(self):
        class Interrupted(BaseException):
            pass

        model = ModelAdapter('fake')
        reply = ModelResult({'tags': [], 'proposals': [
            {'name': 'Sync', 'quote': 'Sync', 'scope_hint': 'Sync'}]}, 'fake', 'fixture', '', 0)
        with patch.object(model, 'tag', return_value=reply), \
                patch.object(intake, '_route_proposal', side_effect=Interrupted), self.assertRaises(Interrupted):
            intake.ingest_message(self.db, {'id': 'Sync', 'title': 'Sync'}, model)
        self.assertEqual(self.db.one('SELECT count(*) FROM tagger_handoffs')[0], 0)

    def test_handoff_failure_rolls_back_tagger_manifest_and_direct_tags(self):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         ('Seed', 'object', '[]', 'Seed', 'Seed', 'active', 'fixture', 'now', None))
            identity = ensure_object(conn, 'Seed')
            conn.execute('''CREATE TRIGGER fail_tagger_handoff BEFORE INSERT ON tagger_handoffs
                            BEGIN SELECT RAISE(ABORT, 'fixture atomic handoff interruption'); END''')
        enqueue(self.db, {'id': 'Atomic', 'title': 'Seed Novel'})
        reply = ModelResult({'tags': [{'object_id': identity, 'quote': 'Seed'}], 'proposals': [
            {'name': 'Novel', 'quote': 'Novel', 'scope_hint': 'Novel'}]}, 'fake', 'fixture', '', 0)
        model = ModelAdapter('fake')
        with patch.object(model, 'tag', return_value=reply), \
                self.assertRaisesRegex(sqlite3.IntegrityError, 'fixture atomic handoff interruption'):
            run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.01)
        self.assertEqual(intake.stage_row(self.db, 'Atomic', 'tagger')['status'], 'running')
        self.assertIsNone(intake.stage_row(self.db, 'Atomic', 'manifest'))
        self.assertIsNone(intake.stage_row(self.db, 'Atomic', 'route'))
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM tagger_handoffs')[0], 0)

    def test_async_retag_does_not_reserve_router(self):
        for name in ('Retag', 'Other'):
            enqueue(self.db, {'id': name, 'title': name})
        retagging = threading.Event()
        other_routed = threading.Event()
        attempts = []
        outer = self
        prepare = intake.prepare_tagger

        class Model(ModelAdapter):
            def tag(self, message, index, feedback=None):
                name = message['title']
                return ModelResult({'tags': [], 'proposals': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}, 'fake', 'fixture', '', 0)

            def plan_proposal(self, proposal, message, context):
                if message['id'] == 'Other':
                    other_routed.set()
                return super().plan_proposal(proposal, message, context)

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
                    outer.assertTrue(other_routed.wait(2), 'retag held the Router while waiting')
            return prepared

        with patch.object(scheduler, 'prepare_tagger', side_effect=prepare_with_old_snapshot):
            stats = run_pipeline(self.db, Model('fake'), lambda p: sqlite_delivery(self.sink, p),
                                 taggers=2, poll_interval=.01)
        self.assertGreaterEqual(len(attempts), 2)
        self.assertGreaterEqual(stats['tagger_retags'], 1)
        self.assertEqual(stats['intake_completed'], 2)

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

    def test_single_message_routes_all_proposals_beyond_task_window(self):
        class ManyProposals(ModelAdapter):
            def tag(self, message, index, feedback=None):
                proposals = [
                    {'name': f"{message['id']}-{number}", 'kind': 'object',
                     'quote': message['title'], 'scope_hint': 'fixture'}
                    for number in range(3)
                ]
                return ModelResult({'tags': [], 'proposals': proposals}, 'fake', 'fixture', '', 0)

        enqueue(self.db, {'id': 'Many', 'title': 'Many'})
        stats = run_pipeline(self.db, ManyProposals('fake'), lambda p: sqlite_delivery(self.sink, p),
                             router_concurrency=1, multiplier=2, poll_interval=.01)

        routes = self.db.all('SELECT state FROM proposal_routes WHERE mid=? ORDER BY position', ('Many',))
        self.assertEqual([row['state'] for row in routes], ['routed'] * 3)
        self.assertEqual(stats['intake_completed'], 1)
        self.assertLessEqual(stats['peak_router_tasks'], stats['router_task_window'])
