from __future__ import annotations

import io
import json
import threading
import unittest
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1 import pipeline
from demo_superagent1.flow import intake, worker
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import coordinator_lock, enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object


class Interrupted(BaseException):
    pass


class ObjectFixtureModel(ModelAdapter):
    def __init__(self):
        super().__init__(taxonomy='hierarchical')

    def tag(self, message, index, feedback=None):
        result = super().tag(message, index, feedback)
        if not result.payload['tags']:
            name = message['title']
            result.payload['proposals'] = [{'name': name, 'quote': name, 'scope_hint': name}]
        return result


class DurablePipelineTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.path = folder / 'source.sqlite'
        self.sink = folder / 'sink.sqlite'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.first = {'id': 'first', 'title': 'Novel', 'body': 'Novel'}
        self.second = {'id': 'second', 'title': 'Novel', 'body': 'Novel'}

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            return ensure_object(conn, name)

    def test_new_group_member_during_review_keeps_separate_evidence(self):
        started = threading.Event()
        delivery_started = threading.Event()
        second_tagging = threading.Event()
        second_routing = threading.Event()
        received = []
        failure = []
        outer = self

        class Reviewer(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second':
                    outer.assertTrue(started.is_set())
                    outer.assertTrue(delivery_started.wait(5))
                    second_tagging.set()
                return super().tag(message, index, feedback)

            def plan_proposal(self, proposal, message, routing):
                if message['id'] == 'second':
                    outer.assertTrue(second_tagging.is_set())
                    second_routing.set()
                return super().plan_proposal(proposal, message, routing)

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                ids = tuple(row['message_id'] for row in evidence)
                received.append(ids)
                if ids == ('first',):
                    started.set()
                    outer.assertTrue(second_routing.wait(5))
                return super().review(ticket, evidence, index, feedback, history_lookup)

        def producer():
            try:
                outer.assertTrue(started.wait(5))
                with DatabaseConnection(self.path) as producer_db:
                    enqueue(producer_db, self.second)
            except Exception as exc:
                failure.append(exc)

        self.seed('Seed')
        pipeline.ingest_message(self.db, {'id': 'ready', 'title': 'Seed', 'body': 'Seed'}, ObjectFixtureModel())

        def deliver(payload):
            if payload['message_id'] == 'ready':
                self.assertTrue(started.wait(5))
                delivery_started.set()
                self.assertTrue(second_routing.wait(5))
            return sqlite_delivery(self.sink, payload)

        enqueue(self.db, self.first)
        worker = threading.Thread(target=producer)
        worker.start()
        try:
            outcome = run_pipeline(self.db, Reviewer(), deliver, poll_interval=0.01)
        finally:
            worker.join(6)
        self.assertEqual(failure, [])
        self.assertEqual(received, [('first',), ('first',), ('second',)])
        self.assertEqual(outcome['review_conflicts'], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 2)
        self.assertEqual(self.db.one('SELECT count(DISTINCT group_id) FROM tickets')[0], 1)
        self.assertEqual((outcome['delivery_attempts'], outcome['delivered']), (3, 3))
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 3)

    def test_batch_ordered_preserves_evidence_and_leaves_later_arrivals_queued(self):
        # Same-scope proposals share research but receive separate verdicts.
        model = ObjectFixtureModel()
        with DatabaseConnection(self.path.with_name('batch.sqlite')) as batch:
            list(pipeline.ingest_batch(batch, [self.first, self.second], model, concurrency=2))
            pipeline.review_pending(batch, model, concurrency=2)
            expected = [tuple(row) for row in batch.all(
                'SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]

        later = {'id': 'later', 'title': 'Other', 'body': 'Other'}
        source = self.path

        class LateArrival(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    with DatabaseConnection(source) as producer:
                        enqueue(producer, later)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        deliver = partial(sqlite_delivery, self.sink)
        result = run_pipeline(self.db, LateArrival(), deliver, batch_ordered=True)
        actual = [tuple(row) for row in self.db.all('SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]
        self.assertEqual(actual, expected)
        self.assertEqual((result['intake_completed'], result['reviews'], result['delivered']), (2, 2, 2))
        self.assertEqual(self.db.one("SELECT status FROM pipeline_inbox WHERE message_id='later'")[0], 'queued')
        self.assertEqual(run_pipeline(self.db, model, deliver, batch_ordered=True)['delivered'], 1)

    def test_lost_receipt_replays_send_but_consumes_once(self):
        self.assertTrue(enqueue(self.db, self.first)['inserted'])
        self.assertFalse(enqueue(self.db, self.first)['inserted'])
        delivery = partial(sqlite_delivery, self.sink)
        attempts = []

        def lose_receipt(payload):
            receipt = delivery(payload)
            attempts.append(receipt)
            if len(attempts) == 1:
                raise TimeoutError('simulated lost receipt')
            return receipt

        result = run_pipeline(self.db, ObjectFixtureModel(), lose_receipt)
        self.assertEqual([receipt['duplicate'] for receipt in attempts], [False, True])
        self.assertEqual(result['delivery_attempts'], 2)
        self.assertEqual(result['duplicate_receipts'], 1)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), delivery)['delivery_attempts'], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 1)

    def test_restart_from_running_intake_keeps_tagger_checkpoint(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        model = ObjectFixtureModel()
        with patch.object(intake, '_route_proposal', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, model, deliver)
        self.assertEqual(self.db.one('SELECT status FROM pipeline_inbox')[0], 'running')
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'tagger')['status'], 'completed')
        self.reopen_source()
        with patch.object(model, 'tag', side_effect=AssertionError('already checkpointed')):
            self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 1)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('completed', 2))
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 1)

    def test_restart_finishes_route_checkpoint_for_existing_tags(self):
        self.seed('Novel')
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = intake.set_stage

        def stop_after_route(db, mid, stage, status, **kwargs):
            original(db, mid, stage, status, **kwargs)
            if stage == 'route' and status == 'completed':
                raise Interrupted

        with patch.object(intake, 'set_stage', side_effect=stop_after_route):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.reopen_source()
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'worker')['status'], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM session_archives')[0], 1)

    def test_outbox_rechecks_ready_projection_before_sending(self):
        self.seed('Novel')
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        pipeline.set_stage(self.db, 'first', 'route', 'failed')
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery') as deliver:
            result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            deliver.assert_not_called()
        self.assertEqual(result['delivery_attempts'], 0)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'revoked')

    def test_invalid_tagger_response_does_not_block_next_message(self):
        class BadFirst(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    return ModelResult({'tags': [], 'proposals': [
                        {'name': '', 'quote': 'not in source', 'scope_hint': 'Novel'},
                    ]}, 'fake', 'fixture', 'tag', 0)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        outcome = run_pipeline(self.db, BadFirst(), partial(sqlite_delivery, self.sink))
        self.assertEqual((outcome['intake_failed'], outcome['intake_completed'], outcome['delivered']), (1, 1, 1))
        self.assertEqual(self.db.one("SELECT status FROM messages WHERE id='first'")[0], 'needs_review')

    def test_restart_reclaims_running_review(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with patch.object(ModelAdapter, 'review', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'running')
        self.assertEqual(self.db.one('SELECT count(*) FROM review_claims')[0], 1)
        self.reopen_source()
        report = run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual((report['reviews'], report['delivered']), (1, 1))
        self.assertEqual(self.db.one('SELECT count(*) FROM review_claims')[0], 0)

    def test_exhausted_review_delivers_other_approved_tag_only(self):
        class MixedReview(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'] = [
                    {'name': name, 'quote': name, 'scope_hint': name}
                    for name in ('Novel', 'Rival')
                ]
                return result

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                if ticket['proposed_name'] == 'Rival':
                    return ModelAdapter('live').request('Review', {})
                return super().review(ticket, evidence, index, feedback, history_lookup)

        model = MixedReview()
        message = {'id': 'mixed', 'title': 'Novel Rival', 'body': 'Novel Rival'}
        pipeline.ingest_message(self.db, message, model)
        self.assertEqual(self.db.one('SELECT status FROM messages')[0], 'waiting_review')
        seen = []

        def deliver(payload):
            seen.append(payload)
            return sqlite_delivery(self.sink, payload)

        class InterruptedResponse(io.BytesIO):
            headers = {'Content-Type': 'text/event-stream'}

        event = {'type': 'response.failed', 'response': {'status': 'failed', 'error': {
            'code': 'upstream_stream_incomplete', 'message': 'link dropped',
        }}}
        stream = f'data: {json.dumps(event)}\n\n'.encode()
        with patch.dict('os.environ', {'LLM_API': 'openai-responses', 'LLM_MODEL': 'fixture',
                                       'LLM_BASE_URL': 'https://model.example.test/v1', 'LLM_API_KEY': 'fixture-key'}), \
                patch('urllib.request.urlopen', side_effect=lambda *args, **kwargs: InterruptedResponse(stream)) as http:
            result = run_pipeline(self.db, model, deliver, reviewers=1)
        self.assertEqual(http.call_count, 4)
        self.assertEqual((result['review_failed'], result['delivered']), (1, 1))
        failed = self.db.one("SELECT status,decision_json FROM tickets WHERE proposed_name='Rival'")
        self.assertEqual(failed['status'], 'failed')
        self.assertEqual(json.loads(failed['decision_json'])['failure_kind'], 'transport')
        self.assertEqual(pipeline.stage_row(self.db, 'mixed', 'worker')['status'], 'failed')
        self.assertEqual([tag['tag_name'] for tag in seen[0]['tags']], ['Novel'])
        self.assertEqual(seen[0]['unresolved'], [])
        self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 0)

    def test_restart_refreshes_old_waiting_messages_without_retrying_failed_tickets(self):
        class CandidateReview(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'] = [{'name': 'Rival', 'quote': 'Rival', 'scope_hint': 'Rival'}]
                return result

        model = CandidateReview()
        self.seed('Novel')
        pipeline.ingest_message(self.db, {'id': 'with-tag', 'title': 'Novel Rival', 'body': 'Novel Rival'}, model)
        pipeline.ingest_message(self.db, {'id': 'no-tag', 'title': 'Rival', 'body': 'Rival'}, model)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='failed', decision_json=?",
                         (json.dumps({'failure_kind': 'transport', 'error': 'upstream disconnected'}),))
            conn.execute('DELETE FROM handoff_refresh_queue')  # Old code already consumed these events.
        self.assertEqual([row[0] for row in self.db.all('SELECT status FROM messages')], ['waiting_review'] * 2)
        self.reopen_source()
        with patch.object(model, 'review', side_effect=AssertionError('terminal ticket was not reopened')):
            result = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink))
        self.assertEqual((result['reviews'], result['delivered']), (0, 1))
        statuses = dict(self.db.all('SELECT id,status FROM messages'))
        self.assertEqual(statuses, {'with-tag': 'tagged', 'no-tag': 'needs_review'})
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 1)

    def test_delivery_retry_limit_and_explicit_resume(self):
        enqueue(self.db, self.first)
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery', side_effect=TimeoutError('offline')) as deliver:
            first = run_pipeline(self.db, ObjectFixtureModel(), deliver, delivery_limit=2)
            self.assertEqual((first['delivery_attempts'], first['delivery_failed']), (2, 1))
            replay = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            self.assertEqual(replay['delivery_attempts'], 0)
        recovered = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink), retry_failed=True)
        self.assertEqual((recovered['delivery_attempts'], recovered['delivered']), (1, 1))

    def test_restart_refreshes_handoff_after_review_commit(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = worker.refresh_handoff

        def interrupt_after_commit(db, mid):
            if db.one("SELECT 1 FROM tickets WHERE status='completed'"):
                raise Interrupted
            return original(db, mid)

        with patch.object(worker, 'refresh_handoff', side_effect=interrupt_after_commit):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0], 0)
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual((result['reviews'], result['delivered']), (0, 1))
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_refresh_queue')[0], 0)

    def test_restart_after_sink_commit_keeps_one_consumer_record(self):
        enqueue(self.db, self.first)

        def interrupt_after_send(payload):
            sqlite_delivery(self.sink, payload)
            raise Interrupted

        with self.assertRaises(Interrupted):
            run_pipeline(self.db, ObjectFixtureModel(), interrupt_after_send)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'running')
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink))
        self.assertEqual((result['delivered'], result['duplicate_receipts']), (1, 1))
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM handoff_delivery')), ('delivered', 2))

    def test_lock_and_transaction_rollback_preserve_inbox(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with coordinator_lock(self.path), self.assertRaisesRegex(ValueError, 'another scheduler'):
            run_pipeline(self.db, ObjectFixtureModel(), deliver)
        with self.assertRaisesRegex(ValueError, 'immutable message conflict'):
            enqueue(self.db, {**self.first, 'body': 'changed'})
        with self.assertRaisesRegex(ValueError, 'body must be a string'):
            enqueue(self.db, {**self.second, 'body': None})
        with self.assertRaises(Interrupted), self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='running'")
            raise Interrupted
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('queued', 0))
        self.assertFalse(self.db.conn.in_transaction)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)

    def test_watch_processes_more_batches_than_worker_window(self):
        stop = threading.Event()
        batches = 8
        messages = [{**self.first, 'id': f'watch-{i}'} for i in range(batches)]
        for message in messages[:2]:
            enqueue(self.db, message)
        delivery = partial(sqlite_delivery, self.sink)
        delivered = []

        def replenish(payload):
            receipt = delivery(payload)
            delivered.append(payload['message_id'])
            with DatabaseConnection(self.path) as feeder:
                if len(delivered) + 2 <= batches:
                    enqueue(feeder, messages[len(delivered) + 1])
            if len(delivered) == batches:
                stop.set()
            return receipt

        # Timer is a watchdog for liveness, not a synchronization or speed assertion.
        timer = threading.Timer(5, stop.set)
        timer.start()
        try:
            report = run_pipeline(self.db, ObjectFixtureModel(), replenish, taggers=2, reviewers=2, watch=True, stop=stop)
        finally:
            timer.cancel()
        run_pipeline(self.db, ObjectFixtureModel(), delivery)
        self.assertEqual(len(delivered), batches)
        self.assertEqual(len(set(delivered)), batches)
        self.assertLessEqual(report['peak_intake_jobs'], 2)
        self.assertLessEqual(report['peak_review_jobs'], 2)
        self.assertEqual(self.db.one("SELECT count(*) FROM pipeline_inbox WHERE status='completed'")[0], batches)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], batches)

    def reopen_source(self):
        self.db.close()
        self.db = Database(self.path)
        self.addCleanup(self.db.close)


class DatabaseConnection:
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        self.db = Database(self.path)
        return self.db

    def __exit__(self, *exc):
        self.db.close()
