"""Deterministic Worker liveness checks through the persistent production entry."""
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.pipeline import ingest_message, review_pending
from demo_superagent1.durable_pipeline import run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.flow.scheduler import Pipeline
from demo_superagent1.flow.review_dispatch import ReviewQueue


class ReadyWorkerTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(folder / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.sink = folder / 'sink.sqlite'
        self.model = ModelAdapter('fake')
        for name in ('Slow', 'Fast'):
            reply = ModelResult({'tags': [], 'proposals': [{'name': name, 'quote': name, 'scope_hint': name}]},
                                'fake', 'fixture', '', 0)
            with patch.object(self.model, 'tag', return_value=reply):
                ingest_message(self.db, {'id': name, 'title': name}, self.model)
        # Ensure the test's claim order is independent of hashing or clock resolution.
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET created_at=CASE proposed_name WHEN 'Slow' THEN '1' ELSE '2' END")

    def add_linked_pair_and_unrelated_work(self):
        reply = ModelResult({'tags': [], 'proposals': [{'name': 'Third', 'quote': 'Third', 'scope_hint': 'Third'}]},
                            'fake', 'fixture', '', 0)
        with patch.object(self.model, 'tag', return_value=reply):
            ingest_message(self.db, {'id': 'Third', 'title': 'Third'}, self.model)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET created_at='3' WHERE proposed_name='Third'")
            conn.execute('INSERT INTO ticket_inspections SELECT a.id,b.id FROM tickets a,tickets b '
                         "WHERE a.proposed_name='Slow' AND b.proposed_name='Fast'")

    def test_ready_dispatch_reports_actual_inspection_deferral(self):
        self.add_linked_pair_and_unrelated_work()
        report = run_pipeline(self.db, self.model, lambda p: sqlite_delivery(self.sink, p),
                              reviewers=2, poll_interval=.01)
        self.assertEqual(report['inspection_dispatch_deferrals'], 1)
        self.assertEqual(report['reviews'], 3)
        self.assertEqual(report['review_failed'], 0)

    def test_dispatch_round_loads_inspections_once_for_all_candidates(self):
        self.add_linked_pair_and_unrelated_work()
        pipeline = Pipeline(self.db, self.model, lambda p: sqlite_delivery(self.sink, p),
                            1, 2, 3, False, multiplier=2)
        self.db.conn.execute('PRAGMA journal_mode=WAL')
        statements = []
        self.db.conn.set_trace_callback(statements.append)
        try:
            with ThreadPoolExecutor(3) as executor:
                self.assertTrue(pipeline._schedule_reviews(executor))
        finally:
            self.db.conn.set_trace_callback(None)
        reads = [sql for sql in statements if 'FROM ticket_inspections' in sql]
        self.assertEqual(len(reads), 1, reads)
        self.assertEqual([job.claim.ticket['proposed_name'] for job in pipeline.review_queue.jobs],
                         ['Slow', 'Third', 'Fast'])

    def test_scheduler_sums_inspection_review_and_reuse_results(self):
        self.add_linked_pair_and_unrelated_work()
        advance = ReviewQueue.advance
        completed = []
        def capture(queue, executor):
            progressed, results = advance(queue, executor)
            completed.extend(results)
            return progressed, results
        with patch.object(ReviewQueue, 'advance', new=capture):
            report = run_pipeline(self.db, self.model, lambda p: sqlite_delivery(self.sink, p),
                                  reviewers=2, poll_interval=.01)
        self.assertTrue(completed)
        for name in ('inspection_review_count', 'inspection_reuse_count'):
            self.assertEqual(report[name], sum(row.get(name, 0) for row in completed))

    def test_batch_ready_dispatches_unrelated_work_before_linked_ticket(self):
        self.add_linked_pair_and_unrelated_work()
        from demo_superagent1.flow.review import ReviewCoordinator
        claim = ReviewCoordinator.claim
        claims = []
        def capture(coordinator, ticket):
            result = claim(coordinator, ticket)
            if result is not None:
                claims.append(ticket['proposed_name'])
            return result
        with patch.object(ReviewCoordinator, 'claim', new=capture):
            results = review_pending(self.db, self.model, concurrency=2)
        self.assertEqual(claims, ['Slow', 'Third', 'Fast'])
        self.assertEqual([self.db.one('SELECT proposed_name FROM tickets WHERE id=?', (row['ticket_id'],))[0]
                          for row in results], ['Slow', 'Fast', 'Third'])

    def test_linked_peer_can_commit_while_first_model_is_suspended(self):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO ticket_inspections SELECT a.id,b.id FROM tickets a,tickets b '
                         "WHERE a.proposed_name='Slow' AND b.proposed_name='Fast'")
        slow_started, fast_delivered = threading.Event(), threading.Event()
        review = self.model.review
        delivered = []
        def model(ticket, *args, **kwargs):
            if ticket['proposed_name'] == 'Slow':
                slow_started.set()
                self.assertTrue(fast_delivered.wait(3), 'inspection relation blocked the only eligible peer')
            else:
                self.assertTrue(slow_started.wait(3))
            return review(ticket, *args, **kwargs)
        def deliver(payload):
            delivered.append(payload['message_id'])
            if payload['message_id'] == 'Fast':
                fast_delivered.set()
            return sqlite_delivery(self.sink, payload)
        with patch.object(self.model, 'review', side_effect=model):
            stats = run_pipeline(self.db, self.model, deliver, reviewers=2, poll_interval=.01)
        self.assertEqual(delivered, ['Fast', 'Slow'])
        self.assertEqual(stats['review_failed'], 0)
        self.assertEqual(stats['reviews'], 2)
        self.assertEqual(stats['inspection_dispatch_deferrals'], 0)

    def test_ready_commit_delivers_fast_while_first_model_is_still_waiting(self):
        slow_started, fast_delivered = threading.Event(), threading.Event()
        review = self.model.review
        delivered = []
        def model(ticket, *args, **kwargs):
            if ticket['proposed_name'] == 'Slow':
                slow_started.set()
                self.assertTrue(fast_delivered.wait(3), 'ready Worker was blocked by the slow queue head')
            else:
                self.assertTrue(slow_started.wait(3))
            return review(ticket, *args, **kwargs)
        def deliver(payload):
            delivered.append(payload['message_id'])
            if payload['message_id'] == 'Fast':
                fast_delivered.set()
            return sqlite_delivery(self.sink, payload)
        with patch.object(self.model, 'review', side_effect=model):
            report = run_pipeline(self.db, self.model, deliver, reviewers=2, poll_interval=.01)
        self.assertEqual(delivered, ['Fast', 'Slow'])
        self.assertEqual(report['reviews'], 2)
        self.assertEqual(report['review_failed'], 0)

    def test_explicit_fifo_and_batch_default_preserve_commit_order(self):
        fast_ready = threading.Event()
        original = self.model.review
        def review(ticket, *args, **kwargs):
            if ticket['proposed_name'] == 'Slow':
                self.assertTrue(fast_ready.wait(3))
            result = original(ticket, *args, **kwargs)
            if ticket['proposed_name'] == 'Fast':
                fast_ready.set()
            return result
        delivered = []
        def deliver(payload):
            delivered.append(payload['message_id'])
            return sqlite_delivery(self.sink, payload)
        with patch.object(self.model, 'review', side_effect=review):
            stats = run_pipeline(self.db, self.model, deliver, reviewers=2, review_order='fifo', poll_interval=.01)
        self.assertEqual(stats['review_order'], 'fifo')
        self.assertEqual(delivered, ['Slow', 'Fast'])
        self.assertEqual(run_pipeline(self.db, self.model, deliver, batch_ordered=True)['review_order'], 'fifo')

    def test_repair_wait_does_not_block_other_worker_commit(self):
        repairing, fast_delivered = threading.Event(), threading.Event()
        original = self.model.review
        def review(ticket, *args, **kwargs):
            if ticket['proposed_name'] == 'Slow':
                result = original(ticket, *args, **kwargs)
                result.payload.pop('scope_hint')
                return result
            self.assertTrue(repairing.wait(3))
            return original(ticket, *args, **kwargs)
        def repair(ticket, *args, **kwargs):
            repairing.set()
            self.assertTrue(fast_delivered.wait(3), 'pending Worker repair blocked another Worker commit')
            return ModelResult({'patches': [{'path': '/scope_hint', 'value': 'Slow'}]}, 'fake', 'fixture', '', 0)
        delivered = []
        def deliver(payload):
            delivered.append(payload['message_id'])
            if payload['message_id'] == 'Fast':
                fast_delivered.set()
            return sqlite_delivery(self.sink, payload)
        with patch.object(self.model, 'review', side_effect=review), patch.object(self.model, 'repair_review', side_effect=repair):
            stats = run_pipeline(self.db, self.model, deliver, reviewers=2, poll_interval=.01)
        self.assertEqual(delivered, ['Fast', 'Slow'])
        self.assertEqual(stats['review_failed'], 0)

    def test_batch_api_ready_commits_but_preserves_return_order(self):
        fast_committed = threading.Event()
        original = self.model.review
        from demo_superagent1.flow import review as module
        apply = module.apply_worker_decision
        def model(ticket, *args, **kwargs):
            if ticket['proposed_name'] == 'Slow':
                self.assertTrue(fast_committed.wait(3), 'batch commit blocked by slow queue head')
            return original(ticket, *args, **kwargs)
        def write(db, tid, *args, **kwargs):
            result = apply(db, tid, *args, **kwargs)
            if db.one('SELECT proposed_name FROM tickets WHERE id=?', (tid,))[0] == 'Fast':
                fast_committed.set()
            return result
        with patch.object(self.model, 'review', side_effect=model), patch.object(module, 'apply_worker_decision', side_effect=write):
            results = review_pending(self.db, self.model, concurrency=2)
        names = [self.db.one('SELECT proposed_name FROM tickets WHERE id=?', (result['ticket_id'],))[0] for result in results]
        self.assertEqual(names, ['Slow', 'Fast'])
