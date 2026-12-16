import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event
from unittest.mock import patch

from message_tree.contracts import FetchResult
from message_tree.scheduler import Scheduler
from message_tree.service import MessageTreeService
from message_tree.store import Store

NOW = '2026-12-14T09:00:00+00:00'
DUE = '2026-12-14T10:00:00+00:00'
END = '2026-12-14T11:00:00+00:00'
EMPTY = {'schema_version': 1, 'matches': [], 'subscriptions': []}


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name) / 'tree.sqlite')
        self.addCleanup(self.store.close)

    def service(self, window=False):
        class Processor:
            def analyze(inner, message, active, now):
                if message['id'] == 'seed':
                    schedule = {'window_start': DUE, 'window_end': END} if window else {'scheduled_at': DUE}
                    return {**EMPTY, 'subscriptions': [{'target_description': 'filing', **schedule,
                            'evidence': {'quote': 'future'}}]}
                if message['id'] == 'bad':
                    raise ValueError('analysis failed')
                return EMPTY
        service = MessageTreeService(self.store, Processor())
        service.ingest_message({'id': 'seed', 'body': 'future'}, now=NOW)
        return service

    def test_partial_results_survive_error_and_analysis_retry(self):
        service = self.service()
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([{'id': 'bad', 'body': 'partial'}], False, 'network reset', retry_at=END)
        result = Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
        self.assertEqual(len(self.store.list_messages()), 2)
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'pending')
        attempt = self.store.list_task_attempts(self.store.list_tasks()[0]['task_id'])[0]
        self.assertEqual(attempt['error'], 'network reset')
        self.assertEqual(attempt['returned_message_ids'], ['bad'])
        self.assertEqual(len(self.store.list_pending_analysis()), 1)
        self.assertEqual(result['executed'], 1)

    def test_complete_empty_window_only_fails_at_window_end(self):
        service = self.service(window=True)
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([], True)
        scheduler = Scheduler(self.store, service, Executor())
        scheduler.run_due_tasks(DUE)
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'pending')
        scheduler.run_due_tasks(END)
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'fail')
        self.assertEqual(len(self.store.list_task_attempts(self.store.list_tasks()[0]['task_id'])), 2)

    def test_empty_deadline_fetch_waits_for_inflight_fulfillment(self):
        service = self.service()
        self.store.ingest({'id': 'early', 'body': 'published'}, now=NOW)
        analyzing, release = Event(), Event()

        class Processor:
            def analyze(inner, message, active, now):
                analyzing.set()
                self.assertTrue(release.wait(5))
                return {**EMPTY, 'matches': [{'subscription_id': sub['subscription_id'],
                        'action': 'fulfilled', 'evidence': {'quote': 'published'}} for sub in active]}

        def process():
            with closing(Store(self.store.path)) as other:
                return MessageTreeService(other, Processor()).process_pending(now=NOW)

        class Executor:
            def fetch(inner, task, attempt_id):
                self.assertFalse(release.is_set())
                return FetchResult([], True)

        lock = service._analysis_lock

        def before_lock():
            self.assertFalse(self.store.conn.in_transaction)
            release.set()
            return lock()

        with ThreadPoolExecutor(max_workers=1) as pool:
            batch = pool.submit(process)
            try:
                self.assertTrue(analyzing.wait(5))
                with patch.object(service, '_analysis_lock', before_lock):
                    stats = Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
            finally:
                release.set()
            self.assertEqual(batch.result()[0]['status'], 'completed')
        self.assertEqual(stats['executed'], 1)
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'fulfilled')
        self.assertEqual(self.store.list_tasks()[0]['status'], 'completed')
        self.assertEqual(len(self.store.list_analysis_runs('early')), 1)

    def test_early_fulfilled_task_still_executes(self):
        service = self.service()
        self.store.ingest({'id': 'early', 'body': 'published'}, now=NOW)
        self.store.apply_decision('early', {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1',
            'action': 'fulfilled', 'evidence': {'quote': 'published'}}]}, NOW)
        calls = []
        class Executor:
            def fetch(inner, task, attempt_id):
                calls.append(task)
                return FetchResult([{'id': 'later', 'body': 'more'}], True)
        Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
        self.assertEqual(calls[0]['excluded_subscription_ids'], ['sub:seed:1'])
        self.assertIsNotNone(self.store.get_message('later'))
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'fulfilled')

    def test_database_symlink_cannot_start_a_second_scheduler(self):
        service = self.service()
        alias = Path(self.store.path).with_name('alias.sqlite')
        alias.symlink_to(self.store.path)
        with closing(Store(alias)) as other, Scheduler(self.store, service, None)._lock() as acquired:
            self.assertTrue(acquired)
            second = Scheduler(other, MessageTreeService(other, service.processor), None)
            self.assertTrue(second.run_due_tasks(NOW)['locked'])

    def test_returned_reschedule_is_not_failed_by_old_task(self):
        service = self.service()
        class Processor:
            def analyze(inner, message, active, now):
                return {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1', 'action': 'delayed',
                    'scheduled_at': END, 'evidence': {'quote': 'later'}}]}
        service.processor = Processor()
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([{'id': 'update', 'body': 'later'}], True)
        Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'delayed')
        self.assertEqual(self.store.list_tasks()[0]['status'], 'cancelled')
        self.assertEqual(self.store.list_tasks()[1]['status'], 'queued')

    def test_timed_delayed_task_executes_at_new_schedule(self):
        service = self.service()
        self.store.ingest({'id': 'delay', 'body': 'later'}, now=NOW)
        self.store.apply_decision('delay', {**EMPTY, 'matches': [{
            'subscription_id': 'sub:seed:1', 'action': 'delayed',
            'scheduled_at': END, 'evidence': {'quote': 'later'}}]}, NOW)
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([], True)
        result = Scheduler(self.store, service, Executor()).run_due_tasks(END)
        self.assertEqual(result['executed'], 1)
        self.assertEqual(self.store.list_tasks()[1]['status'], 'completed')
        self.assertEqual(self.store.get_subscription('sub:seed:1')['status'], 'fail')

    def test_legacy_rescheduled_subscription_remains_readable_and_executable(self):
        service = self.service()
        subscription = self.store.get_subscription('sub:seed:1')
        subscription['status'] = 'rescheduled'
        self.store._save_subscription(subscription)
        self.assertIn(subscription, self.store.list_active_subscriptions())
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([], True)
        result = Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
        self.assertEqual(result['executed'], 1)

    def test_invalid_retry_time_is_execution_error_with_durable_partial(self):
        service = self.service()
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([{'id': 'partial', 'body': 'partial'}], False, 'timeout', retry_at='tomorrow')
        Scheduler(self.store, service, Executor()).run_due_tasks(DUE)
        self.assertIsNotNone(self.store.get_message('partial'))
        self.assertEqual(self.store.list_tasks()[0]['status'], 'queued')

    def test_recovering_early_empty_fetch_at_window_end_requires_final_fetch(self):
        service = self.service(window=True)
        calls = []
        class Executor:
            def fetch(inner, task, attempt_id):
                calls.append(attempt_id)
                return FetchResult([], True)
        scheduler = Scheduler(self.store, service, Executor())
        with patch.object(scheduler, '_ingest_result', side_effect=SystemExit):
            with self.assertRaises(SystemExit):
                scheduler.run_due_tasks(DUE)
        result = scheduler.run_due_tasks(END)
        self.assertEqual(len(calls), 2)
        self.assertEqual(result['recovered'], 1)
        self.assertEqual(result['executed'], 1)

    def test_recovery_ingests_remaining_results_after_first_cancels_task(self):
        service = self.service()
        class Processor:
            def analyze(inner, message, active, now):
                if message['id'] == 'cancel':
                    return {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1', 'action': 'cancelled',
                        'evidence': {'quote': 'cancel'}}]}
                return EMPTY
        service.processor = Processor()
        class Executor:
            def fetch(inner, task, attempt_id):
                return FetchResult([{'id': 'cancel', 'body': 'cancel'}, {'id': 'next', 'body': 'more'}], True)
        scheduler = Scheduler(self.store, service, Executor())
        original = service.ingest_message
        def interrupted(message, *args, **kwargs):
            if message['id'] == 'next':
                raise SystemExit()
            return original(message, *args, **kwargs)
        with patch.object(service, 'ingest_message', side_effect=interrupted):
            with self.assertRaises(SystemExit):
                scheduler.run_due_tasks(DUE)
        scheduler.run_due_tasks(DUE)
        self.assertIsNotNone(self.store.get_message('next'))
        self.assertEqual(len(self.store.list_messages()), 3)
