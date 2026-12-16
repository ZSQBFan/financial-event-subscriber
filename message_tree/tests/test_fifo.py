import contextlib
import io
import json
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch

from message_tree.cli import main
from message_tree.service import MessageTreeService
from message_tree.store import Store


NOW = '2026-12-16T08:00:00+00:00'
EMPTY = {'schema_version': 1, 'matches': [], 'subscriptions': []}


class FifoTests(unittest.TestCase):
    def setUp(self):
        self.db = Store(':memory:')
        self.addCleanup(self.db.close)
        for mid in ('a', 'b'):
            self.db.ingest({'id': mid, 'body': 'filing'}, now=NOW)

    def test_completed_message_commits_before_slow_first_message(self):
        committed = threading.Event()
        apply = self.db.apply_decision

        def observe(mid, *args, **kwargs):
            result = apply(mid, *args, **kwargs)
            if mid == 'b':
                committed.set()
            return result

        self.db.apply_decision = observe

        def analyze(message, active, now):
            if message['id'] == 'a':
                self.assertTrue(committed.wait(2))
            return EMPTY

        service = MessageTreeService(self.db, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW)
        self.assertEqual([r['message_id'] for r in results], ['b', 'a'])
        self.assertEqual([r.get('status') for r in results], ['completed'] * 2)
        self.assertEqual(service.process_pending(), [])

    def test_process_options_and_empty_batch(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = main(['process', '--db', ':memory:', '--concurrency', '2',
                         '--window', '1', '--max-snapshot-retries', '0'])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out.getvalue()), {'processed': 0, 'results': []})

    def test_discovery_precedes_match_with_latest_subscriptions(self):
        created = threading.Event()
        apply = self.db.apply_decision
        calls = []

        def observe(mid, *args, **kwargs):
            result = apply(mid, *args, **kwargs)
            if mid == 'a':
                created.set()
            return result

        self.db.apply_decision = observe

        class Processor:
            def discover(inner, message, now):
                calls.append(('discovery', message['id']))
                if message['id'] == 'b':
                    self.assertTrue(created.wait(2))
                    return []
                return [{'target_description': 'filing', 'scheduled_at': '2026-12-17T08:00:00+00:00',
                         'evidence': {'quote': 'filing'}}]

            def match(inner, message, active, now, candidates, **kwargs):
                calls.append(('matching', message['id']))
                self.assertEqual(message['id'], 'b')
                self.assertEqual([sub['subscription_id'] for sub in active], ['sub:a:1'])
                self.assertEqual(candidates, [])
                return {**EMPTY, 'matches': [{'subscription_id': 'sub:a:1', 'action': 'fulfilled',
                                             'evidence': {'quote': 'filing'}}]}, None

        results = MessageTreeService(self.db, Processor()).process_pending(now=NOW)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 2, results)
        self.assertEqual(calls.count(('discovery', 'a')), 1)
        self.assertEqual(calls.count(('discovery', 'b')), 1)
        self.assertEqual(self.db.get_subscription('sub:a:1')['status'], 'fulfilled')

    def test_limits_rejected_before_claim(self):
        service = MessageTreeService(self.db, SimpleNamespace(analyze=lambda *_: EMPTY))
        for options in [{'concurrency': True}, {'concurrency': 0}, {'concurrency': 1.5},
                        {'window': 0}, {'window': False}, {'max_snapshot_retries': -1}]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                service.process_pending(**options)
        self.assertEqual(self.db.list_analysis_runs('a'), [])
        with self.assertRaises(ValueError):
            service.analyze_message('a', max_snapshot_retries=-1)

    def test_conflict_continues_match_without_repeating_discovery(self):
        from message_tree.domain import SnapshotConflictError
        candidate = {'target_description': 'filing', 'scheduled_at': '2026-12-17T08:00:00+00:00',
                     'evidence': {'quote': 'filing'}}
        self.db.ingest({'id': 'seed', 'body': 'filing'}, now=NOW)
        self.db.apply_decision('seed', {**EMPTY, 'subscriptions': [candidate]}, NOW)
        apply = self.db.apply_decision
        calls, contexts = [], []
        prior = object()

        def conflict_once(mid, *args, **kwargs):
            if not contexts:
                self.db.ingest({'id': 'extra', 'body': 'filing'}, now=NOW)
                apply('extra', {**EMPTY, 'subscriptions': [candidate]}, NOW)
                contexts.append(True)
                raise SnapshotConflictError('new subscription')
            return apply(mid, *args, **kwargs)

        self.db.apply_decision = conflict_once

        class Processor:
            def discover(inner, message, now):
                calls.append('discovery')
                return []

            def match(inner, message, active, now, candidates, *, previous_result=None, changes=None):
                calls.append('matching')
                if calls.count('matching') == 2:
                    self.assertIs(previous_result, prior)
                    self.assertEqual([s['subscription_id'] for s in changes['added']], ['sub:extra:1'])
                    self.assertEqual(changes['updated'], [])
                    self.assertEqual(changes['removed'], [])
                return {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1', 'action': 'fulfilled',
                                             'evidence': {'quote': 'filing'}}]}, prior

        result = MessageTreeService(self.db, Processor()).analyze_message('a', now=NOW)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(calls, ['discovery', 'matching', 'matching'])
        self.assertEqual([r['status'] for r in self.db.list_analysis_runs('a')], ['stale', 'completed'])

    def test_later_trace_durable_even_while_head_pending(self):
        durable = threading.Event()
        append = self.db.append_analysis_trace

        def observe(run_id, data):
            append(run_id, data)
            if data['id'] == 'b':
                self.assertIsNone(self.db.get_message('a')['decision'])
                durable.set()

        self.db.append_analysis_trace = observe

        def analyze(message, active, now, *, trace_sink):
            if message['id'] == 'a':
                self.assertTrue(durable.wait(2))
            trace_sink({'id': message['id']})
            return EMPTY

        service = MessageTreeService(self.db, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 2, results)
        self.assertEqual(self.db.list_analysis_runs('b')[0]['traces'], [{'id': 'b'}])

    def test_trace_preserves_each_nested_value_at_emission(self):
        mutated = threading.Event()
        append = self.db.append_analysis_trace

        def delayed_write(run_id, data):
            self.assertTrue(mutated.wait(2))
            append(run_id, data)

        self.db.append_analysis_trace = delayed_write

        def analyze(message, active, now, *, trace_sink):
            if message['id'] == 'a':
                trace = {'step': {'round': 1}}
                trace_sink(trace)
                trace['step']['round'] = 2
                trace_sink(trace)
                trace['step']['round'] = 3
                mutated.set()
            return EMPTY

        service = MessageTreeService(self.db, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 2, results)
        traces = self.db.list_analysis_runs('a')[0]['traces']
        self.assertEqual([row['step']['round'] for row in traces], [1, 2])

    def test_failed_run_insert_records_original_error_once(self):
        self.db.conn.execute('''CREATE TRIGGER fail_start BEFORE INSERT ON analysis_runs
            WHEN NEW.message_id='a' BEGIN SELECT RAISE(ABORT, 'run insert failed'); END''')
        service = MessageTreeService(self.db, SimpleNamespace(analyze=lambda *_: EMPTY))
        first, second = service.process_pending(now=NOW)
        self.assertEqual(first['error'], 'IntegrityError: run insert failed')
        self.assertEqual(second['status'], 'completed')
        self.assertEqual(self.db.pending_analysis_ids(), ['a'])
        self.assertEqual(self.db.list_analysis_runs('a'), [])
        error, = self.db.list_analysis_errors('a')
        self.assertEqual(error['error_text'], 'run insert failed')

    def test_failed_submission_closes_running_attempt_before_retry(self):
        submit = ThreadPoolExecutor.submit

        def fail_once(pool, fn, *args):
            if args[0].snapshot['message']['id'] == 'a':
                raise RuntimeError('submission failed')
            return submit(pool, fn, *args)

        service = MessageTreeService(self.db, SimpleNamespace(analyze=lambda *_: EMPTY))
        with patch.object(ThreadPoolExecutor, 'submit', fail_once):
            first, second = service.process_pending(now=NOW)
        self.assertEqual(first['error'], 'RuntimeError: submission failed')
        self.assertEqual(second['status'], 'completed')
        self.assertEqual(self.db.pending_analysis_ids(), ['a'])
        run, = self.db.list_analysis_runs('a')
        self.assertEqual((run['status'], run['error']), ('failed', 'submission failed'))
        error, = self.db.list_analysis_errors('a')
        self.assertEqual(error['error_text'], 'submission failed')
        self.assertEqual(service.retry_analysis('a', now=NOW)['status'], 'completed')
        self.assertEqual(self.db.list_analysis_errors('a')[0]['resolved_at'], NOW)

    def test_failed_retry_submission_closes_new_run_only(self):
        from message_tree.domain import SnapshotConflictError
        apply = self.db.apply_decision
        submit = ThreadPoolExecutor.submit
        first = True

        def conflict_once(mid, *args, **kwargs):
            nonlocal first
            if mid == 'a' and first:
                first = False
                raise SnapshotConflictError('retry required')
            return apply(mid, *args, **kwargs)

        def fail_retry(pool, fn, *args):
            if args[0].retries:
                raise RuntimeError('retry submission failed')
            return submit(pool, fn, *args)

        self.db.apply_decision = conflict_once
        service = MessageTreeService(self.db, SimpleNamespace(analyze=lambda *_: EMPTY))
        with patch.object(ThreadPoolExecutor, 'submit', fail_retry):
            results = service.process_pending(now=NOW)
        failed = next(row for row in results if row['message_id'] == 'a')
        self.assertEqual(failed['error'], 'RuntimeError: retry submission failed')
        self.assertEqual([r['status'] for r in self.db.list_analysis_runs('a')], ['stale', 'failed'])
        self.assertEqual(len(self.db.list_analysis_errors('a')), 1)

    def test_single_analysis_preserves_sqlite_thread_for_legacy_processor(self):
        def analyze(message, active, now):
            self.assertIsNotNone(self.db.get_message(message['id']))
            return EMPTY

        result = MessageTreeService(self.db, SimpleNamespace(analyze=analyze)).analyze_message('a', now=NOW)
        self.assertEqual(result['status'], 'completed')
