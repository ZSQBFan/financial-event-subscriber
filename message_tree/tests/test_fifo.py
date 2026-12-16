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

    def test_overlap_and_refresh_an_empty_match_before_commit(self):
        both = threading.Barrier(2, timeout=3)

        def analyze(message, active, now, *, trace_sink):
            trace_sink({'seen': len(active)})
            if not active:
                both.wait()
            if message['id'] == 'a':
                return {**EMPTY, 'subscriptions': [{'target_description': 'filing',
                        'scheduled_at': '2026-12-17T08:00:00+00:00', 'evidence': {'quote': 'filing'}}]}
            return {**EMPTY, 'matches': [{'subscription_id': sub['subscription_id'], 'action': 'fulfilled',
                                          'evidence': {'quote': 'filing'}} for sub in active]}

        service = MessageTreeService(self.db, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW)
        self.assertEqual([r['message_id'] for r in results], ['a', 'b'])
        self.assertEqual(self.db.get_subscription('sub:a:1')['status'], 'fulfilled')
        runs = self.db.list_analysis_runs('b')
        self.assertEqual([r['status'] for r in runs], ['stale', 'completed'])
        self.assertEqual([r['traces'] for r in runs], [[{'seen': 0}], [{'seen': 1}]])
        self.assertEqual(service.process_pending(), [])

    def test_process_options_and_empty_batch(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = main(['process', '--db', ':memory:', '--concurrency', '2',
                         '--window', '1', '--max-snapshot-retries', '0'])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out.getvalue()), {'processed': 0, 'results': []})

    def test_limits_rejected_before_claim(self):
        service = MessageTreeService(self.db, SimpleNamespace(analyze=lambda *_: EMPTY))
        for options in [{'concurrency': True}, {'concurrency': 0}, {'concurrency': 1.5},
                        {'window': 0}, {'window': False}, {'max_snapshot_retries': -1}]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                service.process_pending(**options)
        self.assertEqual(self.db.list_analysis_runs('a'), [])
        with self.assertRaises(ValueError):
            service.analyze_message('a', max_snapshot_retries=-1)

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
