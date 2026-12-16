"""Public MT FIFO acceptance tests with local, deterministic request ordering."""
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Barrier, Condition, Thread
from types import SimpleNamespace
from unittest.mock import patch

from fes_shared.llm.client import ModelClient
from message_tree.cli import main
from message_tree.service import MessageTreeService
from message_tree.store import Store


NOW = '2026-12-16T09:00:00+08:00'
LATER = '2026-12-16T11:00:00+08:00'
EMPTY = {'schema_version': 1, 'matches': [], 'subscriptions': []}
CREATE = {**EMPTY, 'subscriptions': [{'target_description': '年报', 'scheduled_at': LATER,
                                     'evidence': {'quote': '年报'}}]}


class ParallelAcceptanceTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = Store(Path(root) / 'mt.sqlite')
        self.addCleanup(self.store.close)

    def test_new_subscription_invalidates_empty_match_but_not_excluded_view(self):
        sid = 'sub:plan:1'
        self.store.ingest({'id': 'plan', 'body': '将发布年报'}, now=NOW)
        self.store.ingest({'id': 'excluded', 'body': '年报'}, {'excluded_subscription_ids': [sid]}, now=NOW)
        self.store.ingest({'id': 'published', 'body': '已发布年报'}, now=NOW)
        first_wave = Barrier(3, timeout=5)
        seen = {key: [] for key in ('plan', 'published', 'excluded')}

        def analyze(message, active, now):
            mid = message['id']
            seen[mid].append([s['subscription_id'] for s in active])
            if len(seen[mid]) == 1:
                first_wave.wait()
            if mid == 'plan':
                return CREATE
            return {**EMPTY, 'matches': [{'subscription_id': s['subscription_id'], 'action': 'fulfilled',
                                          'evidence': {'quote': '年报'}} for s in active]}

        service = MessageTreeService(self.store, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 3, results)
        self.assertEqual(seen, {'plan': [[]], 'published': [[], [sid]], 'excluded': [[]]})
        self.assertEqual(self.store.get_subscription(sid)['status'], 'fulfilled')

    def test_changed_schedule_invalidates_even_when_id_and_status_stay_identical(self):
        sid = 'sub:plan:1'
        old, new = '2026-12-16T12:00:00+08:00', '2026-12-16T13:00:00+08:00'

        def move(at):
            return {**EMPTY, 'matches': [{'subscription_id': sid, 'action': 'rescheduled',
                                          'scheduled_at': at, 'evidence': {'quote': '年报'}}]}

        for mid in ('plan', 'first', 'again', 'follow'):
            self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
        self.store.apply_decision('plan', CREATE, NOW)
        self.store.apply_decision('first', move(old), NOW)
        observed = []

        def analyze(message, active, now):
            if message['id'] == 'again':
                return move(new)
            observed.append((active[0]['status'], active[0]['scheduled_at']))
            return EMPTY

        service = MessageTreeService(self.store, SimpleNamespace(analyze=analyze))
        results = service.process_pending(now=NOW, concurrency=2, window=2)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 2, results)
        self.assertEqual(observed, [('rescheduled', old), ('rescheduled', new)])
        self.assertEqual([t['due_at'] for t in self.store.list_tasks() if t['status'] == 'queued'], [new])

    def test_exhausted_snapshot_budget_is_retryable_after_reopen(self):
        self.store.ingest({'id': 'news', 'body': '年报'}, now=NOW)
        self.store.ingest({'id': 'next', 'body': '独立消息'}, now=NOW)

        def analyze(message, active, now):
            if message['id'] == 'next':
                return EMPTY
            # Simulate an independent writer changing the subscription set on every attempt.
            other = Store(self.store.path)
            try:
                mid = f'plan-{len(active)}'
                other.ingest({'id': mid, 'body': '年报'}, now=now)
                other.apply_decision(mid, CREATE, now)
            finally:
                other.close()
            return CREATE

        result, following = MessageTreeService(self.store, SimpleNamespace(analyze=analyze)).process_pending(now=NOW)
        self.assertIn('SnapshotConflictError', result['error'])
        self.assertEqual((following['message_id'], following['status']), ('next', 'completed'))
        self.store.close()
        db = Store(self.store.path)
        self.addCleanup(db.close)
        runs = db.list_analysis_runs('news')
        self.assertEqual([r['status'] for r in runs], ['stale'] * 3 + ['failed'])
        self.assertEqual([len(r['input']['active_subscriptions']) for r in runs], list(range(4)))
        self.assertEqual(db.get_message('news')['analysis_status'], 'pending')
        self.assertIsNone(db.get_subscription('sub:news:1'))
        self.assertEqual(len(db.list_analysis_errors('news')), 1)
        service = MessageTreeService(db, SimpleNamespace(analyze=lambda *args: CREATE))
        self.assertEqual(service.retry_analysis('news', now=NOW)['status'], 'completed')
        self.assertIsNotNone(db.list_analysis_errors('news')[0]['resolved_at'])
        self.assertEqual(len(db.list_subscription_tasks('sub:news:1')), 1)

    def test_cli_http_default_four_in_flight_eight_claimed_and_fifo_commit(self):
        ids = [f'm{i}' for i in range(9)]
        for mid in ids:
            self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
        self.store.conn.executescript('''
            CREATE TABLE commits(mid, claimed);
            CREATE TRIGGER on_commit AFTER UPDATE OF decision ON messages
            WHEN OLD.decision IS NULL AND NEW.decision IS NOT NULL BEGIN
                INSERT INTO commits SELECT NEW.message_id, count(DISTINCT message_id) FROM analysis_runs;
            END;
        ''')
        condition = Condition()
        active = peak = 0
        calls, timeouts = [], []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                nonlocal active, peak
                turns = json.loads(self.rfile.read(int(self.headers['Content-Length'])))['messages']
                prompts = [t['content'] for t in turns if t['role'] == 'user']
                context = json.loads(prompts[0].split('\n', 1)[1])
                mid = context['message']['id']
                retry = bool(context['active_subscriptions'])
                repair = len(prompts) > 1
                with condition:
                    calls.append((mid, retry, repair))
                    active += 1
                    peak = max(peak, active)
                    condition.notify_all()
                    # Hold the head until all other initial-window requests have arrived.
                    if not condition.wait_for(lambda: timeouts or peak >= 4 and (
                            mid != 'm0' or len({i for i, _, _ in calls}) >= 8), timeout=5):
                        timeouts.append(mid)
                    active -= 1
                decision = CREATE if mid == 'm0' else EMPTY
                if mid == 'm1' and retry and not repair:
                    decision = {**EMPTY, 'schema_version': 'bad'}
                body = json.dumps({'choices': [{'message': {'content': json.dumps(decision)}}]}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = self.enterContext(ThreadingHTTPServer(('127.0.0.1', 0), Handler))
        thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.shutdown)
        slots = []
        send = ModelClient._request_retried

        def observe_send(client, *args, **kwargs):
            slots.append(kwargs.get('attempt_slot'))
            return send(client, *args, **kwargs)

        self.enterContext(patch.object(ModelClient, '_request_retried', observe_send))
        output = io.StringIO()
        with patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True), redirect_stdout(output):
            status = main(['process', '--db', self.store.path, '--now', NOW, '--api', 'openai-chat',
                           '--base-url', f'http://127.0.0.1:{server.server_port}/v1', '--model', 'fixture'])
        self.assertEqual(status, 0, output.getvalue())
        self.assertEqual(timeouts, [])
        self.assertEqual(peak, 4)
        self.assertEqual(len(slots), len(calls))
        self.assertIsNotNone(slots[0])
        self.assertTrue(all(slot is slots[0] for slot in slots))
        # All four permits must be returned even after stale attempts and a repair.
        self.assertEqual([slots[0].acquire(blocking=False) for _ in range(5)], [True] * 4 + [False])
        for _ in range(4):
            slots[0].release()
        commits = self.store.all('SELECT * FROM commits ORDER BY rowid')
        self.assertEqual([r['mid'] for r in commits], ids)
        self.assertEqual(commits[0]['claimed'], 8)
        self.assertEqual([r['message_id'] for r in json.loads(output.getvalue())['results']], ids)
        self.assertCountEqual(calls, [(mid, False, False) for mid in ids[:8]] +
                              [(mid, True, False) for mid in ids[1:]] + [('m1', True, True)])
        runs = self.store.list_analysis_runs('m1')
        self.assertEqual([r['status'] for r in runs], ['stale', 'completed'])
        self.assertEqual([len(r['traces'][0]['attempts']) for r in runs], [1, 2])
