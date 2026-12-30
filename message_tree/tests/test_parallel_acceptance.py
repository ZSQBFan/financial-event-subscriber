"""Public MT acceptance tests using local HTTP and controlled subscription changes."""
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Condition, Event, Thread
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


def fulfillment(sid):
    return {**EMPTY, 'matches': [{'subscription_id': sid, 'action': 'fulfilled',
                                'evidence': {'quote': '年报'}}]}


def reschedule(sid, at):
    return {**EMPTY, 'matches': [{'subscription_id': sid, 'action': 'delayed',
                                'scheduled_at': at, 'evidence': {'quote': '年报'}}]}


class ParallelAcceptanceTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = Store(Path(root) / 'mt.sqlite')
        self.addCleanup(self.store.close)

    def seed(self, mid='plan'):
        self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
        self.store.apply_decision(mid, CREATE, NOW)
        return f'sub:{mid}:1'

    def independent_write(self, mid, decision=CREATE):
        other = Store(self.store.path)
        try:
            other.ingest({'id': mid, 'body': '年报'}, now=NOW)
            other.apply_decision(mid, decision, NOW)
        finally:
            other.close()

    def serve(self, respond):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                decision = respond(request)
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
        return f'http://127.0.0.1:{server.server_port}/v1'

    def cli(self, base_url, *extra):
        output = io.StringIO()
        with patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True), redirect_stdout(output):
            status = main(['process', '--db', self.store.path, '--now', NOW, '--api', 'openai-chat',
                           '--base-url', base_url, '--model', 'fixture', *extra])
        self.assertEqual(status, 0, output.getvalue())
        return json.loads(output.getvalue())

    @staticmethod
    def contexts(request):
        return [json.loads(turn['content'].split('\n', 1)[1])
                for turn in request['messages'] if turn['role'] == 'user']

    def test_compact_discovery_wire_persists_unchanged_decision_and_subscription_event(self):
        mid = 'compact-discovery'
        self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
        compact = {'schema_version': 1, 'subscriptions': CREATE['subscriptions']}
        requests = []

        def respond(request):
            requests.append(request)
            return compact

        self.cli(self.serve(respond))
        self.assertEqual(len(requests), 1)
        prompt = requests[0]['messages'][0]['content']
        self.assertNotIn('"matches"', prompt)
        self.assertEqual(self.store.get_message(mid)['decision'], CREATE)
        run, = self.store.list_analysis_runs(mid)
        self.assertEqual(run['decision'], CREATE)
        sid = f'sub:{mid}:1'
        self.assertEqual(self.store.get_subscription_events(sid), [{
            'subscription_id': sid, 'old_status': None, 'new_status': 'pending', 'message_id': mid,
            'evidence': {'quote': '年报'}, 'occurred_at': NOW, 'scheduled_at': LATER,
        }])

    def test_discovery_uses_latest_active_view_and_honors_excluded_ids(self):
        sid = 'sub:plan:1'
        for mid in ('plan', 'excluded', 'published'):
            context = {'excluded_subscription_ids': [sid]} if mid == 'excluded' else None
            self.store.ingest({'id': mid, 'body': '年报'}, context, now=NOW)
        committed = Event()
        apply = self.store.apply_decision
        discoveries, matches = [], []

        def observe(mid, *args, **kwargs):
            result = apply(mid, *args, **kwargs)
            if mid == 'plan':
                committed.set()
            return result

        self.store.apply_decision = observe

        def discover(message, now):
            discoveries.append(message['id'])
            if message['id'] != 'plan':
                self.assertTrue(committed.wait(5))
                return []
            return deepcopy(CREATE['subscriptions'])

        def match(message, active, now, candidates, **kwargs):
            matches.append((message['id'], [s['subscription_id'] for s in active], candidates))
            return fulfillment(sid), {'fixture': 'context'}

        results = MessageTreeService(self.store, SimpleNamespace(discover=discover, match=match)).process_pending(now=NOW)
        self.assertEqual([r.get('status') for r in results], ['completed'] * 3, results)
        self.assertCountEqual(discoveries, ['plan', 'excluded', 'published'])
        self.assertEqual(matches, [('published', [sid], [])])
        self.assertEqual(self.store.get_subscription(sid)['status'], 'fulfilled')
        self.assertEqual(len(self.store.list_analysis_runs('excluded')), 1)

    def test_empty_match_commits_once_when_independent_writer_adds_subscription(self):
        self.seed()
        self.store.ingest({'id': 'news', 'body': '年报'}, now=NOW)
        calls = []

        def discover(message, now):
            calls.append('discovery')
            return []

        def match(message, active, now, candidates, **kwargs):
            calls.append('matching')
            if calls.count('matching') == 1:
                self.independent_write('added')
            return EMPTY, {'fixture': 'empty'}

        result = MessageTreeService(self.store, SimpleNamespace(discover=discover, match=match)).analyze_message('news', now=NOW)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(calls, ['discovery', 'matching'])
        self.assertEqual([r['status'] for r in self.store.list_analysis_runs('news')], ['completed'])
        self.assertEqual(len(self.store.list_subscriptions()), 2)

    def test_nonempty_match_only_continues_matching_for_added_updated_and_removed_views(self):
        for change in ('added', 'updated', 'removed'):
            with self.subTest(change=change):
                sid = self.seed(f'plan-{change}')
                mid = f'news-{change}'
                self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
                calls, reviewed = [], []
                opaque = object()
                if change == 'updated':
                    self.independent_write('old-schedule', reschedule(sid, LATER))
                before = deepcopy(self.store.get_subscription(sid))
                new_time = '2026-12-16T13:00:00+08:00'

                def discover(message, now):
                    calls.append('discovery')
                    return []

                def match(message, active, now, candidates, *, previous_result=None, changes=None, **kwargs):
                    calls.append('matching')
                    reviewed.append((deepcopy(active), previous_result, deepcopy(changes)))
                    if len(reviewed) == 1:
                        if change == 'added':
                            self.independent_write(f'added-{change}')
                        elif change == 'updated':
                            # The status and ID remain identical while the schedule changes.
                            self.independent_write('new-schedule', reschedule(sid, new_time))
                        else:
                            self.independent_write(f'removed-{change}', fulfillment(sid))
                        return fulfillment(sid), opaque
                    self.assertIs(previous_result, opaque)
                    return (EMPTY if change == 'removed' else fulfillment(sid)), opaque

                result = MessageTreeService(self.store, SimpleNamespace(discover=discover, match=match)).analyze_message(mid, now=NOW)
                self.assertEqual(result['status'], 'completed')
                self.assertEqual(calls, ['discovery', 'matching', 'matching'])
                self.assertIsNone(reviewed[0][1])
                self.assertIsNone(reviewed[0][2])
                delta = reviewed[1][2]
                self.assertEqual(set(delta), {'added', 'updated', 'removed'})
                self.assertEqual([s['subscription_id'] for s in delta['added']],
                                 ['sub:added-added:1'] if change == 'added' else [])
                self.assertEqual([s['subscription_id'] for s in delta['updated']], [sid] if change == 'updated' else [])
                self.assertEqual(delta['removed'], [sid] if change == 'removed' else [])
                if change == 'updated':
                    self.assertEqual(delta['updated'][0]['scheduled_at'], new_time)
                    self.assertEqual(delta['updated'][0]['status'], before['status'])
                self.assertEqual([r['status'] for r in self.store.list_analysis_runs(mid)], ['stale', 'completed'])

    def test_excluded_subscription_changes_do_not_continue_matching(self):
        sid = self.seed()
        excluded = 'sub:excluded-plan:1'
        self.store.ingest({'id': 'news', 'body': '年报'}, {'excluded_subscription_ids': [excluded]}, now=NOW)
        calls = []

        def match(message, active, now, candidates, **kwargs):
            calls.append([s['subscription_id'] for s in active])
            self.independent_write('excluded-plan')
            return fulfillment(sid), None

        processor = SimpleNamespace(discover=lambda *args: [], match=match)
        result = MessageTreeService(self.store, processor).analyze_message('news', now=NOW)
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(calls, [[sid]])
        self.assertEqual(len(self.store.list_analysis_runs('news')), 1)
        self.assertEqual(self.store.get_subscription(excluded)['status'], 'pending')

    def test_exhausted_continuation_budget_is_retryable_after_reopen(self):
        sid = self.seed()
        self.store.ingest({'id': 'news', 'body': '年报'}, now=NOW)
        self.store.ingest({'id': 'next', 'body': '独立消息'}, now=NOW)
        calls = []

        def discover(message, now):
            calls.append(('discovery', message['id']))
            return []

        def match(message, active, now, candidates, **kwargs):
            calls.append(('matching', message['id']))
            if message['id'] == 'next':
                return EMPTY, None
            number = sum(stage == 'matching' and mid == 'news' for stage, mid in calls)
            self.independent_write(f'change-{number}')
            return fulfillment(sid), {'round': number}

        processor = SimpleNamespace(discover=discover, match=match)
        results = MessageTreeService(self.store, processor).process_pending(now=NOW)
        by_id = {r['message_id']: r for r in results}
        self.assertIn('SnapshotConflictError', by_id['news']['error'])
        self.assertEqual(by_id['next']['status'], 'completed')
        self.assertEqual(calls.count(('discovery', 'news')), 1)
        self.assertEqual(calls.count(('matching', 'news')), 4)
        self.store.close()
        db = Store(self.store.path)
        self.addCleanup(db.close)
        runs = db.list_analysis_runs('news')
        self.assertEqual([r['status'] for r in runs], ['stale'] * 3 + ['failed'])
        self.assertEqual([len(r['input']['active_subscriptions']) for r in runs], list(range(1, 5)))
        self.assertEqual(db.get_message('news')['analysis_status'], 'pending')
        self.assertEqual(db.get_subscription(sid)['status'], 'pending')
        self.assertEqual(len(db.list_analysis_errors('news')), 1)
        retry = SimpleNamespace(discover=lambda *args: [], match=lambda *args, **kwargs: (fulfillment(sid), None))
        self.assertEqual(MessageTreeService(db, retry).retry_analysis('news', now=NOW)['status'], 'completed')
        self.assertIsNotNone(db.list_analysis_errors('news')[0]['resolved_at'])
        self.assertEqual(len(db.get_subscription_events(sid)), 2)
        self.assertEqual(db.list_analysis_runs('news')[-1]['status'], 'completed')

    def test_cli_http_default_four_in_flight_eight_claimed_and_out_of_order_commit(self):
        ids = [f'm{i}' for i in range(9)]
        for mid in ids:
            self.store.ingest({'id': mid, 'body': '年报'}, now=NOW)
        self.store.conn.executescript('''
            CREATE TABLE claims(mid, running);
            CREATE TRIGGER on_claim AFTER INSERT ON analysis_runs BEGIN
                INSERT INTO claims SELECT NEW.message_id, count(*) FROM analysis_runs WHERE status='running';
            END;
            CREATE TABLE commits(mid, claimed);
            CREATE TRIGGER on_commit AFTER UPDATE OF decision ON messages
            WHEN OLD.decision IS NULL AND NEW.decision IS NOT NULL BEGIN
                INSERT INTO commits SELECT NEW.message_id, count(DISTINCT message_id) FROM analysis_runs;
            END;
        ''')
        condition = Condition()
        active = peak = 0
        calls, timeouts, committed = [], [], []
        apply = Store.apply_decision

        def observe_apply(db, mid, *args, **kwargs):
            result = apply(db, mid, *args, **kwargs)
            with condition:
                committed.append(mid)
                condition.notify_all()
            return result

        def respond(request):
            nonlocal active, peak
            contexts = self.contexts(request)
            context = contexts[0]
            mid = context['message']['id']
            with condition:
                calls.append((mid, deepcopy(contexts)))
                active += 1
                peak = max(peak, active)
                condition.notify_all()
                # The head waits for the whole initial window and a later durable commit.
                ready = lambda: timeouts or peak >= 4 and (mid != 'm0' or
                    len({i for i, _ in calls}) >= 8 and bool(committed))
                if not condition.wait_for(ready, timeout=5):
                    timeouts.append(mid)
                active -= 1
            if mid == 'm1':
                if len(contexts) == 1:
                    return {**EMPTY, 'schema_version': 'invalid'}
                return {'patches': [{'path': '/schema_version', 'value': 1}]}
            return EMPTY

        slots = []
        send = ModelClient._request_retried

        def observe_send(client, *args, **kwargs):
            slots.append(kwargs.get('attempt_slot'))
            return send(client, *args, **kwargs)

        base_url = self.serve(respond)
        with patch.object(Store, 'apply_decision', observe_apply), patch.object(ModelClient, '_request_retried', observe_send):
            output = self.cli(base_url)
        self.assertEqual(timeouts, [])
        self.assertEqual(peak, 4)
        self.assertEqual(len(slots), len(calls))
        self.assertIsNotNone(slots[0])
        self.assertTrue(all(slot is slots[0] for slot in slots))
        self.assertEqual([slots[0].acquire(blocking=False) for _ in range(5)], [True] * 4 + [False])
        for _ in range(4):
            slots[0].release()
        self.assertEqual(max(row['running'] for row in self.store.all('SELECT * FROM claims')), 8)
        commits = self.store.all('SELECT * FROM commits ORDER BY rowid')
        self.assertCountEqual([r['mid'] for r in commits], ids)
        self.assertNotEqual(commits[0]['mid'], 'm0')
        self.assertEqual(commits[0]['claimed'], 8)
        self.assertEqual([r['message_id'] for r in output['results']], [r['mid'] for r in commits])
        self.assertCountEqual([mid for mid, _ in calls], ids + ['m1'])
        for mid, contexts in calls:
            self.assertEqual(contexts[0], {'message': {'id': mid, 'body': '年报'}, 'now': NOW})
            if len(contexts) > 1:
                self.assertEqual(mid, 'm1')
                self.assertEqual(contexts[1]['repair_mode'], 'field_patch')
        self.assertTrue(all(len(self.store.list_analysis_runs(mid)) == 1 for mid in ids))
        repair_run, = self.store.list_analysis_runs('m1')
        self.assertEqual(len(repair_run['traces'][0]['attempts']), 2)

    def test_cli_http_matching_continuation_appends_only_delta_and_keeps_discovery(self):
        sid = self.seed()
        self.store.ingest({'id': 'news', 'body': '年报延期至明日'}, now=NOW)
        requests = []
        new_time = '2026-12-16T14:00:00+08:00'
        decision_time = '2026-12-17T11:00:00+08:00'

        def respond(request):
            contexts = self.contexts(request)
            requests.append(deepcopy(request))
            if len(requests) == 1:
                return CREATE
            if len(requests) == 2:
                self.independent_write('new-schedule', reschedule(sid, new_time))
                self.independent_write('added')
                return {'schema_version': 1, 'matches': reschedule(sid, decision_time)['matches'],
                        'absorbed_candidates': [{'candidate_id': 'D1', 'subscription_id': sid}]}
            return {'changed': False}

        output = self.cli(self.serve(respond), '--concurrency', '1', '--window', '1')
        self.assertEqual(output['results'][0]['status'], 'completed', output)
        self.assertEqual(len(requests), 3)
        d_context, = self.contexts(requests[0])
        self.assertEqual(d_context, {'message': {'id': 'news', 'body': '年报延期至明日'}, 'now': NOW})
        first, = self.contexts(requests[1])
        self.assertEqual(set(first), {'message', 'now', 'active_subscriptions', 'candidates'})
        self.assertEqual(first['message'], d_context['message'])
        self.assertEqual([s['subscription_id'] for s in first['active_subscriptions']], [sid])
        self.assertEqual(first['candidates'], [{**CREATE['subscriptions'][0], 'candidate_id': 'D1'}])
        contexts = self.contexts(requests[2])
        self.assertEqual(contexts[0], first)
        self.assertEqual(len(contexts), 2)
        self.assertEqual(set(contexts[1]), {'subscription_changes'})
        delta = contexts[1]['subscription_changes']
        self.assertEqual(set(delta), {'added', 'updated', 'removed'})
        self.assertEqual([s['subscription_id'] for s in delta['added']], ['sub:added:1'])
        self.assertEqual([s['subscription_id'] for s in delta['updated']], [sid])
        self.assertEqual(delta['updated'][0]['scheduled_at'], new_time)
        self.assertEqual(delta['removed'], [])
        self.assertEqual(self.store.get_subscription(sid)['status'], 'delayed')
        self.assertEqual(self.store.get_subscription(sid)['scheduled_at'], decision_time)
        self.assertIsNone(self.store.get_subscription('sub:news:1'))
        self.assertEqual([r['status'] for r in self.store.list_analysis_runs('news')], ['stale', 'completed'])
