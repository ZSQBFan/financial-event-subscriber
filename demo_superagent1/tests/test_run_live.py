from __future__ import annotations

from contextlib import closing
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / 'scripts' / 'run_live.py'


class RunLiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.scratch = Path(tmp.name)
        self.out = self.scratch / 'output'
        self.historical = self.scratch / 'live.sqlite'
        self.historical.write_bytes(b'untouched marker')
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(('LLM_', 'DEEPSEEK_'))}
        self.options = ['--output-root', str(self.out), '--historical-db', str(self.historical)]
        manifest = {}
        for phase in ('cold', 'follow', 'new-tag'):
            filename = self.scratch / (phase + '.jsonl')
            items = [{'id': f'{phase}-{n}', 'source': 'news', 'event_type': 'event',
                      'title': 'Acme', 'body': 'Acme opens a new factory.', 'tickers': ['ACME'],
                      'published_at': f'2026-11-{n+1:02d}T08:00:00+08:00'} for n in reversed(range(6 if phase == 'cold' else 2))]
            filename.write_text(''.join(json.dumps(r) + '\n' for r in items))
            manifest.update({r['id']: {'category': phase, 'expected_concept': 'Acme', 'expected_behavior': phase,
                                       'boundary': 'Company only', 'sample': True} for r in items})
            self.options.extend(['--' + phase, str(filename)])
        path = self.scratch / 'manifest.json'
        path.write_text(json.dumps(manifest))
        self.options.extend(['--manifest', str(path)])

    def cli(self, *args, env=None):
        return subprocess.run([sys.executable, str(RUNNER), *self.options, *args], cwd=self.scratch,
                              env=self.env if env is None else env, capture_output=True, text=True, timeout=30)

    def test_dry_run_is_read_only_without_credentials(self):
        before = set(self.scratch.rglob('*'))
        result = self.cli('--dry-run')
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        self.assertEqual(data['status'], 'dry_run')
        self.assertEqual(data['estimate']['input_messages'], 10)
        self.assertIsNone(data['estimate']['estimated_cost_usd'])
        self.assertEqual(set(self.scratch.rglob('*')), before)
        self.assertEqual(self.historical.read_bytes(), b'untouched marker')

    def test_missing_live_configuration_writes_only_blocked_artifacts(self):
        result = self.cli('--yes')
        self.assertNotEqual(result.returncode, 0)
        data = json.loads(result.stdout)
        self.assertEqual(data['status'], 'blocked')
        run = Path(data['run_dir'])
        self.assertEqual({p.name for p in run.iterdir()}, {
            'run_config.json', 'calls.jsonl', 'tool_calls.jsonl', 'ticket_materials.json', 'first_run.json',
            'tags.json', 'tickets.json', 'handoffs.jsonl', 'cost.json', 'REPORT.md',
            'snapshots.json', 'replay.json',
        })
        self.assertEqual((run / 'calls.jsonl').read_text(), '')
        self.assertTrue(all(p['status'] == 'not_run' and p['metrics'] is None
                            for p in json.loads((run / 'snapshots.json').read_text())))
        self.assertIn('LLM_API_KEY', (run / 'REPORT.md').read_text())
        self.assertEqual(self.historical.read_bytes(), b'untouched marker')

    def test_explicit_model_and_effort_mismatches_are_blocked(self):
        result = self.cli('--yes', env={**self.env, 'LLM_MODEL': 'other', 'LLM_REASONING_EFFORT': 'high'})
        data = json.loads(result.stdout)
        self.assertEqual(data['status'], 'blocked')
        self.assertTrue(any('LLM_MODEL' in reason for reason in data['blockers']))
        self.assertTrue(any('LLM_REASONING_EFFORT' in reason for reason in data['blockers']))

    def run_receipt_gap_fixture(self, *, omit_ready=False, duplicate_ready=False, omit_receipt=False, extra_receipt=False):
        from demo_superagent1 import pipeline
        from demo_superagent1.model import ModelAdapter, ModelResult
        from scripts import run_live

        approvals = {'decision': 'approve', 'research_body': 'Supports the company definition.',
                     'one_liner': 'Company', 'scope_hint': 'Company only', 'aliases': [],
                     'external_citations': [{'source_url': 'https://example.test/company', 'quote': 'Company definition'}]}

        def tag(_, message, index, *args):
            item = {'name': 'Acme', 'kind': 'entity', 'quote': 'Acme'}
            key = 'tags' if any(row['name'] == 'Acme' for row in index) else 'proposals'
            return ModelResult({key: [item]}, 'fake', 'test', 'tag', 0,
                               requests=[{'usage': {'input_tokens': 1}}])

        def ingest(db, item, model):
            result = ingest_original(db, item, model)
            if item['id'] == 'follow-0':
                if omit_ready:
                    db.conn.execute('DELETE FROM handoffs WHERE message_id=?', (item['id'],))
                if duplicate_ready:
                    db.conn.execute('''INSERT INTO handoffs(message_id,revision,event_id,payload_json,status,created_at)
                                       SELECT message_id,revision+1,'duplicate-ready',payload_json,status,created_at
                                       FROM handoffs WHERE message_id=?''', (item['id'],))
                db.conn.commit()
            return result

        def receive(db, event):
            result = receive_original(db, event)
            if db.one('SELECT message_id FROM handoffs WHERE event_id=?', (event,))[0] == 'follow-1':
                if omit_receipt and result['idempotent']:
                    db.conn.execute('DELETE FROM handoff_receipts WHERE event_id=?', (event,))
                if extra_receipt:
                    db.conn.execute("INSERT OR IGNORE INTO handoff_receipts VALUES ('orphan','follow-1',2,'now','accepted')")
                db.conn.commit()
            return result

        def route(_, proposal, message, routing):
            pending = routing.get('pending_query_results', [])
            action = {'action': 'attach', 'ticket_id': pending[0]['id']} if pending else {'action': 'new'}
            return ModelResult(action, 'fake', 'test', 'route', 0)

        def review(_, ticket, evidence, index, *args):
            assessments = [{'message_id': e['message_id'], 'applicability': 'applies', 'reason': 'Company mentioned'}
                           for e in evidence]
            return ModelResult({**approvals, 'message_assessments': assessments}, 'fake', 'test', 'review', 0)

        ingest_original, receive_original = pipeline.ingest_message, pipeline.receive_handoff
        output = StringIO()
        env = {**self.env, 'LLM_BASE_URL': 'http://127.0.0.1:1/v1', 'DEEPSEEK_BASE_URL': 'http://127.0.0.1:1',
               'LLM_API_KEY': 'mock-model-token', 'DEEPSEEK_API_KEY': 'mock-tool-token'}
        with patch.dict(os.environ, env, clear=True), redirect_stdout(output), \
                patch.object(ModelAdapter, 'tag', new=tag), patch.object(ModelAdapter, 'plan_proposal', new=route), \
                patch.object(ModelAdapter, 'review', new=review), patch.object(pipeline, 'ingest_message', new=ingest), \
                patch.object(pipeline, 'receive_handoff', new=receive), \
                patch('demo_superagent1.tools.deepseek_fetch', return_value={'content': 'Company definition'}):
            runner_code = run_live.main([*self.options, '--historical-db', str(self.scratch / 'missing.sqlite'), '--yes'])
        config = json.loads(output.getvalue())
        folder = Path(config['run_dir'])
        acceptance = folder / 'first_run.json'
        return runner_code, config, (json.loads(acceptance.read_text()) if acceptance.exists() else {'status': 'not_recorded'}), folder

    def test_normal_entry_detects_missing_ready_from_final_sqlite_state(self):
        code, config, first_run, folder = self.run_receipt_gap_fixture(omit_ready=True)
        self.assertEqual(code, 0, config)
        self.assertEqual(json.loads((folder / 'replay.json').read_text())['receipt_count'], 9)
        self.assertEqual(first_run['status'], 'failed')
        self.assertEqual(first_run['missing_ready_message_ids'], ['follow-0'])
        self.assertEqual(first_run['expected_handoff_count'], 10)
        self.assertEqual(first_run['receipt_count'], 9)

    def test_normal_entry_rejects_two_ready_events_for_one_message(self):
        _, config, first_run, _ = self.run_receipt_gap_fixture(duplicate_ready=True)
        self.assertEqual(config['status'], 'executed')
        self.assertEqual(first_run['status'], 'failed')
        self.assertEqual(first_run['duplicate_ready_message_ids'], ['follow-0'])
        self.assertEqual(first_run['duplicate_receipt_message_ids'], ['follow-0'])

    def test_normal_entry_detects_missing_and_extra_sqlite_receipts_at_same_total(self):
        code, config, first_run, folder = self.run_receipt_gap_fixture(omit_receipt=True, extra_receipt=True)
        self.assertEqual(code, 1, config)
        self.assertEqual(first_run['status'], 'failed')
        self.assertEqual(first_run['missing_receipt_message_ids'], ['follow-1'])
        self.assertEqual(first_run['unexpected_receipt_event_ids'], ['orphan'])
        self.assertEqual(first_run['receipt_count'], 10)

    def test_zero_ready_leaves_idempotency_unproven(self):
        from demo_superagent1.db import Database
        from demo_superagent1.pipeline import receive_handoff
        from scripts.live_evidence import replay_handoffs

        db = Database(':memory:')
        self.addCleanup(db.close)
        self.assertEqual(replay_handoffs(db, receive_handoff, []), {
            'status': 'not_proven', 'ready': [], 'non_ready': [], 'receipt_count': 0,
        })

    def test_loopback_mock_executes_three_phases_and_replays_only_ready(self):
        fixture = self.scratch / 'history.sqlite'
        with closing(sqlite3.connect(fixture)) as conn, conn:
            conn.execute('CREATE TABLE sentinel (value TEXT)')
            conn.execute("INSERT INTO sentinel VALUES ('historical')")
        before = fixture.read_bytes()
        new_tag = self.scratch / 'new-tag.jsonl'
        new_tag.write_text(new_tag.read_text().replace('Acme', 'Beta'))
        events = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                events.append((self.path, request))
                if self.path == '/v1/tools/fetch':
                    response = {'content': 'Acme and Beta are independently researched companies.'}
                elif self.path == '/v1/tools/search':
                    response = {'results': [{'url': 'https://example.com/definitions', 'summary': 'Company definitions'}]}
                else:
                    context = json.loads(request['input'][0]['content'].split('Input data:\n', 1)[1])
                    if 'ticket' in context:
                        response = {'decision': 'approve' if context['ticket']['proposed_name'] == 'Acme' else 'reject',
                                    'kind': context['ticket']['kind'], 'research_body': 'External definition with clear boundary.', 'one_liner': 'Company',
                                    'scope_hint': 'Only the company', 'aliases': [],
                                    'message_assessments': [
                                        {'message_id': mid, 'applicability': 'applies' if context['ticket']['proposed_name'] == 'Acme' else 'does_not_apply',
                                         'reason': 'Reviewed company evidence'}
                                        for mid in dict.fromkeys(row['message_id'] for row in context['evidence'])],
                                    'external_citations': [
                                        {'source_url': 'https://example.com/definitions',
                                         'quote': 'Acme and Beta are independently researched companies.', 'source_type': 'authority'}]}
                    elif 'proposal' in context:
                        matches = context['pending_query_results']
                        response = {'action': 'attach', 'ticket_id': matches[0]['id']} if matches else {'action': 'new'}
                    else:
                        name = context['message']['title']
                        item = {'name': name, 'kind': 'entity', 'quote': name, 'why': 'exact mention'}
                        known = any(row['name'] == name for row in context['full_tag_index'])
                        response = {'tags': [item] if known else [], 'proposals': [] if known else [item]}
                    output = [{'type': 'message', 'content': [{'type': 'output_text', 'text': json.dumps(response)}]}]
                    if 'ticket' in context and len(request['input']) == 1:
                        output = [{'type': 'function_call', 'name': 'web_search', 'call_id': 'search-1',
                                   'arguments': json.dumps({'query': context['ticket']['proposed_name']})}]
                    response = {'model': request['model'], 'output': output,
                                'mock_echo': self.headers['Authorization'],
                                'usage': {'input_tokens': 10, 'output_tokens': 5, 'input_tokens_details': {'cached_tokens': 2}}}
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps(response).encode())

            def log_message(self, *_):
                pass

        with HTTPServer(('127.0.0.1', 0), Handler) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                address = f'http://127.0.0.1:{server.server_port}'
                result = self.cli('--yes', '--historical-db', str(fixture), env={**self.env,
                                  'LLM_MODEL': 'gpt-6.2-sol',
                                  'LLM_BASE_URL': address + '/v1', 'LLM_API_KEY': 'mock-llm-secret',
                                  'DEEPSEEK_BASE_URL': address, 'DEEPSEEK_API_KEY': 'mock-ds-secret'})
            finally:
                server.shutdown()
                worker.join()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = Path(json.loads(result.stdout)['run_dir'])
        config = json.loads((output / 'run_config.json').read_text())
        self.assertEqual(config['provenance'], 'local_mock')
        self.assertEqual(config['model'], 'gpt-6.2sol')
        self.assertEqual(config['provider_model'], 'gpt-6.2-sol')
        self.assertTrue(all(req['model'] == 'gpt-6.2-sol' for path, req in events if path == '/v1/responses'))
        self.assertEqual(fixture.read_bytes(), before)
        with closing(sqlite3.connect(output / config['historical_snapshot'])) as conn:
            self.assertEqual(conn.execute('SELECT value FROM sentinel').fetchone(), ('historical',))
        self.assertTrue(all('expected_behavior' not in json.dumps(req) for _, req in events))
        self.assertTrue(all(req['reasoning']['effort'] == 'low' for path, req in events if path == '/v1/responses'))
        replay = json.loads((output / 'replay.json').read_text())
        self.assertEqual(replay['status'], 'passed')
        self.assertEqual(len(replay['ready']), 8)
        self.assertEqual(len(replay['non_ready']), 2)
        self.assertEqual(replay['receipt_count'], 8)
        snapshots = json.loads((output / 'snapshots.json').read_text())
        self.assertEqual([s['metrics']['messages'] for s in snapshots], [6, 8, 10])
        self.assertTrue(all(len(m['stages']) == 7 for s in snapshots for m in s['messages']))
        materials = json.loads((output / 'ticket_materials.json').read_text())
        self.assertEqual(materials['material_count'], 2)
        self.assertFalse((output / 'citation_audit.json').exists())
        self.assertTrue(all('verified' not in row for t in materials['tickets'] for row in t['materials']))
        first_run = json.loads((output / 'first_run.json').read_text())
        self.assertEqual(first_run['status'], 'passed')
        self.assertEqual(first_run['disposition_counts'], {'handed_off': 8, 'no_effective_tags': 2})
        self.assertEqual(first_run['business_reject_ticket_count'], 1)
        call_rows = [json.loads(line) for line in (output / 'calls.jsonl').read_text().splitlines()]
        self.assertEqual(len(call_rows), sum(path == '/v1/responses' for path, _ in events))
        cost = json.loads((output / 'cost.json').read_text())
        self.assertEqual(cost['actual']['total']['input_tokens'], len(call_rows) * 10)
        self.assertEqual(cost['actual']['total']['cached_input_tokens'], len(call_rows) * 2)
        self.assertEqual(cost['tools']['web_search'], {'success': 2, 'failed': 0})
        self.assertEqual(cost['tools']['web_fetch'], {'success': 0, 'failed': 0})
        self.assertFalse(any(path == '/v1/tools/fetch' for path, _ in events))
        self.assertEqual(snapshots[0]['input_ids'], [f'cold-{i}' for i in range(6)])
        report = (output / 'REPORT.md').read_text()
        rubric = report.split('## 样本质量 Rubric', 1)[1].split('## 工单研究材料', 1)[0]
        for snapshot in snapshots:
            for mid in snapshot['input_ids']:
                self.assertEqual(rubric.count(f'| {mid} |'), 1)
        initial = next(req for path, req in events if path == '/v1/responses')
        context = json.loads(initial['input'][0]['content'].split('Input data:\n', 1)[1])
        self.assertEqual(context['message']['tickers'], ['ACME'])
        for path in output.iterdir():
            self.assertNotIn(b'mock-llm-secret', path.read_bytes())
            self.assertNotIn(b'mock-ds-secret', path.read_bytes())


if __name__ == '__main__':
    unittest.main()
