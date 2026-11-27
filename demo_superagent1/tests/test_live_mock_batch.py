"""Full fixture batch through the CLI and loopback model/research APIs."""
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from scripts import run_live


class FullMockBatchTests(unittest.TestCase):
    def test_normal_runner_reconciles_all_36_messages(self):
        self.run_batch()

    def test_explicit_recovery_uses_backup_and_records_delta(self):
        self.run_batch(recover=True)

    def run_batch(self, *, recover=False):
        from demo_superagent1.db import Database
        from demo_superagent1.pipeline import receive_handoff
        from scripts import live_evidence

        endpoints = []
        recovery_message = 'sim-a-09'
        fault = recover
        rejected = 'Acme Secondary Classification'
        source_url = 'https://example.test/research'
        quote = 'Fixture research fragment.'

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                endpoints.append(self.path)
                if self.path == '/v1/tools/search':
                    result = {'results': [{'url': source_url, 'summary': quote}]}
                elif self.path == '/v1/tools/fetch':
                    result = {'content': quote}
                else:
                    context = json.loads(request['input'][0]['content'].split('Input data:\n', 1)[1])
                    history = len(request['input'])
                    if 'ticket' in context:
                        name = context['ticket']['proposed_name']
                        approve = name != rejected
                        response = {'decision': 'approve' if approve else 'reject',
                                    'kind': context['ticket']['kind'], 'research_body': 'Mock evidence supports this tag.' if approve else 'The proposed secondary classification is out of scope.',
                                    'one_liner': 'Mock concept', 'scope_hint': 'Within the synthetic fixture', 'aliases': [],
                                    'external_citations': [{'source_url': source_url, 'quote': quote}],
                                    'message_assessments': [
                                        {'message_id': mid, 'applicability': 'applies' if approve else 'does_not_apply',
                                         'reason': 'Fixture message assessed'}
                                        for mid in dict.fromkeys(e['message_id'] for e in context['evidence'])]}
                    elif 'proposal' in context:
                        response = {'action': 'attach', 'ticket_id': 'missing-ticket'} if (
                            fault and context['message']['id'] == recovery_message) else {'action': 'new'}
                    else:
                        message = context['message']
                        title = message['title']
                        proposals = [{'name': title, 'kind': 'theme', 'quote': title}]
                        if message['id'] == 'sim-a-09':
                            proposals = [{'name': '美国联邦财政', 'kind': 'entity', 'quote': 'federal cash receipts and outlays'},
                                         {'name': '财政赤字', 'kind': 'theme', 'quote': 'federal budget deficit'}]
                        elif message['id'] == 'sim-a-10':
                            proposals = [{'name': 'TIPS Real Yield', 'kind': 'asset', 'quote': '10-year TIPS real yield'}]
                        if message['id'] == 'sim-a-01':
                            proposals.append({'name': rejected, 'kind': 'theme', 'quote': title})
                        response = {'tags': [], 'proposals': proposals}
                    if 'ticket' in context and history in (1, 3):
                        name, args = ('web_search', {'query': context['ticket']['proposed_name']}) if history == 1 \
                            else ('web_fetch', {'url': source_url})
                        output = [{'type': 'function_call', 'name': name, 'call_id': name, 'arguments': json.dumps(args)}]
                    else:
                        output = [{'type': 'message', 'content': [{'type': 'output_text', 'text': json.dumps(response)}]}]
                    result = {'model': request['model'], 'output': output,
                              'usage': {'input_tokens': 10, 'output_tokens': 5, 'input_tokens_details': {'cached_tokens': 2}}}
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps(result).encode())

            def log_message(self, *_):
                pass

        with TemporaryDirectory() as root_dir, HTTPServer(('127.0.0.1', 0), Handler) as server:
            root = Path(root_dir)
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                endpoint = f'http://127.0.0.1:{server.server_port}'
                env = {key: value for key, value in os.environ.items() if not key.startswith(('LLM_', 'DEEPSEEK_'))}
                env.update(LLM_BASE_URL=endpoint + '/v1', DEEPSEEK_BASE_URL=endpoint, LLM_MODEL=run_live.MODEL,
                           LLM_API='openai-responses', LLM_REASONING_EFFORT='low',
                           LLM_API_KEY='mock-model', DEEPSEEK_API_KEY='mock-tools')
                result = subprocess.run([sys.executable, '-B', str(run_live.ROOT / 'scripts' / 'run_live.py'), '--yes',
                                         '--output-root', str(root / 'out'), '--historical-db', str(root / 'absent.sqlite')],
                                        capture_output=True, text=True, env=env, timeout=30)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                path = Path(json.loads(result.stdout)['run_dir'])
                if recover:
                    fault = False
                    source, target = path / 'run.sqlite', root / 'recovery.sqlite'
                    original = source.read_bytes()
                    live_evidence.backup_history(source, target)
                    commands = ('recover', 'review --retry-failed')
                    executed, outputs = [], []
                    for command in commands:
                        args = [sys.executable, '-B', '-m', 'demo_superagent1.cli', '--db', str(target),
                                '--mode', 'live', *command.split()]
                        process = subprocess.run(args, cwd=run_live.ROOT, env=env, capture_output=True, text=True, timeout=30)
                        self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
                        executed.append({'command': command, 'exit': process.returncode})
                        outputs.append(json.loads(process.stdout))
                    with closing(Database(target)) as db, closing(Database(source)) as first_db:
                        before = live_evidence.read_receipts(db)
                        ready = live_evidence.read_handoffs(db)
                        missing_event = next((row for row in ready if row['message_id'] == recovery_message), {})
                        self.assertEqual(missing_event.get('status'), 'ready', [o for o in outputs[0] if o and o.get('message_id') == recovery_message] + outputs[1])
                        self.assertFalse(receive_handoff(db, missing_event['event_id'])['idempotent'])
                        after_first = live_evidence.read_receipts(db)
                        self.assertTrue(receive_handoff(db, missing_event['event_id'])['idempotent'])
                        self.assertEqual(live_evidence.read_receipts(db), after_first)
                        self.assertEqual((len(before), len(after_first)), (35, 36))
                        self.assertEqual(len(receive_ids := {row['message_id'] for row in after_first}), 36)
                        self.assertIn(recovery_message, receive_ids)
                        previous_calls, _ = live_evidence.model_evidence(first_db, {})
                        later_calls, later_tools = live_evidence.model_evidence(db, {})
                        previous_ids = {row['model_run_id'] for row in previous_calls}
                        extra_calls = [row for row in later_calls if row['model_run_id'] not in previous_ids]
                        extra_tools = [row for row in later_tools if row['model_run_id'] not in previous_ids]
                    self.assertEqual(source.read_bytes(), original)
                    first = json.loads((path / 'first_run.json').read_text())
                    self.assertEqual(first['status'], 'failed')
                    self.assertEqual(first['receipt_count'], 35)
                    row = next(row for row in first['messages'] if row['id'] == recovery_message)
                    self.assertEqual(row['disposition'], 'routing_semantic_failure')
                    metrics = live_evidence.usage_metrics(extra_calls, lambda *_: None)['total']
                    self.assertTrue(metrics['request_count'])
                    self.assertIsNone(metrics['estimated_cost_usd'])
                    print(json.dumps({'first_run_status': first['status'], 'recovered_message': recovery_message,
                                      'commands': executed, 'receipts_before': len(before), 'receipts_after': len(after_first),
                                      'additional_model': metrics, 'additional_tools': live_evidence.tool_metrics(extra_tools)},
                                     ensure_ascii=False, sort_keys=True))
                    return
            finally:
                server.shutdown()
                thread.join()
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            config = json.loads(result.stdout)
            self.assertEqual(config['provenance'], 'local_mock')
            self.assertEqual(config['first_run_status'], 'passed')
            path = Path(config['run_dir'])

            def load(file):
                return json.loads((path / file).read_text())

            first = load('first_run.json')
            self.assertEqual(first['message_count'], 36)
            self.assertEqual(first['disposition_counts'], {'handed_off': 36})
            self.assertEqual(first['expected_handoff_count'], first['ready_count'])
            self.assertEqual(first['receipt_count'], 36)
            self.assertEqual(first['business_reject_ticket_count'], 1)
            self.assertEqual(first['technical_failure_count'], 0)
            snapshots = load('snapshots.json')
            self.assertEqual([row['metrics']['messages'] for row in snapshots], [6, 24, 36])
            replay = load('replay.json')
            self.assertEqual(replay['status'], 'passed')
            self.assertEqual(len(replay['ready']), 36)
            self.assertTrue(all(row['first']['idempotent'] is False and row['replay']['idempotent'] is True for row in replay['ready']))
            with closing(sqlite3.connect(path / 'run.sqlite')) as db:
                receipts = dict(db.execute("SELECT message_id,count(*) FROM handoff_receipts WHERE result='accepted' GROUP BY message_id"))
                self.assertEqual(receipts, {row['id']: 1 for row in first['messages']})
                concepts = db.execute('''SELECT m.message_id, t.name, t.kind FROM message_tags m
                    JOIN tags t ON t.name=m.tag_name WHERE m.message_id IN ('sim-a-09', 'sim-a-10')''')
                self.assertEqual(set(concepts), {('sim-a-09', '美国联邦财政', 'entity'),
                                                  ('sim-a-09', '财政赤字', 'theme'),
                                                  ('sim-a-10', 'TIPS Real Yield', 'asset')})
            materials = load('ticket_materials.json')
            self.assertEqual(materials['material_count'], 38)
            self.assertEqual(load('cost.json')['tools'], {
                'web_search': {'success': 38, 'failed': 0}, 'web_fetch': {'success': 38, 'failed': 0}})
            config = load('run_config.json')
            self.assertEqual(config['errors'], [])
            self.assertEqual(endpoints.count('/v1/tools/search'), 38)
            self.assertEqual(endpoints.count('/v1/tools/fetch'), 38)
            report = (path / 'REPORT.md').read_text()
            for mid in ('sim-a-09', 'sim-a-10'):
                rubric = report.split('## 样本质量 Rubric', 1)[1]
                line = next(line for line in rubric.splitlines() if line.startswith(f'| {mid} |'))
                cells = line.strip('| ').split(' | ')
                self.assertEqual(cells[7], '通过')
                checks = json.loads(cells[8])
                self.assertEqual(len(checks), 2 if mid == 'sim-a-09' else 1)
                self.assertTrue(all(check['matched'] for check in checks))
            print(json.dumps({'fixture_sizes': [len(row['input_ids']) for row in snapshots],
                              'model_http_requests': endpoints.count('/v1/responses'),
                              'first_run': first['disposition_counts'], 'ready': first['ready_count'],
                              'accepted_receipts': len(receipts), 'business_reject_tickets': first['business_reject_ticket_count'],
                              'materials': materials['material_count'], 'tool_calls': load('cost.json')['tools']},
                             ensure_ascii=False, sort_keys=True))
