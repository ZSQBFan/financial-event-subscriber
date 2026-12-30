from contextlib import closing, redirect_stderr, redirect_stdout
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import approve_article, article, existing, path, seed_object
from demo_superagent1.tests.test_chain_acceptance import ConfirmingModel, result
from demo_superagent1.tests.test_inspection_pipeline import chat_reply, chat_tool, create_catalog_object
from scripts.sa1_replay import main


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.messages = self.directory / 'messages.jsonl'
        self.manifest = self.directory / 'manifest.json'
        self.output = self.directory / 'run'
        self.rows = [dict(message_id=mid, source='A', title='Copper', body='Copper',
                          published_at=stamp, expected_concept='PRIVATE-GOLD')
                     for mid, stamp in [('later', '2026-01-02'), ('earlier', '2026-01-01'),
                                        ('last', '2026-01-03')]]
        self.write_input()

    def write_input(self):
        self.messages.write_text(''.join(json.dumps(row) + '\n' for row in self.rows))

    @staticmethod
    def env(overrides=None):
        env = {key: value for key, value in os.environ.items() if not key.startswith(('LLM_', 'DEEPSEEK_'))}
        env.update(overrides or {})
        return env

    def cli(self, *args, env=None):
        return subprocess.run([sys.executable, '-B', '-m', 'scripts.sa1_replay', *args,
                               '--messages', str(self.messages)], env=self.env(env), text=True, capture_output=True)

    def test_replay_command_overrides_environment_and_reports_defaults(self):
        env = {'LLM_TAGGER_CONCURRENCY': '2', 'LLM_REVIEW_CONCURRENCY': '3',
               'LLM_TOOL_CONCURRENCY': '5', 'LLM_MAX_RE_REVIEWS': '1'}
        for name, flags, expected in (
            ('defaults', (), (4, 4, 8, 2, 4, 0.1)),
            ('environment', (), (2, 3, 5, 1, 4, 0.1)),
            ('explicit', ('--taggers', '1', '--reviewers', '2', '--tool-concurrency', '3',
                          '--max-re-reviews', '0', '--delivery-attempts', '2', '--poll-interval', '0.02'),
             (1, 2, 3, 0, 2, 0.02)),
        ):
            with self.subTest(name=name):
                result = self.cli('replay', '--output', str(self.directory / name), *flags,
                                  env=None if name == 'defaults' else env)
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                report = json.loads(result.stdout)
                self.assertEqual(tuple(report[key] for key in ('taggers', 'reviewers', 'tool_concurrency',
                                 'max_re_reviews', 'delivery_attempts', 'poll_interval')), expected)

    def test_replay_defaults_to_unordered_processing_and_allows_batch_ordering(self):
        stats = {key: 0 for key in ('intake_failed', 'review_failed', 'delivery_failed')}
        for name, flags, expected in (
            ('default', (), False),
            ('ordered', ('--batch-ordered',), True),
        ):
            with self.subTest(name=name):
                output = self.directory / name
                with patch.object(sys, 'argv', ['sa1_replay', 'replay', '--output', str(output),
                                                '--messages', str(self.messages), *flags]), \
                        patch('scripts.sa1_replay.run_pipeline', return_value=stats) as run, \
                        redirect_stdout(StringIO()):
                    self.assertEqual(main(), 0)

                self.assertEqual(run.call_args.kwargs['batch_ordered'], expected)
                summary = json.loads((output / 'run-manifest.json').read_text())
                self.assertEqual(summary['batch_ordered'], expected)

    def test_pipeline_cli_flags_override_environment_before_conversion(self):
        env = dict.fromkeys(('LLM_TAGGER_CONCURRENCY', 'LLM_REVIEW_CONCURRENCY',
                             'LLM_TOOL_CONCURRENCY', 'LLM_MAX_RE_REVIEWS'), 'invalid')
        result = subprocess.run([sys.executable, '-B', '-m', 'demo_superagent1.cli',
                                 '--db', str(self.directory / 'source.sqlite'), '--tool-concurrency', '1',
                                 'pipeline', '--sink-db', str(self.directory / 'sink.sqlite'),
                                 '--taggers', '1', '--reviewers', '1', '--max-re-reviews', '0'],
                                env=self.env(env), text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)

    def test_inspect_derives_size_and_honors_manifest_batch_order(self):
        self.manifest.write_text(json.dumps({'message_count': 3, 'batch_count': 2,
                                            'batches': [{'ids': ['later']}, {'ids': ['earlier', 'last']}]}))
        result = self.cli('inspect', '--manifest', str(self.manifest))
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = json.loads(result.stdout)
        self.assertEqual(summary['message_count'], len(self.rows))
        self.assertEqual(summary['batch_sizes'], [1, 2])
        self.assertEqual(summary['input_sha256'], hashlib.sha256(self.messages.read_bytes()).hexdigest())
        self.assertFalse(self.output.exists())

    def test_inspect_reads_appended_message_after_manifest_update(self):
        cases = {row['message_id']: {'synthetic': True} for row in self.rows}
        self.manifest.write_text(json.dumps(cases))
        flags = ('inspect', '--manifest', str(self.manifest), '--batch-size', '2')
        initial = self.cli(*flags)
        self.assertEqual(initial.returncode, 0, initial.stderr)
        self.assertEqual(json.loads(initial.stdout)['batch_sizes'], [2, 1])

        self.rows.append(dict(self.rows[-1], message_id='appended'))
        self.write_input()
        stale = self.cli(*flags)
        self.assertNotEqual(stale.returncode, 0)
        self.assertIn('manifest message IDs', stale.stderr)

        cases['appended'] = {'synthetic': True}
        self.manifest.write_text(json.dumps(cases))
        updated = self.cli(*flags)
        self.assertEqual(updated.returncode, 0, updated.stderr)
        summary = json.loads(updated.stdout)
        self.assertEqual(summary['message_count'], len(self.rows))
        self.assertEqual(summary['batch_sizes'], [2, 2])

    def test_inspect_rejects_duplicate_ids(self):
        self.rows.append(self.rows[0])
        self.write_input()
        result = self.cli('inspect')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('duplicate message ID', result.stderr)

    def test_inspect_rejects_batch_order_mismatch(self):
        self.manifest.write_text(json.dumps({'batches': [{'ids': ['last', 'earlier', 'later']}]}))
        result = self.cli('inspect', '--manifest', str(self.manifest))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('input order', result.stderr)

    def test_inspect_rejects_stale_manifest_count(self):
        self.manifest.write_text(json.dumps({'message_count': 4, 'batches': [{'ids': ['later', 'earlier', 'last']}]}))
        result = self.cli('inspect', '--manifest', str(self.manifest))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('message_count', result.stderr)

    def test_fake_replay_stores_original_and_delivers_object_handoffs(self):
        self.manifest.write_text(json.dumps({row['message_id']: {'category': 'related'} for row in self.rows}))
        catalogue = self.directory / 'catalogue.json'
        catalogue.write_text(json.dumps([{'name': 'Metals', 'scope': 'Metals'},
                                         {'name': 'Copper', 'scope': 'Copper', 'parents': ['Metals']}]))
        argv = ['sa1_replay', 'replay', '--messages', str(self.messages), '--manifest', str(self.manifest),
                '--batch-size', '2', '--catalogue', str(catalogue), '--output', str(self.output)]

        def review_article(model, ticket, message, context, previous_result=None):
            # A deterministic fake Tagger finds Copper; explicitly stub the
            # new AW applicability judgment, leaving intake/commit/delivery real.
            self.assertEqual(ticket.message_id, message['id'])
            self.assertEqual(context['path']['nodes'][0]['quote'], 'Copper')
            return ModelResult(approve_article(message), 'fake', model.model, 'replay AW fixture', 0)

        with patch.dict(os.environ, self.env(), clear=True), patch.object(sys, 'argv', argv), \
                patch.object(ModelAdapter, 'review_aw', autospec=True, side_effect=review_article) as aw, \
                redirect_stdout(StringIO()):
            self.assertEqual(main(), 0)
            self.assertEqual(aw.call_count, len(self.rows))
        summary = json.loads((self.output / 'run-manifest.json').read_text())
        self.assertEqual(summary['taxonomy'], 'hierarchical')
        self.assertEqual((summary['taggers'], summary['reviewers']), (4, 4))
        self.assertEqual(summary['batch_sizes'], [2, 1])
        self.assertEqual(summary['formally_tagged'], len(self.rows))
        self.assertEqual((summary['tag_path_count'], summary['multi_node_tag_path_count']), (len(self.rows), 0))
        self.assertEqual(summary['input_sha256'], hashlib.sha256(self.messages.read_bytes()).hexdigest())
        normalized = [json.loads(line) for line in (self.output / 'messages.jsonl').read_text().splitlines()]
        self.assertEqual([r['id'] for r in normalized], [r['message_id'] for r in self.rows])
        self.assertNotIn('expected_concept', normalized[0])
        with closing(sqlite3.connect(self.output / 'sa1.sqlite')) as db:
            self.assertEqual(db.execute('SELECT ticket_type,state FROM dual_tickets').fetchall(),
                             [('TAGGER_AW', 'COMMITTED')] * len(self.rows))
            self.assertEqual(db.execute('SELECT count(*) FROM tickets').fetchone()[0], 0)
        with closing(sqlite3.connect(self.output / 'sink.sqlite')) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM consumed_handoffs').fetchone()[0], len(self.rows))

    def test_replay_limits_messages_and_truncates_last_batch(self):
        self.manifest.write_text(json.dumps({'message_count': 3, 'batch_count': 2,
                                            'batches': [{'ids': ['later']}, {'ids': ['earlier', 'last']}]}))
        flags = ('--manifest', str(self.manifest), '--limit', '2')
        inspected = self.cli('inspect', *flags)
        self.assertEqual(inspected.returncode, 0, inspected.stderr)
        expected = json.loads(inspected.stdout)
        self.assertEqual(expected['message_count'], 2)
        self.assertEqual(expected['source_message_count'], len(self.rows))
        self.assertEqual(expected['message_limit'], 2)
        self.assertEqual(expected['batch_sizes'], [1, 1])
        self.assertEqual(expected['input_sha256'], hashlib.sha256(self.messages.read_bytes()).hexdigest())
        result = self.cli('replay', *flags, '--output', str(self.output))
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        summary = json.loads((self.output / 'run-manifest.json').read_text())
        self.assertEqual({key: summary[key] for key in expected}, expected)
        normalized = (self.output / 'messages.jsonl').read_bytes()
        self.assertEqual(expected['ordered_normalized_sha256'], hashlib.sha256(normalized).hexdigest())
        self.assertEqual([json.loads(row)['id'] for row in normalized.splitlines()], ['later', 'earlier'])
        with closing(sqlite3.connect(self.output / 'sa1.sqlite')) as db:
            self.assertEqual(db.execute('SELECT id FROM messages ORDER BY id').fetchall(),
                             [('earlier',), ('later',)])

    def test_pipeline_retry_failed_resumes_only_failed_typed_work_and_delivers_once(self):
        source, sink = self.directory / 'retry.sqlite', self.directory / 'retry-sink.sqlite'
        with closing(Database(source)) as db:
            chip, rack, power = [seed_object(db, name) for name in ('Chip', 'Rack', 'Power')]
            attempts, deliveries = [], []

            def router(request, message, routing, tool):
                attempts.append((message['id'], request['quote']))
                return result(error='one-shot CW Router failure') if len(attempts) == 1 else result({'action': 'new'})

            def deliver(payload):
                deliveries.append(payload['message_id'])
                return sqlite_delivery(sink, payload)

            model = ConfirmingModel({'P': [path(existing(chip, 'Chip')), path(existing(rack, 'Rack'))],
                                     'Q': [path(existing(power, 'Power'))]},
                                    needs_child=lambda mid, quote: quote == 'Rack', router=router)
            for message in (article('P', 'Chip', 'Rack'), article('Q', 'Power')):
                enqueue(db, message)
            before = run_pipeline(db, model, deliver, poll_interval=.001)
            self.assertEqual((before['dual_ticket_failed_rows'], before['delivered']), (2, 1), before)
            self.assertEqual(deliveries, ['Q'])
            self.assertEqual(attempts, [('P', 'Rack')])
            chip_path, = load_paths(db, 'P')
            self.assertEqual(chip_path['nodes'][0]['object_id'], chip)
            child = db.one("SELECT ticket_id,state FROM dual_tickets WHERE worker_role='CW'")
            self.assertEqual(child['state'], 'FAILED')

            with patch.object(model, 'tag', wraps=model.tag) as tagger, \
                    patch.object(model, 'review_aw', wraps=model.review_aw) as article_worker:
                retry = run_pipeline(db, model, deliver, poll_interval=.001, retry_failed=True)
                tagger.assert_not_called()
            self.assertEqual(attempts, [('P', 'Rack'), ('P', 'Rack')], retry)
            self.assertEqual((retry['dual_ticket_failed_rows'], retry['delivered']), (0, 1), retry)
            self.assertEqual({(call.args[0].message_id, call.args[2]['path']['nodes'][-1]['quote'])
                              for call in article_worker.call_args_list}, {('P', 'Rack')})
            self.assertEqual(deliveries, ['Q', 'P'])
            self.assertEqual(tuple(db.one("SELECT ticket_id,state FROM dual_tickets WHERE worker_role='CW'")),
                             (child['ticket_id'], 'PROVISIONAL_SNAPSHOT'))
            saved = load_paths(db, 'P')
            self.assertIn(chip_path, saved)
            self.assertCountEqual([node['object_id'] for row in saved for node in row['nodes']], [chip, rack])
            self.assertEqual(run_pipeline(db, model, deliver, poll_interval=.001, retry_failed=True)['delivery_attempts'], 0)
            with closing(sqlite3.connect(sink)) as consumer:
                self.assertEqual(consumer.execute('SELECT count(*) FROM consumed_handoffs').fetchone()[0], 2)

    def test_inspect_limit_above_pack_size_keeps_all_messages(self):
        result = self.cli('inspect', '--batch-size', '2', '--limit', '100')
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = json.loads(result.stdout)
        self.assertEqual(summary['message_count'], len(self.rows))
        self.assertEqual(summary['batch_sizes'], [2, 1])

    def test_inspect_limit_still_checks_full_manifest(self):
        self.manifest.write_text(json.dumps({'batches': [{'ids': ['later', 'last', 'earlier']}]}))
        result = self.cli('inspect', '--manifest', str(self.manifest), '--limit', '1')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('input order', result.stderr)

    def test_live_replay_preflight_leaves_output_absent(self):
        result = self.cli('replay', '--mode', 'live', '--output', str(self.output))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('LLM_MODEL', result.stderr)
        self.assertFalse(self.output.exists())

    def test_anthropic_metadata_without_output_limit_fails_before_creating_replay(self):
        env = self.env({'LLM_BASE_URL': 'https://model.example.test', 'LLM_API_KEY': 'fixture-key',
                        'LLM_MODEL': 'haiku', 'LLM_TAGGER_API': 'anthropic-messages'})
        argv = ['sa1_replay', 'replay', '--mode', 'live', '--messages', str(self.messages),
                '--output', str(self.output)]
        with patch.dict(os.environ, env, clear=True), patch('sys.argv', argv), \
                patch('urllib.request.urlopen', return_value=StringIO('{"id": "haiku"}')) as http, \
                self.assertRaises(SystemExit) as failed:
            with redirect_stderr(StringIO()) as stderr:
                main()
        self.assertEqual(failed.exception.code, 1)
        self.assertIn('no positive integer max_tokens', stderr.getvalue())
        self.assertIn('--tagger-max-output-tokens', stderr.getvalue())
        self.assertNotIn('fixture-key', stderr.getvalue())
        self.assertFalse(self.output.exists())
        http.assert_called_once()
        self.assertEqual(http.call_args.args[0].get_method(), 'GET')

    def test_live_replay_resolves_stage_settings_and_records_actual_calls(self):
        env = self.env({'LLM_BASE_URL': 'https://model.example.test/v1', 'LLM_API_KEY': 'fixture-key',
                        'LLM_TAGGER_API_KEY': 'haiku-key', 'LLM_TAGGER_MODEL': 'haiku',
                        'LLM_ROUTER_MODEL': 'flash', 'LLM_ROUTER_API': 'invalid-but-overridden',
                        'LLM_WORKER_REASONING_EFFORT': 'high', 'LLM_WORKER_MAX_OUTPUT_TOKENS': '2048'})
        argv = ['sa1_replay', 'replay', '--mode', 'live', '--messages', str(self.messages),
                '--output', str(self.output), '--limit', '1', '--tagger-api', 'anthropic-messages',
                '--router-api', 'openai-chat', '--router-max-output-tokens', '1024',
                '--router-chat-output-token-field', 'max_tokens', '--worker-model', 'haiku']
        replies = iter((
            ('messages', 'haiku', 'low', 'tagger'),
            ('chat/completions', 'flash', 'low', 'cw_search'),
            ('chat/completions', 'flash', 'low', 'cw_route'),
            ('responses', 'haiku', 'high', 'cw_evidence'),
            ('responses', 'haiku', 'high', 'cw_worker'),
            ('responses', 'haiku', 'high', 'aw_worker'),
        ))

        def respond(url, key, body, *, headers=None):
            endpoint, model, effort, step = next(replies)
            self.assertEqual(url, env['LLM_BASE_URL'] + '/' + endpoint)
            self.assertEqual(body['model'], model)
            if endpoint == 'messages':
                self.assertEqual(key, 'haiku-key')
                self.assertEqual(headers['x-api-key'], 'haiku-key')
                self.assertEqual(body['output_config']['effort'], effort)
                self.assertEqual(body['max_tokens'], 128000)
                text = json.dumps({'paths': [{'why': 'The source discusses copper.', 'nodes': [
                    {'name': 'Copper', 'quote': 'Copper', 'scope_hint': 'Copper metal'}]}]})
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}, None, None
            self.assertEqual(key, env['LLM_API_KEY'])
            if endpoint == 'responses':
                self.assertEqual(body['reasoning']['effort'], effort)
                self.assertEqual(body['max_output_tokens'], 2048)
                user = next(row['content'] for row in body['input'] if row.get('role') == 'user')
                context = json.loads(user.split('\n', 1)[1])
                tool_names = {tool['name'] for tool in body.get('tools', [])}
                if step == 'cw_evidence':
                    self.assertEqual(context['ticket']['worker_role'], 'CW')
                    self.assertIn('get_cw_ticket_evidence', tool_names)
                    self.assertNotIn('web_fetch', tool_names)
                    return {'output': [{'type': 'function_call', 'call_id': 'evidence',
                                        'name': 'get_cw_ticket_evidence', 'arguments': json.dumps({
                                            'ticket_id': context['ticket']['ticket_id']})}]}, None, None
                if step == 'cw_worker':
                    evidence, = (json.loads(row['output']) for row in body['input']
                                 if row.get('type') == 'function_call_output')
                    self.assertEqual((evidence['message']['id'], evidence['quote']), ('later', 'Copper'))
                    self.assertEqual(evidence['path_id'], context['ticket']['path_id'])
                    payload = create_catalog_object(context['request'])
                else:
                    self.assertEqual(context['ticket']['worker_role'], 'AW')
                    self.assertEqual(tool_names, set())
                    payload = approve_article(context['message'])
                return {'output': [{'type': 'message', 'content': [
                    {'type': 'output_text', 'text': json.dumps(payload)}]}]}, None, None
            self.assertEqual(body['reasoning_effort'], effort)
            self.assertEqual(body['max_tokens'], 1024)
            self.assertNotIn('max_completion_tokens', body)
            if step == 'cw_search':
                return chat_tool('search_cw_tickets', {'queries': ['Copper']})
            searched, = (json.loads(row['content']) for row in body['messages'] if row.get('role') == 'tool')
            self.assertEqual(searched, {'matches': {'Copper': []}})
            return chat_reply({'action': 'new'})

        with patch.dict(os.environ, env, clear=True), patch('sys.argv', argv), redirect_stdout(StringIO()), \
                patch('urllib.request.urlopen', return_value=StringIO('{"max_tokens": 128000}')) as metadata, \
                patch('demo_superagent1.model.ModelAdapter._request_once', side_effect=respond) as request:
            self.assertEqual(main(), 0)
        metadata.assert_called_once()
        get = metadata.call_args.args[0]
        self.assertEqual(get.full_url, 'https://model.example.test/v1/models/haiku')
        self.assertEqual(get.get_header('X-api-key'), 'haiku-key')
        self.assertEqual(request.call_count, 6)
        report_text = (self.output / 'run-manifest.json').read_text()
        report = json.loads(report_text)
        self.assertIsNone(report['model'])
        self.assertEqual(report['formally_tagged'], 1)
        self.assertEqual(report['tag_path_count'], 1)
        self.assertNotIn('fixture-key', report_text)
        self.assertNotIn('haiku-key', report_text)
        self.assertEqual(report['stage_models'], {
            'tagger': {'model': 'haiku', 'api': 'anthropic-messages', 'reasoning_effort': 'low',
                       'max_output_tokens': 128000, 'max_output_tokens_source': 'gateway_model_metadata'},
            'router': {'model': 'flash', 'api': 'openai-chat', 'reasoning_effort': 'low',
                       'max_output_tokens': 1024, 'max_output_tokens_source': 'configured',
                       'chat_output_token_field': 'max_tokens'},
            'worker': {'model': 'haiku', 'api': 'openai-responses', 'reasoning_effort': 'high',
                       'max_output_tokens': 2048, 'max_output_tokens_source': 'configured'},
        })
        with closing(sqlite3.connect(self.output / 'sa1.sqlite')) as db:
            rows = db.execute('SELECT model, params_json, role FROM model_runs ORDER BY rowid').fetchall()
            self.assertEqual([role.split(':')[0] for _, _, role in rows],
                             ['superagent-1', 'cw-research-route', 'dual-cw-worker', 'dual-aw'])
            self.assertEqual(db.execute('SELECT count(*) FROM tickets').fetchone()[0], 0)
            audit = db.execute("SELECT output_json FROM query_audit WHERE operation='get_cw_ticket_evidence'").fetchone()
            self.assertEqual(json.loads(audit[0])['quote'], 'Copper')
        params = [json.loads(row[1]) for row in rows]
        self.assertEqual([(row[0], p['api'], p['reasoning_effort']) for row, p in zip(rows, params)],
                         [('haiku', 'anthropic-messages', 'low'), ('flash', 'openai-chat', 'low'),
                          ('haiku', 'openai-responses', 'high'), ('haiku', 'openai-responses', 'high')])
        self.assertEqual([(p['output_token_field'], p['max_output_tokens']) for p in params],
                         [('max_tokens', 128000), ('max_tokens', 1024),
                          ('max_output_tokens', 2048), ('max_output_tokens', 2048)])

    def test_replay_rejects_existing_output(self):
        self.output.mkdir()
        marker = self.output / 'unrelated.txt'
        marker.write_text('keep')
        result = self.cli('replay', '--output', str(self.output))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(marker.read_text(), 'keep')

    def test_cli_help_has_no_flat_decide_command(self):
        result = subprocess.run([sys.executable, '-B', '-m', 'demo_superagent1.cli', '--help'],
                                text=True, capture_output=True, check=True)
        self.assertNotIn('decide', result.stdout)
