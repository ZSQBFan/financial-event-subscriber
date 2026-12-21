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

from demo_superagent1.tests.citation_fixture import fixture_citation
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
        result = self.cli('replay', '--manifest', str(self.manifest), '--batch-size', '2',
                          '--catalogue', str(catalogue), '--output', str(self.output))
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        summary = json.loads((self.output / 'run-manifest.json').read_text())
        self.assertEqual(summary['taxonomy'], 'hierarchical')
        self.assertEqual((summary['taggers'], summary['reviewers']), (4, 4))
        self.assertEqual(summary['batch_sizes'], [2, 1])
        self.assertEqual(summary['formally_tagged'], len(self.rows))
        self.assertEqual(summary['input_sha256'], hashlib.sha256(self.messages.read_bytes()).hexdigest())
        normalized = [json.loads(line) for line in (self.output / 'messages.jsonl').read_text().splitlines()]
        self.assertEqual([r['id'] for r in normalized], [r['message_id'] for r in self.rows])
        self.assertNotIn('expected_concept', normalized[0])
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
        citation = fixture_citation('copper', 'Copper is a metal.')
        replies = iter((
            ('messages', 'haiku', 'low', {'tags': [], 'proposals': [
                {'name': 'Copper', 'quote': 'Copper', 'scope_hint': 'Copper metal'}]}),
            ('chat/completions', 'flash', 'low', {'action': 'inspect_detail'}),
            ('chat/completions', 'flash', 'low', {'action': 'new'}),
            ('responses', 'haiku', 'high', None),
            ('responses', 'haiku', 'high', {
                'decision': 'approve', 'aliases': [], 'one_liner': 'The metal copper',
                'scope_hint': 'Copper metal', 'research_body': 'Copper is a metal.', 'citations': [],
                'external_citations': [citation]}),
            ('responses', 'haiku', 'high', {'patches': [{'path': '/kind', 'value': 'object'}]}),
        ))

        def respond(url, key, body, *, headers=None):
            endpoint, model, effort, payload = next(replies)
            self.assertEqual(url, env['LLM_BASE_URL'] + '/' + endpoint)
            self.assertEqual(body['model'], model)
            text = json.dumps(payload)
            if endpoint == 'messages':
                self.assertEqual(key, 'haiku-key')
                self.assertEqual(headers['x-api-key'], 'haiku-key')
                self.assertEqual(body['output_config']['effort'], effort)
                self.assertEqual(body['max_tokens'], 128000)
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}, None, None
            self.assertEqual(key, env['LLM_API_KEY'])
            if endpoint == 'responses':
                self.assertEqual(body['reasoning']['effort'], effort)
                self.assertEqual(body['max_output_tokens'], 2048)
                if payload is None:
                    return {'output': [{'type': 'function_call', 'call_id': 'fetched', 'name': 'web_fetch',
                                        'arguments': json.dumps({'url': citation['source_url']})}]}, None, None
                return {'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': text}]}]}, None, None
            self.assertEqual(body['reasoning_effort'], effort)
            self.assertEqual(body['max_tokens'], 1024)
            self.assertNotIn('max_completion_tokens', body)
            return {'choices': [{'message': {'content': text}}]}, None, None

        with patch.dict(os.environ, env, clear=True), patch('sys.argv', argv), redirect_stdout(StringIO()), \
                patch('urllib.request.urlopen', return_value=StringIO('{"max_tokens": 128000}')) as metadata, \
                patch('demo_superagent1.tools.deepseek_fetch', return_value={'content': citation['quote']}) as fetch, \
                patch('demo_superagent1.model.ModelAdapter._request_once', side_effect=respond) as request:
            self.assertEqual(main(), 0)
        fetch.assert_called_once()
        self.assertEqual(fetch.call_args.args[0], citation['source_url'])
        metadata.assert_called_once()
        get = metadata.call_args.args[0]
        self.assertEqual(get.full_url, 'https://model.example.test/v1/models/haiku')
        self.assertEqual(get.get_header('X-api-key'), 'haiku-key')
        self.assertEqual(request.call_count, 6)
        report_text = (self.output / 'run-manifest.json').read_text()
        report = json.loads(report_text)
        self.assertIsNone(report['model'])
        self.assertEqual(report['formally_tagged'], 1)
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
            rows = db.execute('SELECT model, params_json FROM model_runs ORDER BY created_at').fetchall()
            self.assertEqual(db.execute('SELECT verified FROM external_citations').fetchone()[0], 1)
        params = [json.loads(row[1]) for row in rows]
        self.assertEqual([(row[0], p['api'], p['reasoning_effort']) for row, p in zip(rows, params)],
                         [('haiku', 'anthropic-messages', 'low'), ('flash', 'openai-chat', 'low'),
                          ('flash', 'openai-chat', 'low'), ('haiku', 'openai-responses', 'high'),
                          ('haiku', 'openai-responses', 'high')])
        self.assertEqual([(p['output_token_field'], p['max_output_tokens']) for p in params],
                         [('max_tokens', 128000), ('max_tokens', 1024), ('max_tokens', 1024),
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
