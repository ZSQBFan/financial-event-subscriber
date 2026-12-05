from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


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
