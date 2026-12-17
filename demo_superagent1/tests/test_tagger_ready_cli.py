"""Router backlog settings at both public command-line entry points."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


class TaggerReadyCliTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.messages = self.folder / 'messages.jsonl'
        self.messages.write_text(json.dumps({'id': 'Empty', 'origin': 'fixture', 'title': 'Empty', 'body': ''}) + '\n')
        self.environment = {key: value for key, value in os.environ.items()
                            if not key.startswith(('LLM_', 'DEEPSEEK_'))}

    def test_replay_reports_and_forwards_default_environment_and_explicit_window(self):
        for name, environment, flags, expected in (
                ('default', {}, [], 4),
                ('environment', {'LLM_ROUTER_WINDOW': '2'}, [], 2),
                ('explicit', {'LLM_ROUTER_WINDOW': 'invalid'}, ['--router-window', '3'], 3)):
            with self.subTest(name=name):
                result = subprocess.run([sys.executable, '-m', 'scripts.sa1_replay', 'replay',
                                         '--messages', str(self.messages), '--output', str(self.folder / name), *flags],
                                        env={**self.environment, **environment}, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report.get('router_window'), expected)
                self.assertEqual(report['batches'][0]['pipeline']['router_window'], expected)

    def test_replay_invalid_environment_window_leaves_output_absent(self):
        output = self.folder / 'invalid'
        result = subprocess.run([sys.executable, '-m', 'scripts.sa1_replay', 'replay',
                                 '--messages', str(self.messages), '--output', str(output)],
                                env={**self.environment, 'LLM_ROUTER_WINDOW': '0'}, text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('positive integer', result.stderr)
        self.assertFalse(output.exists())

    def test_pipeline_explicit_window_overrides_invalid_environment(self):
        result = subprocess.run([sys.executable, '-m', 'demo_superagent1.cli',
                                 '--db', str(self.folder / 'source.sqlite'), 'pipeline',
                                 '--sink-db', str(self.folder / 'sink.sqlite'), '--router-window', '3'],
                                env={**self.environment, 'LLM_ROUTER_WINDOW': 'invalid'},
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['router_window'], 3)
