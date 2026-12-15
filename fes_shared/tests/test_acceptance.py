"""Architectural acceptance for the shared LLM package boundary."""
import ast
from pathlib import Path
import subprocess
import sys
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[2]


class SharedLLMAcceptanceTests(unittest.TestCase):
    def test_shared_package_imports_without_sa1_available(self):
        script = """
import importlib.abc
import sys

class BlockSA1(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'demo_superagent1' or fullname.startswith('demo_superagent1.'):
            raise ModuleNotFoundError('SA1 import blocked by shared-package acceptance')

sys.meta_path.insert(0, BlockSA1())
import fes_shared.llm.client
import fes_shared.llm.repair
"""
        result = subprocess.run([sys.executable, '-B', '-c', script], cwd=PROJECT_ROOT,
                                text=True, capture_output=True)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_message_tree_cold_start_analyzes_and_repairs_without_sa1(self):
        script = r"""
import importlib.abc
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class BlockSA1(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'demo_superagent1' or fullname.startswith('demo_superagent1.'):
            raise ModuleNotFoundError('SA1 import blocked by Message Tree cold-start acceptance')

class Handler(BaseHTTPRequestHandler):
    requests = []
    replies = [
        {'schema_version': 'wrong', 'matches': [], 'subscriptions': []},
        {'patches': [{'path': '/schema_version', 'value': 1}]},
    ]
    def log_message(self, *_args):
        pass
    def do_POST(self):
        length = int(self.headers['Content-Length'])
        body = json.loads(self.rfile.read(length))
        self.requests.append(body)
        text = json.dumps(self.replies.pop(0))
        response = {'choices': [{'message': {'role': 'assistant', 'content': text}}]}
        encoded = json.dumps(response).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

import sys
sys.meta_path.insert(0, BlockSA1())
from message_tree.model import LLMProcessor

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
thread = threading.Thread(target=server.serve_forever, daemon=True)
thread.start()
try:
    os.environ['LLM_API_KEY'] = 'fixture-key'
    processor = LLMProcessor(model='fixture-model', api='openai-chat',
                             base_url=f'http://127.0.0.1:{server.server_port}/v1',
                             max_output_tokens=128)
    result = processor.analyze({'id': 'cold', 'body': '本地测试'}, [], '2026-12-14T18:00:00+08:00')
    assert result == {'schema_version': 1, 'matches': [], 'subscriptions': []}, result
    assert len(Handler.requests) == 2, len(Handler.requests)
    initial = Handler.requests[0]['messages']
    repaired = Handler.requests[1]['messages']
    assert repaired[:len(initial)] == initial
    assert [item['role'] for item in repaired[len(initial):]] == ['assistant', 'user']
    assert not any(name == 'demo_superagent1' or name.startswith('demo_superagent1.')
                   for name in sys.modules)
finally:
    server.shutdown()
    server.server_close()
    thread.join()
"""
        result = subprocess.run([sys.executable, '-B', '-c', script], cwd=PROJECT_ROOT,
                                text=True, capture_output=True, timeout=15)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_message_tree_source_does_not_import_sa1_outside_delivery(self):
        message_tree = PROJECT_ROOT / 'message_tree'
        violations = []
        for path in sorted(message_tree.rglob('*.py')):
            if path.name == 'delivery.py' or 'tests' in path.relative_to(message_tree).parts:
                continue
            tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    names = [node.module or '']
                else:
                    continue
                if any(name == 'demo_superagent1' or name.startswith('demo_superagent1.')
                       for name in names):
                    violations.append(f'{path.relative_to(PROJECT_ROOT)}:{node.lineno}')
        self.assertEqual([], violations, 'Message Tree imports SA1 outside delivery: ' + ', '.join(violations))


if __name__ == '__main__':
    unittest.main()
