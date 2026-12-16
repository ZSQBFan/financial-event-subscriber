"""Cross-package contracts and standalone Message Tree deployment."""
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.scheduler import enqueue, run_pipeline
from demo_superagent1.model import ModelAdapter
from message_tree.delivery import SA1DeliveryAdapter
from message_tree.model import LLMProcessor
from message_tree.store import Store
from message_tree.tests.test_model import LocalModelServer, ModelHTTPFixture


class MessageTreeCompatibilityTests(unittest.TestCase):
    def test_legacy_model_adapter_can_be_injected(self):
        decision = {"schema_version": 1, "matches": [], "subscriptions": []}
        with LocalModelServer() as server, patch.dict(os.environ, {"LLM_API_KEY": "fixture-key"}):
            ModelHTTPFixture.response_text = json.dumps(decision)
            adapter = ModelAdapter("live", model="legacy-fixture", api="openai-chat",
                                   base_url=server.base_url, max_output_tokens=64)
            processor = LLMProcessor(adapter=adapter)

            result = processor.analyze({"body": "旧适配器注入"}, [], "2026-12-14T18:00:00+08:00")

        self.assertIs(processor.adapter, adapter)
        self.assertEqual(result, decision)
        self.assertEqual(ModelHTTPFixture.requests[0]["body"]["model"], "legacy-fixture")

    def test_standalone_delivery_and_tests_load_without_sa1(self):
        script = """
import sys
sys.modules['demo_superagent1'] = None
from message_tree import cli, replay
from message_tree.tests import test_acceptance, test_delivery, test_model
from message_tree.delivery import SA1DeliveryAdapter
SA1DeliveryAdapter(sys.argv[1]).deliver({'id': 'isolated'})
"""
        with TemporaryDirectory() as folder:
            result = subprocess.run([sys.executable, '-B', '-c', script, str(Path(folder) / 'inbox.db')],
                                    cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_first_delivery_bootstraps_only_inbox_then_sa1_consumes_it(self):
        path = Path(self.enterContext(TemporaryDirectory())) / 'nested' / 'sa1.db'
        message = {'id': 'first', 'title': '公告', 'body': '年度报告'}
        adapter = SA1DeliveryAdapter(path)
        source = path.parent.parent / 'mt.db'
        with closing(Store(source)) as store:
            store.ingest(message)
        result = subprocess.run([sys.executable, '-B', '-m', 'message_tree.cli', 'deliver',
                                 '--db', str(source), '--sa1-db', str(path)],
                                cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['delivered'], 1)
        with closing(sqlite3.connect(path)) as conn:
            tables = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            self.assertEqual(tables, [('pipeline_inbox',)])
        db = self.enterContext(closing(Database(path)))
        self.assertFalse(enqueue(db, message)['inserted'])
        stats = run_pipeline(db, ModelAdapter(), lambda payload: {'event_id': payload['event_id']})
        self.assertEqual(stats['intake_completed'], 1)
        self.assertEqual(adapter.deliver(message)['status'], 'completed')
        self.assertEqual(db.one('SELECT count(*) FROM pipeline_inbox')[0], 1)

    def test_delivery_checks_preexisting_messages_even_without_inbox_row(self):
        path = Path(self.enterContext(TemporaryDirectory())) / 'existing.db'
        message = {'id': 'legacy', 'body': '旧消息'}
        # Hash frozen using the original SA1 serialization, including the default revision.
        import hashlib
        payload = '{"body": "旧消息", "id": "legacy", "revision": 1}'
        with closing(Database(path)) as db, db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         ('legacy', 'fixture', 'event', '', '旧消息', payload,
                          hashlib.sha256(payload.encode()).hexdigest(), '2026-12-15T00:00:00Z'))
        adapter = SA1DeliveryAdapter(path)
        with self.assertRaisesRegex(ValueError, 'immutable message conflict: legacy'):
            adapter.deliver({**message, 'body': '变更'})
        self.assertTrue(adapter.deliver(message)['inserted'])
        self.assertFalse(adapter.deliver({**message, 'revision': 1})['inserted'])
