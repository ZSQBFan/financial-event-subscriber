from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from message_tree.cli import main
from message_tree.service import MessageTreeService
from message_tree.store import Store


class CliTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.database = self.root / "tree.sqlite"

    def invoke(self, arguments):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            with contextlib.redirect_stderr(output):
                status = main(arguments)
        return status, output.getvalue()

    def test_init_and_ingest_preserve_raw_payload_and_leave_analysis_pending(self):
        source = self.root / "source.json"
        raw_text = '{\n  "id": "cli-001",\n  "title": "A filing",\n  "body": "Exact source text."\n}\n'
        source.write_text(raw_text, encoding="utf-8")

        self.assertEqual(self.invoke(["init", "--db", str(self.database)])[0], 0)
        status, output = self.invoke(["ingest", "--db", str(self.database), "--input", str(source)])

        self.assertEqual(status, 0)
        self.assertEqual(json.loads(output)["message_id"], "cli-001")
        store = Store(self.database)
        try:
            message = store.get_message("cli-001")
            outbox = store.one("SELECT status,payload FROM outbox WHERE message_id=?", ("cli-001",))
        finally:
            store.close()
        self.assertEqual(message["analysis_status"], "pending")
        self.assertEqual(message["raw_payload"], json.loads(raw_text))
        self.assertEqual(outbox["status"], "pending")
        self.assertEqual(json.loads(outbox["payload"])["id"], "cli-001")

    def test_help_exposes_documented_command_surface(self):
        status, output = self.invoke(["--help"])

        self.assertEqual(status, 0)
        for command in ("init", "ingest", "process", "retry", "due", "run-due", "deliver", "show", "tree", "replay"):
            self.assertIn(command, output)

    def test_replay_requires_a_nonempty_valid_selection(self):
        status, output = self.invoke(["replay"])

        self.assertEqual(status, 2)
        self.assertIn("split", output.lower())

    def test_process_cli_runs_anthropic_validation_repair_over_http(self):
        requests = []
        decisions = [
            {"schema_version": 1, "matches": [], "subscriptions": [{
                "target_description": "Obtain the report",
                "scheduled_at": "2099-12-15T09:00:00+08:00",
                "evidence": {"quote": "incorrect report"},
            }]},
            {"schema_version": 1, "matches": [], "subscriptions": [{
                "target_description": "Obtain the report",
                "scheduled_at": "2099-12-15T09:00:00+08:00",
                "evidence": {"quote": "report"},
            }]},
        ]

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append({"path": self.path, "body": json.loads(body)})
                response = json.dumps({
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": json.dumps(decisions.pop(0))}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                self.wfile.write(response)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(__file__).resolve().parents[2]
                db_path = Path(directory) / "message-tree.sqlite"
                input_path = Path(directory) / "message.json"
                message = {
                    "id": "cli-http-repair", "title": "Report notice", "body": "report tomorrow",
                    "origin": "cli-http-test", "etype": "notice",
                }
                input_path.write_text(json.dumps(message), encoding="utf-8")
                environment = os.environ.copy()
                environment["LLM_API_KEY"] = "cli-http-test-key"
                environment["PYTHONPATH"] = os.pathsep.join(
                    filter(None, [str(root), environment.get("PYTHONPATH")]))
                ingest = subprocess.run(
                    [sys.executable, "-m", "message_tree.cli", "--db", str(db_path),
                     "ingest", "--input", str(input_path), "--now", "2026-12-14T18:00:00+08:00"],
                    cwd=root, env=environment, capture_output=True, text=True, check=False,
                )
                self.assertEqual(ingest.returncode, 0, ingest.stderr)
                process = subprocess.run(
                    [sys.executable, "-m", "message_tree.cli", "--db", str(db_path),
                     "process", "--api", "anthropic-messages", "--model", "cli-http-model",
                     "--base-url", f"http://127.0.0.1:{server.server_port}/v1",
                     "--max-output-tokens", "128"],
                    cwd=root, env=environment, capture_output=True, text=True, check=False,
                )
                self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
                self.assertEqual(len(requests), 2)
                self.assertTrue(all(request["path"].endswith("/messages") for request in requests))
                store = Store(db_path)
                try:
                    saved = store.get_message("cli-http-repair")
                    self.assertEqual(saved["analysis_status"], "completed")
                    self.assertEqual(len(store.list_subscriptions()), 1)
                    self.assertEqual(store.list_subscriptions()[0]["evidence"]["quote"], "report")
                    runs = store.list_analysis_runs("cli-http-repair")
                    self.assertEqual(len(runs), 1)
                    self.assertEqual(len(runs[0]["traces"][0]["attempts"]), 2)
                finally:
                    store.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_tree_includes_queued_task_without_returned_messages_and_readable_path(self):
        class SubscriptionProcessor:
            def analyze(self, message, active_subscriptions, now):
                return {
                    "schema_version": 1,
                    "matches": [],
                    "subscriptions": [{
                        "target_description": "Get the scheduled report",
                        "scheduled_at": "2099-12-15T09:00:00+08:00",
                        "evidence": {"field": "title", "quote": "Report"},
                    }],
                }

        store = Store(self.database)
        try:
            MessageTreeService(store, SubscriptionProcessor()).ingest_message(
                {"id": "tree-with-queued-task", "title": "Report", "body": "Details"},
                now="2026-12-14T09:00:00+08:00",
            )
        finally:
            store.close()

        status, output = self.invoke([
            "tree", "--db", str(self.database), "tree-with-queued-task",
        ])
        self.assertEqual(status, 0)
        result = json.loads(output)
        self.assertEqual(len(result["tasks"]), 1)
        task_id = result["tasks"][0]["task_id"]
        task_path = next(path for path in result["paths"] if task_id in path["node_ids"])
        self.assertEqual(task_path["relationships"][-1], "subscription_has_task")

        status, text_output = self.invoke([
            "tree", "--db", str(self.database), "tree-with-queued-task", "--text",
        ])
        self.assertEqual(status, 0)
        self.assertIn("subscription_has_task", text_output)
        self.assertIn(task_id, text_output)


if __name__ == "__main__":
    unittest.main()
