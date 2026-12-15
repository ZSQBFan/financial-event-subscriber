from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from message_tree.replay import ReplayConfigurationError, compare_gold, run_replay


EMPTY_DECISION = {"schema_version": 1, "matches": [], "subscriptions": []}


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.package = self.root / "fixtures"
        self.split = self.package / "development"
        self.split.mkdir(parents=True)
        self.message = {
            "id": "replay-001",
            "title": "Source title",
            "body": "Exact source body.",
            "origin": "replay-test",
            "etype": "event",
        }
        self._write_jsonl("messages.jsonl", [self.message])
        self._write_jsonl("task_results.jsonl", [])
        self._write_jsonl("processor_stubs.jsonl", [{
            "mode": "fixture_stub_not_model_result",
            "message_id": "replay-001",
            "decision": EMPTY_DECISION,
        }])
        self._write("scenarios.json", [{
            "scenario_id": "single-message",
            "split": "development",
            "initial_now": "2026-12-14T09:00:00+08:00",
            "message_ids": ["replay-001"],
            "task_result_ids": [],
            "events": [{
                "type": "inject_external_message",
                "at": "2026-12-14T09:00:00+08:00",
                "message_id": "replay-001",
            }],
        }])
        self.expected = {
            "scenario_id": "single-message",
            "subscription_status": [],
            "edges": [],
            "tasks": [],
            "deliveries": [{
                "event_id": "message:replay-001",
                "message_id": "replay-001",
                "status": "delivered",
                "attempts": 1,
                "receipt": {
                    "event_id": "message:replay-001",
                    "message_id": "replay-001",
                    "inserted": True,
                    "status": "queued",
                },
            }],
        }
        self._write_jsonl("expected.jsonl", [self.expected])

    def _write(self, name, value):
        (self.split / name).write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")

    def _write_jsonl(self, name, values):
        (self.split / name).write_text(
            "".join(json.dumps(value, ensure_ascii=False) + "\n" for value in values),
            encoding="utf-8",
        )

    def args(self, *, output=None, mode="stub"):
        return SimpleNamespace(
            fixtures=str(self.package), split="development",
            output=str(output or self.root / "run"), mode=mode,
            stub_decisions=None, model_report=None, now=None,
            model=None, base_url=None, api=None, reasoning_effort=None,
            max_output_tokens=None, chat_output_token_field=None,
        )

    def test_stub_replay_records_engineering_pass_and_exact_database_snapshot(self):
        output = self.root / "successful-run"
        status = run_replay(self.args(output=output))

        self.assertEqual(status, 0)
        report = json.loads((output / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["scenarios"][0]["status"], "PASS")
        self.assertEqual(report["scenarios"][0]["engineering"]["status"], "PASS")
        self.assertEqual(report["scenarios"][0]["model_quality"]["status"], "not_run")
        self.assertTrue((output / "single-message" / "message_tree.sqlite").is_file())
        self.assertTrue((output / "single-message" / "sa1.sqlite").is_file())

    def test_extra_delivery_is_reported_as_gold_failure_and_nonzero_exit(self):
        self.expected["deliveries"] = []
        self._write_jsonl("expected.jsonl", [self.expected])
        output = self.root / "mismatch-run"

        status = run_replay(self.args(output=output))

        self.assertEqual(status, 1)
        report = json.loads((output / "report.json").read_text(encoding="utf-8"))
        mismatch = report["scenarios"][0]["mismatches"][0]
        self.assertEqual(mismatch["dimension"], "deliveries")
        self.assertIsNone(mismatch["expected"])
        self.assertEqual(mismatch["actual"]["event_id"], "message:replay-001")

    def test_missing_expected_dimensions_are_configuration_errors(self):
        self._write_jsonl("expected.jsonl", [{"scenario_id": "single-message"}])
        output = self.root / "invalid-run"

        status = run_replay(self.args(output=output))

        self.assertEqual(status, 2)
        self.assertFalse((output / "report.json").exists())

    def test_task_status_difference_is_reported(self):
        expected = {
            "scenario_id": "status-case",
            "subscription_status": [],
            "edges": [],
            "tasks": [{"task_id": "task:sub:m:1:2099-12-15", "status": "queued", "attempts": []}],
            "deliveries": [],
        }
        actual = json.loads(json.dumps(expected))
        actual["tasks"][0]["status"] = "cancelled"

        mismatches = compare_gold(expected, actual)

        self.assertEqual(len(mismatches), 1)
        self.assertEqual(mismatches[0]["dimension"], "tasks")
        self.assertEqual(mismatches[0]["expected"]["status"], "queued")
        self.assertEqual(mismatches[0]["actual"]["status"], "cancelled")

    def test_attempt_ids_must_be_unique_and_match_their_task(self):
        attempt = {"attempt_id": "task:one:attempt:1", "status": "completed",
                   "complete": True, "returned_message_ids": []}
        expected = {
            "scenario_id": "attempt-case", "subscription_status": [], "edges": [],
            "tasks": [
                {"task_id": "task:one", "status": "completed", "attempts": [attempt]},
                {"task_id": "task:two", "status": "completed", "attempts": [attempt]},
            ],
            "deliveries": [],
        }

        with self.assertRaisesRegex(ReplayConfigurationError, "duplicate or invalid attempt_id"):
            compare_gold(expected, expected)

    def test_duplicate_gold_dimension_keys_are_rejected(self):
        expected = {
            "scenario_id": "duplicate-case",
            "subscription_status": [
                {"subscription_id": "sub:m:1", "status": "fulfilled"},
                {"subscription_id": "sub:m:1", "status": "fulfilled"},
            ],
            "edges": [], "tasks": [], "deliveries": [],
        }

        with self.assertRaisesRegex(ReplayConfigurationError, "duplicate subscription_status gold key"):
            compare_gold(expected, expected)

    def test_pending_analysis_cannot_pass_stub_replay(self):
        self._write_jsonl("processor_stubs.jsonl", [{
            "mode": "fixture_stub_not_model_result",
            "message_id": "replay-001",
            "decision": {"schema_version": 1, "matches": [], "subscriptions": None},
        }])
        output = self.root / "pending-run"

        status = run_replay(self.args(output=output))

        self.assertEqual(status, 1)
        report = json.loads((output / "report.json").read_text(encoding="utf-8"))
        scenario = report["scenarios"][0]
        self.assertEqual(scenario["status"], "FAIL")
        self.assertTrue(any(error.get("error_type") == "PendingAnalysis"
                            for error in scenario["engineering"]["errors"]))


if __name__ == "__main__":
    unittest.main()
