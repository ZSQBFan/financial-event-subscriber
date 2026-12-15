from __future__ import annotations

from types import SimpleNamespace
import unittest

from message_tree.model import LLMProcessor, ProcessingError
from message_tree.tests.test_model import QueueAdapter


NOW = "2026-12-14T18:00:00+08:00"
MESSAGE = {"body": "年度报告将发布"}


def decision():
    return {
        "schema_version": 1,
        "matches": [],
        "subscriptions": [{
            "target_description": "获取年度报告",
            "scheduled_at": "2027-03-15T09:00:00+08:00",
            "evidence": {"quote": "年度报告"},
        }],
    }


class SharedIntakeTests(unittest.TestCase):
    def test_repair_request_uses_shared_session_fields_and_keeps_draft(self):
        invalid = decision()
        invalid["schema_version"] = "1"
        adapter = QueueAdapter([
            SimpleNamespace(payload=invalid, error=None, raw={"payload": invalid}, requests=[]),
            {"patches": [{"path": "/schema_version", "value": 1}]},
        ])

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW)

        self.assertEqual(result, decision())
        context = adapter.calls[1][1]
        self.assertEqual(context["repair_mode"], "field_patch")
        self.assertEqual(context["repair_attempt"], 1)
        self.assertEqual(context["allowed_paths"], ["/schema_version"])
        self.assertEqual(context["allowed_remove_paths"], [])
        self.assertEqual(context["validation_errors"][0]["path"], "/schema_version")
        self.assertNotIn("draft", context)
        self.assertNotIn("previous_error", context)

    def test_malformed_responses_exhaust_validation_with_structured_issues(self):
        malformed = SimpleNamespace(payload=None, error="invalid model JSON: expected value",
                                    raw={"text": "{broken"}, requests=[])
        adapter = QueueAdapter([malformed, malformed, malformed])
        traces = []

        with self.assertRaises(ProcessingError) as raised:
            LLMProcessor(adapter=adapter, repair_attempts=2).analyze(MESSAGE, [], NOW,
                                                                       trace_sink=traces.append)

        self.assertEqual(raised.exception.error_type, "DecisionValidationError")
        self.assertEqual(len(adapter.calls), 3)
        self.assertEqual(len(traces[0]["attempts"]), 3)
        self.assertTrue(all(row["validation_errors"][0]["category"] == "json_syntax"
                             for row in traces[0]["attempts"]))
        self.assertEqual(traces[0]["final_validation_errors"][0]["path"], "/$")

    def test_shared_session_surfaces_transport_failure_without_extra_retries(self):
        failed = SimpleNamespace(payload=None, error="upstream timeout", raw=None, requests=[])
        adapter = QueueAdapter([failed])

        with self.assertRaises(Exception) as raised:
            LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW)

        self.assertEqual(len(adapter.calls), 1)
        self.assertIn("upstream timeout", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
