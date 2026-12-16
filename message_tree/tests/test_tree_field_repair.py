from copy import deepcopy
from types import SimpleNamespace
import unittest

from message_tree.model import LLMProcessor, ProcessingError, _allowed_repair_paths
from message_tree.tests.test_model import QueueAdapter


NOW = "2026-12-14T18:00:00+08:00"
MESSAGE = {"body": "年度报告将发布"}


def decision():
    return {"schema_version": 1, "matches": [], "subscriptions": [{
        "target_description": "获取年度报告",
        "scheduled_at": "2027-03-15T09:00:00+08:00",
        "evidence": {"quote": "年度报告"},
    }]}


class TreeFieldRepairTests(unittest.TestCase):
    def test_field_patch_preserves_correct_content_and_continues_previous_result(self):
        original = decision()
        original["subscriptions"][0]["evidence"]["quote"] = "错引"
        first = SimpleNamespace(payload=original, error=None, raw={"payload": original}, requests=[])
        adapter = QueueAdapter([first, {"patches": [{"path": "/subscriptions/0/evidence/quote", "value": "年度报告"}]}])
        traces = []

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW, trace_sink=traces.append)

        self.assertEqual(result, decision())
        self.assertEqual(original["subscriptions"][0]["evidence"]["quote"], "错引")
        self.assertIs(adapter.calls[1][2]["previous_result"], first)
        self.assertEqual(adapter.calls[1][1]["allowed_paths"], ["/subscriptions/0/evidence/quote"])
        self.assertEqual(adapter.calls[1][1]["allowed_remove_paths"], [])
        self.assertNotIn("message", adapter.calls[1][1])
        self.assertNotIn("previous_response", adapter.calls[1][1])
        self.assertEqual(traces[0]["attempts"][1]["mode"], "field_patch")

    def test_invalid_json_repair_regenerates_with_prior_result(self):
        malformed = SimpleNamespace(payload=None, error="invalid model JSON: parse error",
                                    raw={"text": "{"}, requests=[])
        valid = decision()
        adapter = QueueAdapter([malformed, valid])

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW)

        self.assertEqual(result, valid)
        self.assertEqual(adapter.calls[1][1]["repair_mode"], "regenerate")
        self.assertIs(adapter.calls[1][2]["previous_result"], malformed)

    def test_out_of_scope_full_draft_is_rejected_without_mutating_original(self):
        original = decision()
        original["schema_version"] = "1"
        rewrite = decision()
        rewrite["subscriptions"].clear()
        adapter = QueueAdapter([original, rewrite, rewrite])
        processor = LLMProcessor(adapter=adapter, repair_attempts=2)

        with self.assertRaises(ProcessingError) as raised:
            processor.analyze(MESSAGE, [], NOW)

        self.assertEqual(original["schema_version"], "1")
        self.assertIn("/subscriptions/0", raised.exception.error_text)
        self.assertIn("repair_response", [item["category"]
                                          for item in raised.exception.lineage[-1]["validation_errors"]])

    def test_evidence_mismatch_authorizes_only_quote(self):
        invalid = decision()
        evidence = invalid["subscriptions"][0]["evidence"]
        evidence.update({"quote": "错引"})
        adapter = QueueAdapter([invalid, {"patches": [
            {"path": "/subscriptions/0/evidence/quote", "value": "年度报告"},
        ]}])

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW)

        self.assertEqual(result, decision())
        self.assertEqual(adapter.calls[1][1]["allowed_paths"], [
            "/subscriptions/0/evidence/quote",
        ])
        self.assertEqual(adapter.calls[1][1]["allowed_remove_paths"], [])

    def test_missing_schedule_can_be_repaired_as_a_complete_window(self):
        invalid = decision()
        del invalid["subscriptions"][0]["scheduled_at"]
        adapter = QueueAdapter([invalid, {"patches": [
            {"path": "/subscriptions/0/window_start", "value": "2027-03-15T09:00:00+08:00"},
            {"path": "/subscriptions/0/window_end", "value": "2027-03-15T10:00:00+08:00"},
        ]}])

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW)

        self.assertEqual(result["subscriptions"][0]["window_start"], "2027-03-15T09:00:00+08:00")
        self.assertEqual(result["subscriptions"][0]["window_end"], "2027-03-15T10:00:00+08:00")
        self.assertNotIn("scheduled_at", result["subscriptions"][0])
        self.assertEqual(adapter.calls[1][1]["allowed_paths"], [
            "/subscriptions/0/scheduled_at", "/subscriptions/0/window_end",
            "/subscriptions/0/window_start",
        ])
        self.assertEqual(adapter.calls[1][1]["allowed_remove_paths"], [])

    def test_removal_authority_is_limited_to_invalid_match_and_conflicting_schedule_fields(self):
        paths, removals = _allowed_repair_paths([
            {"path": "/matches/2/subscription_id", "category": "unknown_subscription"},
            {"path": "/matches/0/evidence/quote", "category": "evidence_mismatch"},
            {"path": "/subscriptions/0/scheduled_at", "category": "conflicting_schedule"},
            {"path": "/subscriptions/0/extra", "category": "unknown_field"},
        ])

        self.assertNotIn("/matches/0", removals)
        self.assertIn("/matches/2", removals)
        self.assertEqual(set(removals) & {
            "/subscriptions/0/scheduled_at", "/subscriptions/0/window_start",
            "/subscriptions/0/window_end",
        }, {"/subscriptions/0/scheduled_at", "/subscriptions/0/window_start",
            "/subscriptions/0/window_end"})
        self.assertNotIn("/subscriptions/0/extra", paths)
        self.assertIn("/subscriptions/0/extra", removals)

    def test_invalid_subscription_match_can_be_removed_at_its_exact_array_index(self):
        invalid = {"schema_version": 1, "absorbed_candidates": []}
        invalid["matches"] = [{"subscription_id": "unknown", "action": "fulfilled",
                                "evidence": {"quote": "年度报告"}}]
        adapter = QueueAdapter([decision(), invalid, {"patches": [{"path": "/matches/0", "op": "remove"}]}])

        result = LLMProcessor(adapter=adapter).analyze(MESSAGE,
            [{"subscription_id": "known", "status": "pending"}], NOW)

        self.assertEqual(result, decision())
        self.assertEqual([call[2]["stage"] for call in adapter.calls], ["discovery", "matching", "matching"])
        self.assertEqual(adapter.calls[2][1]["allowed_remove_paths"], ["/matches/0"])


if __name__ == "__main__":
    unittest.main()
