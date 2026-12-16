import json
from pathlib import Path
import tempfile
import unittest

from message_tree.fixture_validation import validate_package


ROOT = Path(__file__).resolve().parents[1] / "testdata"


class FixturePackageTests(unittest.TestCase):
    def test_generated_moved_date_uses_delayed_and_replaces_task(self):
        from scripts.message_tree_fixtures import build_package

        with tempfile.TemporaryDirectory() as temporary:
            directory = build_package(temporary) / "development"
            stubs = [json.loads(line) for line in (directory / "processor_stubs.jsonl").read_text().splitlines()]
            moved = next(row for row in stubs if row["message_id"] == "investor_day_moved")
            self.assertEqual(moved["decision"]["matches"][0]["action"], "delayed")
            expected = [json.loads(line) for line in (directory / "expected.jsonl").read_text().splitlines()]
            gold = next(row for row in expected if row["scenario_id"] == "dev-reschedule-explicit-date")
            self.assertEqual(gold["subscription_status"], [{"subscription_id": "sub:investor_day:1", "status": "delayed"}])
            self.assertEqual([task["status"] for task in gold["tasks"]], ["cancelled", "queued"])

    def test_generated_decisions_use_quote_only_evidence_and_keep_calendar_start(self):
        from scripts.message_tree_fixtures import build_package

        with tempfile.TemporaryDirectory() as temporary:
            root = build_package(temporary)
            for split in ("development", "holdout"):
                directory = root / split
                for line in (directory / "processor_stubs.jsonl").read_text().splitlines():
                    decision = json.loads(line)["decision"]
                    for item in decision["matches"] + decision["subscriptions"]:
                        evidence = item["evidence"]
                        self.assertEqual(set(evidence), {"field", "quote"})
                        self.assertTrue(evidence["quote"])
                for line in (directory / "provenance.jsonl").read_text().splitlines():
                    provenance = json.loads(line)
                    if provenance["classification"] == "derived_synthetic":
                        self.assertIn("start", provenance["source_record"])
                        self.assertIn("start", provenance["extracted_fields"])

    def test_checked_in_fixture_package_is_valid_and_has_isolated_splits(self):
        report = validate_package(ROOT)

        self.assertGreaterEqual(report["scenario_count"], 15)
        self.assertGreater(report["message_count"], 0)
        self.assertGreater(report["real_message_count"], 0)
        self.assertGreater(report["derived_synthetic_message_count"], 0)
        self.assertGreater(report["engineering_synthetic_message_count"], 0)
        self.assertEqual(report["source_archive_file_counts"], {"news": 121, "calendar": 89})
        self.assertEqual(report["news_item_count"], 1163)
        self.assertEqual(report["news_declared_item_count"], 1161)

    def test_expected_gold_is_not_embedded_in_processor_messages(self):
        for split in ("development", "holdout"):
            directory = ROOT / split
            messages = [json.loads(line) for line in (directory / "messages.jsonl").read_text().splitlines()]
            expected = [json.loads(line) for line in (directory / "expected.jsonl").read_text().splitlines()]
            self.assertTrue(expected)
            self.assertTrue(all("expected" not in row and "gold" not in row for row in messages))

    def test_package_generation_is_byte_for_byte_reproducible(self):
        from scripts.message_tree_fixtures import build_package

        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first"
            second = Path(temporary) / "second"
            build_package(first)
            build_package(second)
            first_files = sorted(path.relative_to(first) for path in first.rglob("*") if path.is_file() and path.name != ".DS_Store")
            second_files = sorted(path.relative_to(second) for path in second.rglob("*") if path.is_file() and path.name != ".DS_Store")
            self.assertEqual(first_files, second_files)
            self.assertEqual(
                {name: (first / name).read_bytes() for name in first_files},
                {name: (second / name).read_bytes() for name in second_files},
            )
            checked_in_files = sorted(path.relative_to(ROOT) for path in ROOT.rglob("*") if path.is_file() and path.name != ".DS_Store")
            self.assertEqual(first_files, checked_in_files)
            self.assertEqual(
                {name: (first / name).read_bytes() for name in first_files},
                {name: (ROOT / name).read_bytes() for name in checked_in_files},
            )


if __name__ == "__main__":
    unittest.main()
