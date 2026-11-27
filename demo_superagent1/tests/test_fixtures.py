import json
from collections import Counter
from pathlib import Path
import subprocess
import sys
import unittest
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parents[1] / 'testdata'
FIELDS = {"message_id", "source", "title", "body", "published_at", "url", "tickers"}


def read_messages():
    return [json.loads(line) for line in (HERE / "messages.jsonl").read_text(encoding="utf-8").splitlines()]


class FixtureContract(unittest.TestCase):
    def test_generated_corpus(self):
        self.assertTrue((HERE / "messages.jsonl").is_file(), "generate the fixture first")
        rows = read_messages()
        manifest = json.loads((HERE / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(Counter(row["source"] for row in rows), {"A": 12, "B": 12, "C": 12})
        ids = [row["message_id"] for row in rows]
        self.assertEqual(len(set(ids)), len(ids))
        self.assertEqual(set(ids), set(manifest))
        dates = [row["published_at"] for row in rows]
        self.assertEqual(dates, sorted(set(dates)))
        months = [f"{y:04d}-{m:02d}" for y, n in ((2025, 12), (2026, 6)) for m in range(1, n + 1)]
        self.assertEqual(sorted({date[:7] for date in dates}), months)
        categories = [manifest[key]["category"] for key in ids]
        self.assertEqual(categories[:6], ["cold"] * 6)
        self.assertEqual(categories[6:24], ["related"] * 18)
        self.assertEqual(Counter(categories[24:]), {"unrelated": 6, "new_tag": 6})
        samples = [row for row in rows if manifest[row["message_id"]]["sample"]]
        self.assertEqual(Counter(row["source"] for row in samples), {"A": 4, "B": 4, "C": 4})
        self.assertEqual(Counter(manifest[row["message_id"]]["category"] for row in samples),
                         dict.fromkeys(("cold", "related", "unrelated", "new_tag"), 3))
        seen = {}
        for row in rows:
            key = row["message_id"]
            case = manifest[key]
            with self.subTest(message_id=key):
                self.assertEqual(set(row), FIELDS)
                self.assertIsInstance(row["tickers"], list)
                self.assertTrue(urlsplit(row["url"]).hostname.endswith(".example"))
                self.assertIs(type(case["sample"]), bool)
                self.assertIs(case["synthetic"], True)
                self.assertIn(case["expected_kind"], {"entity", "theme", "asset"})
                self.assertTrue(case["boundary"] and case["expected_behavior"] and case["forbidden_tags"])
                concept = case["expected_concept"]
                names = case.get("source_terms", [concept, *case["expected_aliases"]])
                self.assertTrue(any(name.casefold() in row[field].casefold()
                                    for name in names for field in ("title", "body")))
                self.assertNotIn(concept, case["forbidden_tags"])
                if case["category"] == "related":
                    self.assertEqual(seen[case["prior_message_id"]], concept)
                else:
                    self.assertNotIn(concept, seen.values())
                seen[key] = concept

    def test_deficit_dimensions_and_tips_concept_granularity(self):
        manifest = json.loads((HERE / 'manifest.json').read_text(encoding='utf-8'))
        budget = manifest['sim-a-09']
        self.assertEqual((budget['expected_concept'], budget['expected_kind']), ('财政赤字', 'theme'))
        self.assertEqual(budget['required_additional_tags'], [{'name': '美国联邦财政', 'kind': 'entity', 'aliases': []}])
        tips = manifest['sim-a-10']
        self.assertEqual((tips['expected_concept'], tips['expected_kind']), ('TIPS 实际收益率', 'asset'))
        self.assertTrue(all('10-year' not in name.lower() for name in tips['expected_aliases']))
        self.assertIn('10-year TIPS real yield', next(row['body'] for row in read_messages() if row['message_id'] == 'sim-a-10'))

    def test_standalone_sources_match_aggregate(self):
        rows = read_messages()
        for source in ("A", "B", "C"):
            with self.subTest(source=source):
                output = subprocess.check_output(
                    [sys.executable, "-B", str(HERE / f"sim_source_{source.lower()}.py")],
                    cwd=HERE.parent, text=True, encoding="utf-8",
                )
                self.assertEqual([json.loads(line) for line in output.splitlines()],
                                 [row for row in rows if row["source"] == source])

    def test_regeneration_is_byte_identical(self):
        files = [HERE / name for name in ("messages.jsonl", "manifest.json")]
        before = [file.read_bytes() for file in files]
        subprocess.run([sys.executable, "-B", "-m", "demo_superagent1.testdata.generate"],
                       cwd=HERE.parent.parent, check=True, capture_output=True)
        self.assertEqual([file.read_bytes() for file in files], before)
