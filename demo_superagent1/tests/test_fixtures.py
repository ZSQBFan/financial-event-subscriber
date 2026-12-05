import json
from pathlib import Path
import unittest
from urllib.parse import urlsplit

from scripts.sa1_replay import load_input

HERE = Path(__file__).resolve().parents[1] / 'testdata'
MESSAGES = HERE / 'messages.jsonl'
MANIFEST = HERE / 'manifest.json'


class FixtureContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = [json.loads(line) for line in MESSAGES.read_text(encoding='utf-8').splitlines() if line.strip()]
        cls.manifest = json.loads(MANIFEST.read_text(encoding='utf-8'))
        cls.by_id = {row['message_id']: row for row in cls.rows}

    def test_input_matches_manifest_and_keeps_file_order(self):
        rows, _, summary = load_input(MESSAGES, MANIFEST)
        self.assertEqual([row['id'] for row in rows], list(self.by_id))
        self.assertEqual(summary['message_count'], len(self.rows))
        positions = {mid: i for i, mid in enumerate(self.by_id)}
        for mid, case in self.manifest.items():
            with self.subTest(message_id=mid):
                self.assertIs(type(case['synthetic']), bool)
                if 'sample' in case:
                    self.assertIs(type(case['sample']), bool)
                if case.get('category') == 'related':
                    prior = case['prior_message_id']
                    self.assertLess(positions[prior], positions[mid])
                    self.assertEqual(self.manifest[prior]['expected_concept'], case['expected_concept'])

    def test_public_sources_and_annotated_quotes(self):
        for mid, case in self.manifest.items():
            with self.subTest(message_id=mid):
                message = self.by_id[mid]
                source = urlsplit(message['url'])
                self.assertIn(source.scheme, {'http', 'https'})
                self.assertTrue(source.hostname)
                if not case['synthetic']:
                    self.assertFalse(source.hostname.endswith('.example'))
                    self.assertTrue(case['provenance']['publisher'])
                    self.assertEqual(case['provenance']['url'], message['url'])
                text = (message['title'], message['body'])
                quotes = list(case.get('tag_evidence', {}).values())
                quotes.extend(relation['evidence'] for relation in case.get('expected_relations', []))
                for quote in quotes:
                    self.assertTrue(quote and any(quote in field for field in text), quote)

    def test_deficit_dimensions_and_tips_concept_granularity(self):
        budget = self.manifest['sim-a-09']
        self.assertEqual((budget['expected_concept'], budget['expected_kind']), ('财政赤字', 'theme'))
        self.assertEqual(budget['required_additional_tags'], [{'name': '美国联邦财政', 'kind': 'entity', 'aliases': []}])
        tips = self.manifest['sim-a-10']
        self.assertEqual((tips['expected_concept'], tips['expected_kind']), ('TIPS 实际收益率', 'asset'))
        self.assertTrue(all('10-year' not in name.lower() for name in tips['expected_aliases']))
        self.assertIn('10-year TIPS real yield', self.by_id['sim-a-10']['body'])
