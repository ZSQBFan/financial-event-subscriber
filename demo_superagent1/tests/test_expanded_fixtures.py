import json
from collections import Counter
from pathlib import Path
import unittest
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parents[1] / 'testdata'


class ExpandedFixtureContract(unittest.TestCase):
    def setUp(self):
        self.messages = [json.loads(line) for line in (HERE / 'expanded_messages.jsonl').read_text(encoding='utf-8').splitlines()]
        self.manifest = json.loads((HERE / 'expanded_manifest.json').read_text(encoding='utf-8'))
        self.by_id = {row['message_id']: row for row in self.messages}
        self.baseline = [json.loads(line) for line in (HERE / 'messages.jsonl').read_text(encoding='utf-8').splitlines()]

    def test_fixed_84_row_shape_and_balance(self):
        self.assertEqual(len(self.messages), 84)
        self.assertEqual(len(self.manifest), 84)
        self.assertEqual(Counter(row['source'] for row in self.messages), {'A': 28, 'B': 28, 'C': 28})
        self.assertEqual(set(self.by_id), set(self.manifest))
        self.assertEqual(sum(item['sample'] for item in self.manifest.values()), 15)
        categories = Counter(item['category'] for item in self.manifest.values())
        self.assertEqual(categories['cold'], 6)
        self.assertEqual(categories['unrelated'], 6)
        self.assertEqual(sum(categories.values()), 84)

    def test_real_rows_keep_public_provenance_and_evidence(self):
        real = [(message_id, item) for message_id, item in self.manifest.items()
                if item['synthetic'] is False]
        self.assertEqual(len(real), 48)
        for message_id, item in real:
            message = self.by_id[message_id]
            with self.subTest(message_id=message_id):
                self.assertTrue(urlsplit(message['url']).scheme in {'http', 'https'})
                self.assertFalse(message['url'].endswith('.example'))
                self.assertIn('provenance', item)
                self.assertTrue(item['provenance']['publisher'])
                self.assertEqual(item['provenance']['url'], message['url'])
                self.assertTrue(item['expected_relations'])
                self.assertTrue(item['excluded_relations'])
                self.assertTrue(item['required_additional_tags'])
                for quote in item['tag_evidence'].values():
                    self.assertIn(quote, message['body'])
                for relation in item['expected_relations']:
                    self.assertIn(relation['evidence'], message['body'])

    def test_related_rows_point_back_to_same_concept(self):
        for message_id, item in self.manifest.items():
            if item['category'] != 'related':
                continue
            with self.subTest(message_id=message_id):
                prior = item['prior_message_id']
                self.assertIsInstance(prior, str)
                self.assertLess(list(self.by_id).index(prior), list(self.by_id).index(message_id))
                self.assertEqual(self.manifest[prior]['expected_concept'], item['expected_concept'])


if __name__ == '__main__':
    unittest.main()
