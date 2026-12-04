import json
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

    def test_input_matches_manifest_and_preserves_baseline(self):
        self.assertEqual(len(self.messages), len(self.by_id), 'duplicate input IDs')
        self.assertEqual(set(self.by_id), set(self.manifest))
        for row in self.baseline:
            self.assertEqual(self.by_id[row['message_id']], row)

    def test_real_rows_keep_public_provenance_and_evidence(self):
        real = [(message_id, item) for message_id, item in self.manifest.items()
                if item['synthetic'] is False]
        self.assertTrue(real)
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
