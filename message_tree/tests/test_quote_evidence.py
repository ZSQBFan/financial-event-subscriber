from copy import deepcopy
import unittest

from message_tree.contracts import validate_evidence
from message_tree.model import LLMProcessor, validate_decision
from message_tree.store import Store, encode
from message_tree.tests.test_model import QueueAdapter
from fes_shared.quotes import find_quote


NOW = '2026-12-14T18:00:00+08:00'
FUTURE = '2027-03-15T09:00:00+08:00'


def decision(quote, **evidence):
    return {'schema_version': 1, 'matches': [], 'subscriptions': [{
        'target_description': '获取年度报告', 'scheduled_at': FUTURE,
        'evidence': {'quote': quote, **evidence},
    }]}


class QuoteEvidenceTests(unittest.TestCase):
    def test_quote_only_decision_resolves_title_and_persists_original_excerpt(self):
        payload = decision('Annual “report”')
        message = {'id': 'title', 'title': 'Annual “report” will be published.', 'body': ''}
        with self.subTest(boundary='processor'):
            result = LLMProcessor(adapter=QueueAdapter([deepcopy(payload)])).analyze(message, [], NOW)
            self.assertEqual(result, payload)
        store = Store(':memory:')
        self.addCleanup(store.close)
        store.ingest(message, now=NOW)
        store.apply_decision('title', payload, NOW)
        self.assertEqual(store.get_message('title')['decision'], payload)
        self.assertEqual(store.get_subscription('sub:title:1')['evidence'], payload['subscriptions'][0]['evidence'])

    def test_limited_equivalence_is_normalized_by_both_boundaries(self):
        message = {'body': 'Annual “report” will be published.'}
        for boundary in ('processor', 'contract'):
            with self.subTest(boundary=boundary):
                payload = decision('annual "report"')
                if boundary == 'processor':
                    payload = LLMProcessor(adapter=QueueAdapter([payload])).analyze(message, [], NOW)
                else:
                    validate_evidence(message, payload['subscriptions'][0]['evidence'])
                self.assertEqual(payload['subscriptions'][0]['evidence'], {'quote': 'Annual “report”'})

    def test_limited_equivalence_persists_the_exact_original_excerpt(self):
        store = Store(':memory:')
        self.addCleanup(store.close)
        store.ingest({'id': 'normalized', 'body': 'Annual “report” will be published.'}, now=NOW)
        store.apply_decision('normalized', decision('annual "report"'), NOW)
        expected = {'quote': 'Annual “report”'}
        self.assertEqual(store.get_message('normalized')['decision']['subscriptions'][0]['evidence'], expected)
        self.assertEqual(store.get_subscription('sub:normalized:1')['evidence'], expected)
        self.assertEqual(store.get_subscription_events('sub:normalized:1')[0]['evidence'], expected)

    def test_bad_empty_noncontinuous_or_wrong_field_quotes_fail(self):
        message = {'title': '报告', 'body': '年度报告将发布'}
        for evidence in ({'quote': '不存在'}, {'quote': '   '}, {'quote': '年度将发布'},
                         {'quote': '年度报告', 'field': 'title'}, {'quote': '报告', 'field': None}):
            with self.subTest(evidence=evidence):
                self.assertTrue(validate_decision(decision(**evidence), message, [], NOW))
                with self.assertRaises(ValueError):
                    validate_evidence(message, evidence)

    def test_exact_repetitions_pass_but_equivalent_ambiguity_fails(self):
        exact_sources = {'title': '报告', 'body': '报告、报告'}
        self.assertEqual(validate_decision(decision('报告'), exact_sources, [], NOW), [])
        validate_evidence(exact_sources, {'quote': '报告'})
        ambiguous_sources = {'title': 'Annual report', 'body': 'Annual report'}
        issues = validate_decision(decision('annual report'), ambiguous_sources, [], NOW)
        self.assertEqual([item['category'] for item in issues], ['evidence_mismatch'])
        with self.assertRaises(ValueError):
            validate_evidence(ambiguous_sources, {'quote': 'annual report'})
        self.assertIsNone(find_quote({'body': 'The Annual report is due.'}, 'annual report'))
        self.assertIsNone(find_quote({'body': 'profits rose 12.5%'}, '12'))

    def test_obsolete_offsets_are_unknown_fields_with_only_delete_authority(self):
        payload = decision('年度报告', start=False, end=999)
        adapter = QueueAdapter([payload, {'patches': [
            {'path': '/subscriptions/0/evidence/start', 'op': 'remove'},
            {'path': '/subscriptions/0/evidence/end', 'op': 'remove'},
        ]}])
        result = LLMProcessor(adapter=adapter).analyze({'body': '年度报告将发布'}, [], NOW)
        self.assertEqual(result, decision('年度报告'))
        self.assertEqual(adapter.calls[1][1]['allowed_paths'], [])
        self.assertEqual(adapter.calls[1][1]['allowed_remove_paths'], [
            '/subscriptions/0/evidence/end', '/subscriptions/0/evidence/start'])
        self.assertTrue(all(issue['category'] == 'unknown_field'
                            for issue in adapter.calls[1][1]['validation_errors']))

    def test_quote_repair_authority_excludes_offset_and_sibling_changes(self):
        original = decision('错引')
        for rogue in ({'path': '/subscriptions/0/evidence/start', 'value': 0},
                      {'path': '/subscriptions/0/target_description', 'value': 'different'}):
            with self.subTest(rogue=rogue):
                adapter = QueueAdapter([deepcopy(original), {'patches': [rogue]}, {'patches': [
                    {'path': '/subscriptions/0/evidence/quote', 'value': '年度报告'}]}])
                result = LLMProcessor(adapter=adapter).analyze({'body': '年度报告将发布'}, [], NOW)
                self.assertEqual(result, decision('年度报告'))
                self.assertEqual(adapter.calls[1][1]['allowed_paths'], ['/subscriptions/0/evidence/quote'])
                self.assertIn(rogue['path'], adapter.calls[2][1]['validation_errors'][-1]['instruction'])
        self.assertEqual(original, decision('错引'))

    def test_legacy_stored_decision_reads_back_without_migration(self):
        store = Store(':memory:')
        self.addCleanup(store.close)
        store.ingest({'id': 'old', 'body': '年度报告'}, now=NOW)
        legacy = decision('年度报告', start=0, end=4)
        store.conn.execute('UPDATE messages SET decision=?,analysis_status=? WHERE message_id=?',
                           (encode(legacy), 'completed', 'old'))
        self.assertEqual(store.get_message('old')['decision'], legacy)
        self.assertEqual(store.apply_decision('old', legacy, NOW)['status'], 'already_applied')

    def test_schedule_and_business_rejections_still_apply_with_valid_quote(self):
        payload = decision('年度报告')
        payload['subscriptions'][0]['scheduled_at'] = NOW
        payload['matches'] = [{'subscription_id': 'ghost', 'action': 'fulfilled',
                               'evidence': {'quote': '年度报告'}}]
        issues = validate_decision(payload, {'body': '年度报告'}, [], NOW)
        self.assertEqual({item['category'] for item in issues}, {'unknown_subscription', 'not_future'})


if __name__ == '__main__':
    unittest.main()
