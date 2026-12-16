import unittest
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch

from message_tree.model import LLMProcessor, ProcessingError, validate_decision

NOW = '2026-12-16T09:00:00+00:00'
MESSAGE = {'body': '报告延期至明年3月发布，另有独立会议。'}
CANDIDATE = {'target_description': '报告', 'scheduled_at': '2027-03-01T09:00:00+00:00',
             'evidence': {'quote': '报告延期至明年3月发布'}}
ACTIVE = [{'subscription_id': 's1', 'status': 'pending', 'target_description': '报告'}]


class Adapter:
    def __init__(self, payloads):
        self.payloads = list(payloads)
        self.calls = []

    def request(self, system, context, **kwargs):
        result = SimpleNamespace(payload=deepcopy(self.payloads.pop(0)), error=None, raw=None, requests=[])
        self.calls.append((deepcopy(context), kwargs, result))
        return result


class DiscoveryMatchingModelTests(unittest.TestCase):
    def setUp(self):
        prompt = patch('message_tree.model._prompt', side_effect=lambda name: name)
        prompt.start()
        self.addCleanup(prompt.stop)

    def test_analyze_discovers_without_inventory_and_merges_unabsorbed_candidates(self):
        discovery = {'schema_version': 1, 'matches': [], 'subscriptions': [CANDIDATE]}
        matching = {'schema_version': 1, 'matches': [], 'absorbed_candidates': []}
        adapter = Adapter([discovery, matching])
        processor = LLMProcessor(adapter=adapter)
        self.assertEqual(processor.analyze(MESSAGE, ACTIVE, NOW), discovery)
        self.assertEqual(adapter.calls[0][0], {'message': MESSAGE, 'now': NOW})
        self.assertEqual(adapter.calls[1][0]['candidates'], [{'candidate_id': 'D1', **CANDIDATE}])
        self.assertEqual([call[1]['stage'] for call in adapter.calls], ['discovery', 'matching'])

    def test_initial_adapter_call_omits_previous_result(self):
        class InitialAdapter:
            def request(self, system, context, *, stage):
                return SimpleNamespace(payload={'schema_version': 1, 'matches': [],
                                               'subscriptions': []}, error=None, raw=None, requests=[])
        self.assertEqual(LLMProcessor(adapter=InitialAdapter()).discover(MESSAGE, NOW), [])

    def test_changed_zero_is_rejected_in_continuation(self):
        initial = {'schema_version': 1, 'matches': [], 'absorbed_candidates': []}
        processor = LLMProcessor(adapter=Adapter([initial, {'changed': 0}]), repair_attempts=0)
        _, previous = processor.match(MESSAGE, ACTIVE, NOW, [])
        with self.assertRaises(ProcessingError):
            processor.match(MESSAGE, ACTIVE, NOW, [], previous_result=previous)

    def test_stale_unchanged_result_can_be_rewritten_completely(self):
        initial = {'schema_version': 1, 'matches': [{
            'subscription_id': 's1', 'action': 'unchanged',
            'evidence': {'quote': '报告延期至明年3月发布'}}],
            'absorbed_candidates': [{'candidate_id': 'D1', 'subscription_id': 's1'}]}
        rewritten = {'schema_version': 1, 'matches': [], 'absorbed_candidates': []}
        adapter = Adapter([initial, {'changed': False}, rewritten])
        processor = LLMProcessor(adapter=adapter)
        _, previous = processor.match(MESSAGE, ACTIVE, NOW, [CANDIDATE])
        changes = {'added': [], 'updated': [], 'removed': ['s1']}
        final, _ = processor.match(MESSAGE, [], NOW, [CANDIDATE], previous_result=previous,
                                   changes=changes)
        self.assertEqual(final, {'schema_version': 1, 'matches': [], 'subscriptions': [CANDIDATE]})
        self.assertEqual(adapter.calls[1][0], {'subscription_changes': changes})
        self.assertIs(adapter.calls[1][1]['previous_result'], adapter.calls[0][2])
        self.assertEqual(adapter.calls[2][0]['repair_mode'], 'rewrite')

    def test_absorption_requires_unique_candidate_and_a_current_match(self):
        match = {'subscription_id': 's1', 'action': 'unchanged',
                 'evidence': {'quote': '报告延期至明年3月发布'}}
        pair = {'candidate_id': 'D1', 'subscription_id': 's1'}
        invalid_pairs = [None, ['D1'], [None], [{}],
                         [{'candidate_id': [], 'subscription_id': {}}],
                         [{'candidate_id': 'D9', 'subscription_id': 's1'}],
                         [{'candidate_id': 'D1', 'subscription_id': 's9'}],
                         [pair, pair], [{**pair, 'extra': True}]]
        for pairs in invalid_pairs:
            with self.subTest(pairs=pairs):
                draft = {'schema_version': 1, 'matches': [match], 'absorbed_candidates': pairs}
                with self.assertRaises(ProcessingError):
                    LLMProcessor(adapter=Adapter([draft]), repair_attempts=0).match(
                        MESSAGE, ACTIVE, NOW, [CANDIDATE])
        draft = {'schema_version': 1, 'matches': [], 'absorbed_candidates': [pair]}
        with self.assertRaises(ProcessingError):
            LLMProcessor(adapter=Adapter([draft]), repair_attempts=0).match(MESSAGE, ACTIVE, NOW, [CANDIDATE])

    def test_unchanged_match_can_absorb_and_continue_without_repeating_source(self):
        draft = {'schema_version': 1, 'matches': [{
            'subscription_id': 's1', 'action': 'unchanged',
            'evidence': {'quote': '报告延期至明年3月发布'}}],
            'absorbed_candidates': [{'candidate_id': 'D1', 'subscription_id': 's1'}]}
        adapter = Adapter([draft, {'changed': False}])
        processor = LLMProcessor(adapter=adapter)
        final, previous = processor.match(MESSAGE, ACTIVE, NOW, [CANDIDATE])
        self.assertEqual(final['subscriptions'], [])
        repeated, continuation = processor.match(MESSAGE, ACTIVE, NOW, [CANDIDATE], previous_result=previous)
        self.assertEqual(repeated, final)
        self.assertEqual(continuation['decision'], draft)
        self.assertEqual(adapter.calls[1][0], {'subscription_changes': {'added': [], 'updated': [], 'removed': []}})

    def test_discovery_rejects_matching_and_skips_matching_for_empty_inventory(self):
        bad = {'schema_version': 1, 'matches': [{
            'subscription_id': 's1', 'action': 'unchanged',
            'evidence': {'quote': '报告'}}], 'subscriptions': []}
        with self.assertRaises(ProcessingError):
            LLMProcessor(adapter=Adapter([bad]), repair_attempts=0).discover(MESSAGE, NOW)
        good = {'schema_version': 1, 'matches': [], 'subscriptions': [CANDIDATE]}
        adapter = Adapter([good])
        self.assertEqual(LLMProcessor(adapter=adapter).analyze(MESSAGE, [], NOW), good)
        self.assertEqual(len(adapter.calls), 1)

    def test_duplicate_absorption_can_be_repaired_by_removing_only_duplicate_pair(self):
        pair = {'candidate_id': 'D1', 'subscription_id': 's1'}
        draft = {'schema_version': 1, 'matches': [{
            'subscription_id': 's1', 'action': 'unchanged',
            'evidence': {'quote': '报告'}}], 'absorbed_candidates': [pair, pair]}
        adapter = Adapter([draft, {'patches': [{'op': 'remove', 'path': '/absorbed_candidates/1'}]}])
        final, _ = LLMProcessor(adapter=adapter, repair_attempts=1).match(MESSAGE, ACTIVE, NOW, [CANDIDATE])
        self.assertEqual(final['subscriptions'], [])
        self.assertEqual(adapter.calls[1][0]['allowed_remove_paths'], ['/absorbed_candidates/1'])


if __name__ == '__main__':
    unittest.main()
