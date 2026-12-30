"""Message tree repair acceptance through the real shared model transport."""
from copy import deepcopy
import json
import os
import unittest
from unittest.mock import patch

from fes_shared.tests.wire import ConversationAssertions, PROTOCOLS, WireReplies
from message_tree.model import LLMProcessor, ProcessingError


class MessageTreeRepairAcceptanceTests(ConversationAssertions, unittest.TestCase):
    now = '2026-12-14T18:00:00+08:00'

    def setUp(self):
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True))

    def processor(self, api='openai-chat'):
        return LLMProcessor(model='acceptance', api=api, base_url='http://127.0.0.1:9/v1',
                            max_output_tokens=256, repair_attempts=2)

    def analyze(self, wire, *, message=None, processor=None):
        with patch('urllib.request.urlopen', side_effect=wire):
            try:
                return (processor or self.processor(wire.api)).analyze(message or {'id': 'm', 'body': '消息'}, [], self.now)
            except ProcessingError as exc:
                self.fail('Authorized JSON repair should succeed: ' + str(exc))

    def test_three_protocols_keep_exact_initial_prefix_and_both_repair_turns(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                a = {'schema_version': 'bad-A', 'matches': [], 'subscriptions': []}
                b = {'schema_version': 'bad-B', 'matches': [], 'subscriptions': []}
                c = {'schema_version': 1, 'matches': [], 'subscriptions': []}
                wire = WireReplies(api, [a, b, c])
                self.analyze(wire)
                self.assert_continuous_wire(wire, error_a='bad-A', error_b='bad-B')

    def test_patch_repairs_schema_version_without_replacing_valid_fields(self):
        a = {'schema_version': 'bad-A', 'matches': [], 'subscriptions': []}
        wire = WireReplies('openai-chat', [a, {'patches': [{'path': '/schema_version', 'value': 1}]}])
        self.assertEqual({**a, 'schema_version': 1}, self.analyze(wire))
        self.assertEqual(2, len(wire.bodies))

    def test_complete_draft_repair_accepts_only_authorized_change(self):
        a = {'schema_version': 'bad-A', 'matches': [], 'subscriptions': []}
        wire = WireReplies('openai-chat', [a, {**a, 'schema_version': 1}])
        self.assertEqual({**a, 'schema_version': 1}, self.analyze(wire))

    def test_malformed_A_regenerates_B_then_patches_C_in_same_conversation(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                a = '{malformed-raw-A'
                b = {'schema_version': 'bad-B', 'subscriptions': []}
                c = {'patches': [{'path': '/schema_version', 'value': 1}]}
                wire = WireReplies(api, [a, b, c])
                self.assertEqual({'schema_version': 1, 'matches': [], 'subscriptions': []}, self.analyze(wire))
                self.assert_continuous_wire(wire, error_a='JSON', error_b='bad-B')
                self.assertIn('发现阶段的裁决顶层恰为 schema_version、subscriptions',
                              json.dumps(wire.bodies[1], ensure_ascii=False))

    def test_full_draft_cannot_delete_a_valid_subscription_to_avoid_other_error(self):
        subscription = {'target_description': 'Annual report', 'scheduled_at': '2027-03-15T09:00:00+08:00',
                        'evidence': {'quote': '消息'}}
        a = {'schema_version': 'bad-A', 'matches': [], 'subscriptions': [subscription]}
        deleted = {'schema_version': 1, 'matches': [], 'subscriptions': []}
        fixed = {**deepcopy(a), 'schema_version': 1}
        wire = WireReplies('openai-chat', [a, deleted, fixed])
        result = self.analyze(wire)
        self.assertEqual(3, len(wire.bodies), 'A valid but unauthorized deletion must trigger another correction')
        feedback = json.dumps(wire.bodies[2], ensure_ascii=False)
        self.assertIn('/subscriptions/0', feedback)
        self.assertRegex(feedback, '删除|delet')
        self.assertEqual(fixed, result)

    def test_full_draft_cannot_change_valid_field_while_fixing_schema_version(self):
        subscription = {'target_description': 'Annual report', 'scheduled_at': '2027-03-15T09:00:00+08:00',
                        'evidence': {'quote': '消息'}}
        a = {'schema_version': 'bad-A', 'matches': [], 'subscriptions': [subscription]}
        outside = deepcopy(a)
        outside['schema_version'] = 1
        outside['subscriptions'][0]['target_description'] = 'unexpected overwrite'
        fixed = {**deepcopy(a), 'schema_version': 1}
        wire = WireReplies('openai-chat', [a, outside, fixed])
        self.assertEqual(fixed, self.analyze(wire))
        self.assertIn('/subscriptions/0/target_description', json.dumps(wire.bodies[2], ensure_ascii=False))

    def test_same_processor_keeps_new_task_isolated_after_prior_repairs(self):
        processor = self.processor()
        a = {'schema_version': 'old-task-answer', 'matches': [], 'subscriptions': []}
        fixed = {**a, 'schema_version': 1}
        first = WireReplies('openai-chat', [a, fixed])
        self.analyze(first, message={'id': 'task-old', 'body': 'OLD-TASK-SECRET'}, processor=processor)
        fresh = WireReplies('openai-chat', [fixed])
        self.analyze(fresh, message={'id': 'task-new', 'body': 'NEW-TASK'}, processor=processor)
        self.assertNotIn('OLD-TASK-SECRET', json.dumps(fresh.bodies))
        self.assertNotIn('old-task-answer', json.dumps(fresh.bodies))
        self.assertEqual(['system', 'user'], [row['role'] for row in fresh.bodies[0]['messages']])
