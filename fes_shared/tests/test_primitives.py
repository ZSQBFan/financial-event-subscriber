"""Shared primitives can load and execute without either business application."""
from copy import deepcopy
import json
import subprocess
import sys
from types import SimpleNamespace
import unittest

from fes_shared.llm.conversation import (
    REVISION_CONTRACT,
    assistant_items,
    begin_conversation,
    close_tool_pairs,
    visible_messages,
)
from fes_shared.llm.repair.patches import (
    MISSING,
    apply_field_patches,
    apply_repair_response,
    describe_value,
    format_error,
    json_error,
    legacy_pointer,
    pointer,
    string_list_errors,
)


class SharedImportTests(unittest.TestCase):
    def test_primitives_import_without_business_modules(self):
        script = """
import sys
from fes_shared.llm.repair.patches import apply_field_patches
from fes_shared.llm.conversation import begin_conversation
assert apply_field_patches({'value': 1}, {'patches': [{'path': '/value', 'value': 2}]}, ['/value']) == {'value': 2}
assert begin_conversation('openai-chat', 'system', 'user', {})['messages'] == [{'role': 'user', 'content': 'user'}]
assert not any(name == 'demo_superagent1' or name.startswith('demo_superagent1.') or name == 'message_tree' or name.startswith('message_tree.') for name in sys.modules)
"""
        result = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


class PatchPrimitiveTests(unittest.TestCase):
    def test_pointer_escapes_reserved_characters_and_accepts_legacy_paths(self):
        self.assertEqual(pointer('a/b', '~key', 0), '/a~1b/~0key/0')
        self.assertEqual(legacy_pointer('tags[0].name'), '/tags/0/name')
        self.assertEqual(pointer(), '')

    def test_missing_and_json_values_have_stable_descriptions(self):
        for value, expected in ((MISSING, '缺失'), (None, 'null'), (' ', '空字符串'),
                                ([], '空数组'), ({}, '对象（0 个字段）'), (True, '布尔值 true')):
            with self.subTest(expected=expected):
                self.assertEqual(describe_value(value), expected)
        self.assertIn('已截断', describe_value('a' * 121))

    def test_format_errors_and_string_list_feedback_keep_paths(self):
        self.assertTrue(format_error('invalid model JSON: extra data'))
        self.assertTrue(format_error('empty model response'))
        self.assertFalse(format_error(None))
        self.assertFalse(format_error('schema mismatch'))
        self.assertEqual(string_list_errors('names', ['valid', ''], 3),
                         ['/names/1 应为非空字符串，收到 空字符串'])
        self.assertIn('/names', string_list_errors('names', MISSING, 3)[0])
        self.assertIn('围栏后有尾随正文', json_error('```json\n{}\n```\nextra', 'extra data'))

    def test_patch_clones_unchanged_and_replacement_values(self):
        draft = {'a/b': {'~key': 'old'}, 'kept': [1]}
        replacement = {'items': [2]}
        result = apply_field_patches(draft, {'patches': [
            {'path': '/a~1b/~0key', 'value': replacement},
        ]}, ['/a~1b/~0key'])
        result['kept'].append(3)
        result['a/b']['~key']['items'].append(4)
        self.assertEqual(draft, {'a/b': {'~key': 'old'}, 'kept': [1]})
        self.assertEqual(replacement, {'items': [2]})

    def test_original_array_indices_apply_before_descending_deletions(self):
        draft = {'rows': [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}, {'id': 'd'}]}
        response = {'patches': [
            {'path': '/rows/0', 'op': 'remove'},
            {'path': '/rows/2', 'op': 'remove'},
            {'path': '/rows/1/id', 'value': 'changed'},
        ]}
        result = apply_field_patches(draft, response, ['/rows/1/id'],
                                     allowed_remove_paths=['/rows/0', '/rows/2'])
        self.assertEqual(result, {'rows': [{'id': 'changed'}, {'id': 'd'}]})
        self.assertEqual(len(draft['rows']), 4)

    def test_parent_replacement_requires_each_removed_descendant_grant(self):
        draft = {'rows': [{'id': 'a'}, {'id': 'b'}]}
        response = {'patches': [{'path': '/rows', 'value': [{'id': 'b'}]}]}
        with self.assertRaisesRegex(ValueError, '/rows/0'):
            apply_field_patches(draft, response, ['/rows'])
        self.assertEqual(apply_field_patches(draft, response, ['/rows'],
                                           allowed_remove_paths=['/rows/0']),
                         {'rows': [{'id': 'b'}]})

    def test_failed_late_patch_preserves_original_draft(self):
        draft = {'rows': [{'name': 'old'}]}
        response = {'patches': [{'path': '/rows/0/name', 'value': 'new'},
                                {'path': '/rows/9/name', 'value': 'missing'}]}
        with self.assertRaisesRegex(ValueError, '/patches/1/path'):
            apply_field_patches(draft, response, ['/rows/0/name', '/rows/9/name'])
        self.assertEqual(draft, {'rows': [{'name': 'old'}]})

    def test_duplicate_and_overlapping_paths_are_rejected(self):
        for second in ('/rows', '/rows/0'):
            with self.subTest(second=second):
                response = {'patches': [{'path': '/rows', 'value': []},
                                        {'path': second, 'value': []}]}
                with self.assertRaisesRegex(ValueError, '重复或重叠'):
                    apply_field_patches({'rows': []}, response, ['/rows', '/rows/0'])

    def test_full_response_uses_custom_result_key_and_rejects_unauthorized_changes(self):
        draft = {'status': 'draft', 'value': 1, 'kept': True}
        after = {'status': 'ready', 'value': 2, 'kept': True}
        self.assertEqual(apply_repair_response(draft, after, ['/status', '/value'],
                                              result_key='status'), after)
        with self.assertRaisesRegex(ValueError, '/value'):
            apply_repair_response(draft, after, ['/status'], result_key='status')
        with self.assertRaisesRegex(ValueError, '当前草稿一致'):
            apply_repair_response(draft, deepcopy(draft), ['/status'], result_key='status')

    def test_full_response_preserves_array_coordinates_after_authorized_removal(self):
        draft = {'decision': 'ok', 'rows': [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}]}
        after = {'decision': 'ok', 'rows': [{'id': 'changed'}, {'id': 'c'}]}
        self.assertEqual(apply_repair_response(draft, after, ['/rows/1/id'],
                                              allowed_remove_paths=['/rows/0']), after)


class ConversationPrimitiveTests(unittest.TestCase):
    def test_assistant_items_filter_reasoning_for_all_protocols(self):
        fixtures = {
            'openai-chat': {'choices': [{'message': {'content': 'visible',
                                                    'reasoning_content': 'hidden'}}]},
            'anthropic-messages': {'content': [{'type': 'thinking', 'thinking': 'hidden'},
                                               {'type': 'text', 'text': 'visible'}]},
            'openai-responses': {'output': [{'type': 'reasoning', 'summary': 'hidden'},
                                            {'type': 'message', 'content': [
                                                {'type': 'output_text', 'text': 'visible'}]}]},
        }
        for api, raw in fixtures.items():
            with self.subTest(api=api):
                before = deepcopy(raw)
                items = assistant_items(api, raw)
                self.assertIn('visible', json.dumps(items))
                self.assertNotIn('hidden', json.dumps(items))
                self.assertEqual(raw, before)

    def test_interrupted_responses_recover_visible_deltas(self):
        raw = {'events': [{'type': 'response.output_text.delta', 'delta': 'first'},
                          {'type': 'response.reasoning.delta', 'delta': 'hidden'},
                          {'type': 'response.output_text.delta', 'delta': ' second'}]}
        self.assertEqual(assistant_items('openai-responses', raw)[0]['content'],
                         [{'type': 'output_text', 'text': 'first second'}])

    def test_visible_messages_remove_saved_system_and_reasoning(self):
        messages = [{'role': 'system', 'content': 'hidden'},
                    {'type': 'reasoning', 'summary': 'hidden'},
                    {'role': 'assistant', 'content': 'visible', 'reasoning_content': 'hidden'},
                    {'role': 'tool', 'tool_call_id': 'call', 'content': 'tool result'}]
        result = visible_messages('openai-chat', messages)
        self.assertEqual(len(result), 2)
        self.assertNotIn('hidden', json.dumps(result))
        result[-1]['content'] = 'changed'
        self.assertEqual(messages[-1]['content'], 'tool result')

    def test_pending_tool_pairs_close_exactly_once_for_all_protocols(self):
        fixtures = {
            'openai-chat': [{'role': 'assistant', 'tool_calls': [{'id': 'call'}]}],
            'anthropic-messages': [{'role': 'assistant', 'content': [
                {'type': 'tool_use', 'id': 'call', 'name': 'lookup', 'input': {}}]}],
            'openai-responses': [{'type': 'function_call', 'call_id': 'call'}],
        }
        for api, messages in fixtures.items():
            with self.subTest(api=api):
                self.assertIs(close_tool_pairs(api, messages), messages)
                self.assertEqual(len(messages), 2)
                self.assertIn('did not complete', json.dumps(messages[-1]))
                close_tool_pairs(api, messages)
                self.assertEqual(len(messages), 2)

    def test_new_conversation_and_continuation_clone_saved_history(self):
        original = begin_conversation('openai-chat', 'system', 'original', {})
        original['messages'].append({'role': 'assistant', 'content': 'invalid draft'})
        previous = SimpleNamespace(conversation=original, prompt='{}')
        result = begin_conversation('openai-chat', 'system', 'repair', {}, previous)
        self.assertEqual(result['system'], 'system' + REVISION_CONTRACT)
        self.assertEqual(result['messages'][-1], {'role': 'user', 'content': 'repair'})
        result['messages'][0]['content'] = 'changed'
        self.assertEqual(original['messages'][0]['content'], 'original')
        self.assertEqual(len(original['messages']), 2)

    def test_legacy_checkpoint_recovers_payload_and_tool_results(self):
        previous = SimpleNamespace(prompt='{"system":"old","user":"original"}',
                                   payload={'status': 'draft'}, raw=None,
                                   tool_calls=[{'result': 'kept'}])
        result = begin_conversation('openai-chat', 'new instructions', 'repair',
                                    {'validation_feedback': ['issue']}, previous)
        self.assertEqual(result['messages'][1]['content'], '{"status": "draft"}')
        revision = json.loads(result['messages'][-1]['content'])
        self.assertEqual(revision['revision_instructions'], 'new instructions')
        self.assertEqual(revision['context']['previous_tool_results'], [{'result': 'kept'}])

    def test_continuation_rejects_protocol_change(self):
        previous = SimpleNamespace(prompt='{}', conversation={
            'api': 'openai-chat', 'system': 'system', 'messages': []})
        with self.assertRaisesRegex(ValueError, 'protocol does not match'):
            begin_conversation('openai-responses', 'system', 'repair', {}, previous)


if __name__ == '__main__':
    unittest.main()
