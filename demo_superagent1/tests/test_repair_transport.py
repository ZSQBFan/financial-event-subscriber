from __future__ import annotations

import copy
import io
import json
import os
from concurrent.futures import ThreadPoolExecutor
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from demo_superagent1.model import ModelAdapter, ModelResult


class RepairTransportTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True))

    @staticmethod
    def reply(api, text):
        if api == 'openai-chat':
            data = {'choices': [{'message': {'role': 'assistant', 'content': text}}]}
        elif api == 'openai-responses':
            data = {'status': 'completed', 'output': [{'type': 'message', 'role': 'assistant',
                    'content': [{'type': 'output_text', 'text': text}]}]}
        else:
            data = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
        response = io.BytesIO(json.dumps(data).encode())
        response.headers = {'Content-Type': 'application/json'}
        return response

    @staticmethod
    def adapter(api):
        return ModelAdapter('live', api=api, model='fixture-model', base_url='https://fixture.test/v1',
                            max_output_tokens=1000)

    def test_invalid_json_repairs_append_real_assistant_and_user_turns_in_all_protocols(self):
        for api in ('openai-chat', 'openai-responses', 'anthropic-messages'):
            with self.subTest(api=api):
                adapter = self.adapter(api)
                bodies = []
                replies = iter(['{"broken":', '{"patches": []}', '{"ok": true}'])

                def respond(request, **kwargs):
                    bodies.append(json.loads(request.data))
                    return self.reply(api, next(replies))

                with patch('urllib.request.urlopen', side_effect=respond):
                    first = adapter.request('stable system', {'message': 'original'})
                    self.assertIsNotNone(first.error)
                    second = adapter.request('repair fields', {'validation_feedback': {'/x': 'fix x'}},
                                             previous_result=first)
                    third = adapter.request('repair fields', {'validation_feedback': {'/y': 'fix y'}},
                                            previous_result=second)
                self.assertIsNone(third.error)
                key = 'input' if api == 'openai-responses' else 'messages'
                prefix = 1 if api == 'openai-chat' else 0
                messages = bodies[2][key][prefix:]
                self.assertEqual([item['role'] for item in messages],
                                 ['user', 'assistant', 'user', 'assistant', 'user'])
                self.assertEqual(messages[0], bodies[0][key][prefix])
                assistant_text = messages[1]['content']
                if isinstance(assistant_text, list):
                    assistant_text = ''.join(block.get('text', '') for block in assistant_text)
                self.assertEqual(assistant_text, '{"broken":')
                self.assertIn('/x', messages[2]['content'])
                self.assertIn('/y', messages[4]['content'])
                system_key = 'instructions' if api == 'openai-responses' else 'system'
                if api == 'openai-chat':
                    self.assertEqual(bodies[2]['messages'][0], bodies[0]['messages'][0])
                else:
                    self.assertEqual(bodies[2][system_key], bodies[0][system_key])
                self.assertEqual(first.conversation['messages'][0], messages[0])
                self.assertEqual(len(first.conversation['messages']), 2)
                self.assertEqual(len(second.conversation['messages']), 4)
                self.assertEqual(len(third.conversation['messages']), 6)

    def test_adapter_option_filter_preserves_required_arguments_and_opt_in(self):
        from demo_superagent1.flow.routing import _model_call
        def legacy(*, draft):
            return draft

        def partial_adapter(*, draft, repair_kind, previous_result):
            return draft, repair_kind, previous_result

        args = dict(draft='original', previous_result='previous',
                    optional_kwargs={'repair_kind': 'identity', 'allowed_remove_paths': []})
        self.assertEqual(_model_call(legacy, **args)(), 'original')
        self.assertEqual(_model_call(partial_adapter, **args)(), ('original', 'identity', 'previous'))
        with self.assertRaises(TypeError):
            _model_call(legacy, unexpected=True, **args)()

    def test_parent_repair_only_reopens_current_catalogue_on_the_wire(self):
        adapter = self.adapter('openai-chat')
        ticket = {'kind': 'object', 'proposed_name': 'Copper'}
        index = SimpleNamespace(context=lambda: {}, invoke=lambda *_: {})
        for rewrite in (False, True):
            with self.subTest(rewrite=rewrite), patch('urllib.request.urlopen', side_effect=[
                    self.reply('openai-chat', '{}') for _ in range(3)]) as http:
                first = adapter.request('stable', {})
                second = adapter.repair_review(ticket, [], index, first,
                    {'/placement/parent_ids': '请用 object_details 读取父级'}, draft={},
                    rewrite=rewrite, previous_result=first)
                adapter.repair_review(ticket, [], index, first, {'/kind': '格式错误'}, draft={},
                                      previous_result=second)
                body, plain = [json.loads(call.args[0].data) for call in http.call_args_list[1:]]
                names = {t['function']['name'] for t in body.get('tools', [])}
                self.assertIn('不是外部搜索', json.dumps(body['messages'][-1], ensure_ascii=False))
                self.assertIn('object_details', names)
                self.assertFalse(names & {'web_search', 'web_fetch', 'tag_history'})
                self.assertNotIn('tools', plain)

    def test_short_repair_does_not_register_an_unsent_full_catalogue(self):
        adapter = self.adapter('openai-chat')
        shown = []
        index = SimpleNamespace(context=lambda: shown.append('full') or {},
                                parent_context=lambda: {'suggested_parent_objects': [{'id': 'parent'}]})
        previous = ModelResult({}, 'live', 'fixture-model', '', 0)
        for rewrite in (False, True):
            with self.subTest(rewrite=rewrite), patch.object(adapter, 'request') as request:
                adapter.repair_review({'kind': 'object'}, [], index, previous, {'/kind': 'fix'},
                                      draft={}, previous_result=previous, rewrite=rewrite)
                self.assertEqual(shown, [])
                self.assertEqual(request.call_args.args[1]['suggested_parent_objects'], [{'id': 'parent'}])

    def test_repair_entry_points_forward_previous_result(self):
        adapter = self.adapter('openai-chat')
        previous = ModelResult({}, 'live', 'fixture-model', '', 0)
        ticket = {'kind': 'object', 'proposed_name': 'Copper'}
        with patch.object(adapter, 'request', return_value=previous) as request:
            calls = [
                lambda: adapter.repair_tag({}, [], previous, {'/tags': 'fix'}, draft={}, previous_result=previous),
                lambda: adapter.repair_review(ticket, [], [], previous, {'/decision': 'fix'}, draft={}, previous_result=previous),
                lambda: adapter.repair_continuation(ticket, [], {}, previous, {'/action': 'fix'}, draft={}, mode='fields', previous_result=previous),
                lambda: adapter.plan_proposal({}, {}, {}, previous_result=previous),
                lambda: adapter.resolve_rejected_tag('research', {}, previous_result=previous),
            ]
            for call in calls:
                call()
                self.assertIs(request.call_args.kwargs['previous_result'], previous)

    def test_legacy_prompt_and_raw_resume_without_current_output_in_prompt(self):
        adapter = self.adapter('openai-chat')
        with patch('urllib.request.urlopen', side_effect=[self.reply('openai-chat', '{"broken":'),
                                                        self.reply('openai-chat', '{"ok": true}')]) as http:
            first = adapter.request('stable', {'message': 'source'})
            legacy = ModelResult(None, 'live', first.model, first.prompt, 0, raw=first.raw)
            adapter.request('repair', {'validation_feedback': {'/': 'fix'}}, previous_result=legacy)
        messages = json.loads(http.call_args.args[0].data)['messages']
        self.assertEqual([item['role'] for item in messages], ['system', 'user', 'assistant', 'user'])
        self.assertNotIn('{"broken":', json.loads(first.prompt)['conversation']['messages'][0]['content'])

    def test_tool_context_survives_repair_without_reopening_tools_or_reasoning(self):
        tool = {'type': 'function', 'function': {'name': 'lookup', 'description': 'fixture',
                                               'parameters': {'type': 'object', 'properties': {}}}}
        for api in ('openai-chat', 'openai-responses', 'anthropic-messages'):
            with self.subTest(api=api):
                bodies = []

                def respond(request, **kwargs):
                    bodies.append(json.loads(request.data))
                    if len(bodies) == 1:
                        if api == 'openai-chat':
                            raw = {'choices': [{'message': {'role': 'assistant', 'content': None,
                                'reasoning_content': 'private-chain', 'tool_calls': [{'id': 'call1',
                                'type': 'function', 'function': {'name': 'lookup', 'arguments': '{}'}}]}}]}
                        elif api == 'openai-responses':
                            raw = {'output': [{'type': 'reasoning', 'id': 'secret', 'summary': []},
                                {'type': 'function_call', 'call_id': 'call1', 'name': 'lookup', 'arguments': '{}'}]}
                        else:
                            raw = {'stop_reason': 'tool_use', 'content': [
                                {'type': 'thinking', 'thinking': 'private-chain', 'signature': 'signed'},
                                {'type': 'tool_use', 'id': 'call1', 'name': 'lookup', 'input': {}}]}
                        response = io.BytesIO(json.dumps(raw).encode())
                        response.headers = {'Content-Type': 'application/json'}
                        return response
                    return self.reply(api, '{"ok": true}')

                with patch('urllib.request.urlopen', side_effect=respond):
                    adapter = self.adapter(api)
                    original = adapter.request('stable', {'message': 'source'}, tools=[tool],
                                               local_tool=lambda *_: {'found': 'Copper'})
                    adapter.request('repair', {'validation_feedback': {'/ok': 'fix'}},
                                    tools=[tool], previous_result=original)
                self.assertIn('tools', bodies[1])
                self.assertNotIn('tools', bodies[2])
                self.assertNotIn('tool_choice', bodies[2])
                self.assertIn('Copper', json.dumps(bodies[2]))
                self.assertIn('call1', json.dumps(bodies[2]))
                self.assertNotIn('private-chain', json.dumps(bodies[2]))
                self.assertNotIn('"type": "reasoning"', json.dumps(bodies[2]))
                if api != 'openai-responses':
                    self.assertIn('private-chain', json.dumps(bodies[1]))

    def test_concurrent_repairs_clone_history_and_new_task_starts_clean(self):
        adapter = self.adapter('openai-chat')
        with patch('urllib.request.urlopen', return_value=self.reply('openai-chat', '{"ok": true}')):
            first = adapter.request('stable', {'task': 'original'})
        saved = copy.deepcopy(first.conversation)
        bodies = []

        def respond(request, **kwargs):
            bodies.append(json.loads(request.data))
            return self.reply('openai-chat', '{"ok": true}')

        with patch('urllib.request.urlopen', side_effect=respond), ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda name: adapter.request('stable', {'feedback': name},
                                                                previous_result=first), ['left', 'right']))
            adapter.request('stable', {'task': 'fresh'})
        self.assertEqual(first.conversation, saved)
        for result in results:
            self.assertEqual(len(result.conversation['messages']), 4)
        self.assertNotIn('original', json.dumps(bodies[-1]))
        self.assertEqual(len(bodies[-1]['messages']), 2)

    def test_old_checkpoint_keeps_tool_results_and_visible_failed_answer(self):
        previous = ModelResult(None, 'live', 'fixture-model',
            json.dumps({'system': 'stable', 'user': 'original user'}), 0,
            raw={'choices': [{'message': {'content': '{"broken":', 'reasoning_content': 'private-chain'}}]},
            tool_calls=[{'name': 'lookup', 'arguments': {'name': 'Copper'}, 'result': {'definition': 'metal'}}])
        with patch('urllib.request.urlopen', return_value=self.reply('openai-chat', '{"ok": true}')) as http:
            self.adapter('openai-chat').request('repair', {'validation_feedback': {'/': 'fix'}},
                                               previous_result=previous)
        body = json.loads(http.call_args.args[0].data)
        self.assertIn('metal', json.dumps(body))
        self.assertNotIn('private-chain', json.dumps(body))
        self.assertEqual(body['messages'][1]['content'], 'original user')

    def test_regenerate_helper_does_not_inject_raw_reasoning_as_user_data(self):
        adapter = self.adapter('openai-chat')
        raw = {'choices': [{'message': {'content': 'invalid', 'reasoning_content': 'private-chain'}}]}
        with patch('urllib.request.urlopen', return_value=self.reply('openai-chat', '{"ok": true}')):
            previous = adapter.request('stable', {})
        previous.raw = raw
        ticket = {'kind': 'object', 'proposed_name': 'Copper'}
        with patch.object(adapter, 'request', return_value=previous) as request:
            adapter.repair_review(ticket, [], [], previous, {'/': 'fix'}, draft=None,
                                  previous_result=previous)
        self.assertNotIn('private-chain', json.dumps(request.call_args.args[1]))

    def test_unexpected_tool_call_keeps_a_valid_repair_transcript(self):
        raw = {'choices': [{'message': {'role': 'assistant', 'content': None, 'tool_calls': [
            {'id': 'unexpected', 'type': 'function', 'function': {'name': 'lookup', 'arguments': '{}'}}]}}]}
        first_response = io.BytesIO(json.dumps(raw).encode())
        first_response.headers = {'Content-Type': 'application/json'}
        with patch('urllib.request.urlopen', side_effect=[first_response, self.reply('openai-chat', '{"ok": true}')]) as http:
            adapter = self.adapter('openai-chat')
            first = adapter.request('stable', {})
            self.assertEqual(first.error, 'unexpected tool calls')
            adapter.request('repair', {'validation_feedback': {'/': 'return JSON'}}, previous_result=first)
        messages = json.loads(http.call_args.args[0].data)['messages']
        self.assertEqual(messages[-2]['role'], 'tool')
        self.assertEqual(messages[-2]['tool_call_id'], 'unexpected')

    def test_checkpoint_prompt_with_nonobject_json_still_resumes_visible_payload(self):
        previous = ModelResult({'answer': 'old'}, 'live', 'fixture-model', '[]', 0)
        with patch('urllib.request.urlopen', return_value=self.reply('openai-chat', '{"ok": true}')) as http:
            result = self.adapter('openai-chat').request('repair', {}, previous_result=previous)
        self.assertIsNone(result.error)
        self.assertEqual(json.loads(http.call_args.args[0].data)['messages'][1]['role'], 'assistant')

    def test_legacy_unfinished_tool_call_is_closed_before_repair_input(self):
        previous = ModelResult(None, 'live', 'fixture-model',
            json.dumps({'system': 'stable', 'user': 'source'}), 0, raw={'choices': [{'message': {
                'content': None, 'tool_calls': [{'id': 'legacy-call', 'type': 'function',
                    'function': {'name': 'lookup', 'arguments': '{}'}}]}}]})
        with patch('urllib.request.urlopen', return_value=self.reply('openai-chat', '{"ok": true}')) as http:
            self.adapter('openai-chat').request('repair', {}, previous_result=previous)
        messages = json.loads(http.call_args.args[0].data)['messages']
        self.assertEqual(messages[-2]['role'], 'tool')
        self.assertEqual(messages[-2]['tool_call_id'], 'legacy-call')

    def test_tagger_repairs_do_not_repeat_task_data_for_either_taxonomy_or_protocol(self):
        for taxonomy in ('hierarchical', 'hierarchical-full'):
            for api in ('openai-chat', 'openai-responses', 'anthropic-messages'):
                with self.subTest(taxonomy=taxonomy, api=api):
                    adapter = ModelAdapter('live', taxonomy=taxonomy, api=api, model='fixture-model',
                                           base_url='https://fixture.test/v1', max_output_tokens=1000)
                    bodies = []

                    def respond(request, **kwargs):
                        bodies.append(json.loads(request.data))
                        return self.reply(api, '{"tags": [], "proposals": []}')

                    message = {'title': 'unique-original-source'}
                    with patch('urllib.request.urlopen', side_effect=respond):
                        original = adapter.tag(message, [])
                        adapter.repair_tag(message, [], original, {'/tags': 'fix'},
                                           draft=original.payload, previous_result=original)
                    key = 'input' if api == 'openai-responses' else 'messages'
                    last_user = bodies[-1][key][-1]['content']
                    self.assertNotIn('unique-original-source', last_user)
                    repair_context = json.loads(last_user)['context']
                    self.assertNotIn('root_objects', repair_context)
                    self.assertNotIn('full_object_index', repair_context)
                    self.assertEqual(json.dumps(bodies[-1], ensure_ascii=False).count('unique-original-source'), 1)

    def test_legacy_tagger_repairs_preserve_each_taxonomy_directory_shape(self):
        previous = ModelResult({}, 'live', 'fixture-model', '', 0)
        for taxonomy, directory_key in (('hierarchical', 'root_objects'),
                                        ('hierarchical-full', 'full_object_index')):
            with self.subTest(taxonomy=taxonomy):
                adapter = ModelAdapter('live', taxonomy=taxonomy)
                with patch.object(adapter, 'request', return_value=previous) as request:
                    adapter.repair_tag({'title': 'source'}, [], previous, {'/tags': 'fix'},
                                       draft={}, previous_result=previous)
                self.assertIn(directory_key, request.call_args.args[1])
                self.assertEqual(request.call_args.args[1]['message'], {'title': 'source'})


if __name__ == '__main__':
    unittest.main()
