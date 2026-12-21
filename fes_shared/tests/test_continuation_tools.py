"""Continuation tool opt-in contracts at the serialized HTTP boundary."""
import copy
import io
import json
import unittest
from unittest.mock import patch

from fes_shared.llm.client import ModelClient
from fes_shared.tests.wire import PROTOCOLS


def text_reply(api, payload):
    text = json.dumps(payload)
    if api == 'openai-chat':
        return {'choices': [{'message': {'role': 'assistant', 'content': text}}]}
    if api == 'openai-responses':
        return {'status': 'completed', 'output': [{'type': 'message', 'role': 'assistant',
                'content': [{'type': 'output_text', 'text': text}]}]}
    return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}


def tool_reply(api, name, call_id):
    if api == 'openai-chat':
        return {'choices': [{'message': {'role': 'assistant', 'content': None, 'tool_calls': [
            {'id': call_id, 'type': 'function', 'function': {'name': name, 'arguments': '{"id":"parent"}'}}]}}]}
    if api == 'openai-responses':
        return {'status': 'completed', 'output': [{'type': 'function_call', 'call_id': call_id,
                'name': name, 'arguments': '{"id":"parent"}'}]}
    return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': call_id,
            'name': name, 'input': {'id': 'parent'}}]}


def tool_schema(name):
    return {'type': 'function', 'function': {'name': name, 'description': name,
            'parameters': {'type': 'object', 'properties': {'id': {'type': 'string'}}}}}


class ContinuationToolsTests(unittest.TestCase):
    def wire(self, api, replies):
        bodies = []
        pending = iter(replies)

        def respond(request, **kwargs):
            self.assertTrue(request.full_url.startswith('http://127.0.0.1:9/'))
            bodies.append(json.loads(request.data))
            response = io.BytesIO(json.dumps(next(pending)).encode())
            response.headers = {'Content-Type': 'application/json'}
            return response

        return bodies, patch('urllib.request.urlopen', side_effect=respond)

    def client(self, api, executions):
        def execute(name, arguments, allowed, history_lookup, local_tool):
            executions.append((name, set(allowed)))
            args = json.loads(arguments) if isinstance(arguments, str) else arguments
            if name not in allowed:
                return {'name': name, 'arguments': args, 'result': {'error': 'undeclared tool'}}
            return {'name': name, 'arguments': args, 'result': local_tool(name, args)}

        return ModelClient({'api': api, 'model': 'fixture', 'api_key': 'fixture-key',
                            'base_url': 'http://127.0.0.1:9/v1'}, tool_executor=execute)

    @staticmethod
    def declared_names(api, body):
        return {tool['function']['name'] if api == 'openai-chat' else tool['name']
                for tool in body.get('tools', [])}

    def test_opt_in_continuation_declares_and_executes_current_local_tools(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                executions, local_calls = [], []
                client = self.client(api, executions)
                bodies, http = self.wire(api, [text_reply(api, {'draft': True}),
                    tool_reply(api, 'object_details', 'current-call'), text_reply(api, {'ok': True})])

                def local_tool(name, args):
                    local_calls.append((name, args))
                    return {'name': 'hidden-parent', 'id': args['id']}

                with http:
                    first = client.request('stable system', {'source': 'original'})
                    saved = copy.deepcopy(first.conversation)
                    result = client.request('repair parent', {'validation_feedback': 'look up parent'},
                        tools=[tool_schema('object_details')], local_tool=local_tool,
                        previous_result=first, allow_continuation_tools=True)

                self.assertIsNone(result.error)
                self.assertEqual(result.payload, {'ok': True})
                self.assertEqual(len(bodies), 3)
                self.assertEqual(executions, [('object_details', {'object_details'})])
                self.assertEqual(local_calls, [('object_details', {'id': 'parent'})])
                self.assertEqual(first.conversation, saved)
                for body in bodies[1:]:
                    self.assertEqual(self.declared_names(api, body), {'object_details'})
                    self.assertEqual(body['tool_choice'], {'type': 'auto'} if api == 'anthropic-messages' else 'auto')
                key = 'input' if api == 'openai-responses' else 'messages'
                initial = bodies[0][key]
                self.assertEqual(bodies[1][key][:len(initial)], initial)
                self.assertEqual(bodies[2][key][:len(bodies[1][key])], bodies[1][key])
                self.assertIn('current-call', json.dumps(bodies[2]))
                self.assertIn('hidden-parent', json.dumps(bodies[2]))
                self.assertIn('current-call', json.dumps(result.conversation))
                self.assertIn('hidden-parent', json.dumps(result.conversation))

    def test_default_and_explicit_false_keep_continuation_tools_disabled(self):
        for api in PROTOCOLS:
            for options in ({}, {'allow_continuation_tools': False}):
                with self.subTest(api=api, options=options):
                    executions = []
                    client = self.client(api, executions)
                    bodies, http = self.wire(api, [text_reply(api, {'draft': True}),
                        tool_reply(api, 'object_details', 'blocked-call')])
                    with http:
                        previous = client.request('stable', {})
                        result = client.request('repair', {}, tools=[tool_schema('object_details')],
                            previous_result=previous, **options)

                    self.assertEqual(result.error, 'unexpected tool calls')
                    self.assertEqual(executions, [])
                    self.assertNotIn('tools', bodies[-1])
                    self.assertNotIn('tool_choice', bodies[-1])

    def test_opt_in_with_no_current_tools_does_not_recover_historical_tools(self):
        for api in PROTOCOLS:
            for tools in (None, []):
                with self.subTest(api=api, tools=tools):
                    executions, local_calls = [], []
                    client = self.client(api, executions)
                    bodies, http = self.wire(api, [tool_reply(api, 'old_lookup', 'historical-call'),
                        text_reply(api, {'draft': True}), tool_reply(api, 'old_lookup', 'blocked-call')])

                    def local_tool(name, args):
                        local_calls.append(name)
                        return {'historical': 'kept for context'}

                    with http:
                        previous = client.request('stable', {}, tools=[tool_schema('old_lookup')],
                            local_tool=local_tool)
                        result = client.request('repair', {}, tools=tools, previous_result=previous,
                            allow_continuation_tools=True, local_tool=local_tool)

                    self.assertEqual(result.error, 'unexpected tool calls')
                    self.assertEqual(executions, [('old_lookup', {'old_lookup'})])
                    self.assertEqual(local_calls, ['old_lookup'])
                    self.assertNotIn('tools', bodies[-1])
                    self.assertNotIn('tool_choice', bodies[-1])
                    self.assertIn('historical-call', json.dumps(bodies[-1]))
                    self.assertIn('kept for context', json.dumps(bodies[-1]))

    def test_opt_in_executor_receives_only_current_allowlist_not_historical_tools(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                executions, local_calls = [], []
                client = self.client(api, executions)
                bodies, http = self.wire(api, [tool_reply(api, 'old_lookup', 'historical-call'),
                    text_reply(api, {'draft': True}), tool_reply(api, 'old_lookup', 'blocked-call'),
                    tool_reply(api, 'object_details', 'current-call'), text_reply(api, {'ok': True})])

                def local_tool(name, args):
                    local_calls.append(name)
                    return {'found': name}

                with http:
                    previous = client.request('stable', {}, tools=[tool_schema('old_lookup')],
                        local_tool=local_tool)
                    result = client.request('repair', {}, tools=[tool_schema('object_details')],
                        previous_result=previous, allow_continuation_tools=True, local_tool=local_tool)

                self.assertIsNone(result.error)
                self.assertEqual(executions, [('old_lookup', {'old_lookup'}),
                    ('old_lookup', {'object_details'}), ('object_details', {'object_details'})])
                self.assertEqual(local_calls, ['old_lookup', 'object_details'])
                for body in bodies[2:]:
                    self.assertEqual(self.declared_names(api, body), {'object_details'})
                self.assertIn('undeclared tool', json.dumps(bodies[3]))
                self.assertIn('historical-call', json.dumps(bodies[2]))
                self.assertEqual(result.payload, {'ok': True})

    def test_opt_in_is_request_local_and_does_not_enable_the_next_continuation(self):
        for api in PROTOCOLS:
            with self.subTest(api=api):
                executions = []
                client = self.client(api, executions)
                bodies, http = self.wire(api, [text_reply(api, {'draft': True}),
                    text_reply(api, {'repaired': True}), tool_reply(api, 'object_details', 'blocked-call')])
                tools = [tool_schema('object_details')]
                with http:
                    previous = client.request('stable', {})
                    repaired = client.request('repair', {}, tools=tools, previous_result=previous,
                        allow_continuation_tools=True)
                    result = client.request('repair again', {}, tools=tools, previous_result=repaired)

                self.assertIsNone(repaired.error)
                self.assertEqual(self.declared_names(api, bodies[1]), {'object_details'})
                self.assertEqual(result.error, 'unexpected tool calls')
                self.assertNotIn('tools', bodies[2])
                self.assertNotIn('tool_choice', bodies[2])
                self.assertEqual(executions, [])


if __name__ == '__main__':
    unittest.main()
