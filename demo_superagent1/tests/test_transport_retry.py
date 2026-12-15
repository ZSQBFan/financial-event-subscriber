from __future__ import annotations

import io
import json
import os
import threading
import unittest
from concurrent.futures import CancelledError, ThreadPoolExecutor
from http.client import IncompleteRead, RemoteDisconnected
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from demo_superagent1.model import ModelAdapter
from demo_superagent1.tag_history import HISTORY_TOOL
from demo_superagent1.tools import TOOL_SCHEMAS


class TransportRetryTests(unittest.TestCase):
    env = {'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://model.example.test/v1',
           'LLM_MODEL': 'mock-model', 'LLM_API_KEY': 'test-key', 'DEEPSEEK_API_KEY': 'web-test-key'}

    def setUp(self):
        self.enterContext(patch.dict(os.environ, self.env, clear=True))

    @staticmethod
    def json_response(data):
        response = io.BytesIO(json.dumps(data).encode())
        response.headers = {'Content-Type': 'application/json'}
        return response

    @classmethod
    def chat_response(cls, text='{"ok": true}', usage=None, tool_calls=None):
        message = {'content': text}
        if tool_calls is not None:
            message['tool_calls'] = tool_calls
        return cls.json_response({'model': 'reported-model', 'choices': [{'message': message}], 'usage': usage})

    def test_explicit_model_settings_reach_the_http_request(self):
        os.environ.update(LLM_API='openai-responses', LLM_REASONING_EFFORT='low', LLM_TOOL_CONCURRENCY='12')
        model = ModelAdapter('live', api='openai-chat', model='override-model',
                             base_url='https://override.example.test/v1/',
                             reasoning_effort='high', tool_concurrency=2)
        with patch('urllib.request.urlopen', return_value=self.chat_response()) as http:
            result = model.request('Return JSON', {'fixture': 1})
        request = http.call_args.args[0]
        body = json.loads(request.data)
        self.assertEqual(request.full_url, 'https://override.example.test/v1/chat/completions')
        self.assertEqual((body['model'], body['reasoning_effort']), ('override-model', 'high'))
        self.assertEqual(result.params['tool_concurrency'], 2)
        self.assertEqual(result.payload, {'ok': True})

    def test_stage_route_keeps_preflight_and_immediate_url_and_key_paired(self):
        os.environ.update(LLM_TAGGER_BASE_URL='https://stage.example.test/v1',
                          LLM_TAGGER_API_KEY='stage-key')
        model = ModelAdapter('live', api='openai-chat', model='fixture-model',
                             base_url='https://explicit.example.test/v1')
        with patch('urllib.request.urlopen', return_value=self.chat_response()) as http:
            model.prepare_model_settings(stages=('tagger',))
            prepared = model._prepared_routes['tagger']
            self.assertEqual(prepared[1:], ('https://stage.example.test/v1', 'stage-key'))
            model.request('Return JSON', {'fixture': 1}, stage='tagger')
        self.assertEqual(http.call_args.args[0].full_url,
                         'https://stage.example.test/v1/chat/completions')

        immediate = ModelAdapter('live', api='openai-chat', model='fixture-model',
                                 base_url='https://explicit.example.test/v1')
        with patch('urllib.request.urlopen', return_value=self.chat_response()) as http:
            immediate.request('Return JSON', {'fixture': 1}, stage='tagger')
        self.assertEqual(http.call_args.args[0].full_url,
                         'https://stage.example.test/v1/chat/completions')

    def test_missing_live_model_keeps_legacy_empty_model_setting(self):
        os.environ.pop('LLM_MODEL', None)
        model = ModelAdapter('live')
        self.assertEqual(model.model_settings()['model'], '')

    def test_concurrent_stages_keep_protocol_model_effort_and_credentials_per_request(self):
        os.environ.update(LLM_ROUTER_MODEL='flash', LLM_WORKER_REASONING_EFFORT='high',
                          LLM_TAGGER_API_KEY='tagger-key')
        model = ModelAdapter('live', model='haiku', reasoning_effort='low',
                             stage_overrides={'tagger': {'api': 'openai-responses'},
                                              'worker': {'api': 'openai-responses'}})
        expected = {
            'tagger': ('responses', 'haiku', 'low', 'tagger-key'),
            'router': ('completions', 'flash', 'low', 'test-key'),
            'worker': ('responses', 'haiku', 'high', 'test-key'),
        }
        roles = {(endpoint, name, effort): stage for stage, (endpoint, name, effort, _) in expected.items()}
        barrier = threading.Barrier(3)

        def respond(request, **_):
            body = json.loads(request.data)
            endpoint = request.full_url.rsplit('/', 1)[-1]
            responses = endpoint == 'responses'
            effort = body['reasoning']['effort'] if responses else body['reasoning_effort']
            stage = roles[endpoint, body['model'], effort]
            self.assertEqual(request.get_header('Authorization'), 'Bearer ' + expected[stage][3])
            self.assertNotIn('reasoning_effort' if responses else 'reasoning', body)
            messages = body['input'] if responses else body['messages']
            if messages[-1].get('type') == 'function_call_output':
                self.assertEqual(stage, 'tagger')
                self.assertEqual(messages[-1]['call_id'], 'directory')
            else:
                barrier.wait(timeout=5)
                if stage == 'tagger':
                    return self.json_response({'output': [{
                        'type': 'function_call', 'call_id': 'directory', 'name': 'object_lookup',
                        'arguments': json.dumps({'queries': ['Copper']}),
                    }]})
            text = json.dumps({'stage': stage})
            if responses:
                return self.json_response({'output': [{'type': 'message', 'content': [
                    {'type': 'output_text', 'text': text}]}]})
            return self.chat_response(text)

        with patch('urllib.request.urlopen', side_effect=respond), ThreadPoolExecutor(max_workers=3) as pool:
            jobs = {
                'tagger': pool.submit(model.tag, {'title': 'Copper'}, []),
                'router': pool.submit(model.plan_proposal, {}, {}, {}),
                'worker': pool.submit(model.review, {'kind': 'object'}, [], []),
            }
            results = {stage: job.result(timeout=10) for stage, job in jobs.items()}
        for stage, result in results.items():
            with self.subTest(stage=stage):
                self.assertIsNone(result.error)
                self.assertEqual(result.payload, {'stage': stage})
                endpoint, name, effort, _ = expected[stage]
                api = 'openai-responses' if endpoint == 'responses' else 'openai-chat'
                self.assertEqual((result.params['api'], result.model, result.params['reasoning_effort']),
                                 (api, name, effort))
        self.assertEqual(len(results['tagger'].requests), 2)
        self.assertEqual(model.model_settings(), {'model': 'haiku', 'api': 'openai-chat', 'reasoning_effort': 'low'})

    def test_chat_recovers_on_fourth_attempt_of_same_request(self):
        usage = {'prompt_tokens': 2, 'completion_tokens': 1}
        replies = [TimeoutError('read timeout'), URLError(ConnectionResetError('reset test-key')),
                   RemoteDisconnected('connection closed'), self.chat_response(usage=usage)]
        with patch('urllib.request.urlopen', side_effect=replies) as http:
            result = ModelAdapter('live').request('Return JSON', {'fixture': 1})
        self.assertEqual(http.call_count, 4)
        self.assertEqual(len({call.args[0].data for call in http.call_args_list}), 1)
        self.assertEqual(result.payload, {'ok': True})
        self.assertIsNone(result.error)
        self.assertEqual(result.usage, usage)
        self.assertEqual([(row['turn'], row['attempt']) for row in result.requests], [(1, n) for n in range(1, 5)])
        self.assertIn('read timeout', result.requests[0]['error'])
        self.assertIn('reset [REDACTED]', result.requests[1]['error'])
        self.assertIn('connection closed', result.requests[2]['error'])
        self.assertIsNone(result.requests[3]['error'])
        self.assertEqual([row['usage'] for row in result.requests], [None, None, None, usage])
        self.assertEqual([row['retryable'] for row in result.requests], [True, True, True, False])
        self.assertFalse(any(row['exhausted'] for row in result.requests))

    def test_chat_exhausts_at_four_connections(self):
        with patch('urllib.request.urlopen', side_effect=TimeoutError('read timeout')) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 4)
        self.assertIsNone(result.payload)
        self.assertIsNone(result.usage)
        self.assertEqual(result.error, 'live request failed: read timeout')
        self.assertEqual([row['attempt'] for row in result.requests], [1, 2, 3, 4])
        self.assertEqual([row['error'] for row in result.requests], [result.error] * 4)
        self.assertEqual([row['exhausted'] for row in result.requests], [False, False, False, True])

    def test_chat_hard_http_error_and_semantic_json_error_do_not_retry(self):
        refusal = HTTPError(self.env['LLM_BASE_URL'], 401, 'denied', {}, io.BytesIO(b'denied test-key'))
        with patch('urllib.request.urlopen', side_effect=refusal) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 1)
        self.assertEqual(result.error, 'HTTP 401: denied [REDACTED]')
        self.assertFalse(result.requests[0]['retryable'])
        with patch('urllib.request.urlopen', return_value=self.chat_response('invalid')) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 1)
        self.assertTrue(result.error.startswith('invalid model JSON:'))
        self.assertIsNone(result.requests[0]['error'])

    def test_chat_accepts_one_fenced_object_and_preserves_raw(self):
        for text in ('```json\n{"ok": true}\n```', ' \n```\r\n{"ok": true}\r\n```\n',
                     '```JSON\n{"text": "contains ``` inside JSON"}\n```'):
            with self.subTest(text=text), patch('urllib.request.urlopen', return_value=self.chat_response(text)) as http:
                result = ModelAdapter('live').request('Return JSON', {})
                self.assertEqual(http.call_count, 1)
                self.assertIsInstance(result.payload, dict)
                self.assertIsNone(result.error)
                self.assertEqual(result.params['output_normalization'], 'markdown_json_fence')
                self.assertEqual(result.raw['choices'][0]['message']['content'], text)

    def test_responses_accepts_fenced_object_after_completed_stream(self):
        os.environ['LLM_API'] = 'openai-responses'
        text = '```json\n{"ok": true}\n```'
        raw = {'status': 'completed', 'model': 'reported-model', 'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': text}]},
        ]}
        with patch('urllib.request.urlopen', return_value=self.stream(self.event('response.completed', response=raw))):
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.raw, raw)
        self.assertEqual(result.params['output_normalization'], 'markdown_json_fence')
        self.assertEqual(result.requests[0]['reported_model'], 'reported-model')

    def test_rejects_output_outside_single_json_object_fence(self):
        object_block = '```json\n{"ok": true}\n```'
        texts = (object_block + '\n**Rationale**: explanation', 'explanation\n' + object_block,
                 object_block + '\n' + object_block, '```json\n{"ok":\n```',
                 '```json\n[1, 2]\n```', '```json\n{"ok": true}',
                 '```python\n{"ok": true}\n```', '```\n' + object_block + '\n```')
        for text in texts:
            with self.subTest(text=text), patch('urllib.request.urlopen', return_value=self.chat_response(text)) as http:
                result = ModelAdapter('live').request('Return JSON', {})
                self.assertEqual(1, http.call_count)
                self.assertIsNone(result.payload)
                self.assertTrue(result.error.startswith('invalid model JSON:'))
                self.assertNotIn('output_normalization', result.params)

    def test_bare_json_has_no_normalization_marker(self):
        with patch('urllib.request.urlopen', return_value=self.chat_response(' {"ok": true} ')):
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(result.payload, {'ok': True})
        self.assertNotIn('output_normalization', result.params)

    def test_chat_http_errors_preserve_returned_usage_and_retry_temporary_status(self):
        failure_usage = {'prompt_tokens': 8, 'completion_tokens': 1}
        success_usage = {'prompt_tokens': 8, 'completion_tokens': 3}
        failure = HTTPError(self.env['LLM_BASE_URL'], 503, 'unavailable', {}, self.json_response({
            'model': 'reported-model', 'error': {'message': 'busy test-key'}, 'usage': failure_usage,
        }))
        with patch('urllib.request.urlopen', side_effect=[failure, self.chat_response(usage=success_usage)]) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 2)
        self.assertEqual([row['usage'] for row in result.requests], [failure_usage, success_usage])
        self.assertEqual(result.usage, {'prompt_tokens': 16, 'completion_tokens': 4})
        self.assertEqual(result.requests[0]['reported_model'], 'reported-model')
        self.assertIn('busy [REDACTED]', result.requests[0]['error'])

    @staticmethod
    def event(event_type, **data):
        return b'data: ' + json.dumps({'type': event_type, **data}).encode() + b'\n\n'

    @staticmethod
    def stream(*lines, failure=None):
        class Reply(io.BytesIO):
            headers = {'Content-Type': 'text/event-stream; charset=utf-8'}

            def __iter__(self):
                yield from io.BytesIO(self.getvalue())
                if failure is not None:
                    raise failure

        return Reply(b''.join(lines))

    def test_responses_retry_of_interrupted_stream_accounts_for_actual_usage(self):
        os.environ['LLM_API'] = 'openai-responses'
        usage1 = {'input_tokens': 3, 'output_tokens': 1, 'input_tokens_details': {'cached_tokens': 1}}
        usage2 = {'input_tokens': 4, 'output_tokens': 2, 'input_tokens_details': {'cached_tokens': 2}}
        usage3 = {'input_tokens': 6, 'output_tokens': 3}
        completed_usage = {'input_tokens': 7, 'output_tokens': 4, 'input_tokens_details': {'cached_tokens': 4}}
        output = [{'type': 'message', 'content': [{'type': 'output_text', 'text': '{"ok": true}'}]}]
        replies = [
            self.stream(self.event('response.in_progress', response={'model': 'mock-a', 'usage': usage1}),
                        self.event('response.output_text.done', text='{"must_not_commit": 1}'), failure=TimeoutError('read timeout')),
            self.stream(self.event('response.output_text.delta', delta='{"must_not_commit": 2}', usage=usage2), b'data: [DONE]\n\n'),
            self.stream(self.event('response.in_progress', response={'usage': usage3}), b'data: {"type": "response.compl'),
            self.stream(self.event('response.completed', response={'status': 'completed', 'output': output, 'usage': completed_usage})),
        ]
        with patch('urllib.request.urlopen', side_effect=replies) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 4)
        self.assertEqual(len({call.args[0].data for call in http.call_args_list}), 1)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual([row['usage'] for row in result.requests], [usage1, usage2, usage3, completed_usage])
        self.assertEqual(result.usage, {'input_tokens': 20, 'output_tokens': 10, 'input_tokens_details': {'cached_tokens': 7}})
        self.assertEqual(result.requests[0]['reported_model'], 'mock-a')
        self.assertIn('read timeout', result.requests[0]['error'])
        self.assertTrue(all('response.completed' in row['error'] for row in result.requests[1:3]))
        self.assertIsNone(result.error)

    def test_explicit_upstream_failure_retries_current_turn_with_usage(self):
        os.environ['LLM_API'] = 'openai-responses'
        failed_usage = {'input_tokens': 7, 'output_tokens': 2}
        failed = self.stream(self.event('response.failed', response={
            'model': 'reported-model', 'status': 'failed', 'usage': failed_usage,
            'error': {'code': 'upstream_stream_incomplete', 'message': 'upstream disconnected'},
        }))
        with patch('urllib.request.urlopen', side_effect=[failed, self.responses_ok()]) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual([row['attempt'] for row in result.requests], [1, 2])
        self.assertEqual(http.call_args_list[0].args[0].data, http.call_args_list[1].args[0].data)
        self.assertEqual(result.requests[0]['reported_model'], 'reported-model')
        self.assertEqual(result.requests[0]['usage'], failed_usage)
        self.assertTrue(result.requests[0]['retryable'])

    def responses_ok(self):
        return self.json_response({'status': 'completed', 'output': [
            {'type': 'message', 'content': [{'type': 'output_text', 'text': '{"ok": true}'}]},
        ]})

    def test_explicit_upstream_failure_exhausts_shared_retry_budget(self):
        os.environ['LLM_API'] = 'openai-responses'
        failed = lambda: self.stream(self.event('error', code='upstream_stream_incomplete',
                                               message='upstream disconnected'))
        with patch('urllib.request.urlopen', side_effect=[RemoteDisconnected('EOF'), *[failed() for _ in range(3)]]):
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertIsNone(result.payload)
        self.assertEqual([row['attempt'] for row in result.requests], [1, 2, 3, 4])
        self.assertEqual([row['exhausted'] for row in result.requests], [False, False, False, True])
        self.assertIn('upstream_stream_incomplete', result.error)

    def test_json_upstream_failure_retries_but_permanent_failure_does_not(self):
        os.environ['LLM_API'] = 'openai-responses'
        failed = lambda code: self.json_response({'status': 'failed', 'error': {'code': code}})
        with patch('urllib.request.urlopen', side_effect=[failed('upstream_stream_incomplete'), self.responses_ok()]):
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(len(result.requests), 2)
        with patch('urllib.request.urlopen', return_value=failed('invalid_request')):
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertIsNone(result.payload)
        self.assertEqual(len(result.requests), 1)
        self.assertFalse(result.requests[0]['retryable'])

    def test_explicit_chat_limit_uses_max_completion_tokens_by_default(self):
        model = ModelAdapter('live', max_output_tokens=2048)
        with patch('urllib.request.urlopen', return_value=self.chat_response()) as http:
            result = model.request('Return JSON', {})
        self.assertEqual(result.payload, {'ok': True})
        body = json.loads(http.call_args.args[0].data)
        self.assertEqual(body['max_completion_tokens'], 2048)
        self.assertNotIn('max_tokens', body)

    def test_anthropic_preflight_reuses_metadata_only_for_same_model_and_key(self):
        os.environ['LLM_WORKER_API_KEY'] = 'worker-key'
        model = ModelAdapter('live', api='anthropic-messages', base_url='https://model.example.test')
        metadata_replies = [self.json_response({'max_tokens': limit}) for limit in (2048, 4096)]
        with patch('urllib.request.urlopen', side_effect=metadata_replies) as http:
            prepared = model.prepare_model_settings()
        self.assertEqual([call.args[0].get_header('X-api-key') for call in http.call_args_list],
                         ['test-key', 'worker-key'])
        self.assertEqual([prepared[stage]['max_output_tokens'] for stage in ('tagger', 'router', 'worker')],
                         [2048, 2048, 4096])
        os.environ['LLM_WORKER_API_KEY'] = 'changed-key'
        reply = self.json_response({'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '{"ok": true}'}]})
        with patch('urllib.request.urlopen', return_value=reply) as http:
            result = model.request('Return JSON', {}, stage='worker')
        self.assertEqual(result.payload, {'ok': True})
        http.assert_called_once()
        request = http.call_args.args[0]
        self.assertEqual(request.full_url, 'https://model.example.test/v1/messages')
        self.assertEqual(request.get_header('X-api-key'), 'worker-key')
        self.assertEqual(json.loads(request.data)['max_tokens'], 4096)

    def test_anthropic_stream_replays_signed_thinking_and_tool_output(self):
        event = self.event
        usage = {'input_tokens': 2, 'output_tokens': 1}
        start = event('message_start', message={'model': 'haiku', 'usage': usage})
        calls = self.stream(
            start,
            event('content_block_start', index=0, content_block={'type': 'thinking', 'thinking': '', 'signature': ''}),
            event('content_block_delta', index=0, delta={'type': 'thinking_delta', 'thinking': 'reason'}),
            event('content_block_delta', index=0, delta={'type': 'signature_delta', 'signature': 'signed'}),
            event('content_block_start', index=1, content_block={
                'type': 'tool_use', 'id': 'lookup-1', 'name': 'object_lookup', 'input': {}}),
            event('content_block_delta', index=1, delta={'type': 'input_json_delta', 'partial_json': '{"queries":'}),
            event('content_block_delta', index=1, delta={'type': 'input_json_delta', 'partial_json': '["Copper"]}'}),
            event('message_delta', delta={'stop_reason': 'tool_use'}, usage={'output_tokens': 5}),
            event('message_stop'),
        )
        done = self.stream(
            start, event('content_block_start', index=0, content_block={'type': 'text', 'text': ''}),
            event('content_block_delta', index=0, delta={'type': 'text_delta', 'text': '{"ok": true}'}),
            event('message_delta', delta={'stop_reason': 'end_turn'}, usage={'output_tokens': 3}),
            event('message_stop'),
        )
        disconnected = self.stream(start, failure=IncompleteRead(b''))
        lookup = {'type': 'function', 'function': {'name': 'object_lookup', 'description': 'Look up an object',
                                                  'parameters': {'type': 'object'}}}
        model = ModelAdapter('live', api='anthropic-messages', model='haiku', max_output_tokens=2048)
        with patch('urllib.request.urlopen', side_effect=[disconnected, calls, done]) as http:
            result = model.request('Return JSON', {}, [lookup],
                                   local_tool=lambda name, args: {'found': args['queries']})
        self.assertEqual(result.payload, {'ok': True}, result.error)
        self.assertEqual(result.usage, {'input_tokens': 6, 'output_tokens': 9})
        self.assertEqual([(row['turn'], row['attempt']) for row in result.requests], [(1, 1), (1, 2), (2, 1)])
        first, retry, followup = [call.args[0] for call in http.call_args_list]
        self.assertEqual(first.data, retry.data)
        self.assertTrue(all(req.full_url.endswith('/v1/messages') and req.get_method() == 'POST'
                            for req in (first, retry, followup)))
        self.assertEqual(first.get_header('X-api-key'), 'test-key')
        self.assertEqual(first.get_header('Anthropic-version'), '2023-06-01')
        self.assertIsNone(first.get_header('Authorization'))
        body = json.loads(followup.data)
        self.assertEqual(body['thinking'], {'type': 'adaptive'})
        self.assertEqual(body['output_config'], {'effort': 'low'})
        self.assertEqual(body['max_tokens'], 2048)
        self.assertEqual(body['tools'][0]['input_schema'], {'type': 'object'})
        assistant, user = body['messages'][-2:]
        self.assertEqual(assistant['content'][0], {'type': 'thinking', 'thinking': 'reason', 'signature': 'signed'})
        self.assertEqual(assistant['content'][1]['input'], {'queries': ['Copper']})
        self.assertEqual(user['role'], 'user')
        self.assertEqual(user['content'], [{'type': 'tool_result', 'tool_use_id': 'lookup-1',
                                            'content': '{"found": ["Copper"]}'}])
        self.assertEqual(result.params['max_output_tokens_source'], 'configured')

    def test_anthropic_rejects_truncation_even_when_text_is_json(self):
        model = ModelAdapter('live', api='anthropic-messages', max_output_tokens=8)
        reply = self.json_response({'stop_reason': 'max_tokens', 'content': [{'type': 'text', 'text': '{"ok": true}'}]})
        with patch('urllib.request.urlopen', return_value=reply) as http:
            result = model.request('Return JSON', {})
        self.assertIsNone(result.payload)
        self.assertIn('max_tokens', result.error)
        self.assertEqual(http.call_count, 1)

    def test_model_has_no_client_token_or_timeout_cap_and_records_elapsed(self):
        for api in ('openai-chat', 'openai-responses'):
            with self.subTest(api=api), patch.dict(os.environ, {
                'LLM_API': api, 'LLM_TIMEOUT': '120',
            }), patch('urllib.request.urlopen', return_value=(
                self.responses_ok() if api == 'openai-responses' else self.chat_response(),
            )[0]) as http, patch('demo_superagent1.model.time.monotonic', side_effect=[0, 0, 360, 360]):
                result = ModelAdapter('live').request('Return JSON', {})
            self.assertEqual(result.payload, {'ok': True})
            self.assertEqual(result.elapsed_ms, 360000)
            self.assertEqual(result.requests[0]['elapsed_ms'], 360000)
            body = json.loads(http.call_args.args[0].data)
            self.assertNotIn('max_output_tokens', body)
            self.assertNotIn('max_completion_tokens', body)
            self.assertNotIn('max_tokens', body)
            self.assertIsNone(http.call_args.kwargs['timeout'])

    def test_chat_rejects_provider_truncation_even_when_partial_text_is_json(self):
        reply = self.json_response({'choices': [{'finish_reason': 'length', 'message': {'content': '{"ok": true}'}}]})
        with patch('urllib.request.urlopen', return_value=reply) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertIsNone(result.payload)
        self.assertIn('length', result.error)
        self.assertEqual(http.call_count, 1)

    def test_responses_terminal_incomplete_reports_usage_without_retry(self):
        os.environ['LLM_API'] = 'openai-responses'
        earlier_usage = {'input_tokens': 5, 'output_tokens': 1}
        reply = self.stream(self.event('response.in_progress', response={'usage': earlier_usage}),
                            self.event('response.incomplete', response={'status': 'incomplete', 'incomplete_details': {'reason': 'max_output_tokens'}}))
        with patch('urllib.request.urlopen', return_value=reply) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 1)
        self.assertIn('max_output_tokens', result.error)
        self.assertIsNone(result.payload)
        self.assertEqual(result.requests[0]['usage'], earlier_usage)
        self.assertFalse(result.requests[0]['retryable'])

    def test_responses_preserves_last_usage_snapshot_per_attempt(self):
        os.environ['LLM_API'] = 'openai-responses'
        usage = {'input_tokens': 4, 'output_tokens': 2}
        output = [{'type': 'message', 'content': [{'type': 'output_text', 'text': '{"ok": true}'}]}]
        reply = self.stream(self.event('response.created', response={'usage': {'input_tokens': 4, 'output_tokens': 0}}),
                            self.event('response.in_progress', response={'usage': usage}),
                            b'event: response.completed\ndata: {"type":"response.completed",\ndata: "response": ',
                            json.dumps({'output': output}).encode(), b'}\n\n')
        with patch('urllib.request.urlopen', return_value=reply) as http:
            result = ModelAdapter('live').request('Return JSON', {})
        self.assertEqual(http.call_count, 1)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.usage, usage)


    @staticmethod
    def tool_call(call_id, name, arguments):
        return {'id': call_id, 'function': {'name': name, 'arguments': json.dumps(arguments)}}

    def test_tool_and_followup_retry_only_the_affected_request(self):
        tools = [self.tool_call('s1', 'web_search', {'query': 'Acme'}),
                 self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/'})]
        usage = {'search_requests': 1}
        search_payload = {'results': [{'url': 'https://example.test/'}], 'usage': usage}
        page_payload = {'content': '# Acme'}
        replies = {
            'completions': iter([self.chat_response(text=None, tool_calls=tools),
                                 RemoteDisconnected('followup disconnected'), self.chat_response()]),
            'search': iter([TimeoutError('search timeout'), self.json_response(search_payload)]),
            'fetch': iter([IncompleteRead(b'partial fetch body'), self.json_response(page_payload)]),
        }

        def respond(request, **kwargs):
            value = next(replies[request.full_url.split('/')[-1]])
            if isinstance(value, Exception):
                raise value
            return value

        with patch('urllib.request.urlopen', side_effect=respond) as http:
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        bodies = {endpoint: [call.args[0].data for call in http.call_args_list
                             if call.args[0].full_url.endswith('/' + endpoint)] for endpoint in replies}
        self.assertEqual({name: len(calls) for name, calls in bodies.items()},
                         {'completions': 3, 'search': 2, 'fetch': 2})
        self.assertEqual(bodies['search'][0], bodies['search'][1])
        self.assertEqual(bodies['fetch'][0], bodies['fetch'][1])
        self.assertEqual(bodies['completions'][1], bodies['completions'][2])
        self.assertEqual([(row['turn'], row['attempt']) for row in result.requests], [(1, 1), (2, 1), (2, 2)])
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual([entry['result'] for entry in result.tool_calls], [search_payload, page_payload])
        self.assertEqual([[row['attempt'] for row in entry['requests']] for entry in result.tool_calls], [[1, 2], [1, 2]])
        self.assertEqual([row['usage'] for row in result.tool_calls[0]['requests']], [None, usage])
        self.assertTrue(all(entry['requests'][0]['error'] for entry in result.tool_calls))
        followup = json.loads(bodies['completions'][1])['messages']
        self.assertEqual([json.loads(msg['content']) for msg in followup[-2:]], [search_payload, page_payload])

    def test_independent_web_tools_overlap_and_followup_keeps_model_order(self):
        tools = [self.tool_call('s1', 'web_search', {'query': 'Acme'}),
                 self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/acme'})]
        barrier = threading.Barrier(2)
        fetch_done = threading.Event()
        finish_order = []
        search = {'results': [{'url': 'https://example.test/acme'}]}
        page = {'content': 'Acme definition'}

        def execute(name, args, base_url, api_key):
            barrier.wait(timeout=5)
            if name == 'web_fetch':
                finish_order.append(name)
                fetch_done.set()
            else:
                self.assertTrue(fetch_done.wait(5))
                finish_order.append(name)
            return search if name == 'web_search' else page

        replies = [self.chat_response(text=None, tool_calls=tools), self.chat_response()]
        with patch('urllib.request.urlopen', side_effect=replies) as http, \
                patch('demo_superagent1.tools.execute_tool', side_effect=execute):
            with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': '2'}, clear=False):
                result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(finish_order, ['web_fetch', 'web_search'])
        self.assertEqual([entry['name'] for entry in result.tool_calls], ['web_search', 'web_fetch'])
        self.assertEqual([entry['result'] for entry in result.tool_calls], [search, page])
        followup = json.loads(http.call_args_list[1].args[0].data)
        self.assertEqual([json.loads(msg['content']) for msg in followup['messages'][-2:]], [search, page])

    def test_responses_ignores_legacy_tool_caps_across_turns(self):
        del os.environ['LLM_API']
        calls = [{'type': 'function_call', 'call_id': f'call-{i}', 'name': 'web_search',
                  'arguments': json.dumps({'query': str(i)})} for i in range(9)]
        second_call = {**calls[0], 'call_id': 'second-turn'}
        replies = [self.json_response({'output': calls}), self.json_response({'output': [second_call]}),
                   self.responses_ok()]
        with patch.dict(os.environ, {'LLM_MAX_TOOL_CALLS_PER_TURN': '3', 'LLM_MAX_TOOL_TURNS': '1'}), \
                patch('urllib.request.urlopen', side_effect=replies) as http, \
                patch('demo_superagent1.tools.execute_tool', return_value={}) as execute:
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(http.call_args_list[0].args[0].full_url, 'https://model.example.test/v1/responses')
        self.assertEqual(result.params['tool_concurrency'], 8)
        self.assertEqual(execute.call_count, 10)
        followup = json.loads(http.call_args_list[1].args[0].data)
        self.assertEqual([item['call_id'] for item in followup['input'][-len(calls):]],
                         [call['call_id'] for call in calls])

    def test_responses_independent_web_tools_overlap_and_keep_output_order(self):
        os.environ['LLM_API'] = 'openai-responses'
        calls = [
            {'type': 'function_call', 'call_id': 's1', 'name': 'web_search', 'arguments': '{"query":"Acme"}'},
            {'type': 'function_call', 'call_id': 'f1', 'name': 'web_fetch',
             'arguments': '{"url":"https://example.test/acme"}'},
        ]
        search = {'results': [{'url': 'https://example.test/acme'}]}
        page = {'content': 'Acme definition'}
        barrier = threading.Barrier(2)
        fetch_done = threading.Event()
        finish_order = []

        def execute(name, args, base_url, api_key):
            barrier.wait(timeout=5)
            if name == 'web_fetch':
                finish_order.append(name)
                fetch_done.set()
            else:
                self.assertTrue(fetch_done.wait(5))
                finish_order.append(name)
            return search if name == 'web_search' else page

        first = self.json_response({'output': calls})
        final = self.json_response({'output': [{'type': 'message', 'content': [
            {'type': 'output_text', 'text': '{"ok": true}'}]}]})
        with patch('urllib.request.urlopen', side_effect=[first, final]) as http, \
                patch('demo_superagent1.tools.execute_tool', side_effect=execute):
            with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': '2'}, clear=False):
                result = ModelAdapter('live').request('Return JSON', {}, tools=[
                    {'type': 'function', 'function': {'name': 'web_search', 'parameters': {}}},
                    {'type': 'function', 'function': {'name': 'web_fetch', 'parameters': {}}},
                ])
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(finish_order, ['web_fetch', 'web_search'])
        self.assertEqual([entry['result'] for entry in result.tool_calls], [search, page])
        followup = json.loads(http.call_args_list[1].args[0].data)
        self.assertEqual([item['output'] for item in followup['input'][-2:]],
                         [json.dumps(search), json.dumps(page)])

    def test_tag_history_stays_on_caller_thread_between_web_batches(self):
        caller = threading.get_ident()
        tools = [self.tool_call('s1', 'web_search', {'query': 'Acme'}),
                 self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/acme'}),
                 self.tool_call('h1', 'tag_history', {'tag_names': ['Acme']})]
        barrier = threading.Barrier(2)
        fetch_done = threading.Event()
        callback_threads = []
        finish_order = []
        search = {'results': [{'url': 'https://example.test/acme'}]}
        page = {'content': 'Acme definition'}
        history = {'tag_names': ['Acme'], 'total': 0, 'messages': []}

        def execute(name, args, base_url, api_key):
            barrier.wait(timeout=5)
            if name == 'web_fetch':
                finish_order.append(name)
                fetch_done.set()
            else:
                self.assertTrue(fetch_done.wait(5))
                finish_order.append(name)
            return search if name == 'web_search' else page

        def lookup(tag_names):
            callback_threads.append(threading.get_ident())
            return history

        replies = [self.chat_response(text=None, tool_calls=tools), self.chat_response()]
        with patch('urllib.request.urlopen', side_effect=replies) as http, \
                patch('demo_superagent1.tools.execute_tool', side_effect=execute):
            with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': '2'}, clear=False):
                result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS + [HISTORY_TOOL],
                                                      history_lookup=lookup)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(finish_order, ['web_fetch', 'web_search'])
        self.assertEqual(callback_threads, [caller])
        self.assertEqual([entry['name'] for entry in result.tool_calls], ['web_search', 'web_fetch', 'tag_history'])
        self.assertEqual([entry['result'] for entry in result.tool_calls], [search, page, history])
        followup = json.loads(http.call_args_list[1].args[0].data)
        self.assertEqual([json.loads(msg['content']) for msg in followup['messages'][-3:]], [search, page, history])

    def test_dependent_fetch_waits_for_search_result_in_both_modes(self):
        search = self.tool_call('s1', 'web_search', {'query': 'Acme'})
        fetch = self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/acme'})
        page = {'content': 'Acme definition'}
        search_result = {'results': [{'url': 'https://example.test/acme'}]}

        for workers in ('1', '2'):
            with self.subTest(workers=workers):
                replies = [self.chat_response(text=None, tool_calls=[search]),
                           self.chat_response(text=None, tool_calls=[fetch]), self.chat_response()]
                timeline = []

                def respond(request, **kwargs):
                    if request.full_url.endswith('/completions'):
                        result = replies.pop(0)
                        if len(replies) == 1:
                            body = json.loads(request.data)
                            self.assertEqual(json.loads(body['messages'][-1]['content']), search_result)
                        timeline.append('model')
                        return result
                    endpoint = request.full_url.rsplit('/', 1)[1]
                    timeline.append(endpoint)
                    return self.json_response(search_result if endpoint == 'search' else page)

                with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': workers}), \
                        patch('urllib.request.urlopen', side_effect=respond):
                    result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
                self.assertEqual(timeline, ['model', 'search', 'model', 'fetch', 'model'])
                self.assertEqual(result.payload, {'ok': True})
                self.assertEqual([item['result'] for item in result.tool_calls], [search_result, page])

    def test_exhaustion_keeps_successful_sibling_in_tool_telemetry(self):
        calls = [self.tool_call('s1', 'web_search', {'query': 'Acme'}),
                 self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/acme'})]
        fetch_started = threading.Event()
        page = {'content': 'Acme definition'}

        def respond(request, **kwargs):
            if request.full_url.endswith('/completions'):
                return self.chat_response(text=None, tool_calls=calls)
            if request.full_url.endswith('/fetch'):
                fetch_started.set()
                return self.json_response(page)
            self.assertTrue(fetch_started.wait(5))
            raise TimeoutError('interrupted search')

        with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': '2'}), \
                patch('urllib.request.urlopen', side_effect=respond):
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual(result.error, 'DeepSeek search timed out')
        self.assertEqual([call['name'] for call in result.tool_calls], ['web_search', 'web_fetch'])
        self.assertEqual([len(call['requests']) for call in result.tool_calls], [4, 1])
        self.assertEqual(result.tool_calls[1]['result'], page)
        self.assertEqual(len(result.requests), 1)

    def test_cancelled_tool_does_not_cancel_its_sibling(self):
        calls = [self.tool_call('s1', 'web_search', {'query': 'Acme'}),
                 self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/acme'})]
        tools_started = threading.Barrier(2)
        page = {'content': 'Acme definition'}
        outputs = []

        def respond(request, **kwargs):
            if request.full_url.endswith('/completions'):
                messages = json.loads(request.data)['messages']
                outputs.extend(json.loads(m['content']) for m in messages if m['role'] == 'tool')
                return self.chat_response() if outputs else self.chat_response(text=None, tool_calls=calls)
            tools_started.wait(timeout=5)
            if request.full_url.endswith('/search'):
                raise CancelledError('fixture cancelled search')
            return self.json_response(page)

        with patch.dict(os.environ, {'LLM_TOOL_CONCURRENCY': '2'}), \
                patch('urllib.request.urlopen', side_effect=respond):
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual(result.payload, {'ok': True})
        self.assertIn('fixture cancelled search', outputs[0]['error'])
        self.assertEqual(outputs[1], page)
        self.assertEqual([len(call['requests']) for call in result.tool_calls], [1, 1])

    def test_exhausted_tool_marks_model_result_failed_before_followup(self):
        call = self.tool_call('f1', 'web_fetch', {'url': 'https://example.test/'})
        replies = [self.chat_response(text=None, tool_calls=[call])] + [TimeoutError('read timeout')] * 4
        with patch('urllib.request.urlopen', side_effect=replies) as http:
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual([request.args[0].full_url.split('/')[-1] for request in http.call_args_list],
                         ['completions'] + ['fetch'] * 4)
        self.assertIsNone(result.payload)
        self.assertEqual(result.error, 'DeepSeek fetch timed out')
        attempts = result.tool_calls[0]['requests']
        self.assertEqual([row['attempt'] for row in attempts], [1, 2, 3, 4])
        self.assertEqual([row['exhausted'] for row in attempts], [False, False, False, True])
        self.assertEqual(len(result.requests), 1)
        self.assertIsNone(result.requests[0]['error'])

    def test_explicit_tool_error_is_returned_to_model_after_one_attempt(self):
        call = self.tool_call('s1', 'web_search', {'query': 'Acme'})
        error = {'error': 'provider rejected query'}
        replies = [self.chat_response(text=None, tool_calls=[call]), self.json_response(error), self.chat_response()]
        with patch('urllib.request.urlopen', side_effect=replies) as http:
            result = ModelAdapter('live').request('Return JSON', {}, tools=TOOL_SCHEMAS)
        self.assertEqual(http.call_count, 3)
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.tool_calls[0]['result'], error)
        self.assertEqual([row['error'] for row in result.tool_calls[0]['requests']], [error['error']])
        self.assertFalse(result.tool_calls[0]['requests'][0]['retryable'])
