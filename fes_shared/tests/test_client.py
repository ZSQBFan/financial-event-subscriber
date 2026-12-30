"""Shared HTTP and streaming contracts for the LLM provider transports."""
from __future__ import annotations

import io
import json
import threading
import unittest
import urllib.error
from unittest.mock import patch

from fes_shared.llm.client import ModelClient, ModelResult


class ModelClientTests(unittest.TestCase):
    def response(self, body, content_type='application/json'):
        response = io.BytesIO(body if isinstance(body, bytes) else json.dumps(body).encode())
        response.headers = {'Content-Type': content_type}
        response.__enter__ = lambda: response
        response.__exit__ = lambda *_: None
        return response

    def test_chat_completions_uses_bearer_and_json_response(self):
        payload = {'choices': [{'message': {'content': '{"ok":true}'}}]}
        with patch('urllib.request.urlopen', return_value=self.response(payload)) as urlopen:
            response, error, usage = ModelClient().request_once(
                'https://fixture.test/v1/chat/completions', 'secret', {'model': 'm'})

        request = urlopen.call_args.args[0]
        self.assertEqual(request.full_url, 'https://fixture.test/v1/chat/completions')
        self.assertEqual(request.get_header('Authorization'), 'Bearer secret')
        self.assertEqual(response, payload)
        self.assertIsNone(error)
        self.assertIsNone(usage)

    def test_http_error_body_holds_attempt_slot_until_closed_before_retry(self):
        slot = threading.Lock()
        events = []

        class ErrorBody(io.BytesIO):
            def read(self, size=-1):
                events.append(('read', slot.locked()))
                return super().read(size)

            def close(self):
                events.append(('close', slot.locked()))
                super().close()

        def format_error(exc, detail):
            events.append(('format', slot.locked()))
            return f'HTTP {exc.code}: {detail}'

        route = {'api': 'openai-chat', 'model': 'fixture', 'api_key': 'secret',
                 'base_url': 'https://fixture.test/v1', 'retry_attempts': 2}
        client = ModelClient(route, attempt_slot=slot, error_formatter=format_error)
        body = ErrorBody(b'{"usage":{"total_tokens":3}}')
        error = urllib.error.HTTPError(route['base_url'], 429, 'Busy', {}, body)
        success = self.response({'choices': [{'message': {'content': '{"ok":true}'}}]})
        with patch('urllib.request.urlopen', side_effect=[error, success]):
            result = client.request('Return JSON', {})

        self.assertEqual(events, [('read', True), ('close', True), ('format', False)])
        self.assertFalse(slot.locked())
        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.usage, {'total_tokens': 3})
        self.assertEqual([r['retryable'] for r in result.requests], [True, False])

    def test_responses_stream_waits_for_completed_event(self):
        stream = b'\n'.join([
            b'data: {"type":"response.output_text.delta","delta":"{\\"ok\\":true}"}',
            b'',
            b'data: {"type":"response.completed","response":{"status":"completed","output":[],"usage":{"total_tokens":3}}}',
            b'',
            b'data: [DONE]',
            b'',
        ])
        with patch('urllib.request.urlopen', return_value=self.response(
                stream, 'text/event-stream')) as urlopen:
            response, error, usage = ModelClient().request_once(
                'https://fixture.test/v1/responses', 'secret', {'model': 'm'})

        self.assertEqual(urlopen.call_args.kwargs, {'timeout': None})
        self.assertEqual(response['status'], 'completed')
        self.assertIsNone(error)
        self.assertEqual(usage, {'total_tokens': 3})

    def test_anthropic_messages_uses_key_headers_and_stream_parser(self):
        events = [
            {'type': 'message_start', 'message': {'stop_reason': None, 'usage': {'input_tokens': 2}}},
            {'type': 'content_block_start', 'index': 0, 'content_block': {'type': 'text', 'text': ''}},
            {'type': 'content_block_delta', 'index': 0,
             'delta': {'type': 'text_delta', 'text': '{"ok":true}'}},
            {'type': 'message_delta', 'delta': {'stop_reason': 'end_turn'},
             'usage': {'output_tokens': 4}},
            {'type': 'message_stop'},
        ]
        stream = b'\n\n'.join(b'data: ' + json.dumps(event).encode() for event in events) + b'\n\n'
        with patch('urllib.request.urlopen', return_value=self.response(
                stream, 'text/event-stream')) as urlopen:
            response, error, usage = ModelClient().request_once(
                'https://fixture.test/v1/messages', 'secret', {'model': 'm'},
                headers={'x-api-key': 'secret', 'anthropic-version': '2023-06-01'})

        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_header('X-api-key'), 'secret')
        self.assertEqual(request.get_header('Anthropic-version'), '2023-06-01')
        self.assertEqual(response['stop_reason'], 'end_turn')
        self.assertEqual(response['content'][0]['text'], '{"ok":true}')
        self.assertIsNone(error)
        self.assertEqual(usage, {'input_tokens': 2, 'output_tokens': 4})

    def test_model_result_preserves_sa1_result_fields(self):
        result = ModelResult({'ok': True}, 'live', 'fixture', 'prompt', 12,
                             usage={'total_tokens': 3}, raw={'raw': True},
                             requests=[{'usage': {'total_tokens': 3}}], conversation={'messages': []})

        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.mode, 'live')
        self.assertEqual(result.model, 'fixture')
        self.assertEqual(result.prompt, 'prompt')
        self.assertEqual(result.elapsed_ms, 12)
        self.assertEqual(result.usage, {'total_tokens': 3})
        self.assertEqual(result.raw, {'raw': True})
        self.assertEqual(result.requests, [{'usage': {'total_tokens': 3}}])
        self.assertEqual(result.conversation, {'messages': []})

    def test_shared_request_accepts_fenced_json_without_sa1_parser(self):
        response = {'model': 'fixture', 'choices': [{'message': {'content': '```json\n{"ok":true}\n```'}}]}
        client = ModelClient(route={'api': 'openai-chat', 'model': 'fixture',
                                    'base_url': 'https://fixture.test/v1', 'api_key': 'secret'},
                             transport=lambda *args, **kwargs: (response, None, None))

        result = client.request('Return JSON', {}, prompt_prefix='Return only JSON. Input data:')

        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.params['output_normalization'], 'markdown_json_fence')
        self.assertEqual(result.conversation['messages'][0]['content'], 'Return only JSON. Input data:\n{}')

    def test_shared_request_accepts_only_the_recorded_dsml_closing_suffix(self):
        suffix = '</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>'
        text = '{"ok":true}' + suffix
        response = {'model': 'fixture', 'choices': [{'message': {'content': text}}]}
        client = ModelClient(route={'api': 'openai-chat', 'model': 'fixture',
                                    'base_url': 'https://fixture.test/v1', 'api_key': 'secret'},
                             transport=lambda *args, **kwargs: (response, None, None))

        result = client.request('Return JSON', {})

        self.assertEqual(result.payload, {'ok': True})
        self.assertEqual(result.params['output_normalization'], 'dsml_json_closing_suffix')
        self.assertEqual(result.raw['choices'][0]['message']['content'], text)

    def test_shared_parser_rejects_non_allowlisted_trailing_content(self):
        valid = '{"ok":true}'
        texts = (valid + ' explanation', valid + '\n{"second":true}',
                 valid + '</｜｜DSML｜｜ parameter>\nextra',
                 valid + '\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>')
        for text in texts:
            with self.subTest(text=text), self.assertRaises(json.JSONDecodeError):
                ModelClient.parse_model_object(text)

    def test_request_once_dispatches_gateway_prefixed_protocol_suffix(self):
        with patch('fes_shared.llm.providers.openai_responses.request_once', return_value=({}, None, None)) as send:
            ModelClient().request_once('https://fixture.test/gateway/v1/responses', 'secret', {'model': 'm'})

        send.assert_called_once()


if __name__ == '__main__':
    unittest.main()
