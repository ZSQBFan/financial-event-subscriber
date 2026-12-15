"""Local-only serialized HTTP fixture shared by business acceptance tests."""
import io
import json


PROTOCOLS = ('openai-chat', 'openai-responses', 'anthropic-messages')


class WireReplies:
    """Intercept the serialized HTTP boundary, never a business model API."""

    def __init__(self, api, replies):
        if api not in PROTOCOLS:
            raise ValueError(f'unsupported fixture protocol: {api}')
        self.api = api
        self.replies = [json.dumps(value, ensure_ascii=False) if isinstance(value, dict) else value
                        for value in replies]
        self.bodies = []
        self.urls = []

    def __call__(self, request, **kwargs):
        if not request.full_url.startswith('http://127.0.0.1:9/'):
            raise AssertionError('Acceptance fixture blocked external HTTP: ' + request.full_url)
        self.urls.append(request.full_url)
        self.bodies.append(json.loads(request.data))
        if len(self.bodies) > len(self.replies):
            raise AssertionError('Unexpected additional model request')
        text = self.replies[len(self.bodies) - 1]
        if self.api == 'openai-chat':
            data = {'choices': [{'message': {'role': 'assistant', 'content': text}}]}
        elif self.api == 'openai-responses':
            data = {'status': 'completed', 'output': [{'type': 'message', 'role': 'assistant',
                    'content': [{'type': 'output_text', 'text': text}]}]}
        else:
            data = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
        response = io.BytesIO(json.dumps(data).encode())
        response.headers = {'Content-Type': 'application/json'}
        return response

    def messages(self, body):
        return body['input'] if self.api == 'openai-responses' else body['messages']

    @staticmethod
    def content(item):
        value = item.get('content', '')
        if isinstance(value, str):
            return value
        return ''.join(block.get('text', '') for block in value if isinstance(block, dict))


class ConversationAssertions:
    def assert_continuous_wire(self, wire, *, error_a, error_b):
        self.assertGreaterEqual(len(wire.bodies), 3)
        initial, second, third = wire.bodies[:3]
        first_messages = wire.messages(initial)
        second_messages, third_messages = wire.messages(second), wire.messages(third)
        self.assertEqual(first_messages, second_messages[:len(first_messages)],
                         'B must preserve the exact initial user/system prefix')
        self.assertEqual(second_messages, third_messages[:len(second_messages)],
                         'C must retain the entire A→B conversation')
        if wire.api != 'openai-chat':
            field = 'instructions' if wire.api == 'openai-responses' else 'system'
            self.assertEqual(initial[field], second[field])
            self.assertEqual(initial[field], third[field])
        assistants = [wire.content(item) for item in third_messages if item.get('role') == 'assistant']
        self.assertEqual(wire.replies[:2], assistants,
                         'C must contain A and B as separate assistant turns, preserving raw text')
        feedback = [wire.content(item) for item in third_messages[len(first_messages):]
                    if item.get('role') == 'user']
        self.assertEqual(2, len(feedback))
        self.assertIn(error_a, feedback[0])
        self.assertIn(error_b, feedback[1])
        self.assertEqual(['assistant', 'user', 'assistant', 'user'],
                         [item.get('role') for item in third_messages[len(first_messages):]])
