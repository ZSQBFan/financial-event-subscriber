from __future__ import annotations

import io
import json
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from demo_superagent1.tools import TOOL_SCHEMAS, deepseek_fetch, deepseek_search, execute_tool


class TestTools(unittest.TestCase):
    def test_search_schema(self):
        search, fetch = TOOL_SCHEMAS
        self.assertEqual([tool['type'] for tool in TOOL_SCHEMAS], ['function', 'function'])
        self.assertEqual(search['function']['name'], 'web_search')
        self.assertEqual(search['function']['parameters']['required'], ['query'])
        self.assertEqual(search['function']['parameters']['properties']['count']['default'], 5)
        self.assertEqual(fetch['function']['name'], 'web_fetch')
        self.assertEqual(fetch['function']['parameters']['required'], ['url'])

    def test_deepseek_search_success(self):
        data = {'results': [{'url': 'https://example.test/', 'summary': 'result'}], 'extra': True}
        with patch('demo_superagent1.tools.urllib.request.urlopen', return_value=io.BytesIO(json.dumps(data).encode())) as http:
            self.assertEqual(deepseek_search('Acme', api_key='test-key'), data)
        request = http.call_args.args[0]
        self.assertEqual(request.full_url, 'https://api.deepseek.com/v1/tools/search')
        self.assertEqual(request.get_method(), 'POST')
        self.assertEqual(request.get_header('Authorization'), 'Bearer test-key')
        self.assertEqual(request.get_header('Content-type'), 'application/json')
        self.assertEqual(json.loads(request.data), {'query': 'Acme', 'count': 5, 'need_content': True})
        self.assertEqual(http.call_args.kwargs, {'timeout': 30})

    def test_deepseek_fetch_success(self):
        data = {'title': 'Acme', 'content': '# Acme'}
        url = 'https://example.test/acme'
        with patch('demo_superagent1.tools.urllib.request.urlopen', return_value=io.BytesIO(json.dumps(data).encode())) as http:
            self.assertEqual(deepseek_fetch(url, base_url='https://proxy.test/', api_key='test-key'), data)
        request = http.call_args.args[0]
        self.assertEqual(request.full_url, 'https://proxy.test/v1/tools/fetch')
        self.assertEqual(json.loads(request.data), {'url': url})
        self.assertEqual(http.call_args.kwargs, {'timeout': 30})

    def test_deepseek_search_error(self):
        for code in (400, 500):
            with self.subTest(code=code):
                failure = HTTPError('https://api.deepseek.com', code, 'failed', {}, io.BytesIO(b'test-key'))
                with patch('demo_superagent1.tools.urllib.request.urlopen', side_effect=failure):
                    error = deepseek_search('Acme', api_key='test-key')['error']
                self.assertIn(str(code), error)
                self.assertNotIn('test-key', error)

    def test_timeout_and_network_error(self):
        for failure, detail in ((TimeoutError(), 'timed out'),
                                (URLError(TimeoutError()), 'timed out'),
                                (URLError('connection failed'), 'connection failed')):
            with self.subTest(detail=detail), patch('demo_superagent1.tools.urllib.request.urlopen', side_effect=failure):
                self.assertIn(detail, deepseek_search('Acme', api_key='test-key')['error'])

    def test_invalid_response_json(self):
        for payload in (b'not json', b'[]', b'\xff'):
            with self.subTest(payload=payload), patch('demo_superagent1.tools.urllib.request.urlopen', return_value=io.BytesIO(payload)):
                self.assertIn('error', deepseek_search('Acme', api_key='test-key'))

    def test_execute_tool_dispatch(self):
        with patch('demo_superagent1.tools.deepseek_search') as search, patch('demo_superagent1.tools.deepseek_fetch') as fetch:
            self.assertIs(execute_tool('web_search', {'query': 'Acme'}, 'https://proxy.test', 'key'), search.return_value)
            search.assert_called_once_with('Acme', 5, need_content=True, base_url='https://proxy.test', api_key='key')
            args = {'url': 'https://example.test/acme'}
            self.assertIs(execute_tool('web_fetch', args, 'https://proxy.test', 'key'), fetch.return_value)
            fetch.assert_called_once_with(args['url'], base_url='https://proxy.test', api_key='key')

    def test_invalid_tool_arguments_skip_http(self):
        cases = [('unknown', {}), ('web_search', {}), ('web_search', {'query': ' '}),
                 ('web_search', {'query': 'Acme', 'count': True}),
                 ('web_search', {'query': 'Acme', 'count': 11}),
                 ('web_fetch', {'url': 'file:///tmp/test'}),
                 ('web_fetch', {'url': 'https://user:password@example.test'})]
        with patch('demo_superagent1.tools.urllib.request.urlopen') as http:
            for name, args in cases:
                with self.subTest(name=name, args=args):
                    self.assertIn('error', execute_tool(name, args, 'https://proxy.test', 'key'))
            http.assert_not_called()
