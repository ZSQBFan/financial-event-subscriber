"""Anthropic Messages HTTP, metadata, and SSE wire format."""
from __future__ import annotations

from http.client import HTTPException
import json
import urllib.error
import urllib.parse

from ..client import is_retryable_transport, TransportInterrupted


def api_base(base_url: str) -> str:
    base = base_url.rstrip('/')
    return base if urllib.parse.urlsplit(base).path else base + '/v1'


def headers(key: str) -> dict[str, str]:
    return {'x-api-key': key, 'anthropic-version': '2023-06-01'}


def model_output_limit(base_url: str, model: str, key: str) -> int:
    from urllib.request import Request, urlopen
    url = f'{api_base(base_url)}/models/{urllib.parse.quote(model, safe="")}'
    try:
        request = Request(url, headers=headers(key))
        with urlopen(request, timeout=10) as response:
            data = json.load(response)
    except urllib.error.HTTPError as exc:
        with exc:
            raise ValueError(f'model metadata returned HTTP {exc.code}') from None
    except (HTTPException, OSError, ValueError) as exc:
        raise ValueError(f'model metadata unavailable ({type(exc).__name__})') from None
    limit = data.get('max_tokens') if isinstance(data, dict) else None
    if type(limit) is not int or limit < 1:
        raise ValueError('model metadata has no positive integer max_tokens')
    return limit


def request_once(client, url, key, body, *, headers=None):
    with client.open(url, key, body, headers=headers) as response:
        if 'text/event-stream' not in response.headers.get('Content-Type', ''):
            data = json.loads(response.read())
            usage = data.get('usage')
            error = data.get('error')
            if isinstance(error, dict) and error.get('code') == 'upstream_stream_incomplete':
                raise TransportInterrupted(f'upstream request failed: {error}', data, usage)
            return data, None, usage
        return read_stream(client.sse_data(response))


def read_stream(fragments):
    message = {}
    blocks = {}
    tool_inputs = {}
    usage = {}
    delta_fields = {'text_delta': 'text', 'thinking_delta': 'thinking', 'signature_delta': 'signature'}
    try:
        for fragment in fragments:
            event = json.loads(fragment)
            event_type = event.get('type')
            if event_type == 'message_start':
                message = event['message']
                usage.update(message.get('usage') or {})
            elif event_type == 'content_block_start':
                blocks[event['index']] = event['content_block']
            elif event_type == 'content_block_delta':
                index = event['index']
                delta = event['delta']
                delta_type = delta.get('type')
                if delta_type == 'input_json_delta':
                    tool_inputs.setdefault(index, []).append(delta['partial_json'])
                elif delta_type in delta_fields:
                    field = delta_fields[delta_type]
                    block = blocks[index]
                    block[field] = block.get(field, '') + delta[field]
            elif event_type == 'message_delta':
                message.update(event['delta'])
                usage.update(event.get('usage') or {})
            elif event_type == 'message_stop':
                if not message.get('stop_reason'):
                    break
                if message['stop_reason'] == 'tool_use':
                    for index, pieces in tool_inputs.items():
                        blocks[index]['input'] = json.loads(''.join(pieces))
                message['content'] = [blocks[index] for index in sorted(blocks)]
                message['usage'] = usage
                return message, None, usage or None
            elif event_type == 'error':
                error = event.get('error') or {}
                detail = f'Anthropic stream failed: {error}'
                if error.get('type') in ('api_error', 'overloaded_error', 'rate_limit_error'):
                    raise TransportInterrupted(detail, message, usage or None)
                return message, detail, usage or None
    except TransportInterrupted:
        raise
    except (HTTPException, OSError, ValueError) as exc:
        detail = f'Anthropic stream failed: {exc}'
        if is_retryable_transport(exc):
            raise TransportInterrupted(detail, message, usage or None) from exc
        return message, detail, usage or None
    raise TransportInterrupted('Anthropic stream ended without a complete message_stop', message, usage or None)
