"""OpenAI Responses API transport."""
from __future__ import annotations

import json


def request_once(client, url, key, body, *, headers=None):
    with client.open(url, key, body, headers=headers) as response:
        if 'text/event-stream' not in response.headers.get('Content-Type', ''):
            data = json.loads(response.read())
            usage = data.get('usage')
            error = data.get('error')
            if isinstance(error, dict) and error.get('code') == 'upstream_stream_incomplete':
                from ..client import TransportInterrupted
                raise TransportInterrupted(f'upstream request failed: {error}', data, usage)
            return data, None, usage
        return client.read_responses_stream(response)
