"""Explicit offline fetch traces for tests focused on other Worker behavior."""
from dataclasses import replace
from unittest.mock import patch

from demo_superagent1.model import ModelAdapter, ModelResult


def fixture_citation(topic, quote):
    # A non-reserved hostname exercises live validation; these pages are never requested.
    return {'source_url': f'https://www.cmegroup.com/offline-sa1-fixture/{topic}', 'quote': quote}


def fixture_fetches(payload):
    if not isinstance(payload, dict):
        return []
    decision = payload.get('decision')
    rows = (decision if isinstance(decision, dict) else payload).get('external_citations', [])
    return [{'name': 'web_fetch', 'arguments': {'url': row['source_url']},
             'result': {'content': row['quote']}} for row in rows
            if row.get('source_url') and row.get('quote')]


def with_fixture_fetches(result):
    calls = fixture_fetches(result.payload) if result.mode == 'live' else []
    return replace(result, tool_calls=[*(result.tool_calls or []), *calls]) if calls else result


def live_review_result(*args, **kwargs):
    return with_fixture_fetches(ModelResult(*args, **kwargs))


def mock_fetch_trace():
    """Inject citation transport fixtures without changing protocol test turn counts."""
    request = ModelAdapter.request

    def reply(model, *args, **kwargs):
        return with_fixture_fetches(request(model, *args, **kwargs))

    return patch.object(ModelAdapter, 'request', reply)
