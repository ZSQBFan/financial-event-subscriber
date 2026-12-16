"""Boundary protocols and strict atomic-decision validation."""
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from fes_shared.quotes import find_quote

from .domain import ACTIVE_STATUSES, instant


class Processor(Protocol):
    def analyze(self, message: dict[str, Any], active_subscriptions: list[dict[str, Any]],
                now: str, *, trace_sink: Callable[[dict], None] | None = None) -> dict[str, Any]: ...


@dataclass
class FetchResult:
    messages: list[dict[str, Any]]
    complete: bool
    error: str | None = None
    error_type: str | None = None
    retry_at: str | None = None


class Executor(Protocol):
    def fetch(self, task: dict[str, Any], attempt_id: str) -> FetchResult: ...


def validate_evidence(message: dict, evidence: dict) -> None:
    if not isinstance(evidence, dict) or set(evidence) - {'quote', 'field'}:
        raise ValueError('invalid evidence fields')
    if 'quote' not in evidence:
        raise ValueError('evidence requires quote')
    field = evidence.get('field')
    if 'field' in evidence and field not in ('title', 'body'):
        raise ValueError('evidence field must be title or body')
    sources = {key: message.get(key, '') for key in ((field,) if field else ('title', 'body'))}
    if any(not isinstance(text, str) for text in sources.values()):
        raise ValueError('evidence source must be text')
    matched = find_quote(sources, evidence['quote'])
    if matched is None:
        raise ValueError('evidence does not match a continuous original excerpt')
    evidence['quote'] = matched


def validate_schedule(item: dict, now: str) -> None:
    keys = set(item) & {'scheduled_at', 'window_start', 'window_end'}
    if keys == {'scheduled_at'}:
        if instant(item['scheduled_at']) <= instant(now):
            raise ValueError('schedule must be in the future')
    elif keys == {'window_start', 'window_end'}:
        if instant(item['window_start']) > instant(item['window_end']):
            raise ValueError('window bounds out of order')
        if instant(item['window_end']) <= instant(now):
            raise ValueError('window must extend into the future')
    else:
        raise ValueError('exactly one point schedule or complete window required')


def validate_decision(message: dict, subscriptions: list[dict], decision: dict, now: str) -> dict:
    if not isinstance(decision, dict) or set(decision) != {'schema_version', 'matches', 'subscriptions'}:
        raise ValueError('invalid decision fields')
    if type(decision['schema_version']) is not int or decision['schema_version'] != 1:
        raise ValueError('invalid schema_version')
    if not isinstance(decision['matches'], list) or not isinstance(decision['subscriptions'], list):
        raise ValueError('decision arrays required')
    active = {s['subscription_id'] for s in subscriptions if s['status'] in ACTIVE_STATUSES}
    seen = set()
    schedule_keys = {'scheduled_at', 'window_start', 'window_end'}
    for match in decision['matches']:
        if not isinstance(match, dict) or set(match) - ({'subscription_id', 'action', 'evidence'} | schedule_keys):
            raise ValueError('invalid match fields')
        sid, action = match.get('subscription_id'), match.get('action')
        if not isinstance(sid, str) or sid not in active or sid in seen:
            raise ValueError('unknown, inactive or repeated subscription')
        seen.add(sid)
        if not isinstance(action, str) or action not in ('fulfilled', 'advanced', 'delayed', 'unchanged', 'cancelled'):
            raise ValueError('invalid match action')
        validate_evidence(message, match.get('evidence'))
        if action in ('advanced', 'delayed') and set(match) & schedule_keys:
            validate_schedule(match, now)
        elif set(match) & schedule_keys:
            raise ValueError('only advanced or delayed matches carry schedule')
    for candidate in decision['subscriptions']:
        if not isinstance(candidate, dict) or set(candidate) - ({'target_description', 'evidence'} | schedule_keys):
            raise ValueError('invalid subscription fields')
        target = candidate.get('target_description')
        if not isinstance(target, str) or not target.strip():
            raise ValueError('target_description required')
        validate_evidence(message, candidate.get('evidence'))
        validate_schedule(candidate, now)
    return decision
