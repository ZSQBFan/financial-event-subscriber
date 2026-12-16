"""Shared domain values and deterministic identities."""
from datetime import datetime, timezone
from typing import Any

ACTIVE_STATUSES = ('pending', 'advanced', 'delayed', 'rescheduled')


def subscription_changes(before: list[dict], after: list[dict]) -> dict:
    previous = {item['subscription_id']: item for item in before}
    current = {item['subscription_id']: item for item in after}
    return {
        'added': [item for sid, item in current.items() if sid not in previous],
        'updated': [item for sid, item in current.items() if sid in previous and item != previous[sid]],
        'removed': [sid for sid in previous if sid not in current],
    }


class DuplicateMessageError(ValueError):
    pass


class IdempotencyConflictError(ValueError):
    pass


class DecisionConflictError(ValueError):
    pass


class SnapshotConflictError(ValueError):
    pass


def timestamp(value: str | None = None) -> str:
    if value is None:
        return datetime.now(timezone.utc).isoformat()
    instant(value)
    return value


def instant(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError('timestamp must be a string with explicit offset')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('timestamp requires explicit offset')
    return parsed


def task_id(subscription_id: str, schedule: dict[str, Any]) -> str:
    key = schedule.get('scheduled_at') or f"{schedule['window_start']}..{schedule['window_end']}"
    return f'task:{subscription_id}:{key}'
