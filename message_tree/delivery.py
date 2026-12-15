from __future__ import annotations

from pathlib import Path
from typing import Any
import uuid

from demo_superagent1.db import Database
from demo_superagent1.flow.scheduler import enqueue


class SA1DeliveryAdapter:
    """Deliver immutable message payloads to SA1's durable inbox."""

    def __init__(self, database_path: str | Path):
        self.database_path = str(database_path)
        if self.database_path == ":memory:":
            raise ValueError("SA1 database must be a durable file path, not :memory:")

    def deliver(self, payload: dict[str, Any], *, event_id: str | None = None) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise TypeError("outbox payload must be an object")
        message = dict(payload)
        message_id = message.get("id") or message.get("message_id")
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("outbox payload requires a nonempty message id")
        if event_id is not None and event_id != f"message:{message_id}":
            raise ValueError(f"outbox event id does not match message id: {event_id}")
        message.setdefault("id", message_id)

        db = Database(self.database_path)
        try:
            receipt = enqueue(db, message)
        finally:
            db.close()
        return {"event_id": event_id or f"message:{message_id}", **receipt}

    def __call__(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self.deliver(payload)


def deliver_outbox(
    store,
    enqueue,
    *,
    now: str,
    limit: int = 100,
    owner_id: str | None = None,
) -> dict[str, Any]:
    """Drain one claimed outbox batch, persisting every receipt or error."""
    if limit < 1:
        raise ValueError("outbox delivery limit must be positive")
    if isinstance(enqueue, SA1DeliveryAdapter):
        store_path = getattr(store, "path", None)
        if store_path is not None and Path(store_path).resolve() == Path(enqueue.database_path).resolve():
            raise ValueError("Message Tree and SA1 databases must use separate files")
    owner_id = owner_id or f"delivery:{uuid.uuid4()}"

    stats = {"claimed": 0, "delivered": 0, "failed": 0, "errors": []}
    events = store.claim_outbox(limit, owner_id, now)
    stats["claimed"] = len(events)
    for event in events:
        event_id = event["event_id"]
        try:
            if isinstance(enqueue, SA1DeliveryAdapter):
                receipt = enqueue.deliver(event["payload"], event_id=event_id)
            else:
                receipt = enqueue(event["payload"])
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            try:
                store.fail_outbox(event_id, owner_id, error, retry_at=None, now=now)
            except Exception as persist_error:
                # The lease remains recoverable if even the failure receipt cannot persist.
                error += f"; fail receipt: {type(persist_error).__name__}: {persist_error}"
            stats["failed"] += 1
            stats["errors"].append({"event_id": event_id, "phase": "delivery", "error": error})
        else:
            try:
                store.ack_outbox(event_id, owner_id, receipt=receipt, now=now)
            except Exception as exc:
                # The receiver may already have committed. A later lease retry is idempotent.
                stats["failed"] += 1
                stats["errors"].append({
                    "event_id": event_id,
                    "phase": "ack",
                    "error": f"{type(exc).__name__}: {exc}",
                })
            else:
                stats["delivered"] += 1
    return stats
