"""SQLite ingress contract shared by message producers and the pipeline."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


INBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_inbox (
  sequence INTEGER PRIMARY KEY, message_id TEXT NOT NULL UNIQUE,
  payload_json TEXT NOT NULL, payload_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('queued','running','completed','failed')),
  attempts INTEGER NOT NULL DEFAULT 0, error TEXT, updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pipeline_inbox_status ON pipeline_inbox(status, sequence);
"""


def content_hash(message: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(message, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def enqueue(conn: sqlite3.Connection, message: dict) -> dict:
    """Insert once, checking both queued payloads and previously consumed messages."""
    if not isinstance(message, dict) or not isinstance(message.get('id'), str) or not message['id'].strip():
        raise ValueError('inbox message requires a nonempty string id')
    for key in ('origin', 'etype', 'title', 'body'):
        if key in message and not isinstance(message[key], str):
            raise ValueError(f'inbox message {key} must be a string')
    message = {'revision': 1, **message}
    mid = message['id']
    fingerprint = content_hash(message)
    payload = json.dumps(message, ensure_ascii=False, sort_keys=True)
    conn.execute('BEGIN IMMEDIATE')
    with conn:
        saved = conn.execute('SELECT payload_hash,status FROM pipeline_inbox WHERE message_id=?', (mid,)).fetchone()
        # A producer can create the inbox before the consumer initializes its tables.
        existing = None
        if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages'").fetchone():
            existing = conn.execute('SELECT content_hash FROM messages WHERE id=?', (mid,)).fetchone()
        if (saved and saved[0] != fingerprint) or (existing and existing[0] != fingerprint):
            raise ValueError(f'immutable message conflict: {mid}')
        if saved:
            return {'message_id': mid, 'inserted': False, 'status': saved[1]}
        conn.execute('INSERT INTO pipeline_inbox(message_id,payload_json,payload_hash,status,updated_at) VALUES(?,?,?,?,?)',
                     (mid, payload, fingerprint, 'queued', datetime.now(timezone.utc).isoformat()))
    return {'message_id': mid, 'inserted': True, 'status': 'queued'}


def enqueue_path(path: str | Path, message: dict) -> dict:
    """A standalone producer only needs the durable inbox and its index."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute('PRAGMA foreign_keys = ON')
        conn.executescript(INBOX_SCHEMA)
        return enqueue(conn, message)
