"""Optional, append-only transport evidence independent of business transactions."""
from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


class AuditWriteError(RuntimeError):
    """A bound audit could not persist an event; never retry the model call."""

    def __init__(self, request_id, kind):
        self.request_id, self.kind = request_id, kind
        super().__init__(f'model audit write failed: request={request_id} event={kind}')


class ModelAudit:
    """Open a short-lived connection per append so callers may share this sink."""

    def __init__(self, path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5)) as conn, conn:
            conn.execute('PRAGMA journal_mode=WAL')
            conn.executescript('''
                CREATE TABLE IF NOT EXISTS model_audit_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL UNIQUE,
                    request_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS model_audit_request
                    ON model_audit_events(request_id, sequence);
                CREATE TRIGGER IF NOT EXISTS model_audit_no_update
                    BEFORE UPDATE ON model_audit_events
                    BEGIN SELECT RAISE(ABORT, 'model audit is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS model_audit_no_delete
                    BEFORE DELETE ON model_audit_events
                    BEGIN SELECT RAISE(ABORT, 'model audit is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS model_audit_no_replace
                    BEFORE INSERT ON model_audit_events
                    WHEN EXISTS (SELECT 1 FROM model_audit_events
                                 WHERE event_id=NEW.event_id OR sequence=NEW.sequence)
                    BEGIN SELECT RAISE(ABORT, 'model audit is append-only'); END;
            ''')

    def __call__(self, event):
        with closing(sqlite3.connect(self.path, timeout=5)) as conn, conn:
            conn.execute('PRAGMA synchronous=FULL')
            conn.execute('''INSERT INTO model_audit_events
                (event_id,request_id,kind,payload_json,created_at) VALUES(?,?,?,?,?)''',
                (uuid4().hex, event['request_id'], event['kind'],
                 json.dumps(event, ensure_ascii=False, sort_keys=True),
                 datetime.now(timezone.utc).isoformat()))


def redact(value, secret=''):
    """Retain payloads, excluding credential fields and the active route secret."""
    if isinstance(value, dict):
        return {key: ('[REDACTED]' if str(key).lower().replace('-', '_') in
                      ('authorization', 'proxy_authorization', 'api_key', 'x_api_key', 'cookie', 'set_cookie')
                      else redact(item, secret)) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item, secret) for item in value]
    if isinstance(value, str):
        return redact_wire(value.encode(), secret).decode()
    return value


def redact_wire(wire, secret=''):
    """Preserve wire bytes except credentials; also handle partial JSON/SSE."""
    if secret:
        wire = wire.replace(secret.encode(), b'[REDACTED]')
    # Match JSON string credential values without decoding/reformatting unrelated
    # bytes. This also covers individual SSE data lines and interrupted bodies.
    pattern = rb'("(?:authorization|proxy[-_]authorization|api[-_]key|x[-_]api[-_]key|cookie|set[-_]cookie)"\s*:\s*)"(?:\\.|[^"\\])*(?:"|$)'
    return re.sub(pattern, lambda match: match[1] + b'"[REDACTED]"', wire, flags=re.IGNORECASE)


def audit_path(database_path):
    # A :memory: business DB has no stable persistent identity to attach to.
    return None if str(database_path) == ':memory:' else str(Path(database_path).resolve()) + '.model-audit.sqlite3'
