from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from fes_shared.inbox import INBOX_SCHEMA, content_hash

TAG_COLUMNS = """(
  name TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('entity','theme','asset','object')),
  aliases_json TEXT NOT NULL DEFAULT '[]', one_liner TEXT NOT NULL DEFAULT '',
  scope_hint TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active',
  created_by TEXT NOT NULL, created_at TEXT NOT NULL, source_proposal_id TEXT
)"""

SCHEMA = f"""
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY, origin TEXT NOT NULL, etype TEXT NOT NULL,
  title TEXT NOT NULL, body TEXT NOT NULL, raw_json TEXT NOT NULL,
  content_hash TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
  revision INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tags {TAG_COLUMNS};
CREATE TABLE IF NOT EXISTS tag_proposals (
  id TEXT PRIMARY KEY, proposed_name TEXT NOT NULL, kind TEXT NOT NULL,
  why TEXT NOT NULL, quote TEXT NOT NULL, source TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','approved','rejected')),
  raw_json TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ticket_groups (
  id TEXT PRIMARY KEY, kind TEXT NOT NULL, title TEXT NOT NULL,
  research_body TEXT NOT NULL DEFAULT '', research_decision_id TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tickets (
  id TEXT PRIMARY KEY, type TEXT NOT NULL CHECK(type='tag_review'),
  status TEXT NOT NULL CHECK(status IN ('queued','running','completed','failed')),
  title TEXT NOT NULL, question TEXT NOT NULL, proposed_name TEXT NOT NULL,
  kind TEXT NOT NULL, created_at TEXT NOT NULL, last_activity_at TEXT NOT NULL,
  research_body TEXT NOT NULL DEFAULT '', decision_json TEXT,
  completed_at TEXT
);
CREATE TABLE IF NOT EXISTS review_claims (
  ticket_id TEXT PRIMARY KEY REFERENCES tickets(id) ON DELETE CASCADE,
  token TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ticket_inspections (
  ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
  inspected_ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
  CHECK(ticket_id != inspected_ticket_id),
  PRIMARY KEY(ticket_id, inspected_ticket_id)
);
CREATE INDEX IF NOT EXISTS idx_ticket_inspections_inspected
  ON ticket_inspections(inspected_ticket_id, ticket_id);
CREATE TABLE IF NOT EXISTS ticket_evidence (
  ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
  message_id TEXT NOT NULL REFERENCES messages(id), proposal_id TEXT NOT NULL REFERENCES tag_proposals(id),
  quote TEXT NOT NULL, why TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY(ticket_id, message_id, proposal_id)
);
CREATE TABLE IF NOT EXISTS message_tags (
  message_id TEXT NOT NULL REFERENCES messages(id), tag_name TEXT NOT NULL REFERENCES tags(name),
  source TEXT NOT NULL, why TEXT NOT NULL, quote TEXT NOT NULL,
  proposal_id TEXT, decision_id TEXT, PRIMARY KEY(message_id, tag_name)
);
CREATE TABLE IF NOT EXISTS object_nodes (
  id TEXT PRIMARY KEY NOT NULL,
  tag_name TEXT NOT NULL UNIQUE REFERENCES tags(name),
  created_by_decision_id TEXT,
  UNIQUE(id, tag_name)
);
CREATE TABLE IF NOT EXISTS message_tag_paths (
  path_id TEXT PRIMARY KEY, message_id TEXT NOT NULL REFERENCES messages(id),
  why TEXT NOT NULL, source TEXT NOT NULL, proposal_id TEXT, decision_id TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_message_tag_paths_message ON message_tag_paths(message_id, path_id);
CREATE TABLE IF NOT EXISTS message_tag_path_nodes (
  path_id TEXT NOT NULL REFERENCES message_tag_paths(path_id) ON DELETE CASCADE,
  position INTEGER NOT NULL CHECK(position >= 0),
  object_id TEXT NOT NULL, name TEXT NOT NULL, quote TEXT NOT NULL, scope_hint TEXT,
  FOREIGN KEY(object_id, name) REFERENCES object_nodes(id, tag_name),
  PRIMARY KEY(path_id, position), UNIQUE(path_id, object_id)
);
CREATE TABLE IF NOT EXISTS object_edges (
  child_id TEXT NOT NULL REFERENCES object_nodes(id),
  parent_id TEXT NOT NULL REFERENCES object_nodes(id),
  decision_id TEXT NOT NULL,
  CHECK (child_id != parent_id),
  PRIMARY KEY(child_id, parent_id)
);
CREATE INDEX IF NOT EXISTS idx_object_edges_parent ON object_edges(parent_id, child_id);
CREATE INDEX IF NOT EXISTS idx_message_tags_tag ON message_tags(tag_name, message_id);
CREATE TRIGGER IF NOT EXISTS object_edges_no_cycle BEFORE INSERT ON object_edges
BEGIN
  SELECT RAISE(ABORT, 'Object placement would create a cycle') WHERE EXISTS (
    WITH RECURSIVE ancestors(id) AS (
      SELECT NEW.parent_id
      UNION
      SELECT e.parent_id FROM object_edges e JOIN ancestors a ON e.child_id = a.id
    )
    SELECT 1 FROM ancestors WHERE id = NEW.child_id
  );
END;
CREATE TABLE IF NOT EXISTS worker_decisions (
  id TEXT PRIMARY KEY, ticket_id TEXT NOT NULL REFERENCES tickets(id), decision TEXT NOT NULL,
  action TEXT, tag_name TEXT, original_proposal TEXT NOT NULL, research_body TEXT NOT NULL,
  citations_json TEXT NOT NULL, raw_json TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS external_citations (
  id TEXT PRIMARY KEY, ticket_id TEXT NOT NULL REFERENCES tickets(id), source_url TEXT NOT NULL,
  quote TEXT NOT NULL, source_type TEXT NOT NULL DEFAULT 'external', created_at TEXT NOT NULL,
  verified INTEGER DEFAULT 0, fetch_status TEXT, verified_at TEXT
);
CREATE TABLE IF NOT EXISTS model_runs (
  id TEXT PRIMARY KEY, role TEXT NOT NULL, mode TEXT NOT NULL, model TEXT NOT NULL,
  params_json TEXT NOT NULL, prompt_version TEXT NOT NULL, prompt_text TEXT NOT NULL,
  response_json TEXT, usage_json TEXT, elapsed_ms INTEGER NOT NULL, error TEXT, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS message_review_attempts (
  ticket_id TEXT NOT NULL REFERENCES tickets(id), message_id TEXT NOT NULL REFERENCES messages(id),
  original_decision_id TEXT NOT NULL REFERENCES worker_decisions(id), attempt INTEGER NOT NULL CHECK(attempt > 0),
  model_run_id TEXT NOT NULL UNIQUE REFERENCES model_runs(id),
  applicability TEXT CHECK(applicability IN ('applies','does_not_apply','unresolved')),
  reason TEXT, error TEXT, created_at TEXT NOT NULL,
  CHECK ((applicability IS NOT NULL AND reason IS NOT NULL AND error IS NULL)
      OR (applicability IS NULL AND reason IS NULL AND error IS NOT NULL)),
  PRIMARY KEY(ticket_id, message_id, attempt)
);
CREATE TABLE IF NOT EXISTS query_audit (
  id TEXT PRIMARY KEY, message_id TEXT NOT NULL REFERENCES messages(id),
  operation TEXT NOT NULL, input_json TEXT NOT NULL, output_json TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stage_ledger (
  message_id TEXT NOT NULL REFERENCES messages(id), stage TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','running','completed','failed')),
  attempt INTEGER NOT NULL DEFAULT 0, input_fingerprint TEXT, result_json TEXT,
  error TEXT, updated_at TEXT NOT NULL, PRIMARY KEY(message_id, stage)
);
CREATE TABLE IF NOT EXISTS session_archives (
  message_id TEXT PRIMARY KEY REFERENCES messages(id), archived_at TEXT NOT NULL,
  stages_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS handoffs (
  message_id TEXT NOT NULL REFERENCES messages(id), revision INTEGER NOT NULL,
  event_id TEXT NOT NULL UNIQUE, payload_json TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
  schema_version TEXT NOT NULL DEFAULT '1.2', manifest_ref TEXT, input_fingerprint TEXT,
  result_fingerprint TEXT, payload_hash TEXT, covered_evidence_json TEXT NOT NULL DEFAULT '[]',
  covered_tag_revision TEXT, unresolved_json TEXT NOT NULL DEFAULT '[]', failure_reason TEXT,
  supersedes TEXT, PRIMARY KEY(message_id, revision)
);
CREATE TABLE IF NOT EXISTS handoff_receipts (
  event_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, revision INTEGER NOT NULL,
  received_at TEXT NOT NULL, result TEXT NOT NULL
);
{INBOX_SCHEMA}
CREATE TABLE IF NOT EXISTS tagger_handoffs (
  sequence INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id TEXT NOT NULL UNIQUE REFERENCES messages(id),
  status TEXT NOT NULL CHECK(status IN ('pending','running','completed','failed')),
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tagger_handoffs_status ON tagger_handoffs(status, sequence);
CREATE TABLE IF NOT EXISTS proposal_routes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tid TEXT NOT NULL UNIQUE, mid TEXT NOT NULL REFERENCES messages(id), pid TEXT NOT NULL,
  item_json TEXT NOT NULL, position INTEGER NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('pending','routing','routed','failed')),
  seq INTEGER UNIQUE, token TEXT,
  chain_id TEXT NOT NULL, chain_position INTEGER NOT NULL DEFAULT 0,
  action TEXT, target_tid TEXT, group_id TEXT REFERENCES ticket_groups(id), error TEXT, failure_kind TEXT
);
CREATE INDEX IF NOT EXISTS idx_proposal_routes_queue ON proposal_routes(state,id);
CREATE INDEX IF NOT EXISTS idx_proposal_routes_chain ON proposal_routes(chain_id,chain_position);
CREATE INDEX IF NOT EXISTS idx_proposal_routes_message ON proposal_routes(mid,state);
CREATE TABLE IF NOT EXISTS proposal_inspections (
  ticket_id TEXT NOT NULL, inspected_ticket_id TEXT NOT NULL,
  CHECK(ticket_id != inspected_ticket_id),
  PRIMARY KEY(ticket_id,inspected_ticket_id)
);
CREATE TABLE IF NOT EXISTS handoff_refresh_queue (
  message_id TEXT PRIMARY KEY REFERENCES messages(id)
);
CREATE TABLE IF NOT EXISTS handoff_delivery (
  event_id TEXT PRIMARY KEY REFERENCES handoffs(event_id) ON DELETE CASCADE,
  status TEXT NOT NULL CHECK(status IN ('queued','running','delivered','failed','revoked')),
  attempts INTEGER NOT NULL DEFAULT 0, error TEXT, updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_delivery_status ON handoff_delivery(status, updated_at, event_id);
CREATE TRIGGER IF NOT EXISTS review_requests_handoff_refresh AFTER UPDATE OF status ON tickets
WHEN NEW.status='completed' AND OLD.status!='completed'
BEGIN
  INSERT OR IGNORE INTO handoff_refresh_queue SELECT message_id FROM ticket_evidence WHERE ticket_id=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS failed_review_requests_handoff_refresh AFTER UPDATE OF status ON tickets
WHEN NEW.status='failed' AND OLD.status!='failed'
BEGIN
  INSERT OR IGNORE INTO handoff_refresh_queue SELECT message_id FROM ticket_evidence WHERE ticket_id=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS ready_handoff_requests_delivery AFTER INSERT ON handoffs
WHEN NEW.status='ready'
BEGIN
  INSERT OR IGNORE INTO handoff_delivery(event_id,status,updated_at) VALUES(NEW.event_id,'queued',NEW.created_at);
END;
CREATE INDEX IF NOT EXISTS idx_tickets_status ON tickets(status, last_activity_at);
CREATE INDEX IF NOT EXISTS idx_evidence_message ON ticket_evidence(message_id);
CREATE INDEX IF NOT EXISTS idx_stage_status ON stage_ledger(status, updated_at);
"""


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def stable_id(prefix: str, *parts: object) -> str:
    value = "|".join(json.dumps(p, sort_keys=True, ensure_ascii=False) for p in parts)
    return f"{prefix}_{hashlib.sha256(value.encode()).hexdigest()[:16]}"


class Database:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self._migrate_tag_kind()
        self.conn.executescript(SCHEMA)
        self._migrate_existing()
        migrate_external_citations(self)
        self.conn.commit()

    def _migrate_tag_kind(self) -> None:
        def needs_upgrade() -> bool:
            row = self.one("SELECT sql FROM sqlite_master WHERE type='table' AND name='tags'")
            return row is not None and "'object'" not in row['sql']

        if not needs_upgrade():
            return
        # Rebuild the CHECK constraint without renaming the referenced parent table.
        self.conn.execute('PRAGMA foreign_keys = OFF')
        try:
            with self.transaction(immediate=True) as conn:
                if not needs_upgrade():
                    return
                extras = self.all("""SELECT sql FROM sqlite_master WHERE tbl_name='tags'
                    AND type IN ('index','trigger') AND sql IS NOT NULL""")
                conn.execute(f'CREATE TABLE tags_kind_upgrade {TAG_COLUMNS}')
                conn.execute('INSERT INTO tags_kind_upgrade(rowid, name, kind, aliases_json, one_liner, '
                             'scope_hint, status, created_by, created_at, source_proposal_id) '
                             'SELECT rowid, name, kind, aliases_json, one_liner, scope_hint, status, '
                             'created_by, created_at, source_proposal_id FROM tags')
                conn.execute('DROP TABLE tags')
                conn.execute('ALTER TABLE tags_kind_upgrade RENAME TO tags')
                for row in extras:
                    conn.execute(row['sql'])
        finally:
            self.conn.execute('PRAGMA foreign_keys = ON')

    def _migrate_existing(self) -> None:
        # Existing MVP databases keep their rows; additive columns/tables make the
        # repaired pipeline restartable without clearing business evidence.
        if not any(r['name'] == 'failure_kind' for r in self.conn.execute('PRAGMA table_info(proposal_routes)')):
            self.conn.execute('ALTER TABLE proposal_routes ADD COLUMN failure_kind TEXT')
        cols = {r['name'] for r in self.conn.execute('PRAGMA table_info(handoffs)')}
        additions = {
            'schema_version': "TEXT NOT NULL DEFAULT '1.2'", 'manifest_ref': 'TEXT',
            'input_fingerprint': 'TEXT', 'result_fingerprint': 'TEXT', 'payload_hash': 'TEXT',
            'covered_evidence_json': "TEXT NOT NULL DEFAULT '[]'", 'covered_tag_revision': 'TEXT',
            'unresolved_json': "TEXT NOT NULL DEFAULT '[]'", 'failure_reason': 'TEXT', 'supersedes': 'TEXT',
        }
        for name, decl in additions.items():
            if name not in cols:
                self.conn.execute(f'ALTER TABLE handoffs ADD COLUMN {name} {decl}')
        cols = {r['name'] for r in self.conn.execute('PRAGMA table_info(tickets)')}
        for name, declaration in {
            'group_id': 'TEXT REFERENCES ticket_groups(id)',
            'reused_from': 'TEXT REFERENCES tickets(id)',
            'round': 'INTEGER NOT NULL DEFAULT 1',
        }.items():
            if name not in cols:
                self.conn.execute(f'ALTER TABLE tickets ADD COLUMN {name} {declaration}')
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_tickets_group ON tickets(group_id, created_at, id)')
        self.conn.execute('DROP INDEX IF EXISTS uq_pending_proposal')

    @contextmanager
    def transaction(self, *, immediate: bool = False) -> Iterator[sqlite3.Connection]:
        self.conn.execute('BEGIN IMMEDIATE' if immediate else 'BEGIN')
        try:
            yield self.conn
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    @classmethod
    @contextmanager
    def review_reader(cls, path: str, image: bytes | None = None) -> Iterator[Database]:
        reader = cls.__new__(cls)
        reader.path = path
        if image is None:
            uri = Path(path).resolve().as_uri() + '?mode=ro'
            reader.conn = sqlite3.connect(uri, uri=True)
        else:
            reader.conn = sqlite3.connect(':memory:')
        try:
            if image is not None:
                reader.conn.deserialize(image)
            reader.conn.row_factory = sqlite3.Row
            reader.conn.execute('PRAGMA query_only=ON')
            with reader.transaction():
                yield reader
        finally:
            reader.close()

    def close(self) -> None:
        self.conn.close()

    def one(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        return self.conn.execute(sql, params).fetchone()

    def all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        return list(self.conn.execute(sql, params).fetchall())


def migrate_external_citations(db: Database) -> None:
    columns = {row['name'] for row in db.conn.execute('PRAGMA table_info(external_citations)')}
    for name, declaration in (('verified', 'INTEGER DEFAULT 0'), ('fetch_status', 'TEXT'), ('verified_at', 'TEXT')):
        if name not in columns:
            db.conn.execute(f'ALTER TABLE external_citations ADD COLUMN {name} {declaration}')
