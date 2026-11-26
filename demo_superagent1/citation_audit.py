"""Persist submitted external materials alongside each review ticket."""
from __future__ import annotations

import sqlite3
from typing import Any

from .db import now, stable_id


def store_citations(conn: sqlite3.Connection, ticket_id: str, citations: list[dict[str, Any]]) -> None:
    for row in citations:
        conn.execute('''INSERT INTO external_citations
                          (id,ticket_id,source_url,quote,source_type,created_at)
                        VALUES (?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING''',
                     (stable_id('external-citation', ticket_id, row['source_url'], row['quote']),
                      ticket_id, row['source_url'], row['quote'], row.get('source_type') or 'external', now()))
