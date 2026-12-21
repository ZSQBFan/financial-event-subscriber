"""Article paths preserve source evidence independently from the current directory."""
from __future__ import annotations

import sqlite3
from typing import Any

from .db import Database, now, stable_id
from .objects import _atomic, _text


def load_paths(db: Database, mid: str) -> list[dict[str, Any]]:
    return _load_paths(db.conn, mid)


def _load_paths(conn: sqlite3.Connection, mid: str) -> list[dict[str, Any]]:
    result = []
    for row in conn.execute('SELECT path_id, why FROM message_tag_paths WHERE message_id=? ORDER BY path_id', (mid,)):
        nodes = []
        for item in conn.execute('SELECT object_id,name,quote,scope_hint FROM message_tag_path_nodes '
                                 'WHERE path_id=? ORDER BY position', (row[0],)):
            node = {'object_id': item[0], 'name': item[1], 'quote': item[2]}
            if item[3] is not None:
                node['scope_hint'] = item[3]
            nodes.append(node)
        result.append({'path_id': row[0], 'why': row[1], 'nodes': nodes})
    return result


def _normalize(conn: sqlite3.Connection, mid: str, path: dict[str, Any]) -> dict[str, Any]:
    message = conn.execute('SELECT title,body FROM messages WHERE id=?', (mid,)).fetchone()
    if message is None:
        raise ValueError(f'Unknown message: {mid!r}')
    if not isinstance(path, dict):
        raise ValueError('path must be an object')
    why = _text(path.get('why'), 'path.why')
    nodes = path.get('nodes')
    if not isinstance(nodes, list) or not nodes:
        raise ValueError('path.nodes must be a nonempty list')
    normalized, seen = [], set()
    for node in nodes:
        if not isinstance(node, dict):
            raise ValueError('path node must be an object')
        identity = _text(node.get('object_id'), 'object_id')
        name, quote = _text(node.get('name'), 'name'), _text(node.get('quote'), 'quote')
        if identity in seen:
            raise ValueError('Duplicate object in path')
        seen.add(identity)
        if not any(quote in text for text in message):
            raise ValueError('Path quote must occur in the original title or body')
        tag = conn.execute('SELECT t.name,t.kind,t.status FROM object_nodes n JOIN tags t ON t.name=n.tag_name '
                           'WHERE n.id=?', (identity,)).fetchone()
        if tag is None or tuple(tag) != (name, 'object', 'active'):
            raise ValueError(f'Path requires an active object ID/name: {identity!r}')
        item = {'object_id': identity, 'name': name, 'quote': quote}
        if 'scope_hint' in node:
            if not isinstance(node['scope_hint'], str):
                raise ValueError('scope_hint must be text')
            item['scope_hint'] = node['scope_hint']
        normalized.append(item)
    identity = path.get('path_id')
    if identity is None:
        identity = stable_id('path', mid, normalized, why)
    return {'path_id': _text(identity, 'path_id'), 'why': why, 'nodes': normalized}


def save_path(conn: sqlite3.Connection, mid: str, path: dict[str, Any], *, source: str,
              proposal_id: str | None = None, decision_id: str | None = None) -> str:
    """Save a resolved path in the caller's transaction; never derive directory edges."""
    normalized = _normalize(conn, mid, path)
    _text(source, 'source')
    path_id = normalized['path_id']
    existing = conn.execute('SELECT message_id FROM message_tag_paths WHERE path_id=?', (path_id,)).fetchone()
    if existing is not None:
        previous = next((item for item in _load_paths(conn, mid) if item['path_id'] == path_id), None)
        if existing[0] != mid or previous != normalized:
            raise ValueError(f'Conflicting content for path_id: {path_id!r}')
        return path_id
    with _atomic(conn, 'message_path_write'):
        conn.execute('INSERT INTO message_tag_paths VALUES (?,?,?,?,?,?,?)',
                     (path_id, mid, normalized['why'], source, proposal_id, decision_id, now()))
        for position, node in enumerate(normalized['nodes']):
            conn.execute('INSERT INTO message_tag_path_nodes VALUES (?,?,?,?,?,?)',
                         (path_id, position, node['object_id'], node['name'], node['quote'], node.get('scope_hint')))
            conn.execute('INSERT INTO message_tags VALUES (?,?,?,?,?,?,?) ON CONFLICT(message_id,tag_name) DO NOTHING',
                         (mid, node['name'], source, normalized['why'], node['quote'], proposal_id, decision_id))
        conn.execute('INSERT OR IGNORE INTO handoff_refresh_queue(message_id) VALUES (?)', (mid,))
    return path_id


def query_path_messages(db: Database, object_ids: list[str], *, start: bool = False) -> list[dict[str, Any]]:
    """Match an ordered subsequence in one article path and deduplicate messages."""
    if not isinstance(object_ids, (list, tuple)) or not object_ids:
        raise ValueError('object_ids must be a nonempty list')
    for identity in object_ids:
        _text(identity, 'object_id')
        if db.one('SELECT 1 FROM object_nodes WHERE id=?', (identity,)) is None:
            raise ValueError(f'Unknown object: {identity!r}')
    joins = []
    for position in range(1, len(object_ids)):
        joins.append(f'JOIN message_tag_path_nodes n{position} ON n{position}.path_id=n0.path_id '
                     f'AND n{position}.position>n{position - 1}.position')
    predicates = [f'n{position}.object_id=?' for position in range(len(object_ids))]
    if start:
        predicates.append('n0.position=0')
    rows = db.all('SELECT DISTINCT m.* FROM message_tag_paths p '
                  'JOIN messages m ON m.id=p.message_id '
                  'JOIN message_tag_path_nodes n0 ON n0.path_id=p.path_id '
                  + ' '.join(joins) + ' WHERE ' + ' AND '.join(predicates)
                  + ' ORDER BY m.created_at,m.id', tuple(object_ids))
    return [dict(row) for row in rows]


def replace_path(conn: sqlite3.Connection, mid: str, path: dict[str, Any], *, source: str,
                 proposal_id: str | None = None, decision_id: str | None = None) -> str:
    """Explicitly revise a path while preserving previously emitted handoff payloads."""
    normalized = _normalize(conn, mid, path)
    path_id = normalized['path_id']
    current = conn.execute('SELECT message_id FROM message_tag_paths WHERE path_id=?', (path_id,)).fetchone()
    if current is None or current[0] != mid:
        raise ValueError(f'Unknown path for message: {path_id!r}')
    with _atomic(conn, 'message_path_replace'):
        conn.execute('DELETE FROM message_tag_paths WHERE path_id=?', (path_id,))
        save_path(conn, mid, normalized, source=source, proposal_id=proposal_id, decision_id=decision_id)
        conn.execute('DELETE FROM message_tags WHERE message_id=?', (mid,))
        conn.execute('''INSERT OR IGNORE INTO message_tags
            SELECT p.message_id,n.name,p.source,p.why,n.quote,p.proposal_id,p.decision_id
            FROM message_tag_paths p JOIN message_tag_path_nodes n ON n.path_id=p.path_id
            WHERE p.message_id=? ORDER BY p.path_id,n.position''', (mid,))
        conn.execute('INSERT OR IGNORE INTO handoff_refresh_queue(message_id) VALUES (?)', (mid,))
    return path_id
