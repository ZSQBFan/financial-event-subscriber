from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from typing import Any, Iterator

from .db import Database, now, stable_id


def ensure_object(conn: sqlite3.Connection, name: str) -> str:
    """Register the stable ID of an already inserted object tag."""
    tag = conn.execute('SELECT kind FROM tags WHERE name = ?', (name,)).fetchone()
    if tag is None or tag[0] != 'object':
        raise ValueError(f'Not an object tag: {name!r}')
    conn.execute('INSERT INTO object_nodes(id, tag_name) VALUES (?, ?) '
                 'ON CONFLICT(tag_name) DO NOTHING', (stable_id('obj', name), name))
    return conn.execute('SELECT id FROM object_nodes WHERE tag_name = ?', (name,)).fetchone()[0]


def load_object_index(db: Database) -> list[dict[str, Any]]:
    """List formal object tags and their current directory relationships."""
    parents: dict[str, list[str]] = defaultdict(list)
    with_children = set()
    for edge in db.all('SELECT child_id, parent_id FROM object_edges ORDER BY parent_id'):
        parents[edge['child_id']].append(edge['parent_id'])
        with_children.add(edge['parent_id'])
    return [{
        'id': row['id'],
        'name': row['name'],
        'aliases': json.loads(row['aliases_json']),
        'scope_hint': row['scope_hint'],
        'one_liner': row['one_liner'],
        'assignable': row['kind'] == 'object' and row['status'] == 'active',
        'parents': parents[row['id']],
        'has_children': row['id'] in with_children,
    } for row in db.all('''
        SELECT n.id, t.name, t.kind, t.status, t.aliases_json, t.scope_hint, t.one_liner
        FROM object_nodes n JOIN tags t ON t.name = n.tag_name
        ORDER BY name, n.id
    ''')]


@contextmanager
def _atomic(conn: sqlite3.Connection, name: str) -> Iterator[None]:
    conn.execute(f'SAVEPOINT {name}')
    try:
        yield
    except BaseException:
        conn.execute(f'ROLLBACK TO {name}')
        raise
    finally:
        conn.execute(f'RELEASE {name}')


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{field} must be nonempty text')
    return value


def _items(value: Any, field: str) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError(f'{field} must be a list')
    return value


def apply_placement(conn: sqlite3.Connection, target_id: str,
                    placement: dict[str, Any] | None, decision_id: str, *,
                    refs: dict[str, str] | None = None) -> dict[str, str]:
    """Apply reviewed parent sets and local edge changes without moving evidence.

    `parent_ids` replaces the target's parents; `new_nodes` defines local refs
    for formal object tags; `reparent` adds/removes selected edges on other nodes.
    External refs identify formal tags already approved by the path review.
    """
    if placement is None or placement == {}:
        return dict(refs or {})
    if not isinstance(placement, dict) or placement.keys() - {'parent_ids', 'new_nodes', 'reparent'}:
        raise ValueError('Invalid placement fields')
    _text(decision_id, 'decision_id')

    with _atomic(conn, 'object_placement'):
        local_refs = dict(refs or {})
        for ref, identity in local_refs.items():
            _text(ref, 'ref')
            if not ref.startswith('new:') or not ref[4:].strip():
                raise ValueError(f'Invalid object ref: {ref!r}')
            if conn.execute('SELECT 1 FROM object_nodes n JOIN tags t ON n.tag_name=t.name '
                            "WHERE n.id=? AND t.kind='object' AND t.status='active'", (identity,)).fetchone() is None:
                raise ValueError(f'Unknown object ref: {ref!r}')
        parent_updates = []
        if conn.execute('SELECT 1 FROM object_nodes WHERE id = ?', (target_id,)).fetchone() is None:
            raise ValueError(f'Unknown object: {target_id!r}')
        for node in _items(placement.get('new_nodes', []), 'new_nodes'):
            if not isinstance(node, dict) or node.keys() - {'ref', 'name', 'scope_hint', 'one_liner', 'parent_ids'}:
                raise ValueError('Invalid new_nodes entry')
            ref = _text(node.get('ref'), 'ref')
            if not ref.startswith('new:') or not ref[4:].strip() or ref in local_refs:
                raise ValueError(f'Conflicting object ref: {ref!r}')
            name = _text(node.get('name'), 'name')
            scope = _text(node.get('scope_hint'), 'scope_hint')
            description = _text(node.get('one_liner'), 'one_liner')
            stored = conn.execute('SELECT t.name,t.kind,t.status,t.scope_hint,t.one_liner,n.id,n.created_by_decision_id '
                                  'FROM tags t LEFT JOIN object_nodes n ON n.tag_name=t.name WHERE t.name=?', (name,)).fetchone()
            if stored is not None:
                if tuple(stored[:5]) != (name, 'object', 'active', scope, description) or stored[6] != decision_id:
                    raise ValueError(f'Conflicting object metadata: {name!r}')
                node_id = stored[5]
            else:
                for tag in conn.execute('SELECT name,aliases_json FROM tags'):
                    if name.strip().casefold() in {value.strip().casefold() for value in [tag[0], *json.loads(tag[1])]}:
                        raise ValueError(f'Conflicting object name or alias: {name!r}')
                conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                             (name, 'object', '[]', description, scope, 'active', 'worker', now(), None))
                node_id = ensure_object(conn, name)
                conn.execute('UPDATE object_nodes SET created_by_decision_id=? WHERE id=?', (decision_id, node_id))
            local_refs[ref] = node_id
            if 'parent_ids' in node:
                parent_updates.append((node_id, node['parent_ids']))

        def resolve(value: Any) -> str:
            identifier = _text(value, 'object ID')
            if identifier in local_refs:
                return local_refs[identifier]
            if conn.execute('SELECT 1 FROM object_nodes n JOIN tags t ON t.name=n.tag_name '
                            "WHERE n.id=? AND t.kind='object' AND t.status='active'", (identifier,)).fetchone() is None:
                raise ValueError(f'Unknown object: {identifier!r}')
            return identifier

        def ids(values: Any, field: str) -> set[str]:
            return {resolve(value) for value in _items(values, field)}

        additions: set[tuple[str, str]] = set()
        removals: set[tuple[str, str]] = set()
        if 'parent_ids' in placement:
            parent_updates.append((target_id, placement['parent_ids']))
        changed = {child for child, _ in parent_updates}
        for child, parents in parent_updates:
            desired = ids(parents, 'parent_ids')
            previous = {r[0] for r in conn.execute('SELECT parent_id FROM object_edges WHERE child_id = ?', (child,))}
            additions.update((child, parent) for parent in desired - previous)
            removals.update((child, parent) for parent in previous - desired)

        for move in _items(placement.get('reparent', []), 'reparent'):
            if not isinstance(move, dict) or move.keys() - {'child_id', 'remove_parent_ids', 'add_parent_ids'}:
                raise ValueError('Invalid reparent entry')
            child = resolve(move.get('child_id'))
            if child in changed:
                raise ValueError(f'Multiple changes for object: {child!r}')
            changed.add(child)
            remove = ids(move.get('remove_parent_ids', []), 'remove_parent_ids')
            add = ids(move.get('add_parent_ids', []), 'add_parent_ids')
            if remove & add:
                raise ValueError(f'Conflicting parent changes for object: {child!r}')
            removals.update((child, parent) for parent in remove)
            additions.update((child, parent) for parent in add)

        # Remove old edges first so the cycle check sees the intended final graph.
        conn.executemany('DELETE FROM object_edges WHERE child_id = ? AND parent_id = ?', sorted(removals))
        try:
            conn.executemany('''INSERT INTO object_edges(child_id, parent_id, decision_id) VALUES (?, ?, ?)
                ON CONFLICT(child_id, parent_id) DO NOTHING''',
                             ((child, parent, decision_id) for child, parent in sorted(additions)))
        except sqlite3.IntegrityError as error:
            if str(error) == 'Object placement would create a cycle':
                raise ValueError(str(error)) from error
            raise
        return local_refs


def query_messages(db: Database, object_id: str, include_descendants: bool = False) -> list[dict[str, Any]]:
    """Return each matching message once, using current directory edges."""
    return [dict(row) for row in db.all('''
        WITH RECURSIVE matching(id) AS (
            SELECT ?
            UNION
            SELECT e.child_id FROM object_edges e JOIN matching p ON e.parent_id = p.id WHERE ?
        ), message_ids AS (
            SELECT DISTINCT mt.message_id
            FROM matching JOIN object_nodes n ON n.id = matching.id
            JOIN message_tags mt ON mt.tag_name = n.tag_name
        )
        SELECT m.* FROM message_ids JOIN messages m ON m.id = message_ids.message_id
        ORDER BY m.created_at, m.id
    ''', (object_id, include_descendants))]
