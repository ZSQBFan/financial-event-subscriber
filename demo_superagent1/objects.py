from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from typing import Any, Iterator

from .db import Database, stable_id


def ensure_object(conn: sqlite3.Connection, name: str) -> str:
    """Register the stable ID of an already inserted object tag."""
    tag = conn.execute('SELECT kind FROM tags WHERE name = ?', (name,)).fetchone()
    if tag is None or tag[0] != 'object':
        raise ValueError(f'Not an object tag: {name!r}')
    conn.execute('INSERT INTO object_nodes(id, tag_name) VALUES (?, ?) '
                 'ON CONFLICT(tag_name) DO NOTHING', (stable_id('obj', name), name))
    return conn.execute('SELECT id FROM object_nodes WHERE tag_name = ?', (name,)).fetchone()[0]


def load_object_index(db: Database) -> list[dict[str, Any]]:
    """List the object directory, including navigation-only groups."""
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
        SELECT n.id, COALESCE(t.name, n.group_name) AS name, t.kind, t.status,
            COALESCE(t.aliases_json, '[]') AS aliases_json,
            COALESCE(t.scope_hint, n.group_scope_hint) AS scope_hint,
            COALESCE(t.one_liner, n.group_one_liner) AS one_liner
        FROM object_nodes n LEFT JOIN tags t ON t.name = n.tag_name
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
                    placement: dict[str, Any] | None, decision_id: str) -> None:
    """Apply reviewed parent sets and local edge changes without moving evidence.

    `parent_ids` replaces the target's parents; `new_nodes` defines local refs
    for navigation groups; `reparent` adds/removes selected edges on other nodes.
    """
    if placement is None or placement == {}:
        return
    if not isinstance(placement, dict) or placement.keys() - {'parent_ids', 'new_nodes', 'reparent'}:
        raise ValueError('Invalid placement fields')
    _text(decision_id, 'decision_id')

    with _atomic(conn, 'object_placement'):
        refs: dict[str, str] = {}
        groups = []
        if conn.execute('SELECT 1 FROM object_nodes WHERE id = ?', (target_id,)).fetchone() is None:
            raise ValueError(f'Unknown object: {target_id!r}')
        for node in _items(placement.get('new_nodes', []), 'new_nodes'):
            if not isinstance(node, dict) or node.keys() - {'ref', 'name', 'scope_hint', 'one_liner', 'parent_ids'}:
                raise ValueError('Invalid new_nodes entry')
            ref = _text(node.get('ref'), 'ref')
            if ref in refs or conn.execute('SELECT 1 FROM object_nodes WHERE id = ?', (ref,)).fetchone():
                raise ValueError(f'Conflicting group ref: {ref!r}')
            node_id = stable_id('grp', decision_id, target_id, ref)
            name = _text(node.get('name'), 'name')
            scope, description = node.get('scope_hint', ''), node.get('one_liner', '')
            if not isinstance(scope, str) or not isinstance(description, str):
                raise ValueError('Group scope_hint and one_liner must be text')
            metadata = (name, scope, description, decision_id)
            conn.execute('''INSERT INTO object_nodes(id, group_name, group_scope_hint, group_one_liner, created_by_decision_id)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT(id) DO NOTHING''', (node_id, *metadata))
            stored = conn.execute('''SELECT group_name, group_scope_hint, group_one_liner, created_by_decision_id
                FROM object_nodes WHERE id = ?''', (node_id,)).fetchone()
            if tuple(stored) != metadata:
                raise ValueError(f'Conflicting group metadata: {ref!r}')
            refs[ref] = node_id
            groups.append((node_id, node.get('parent_ids', [])))

        def resolve(value: Any, *, allow_ref: bool = True) -> str:
            identifier = _text(value, 'object ID')
            if allow_ref and identifier in refs:
                return refs[identifier]
            if conn.execute('SELECT 1 FROM object_nodes WHERE id = ?', (identifier,)).fetchone() is None:
                raise ValueError(f'Unknown object: {identifier!r}')
            return identifier

        def ids(values: Any, field: str) -> set[str]:
            return {resolve(value) for value in _items(values, field)}

        additions: set[tuple[str, str]] = set()
        removals: set[tuple[str, str]] = set()
        if 'parent_ids' in placement:
            groups.append((target_id, placement['parent_ids']))
        changed = {child for child, _ in groups}
        for child, parents in groups:
            desired = ids(parents, 'parent_ids')
            previous = {r[0] for r in conn.execute('SELECT parent_id FROM object_edges WHERE child_id = ?', (child,))}
            additions.update((child, parent) for parent in desired - previous)
            removals.update((child, parent) for parent in previous - desired)

        for move in _items(placement.get('reparent', []), 'reparent'):
            if not isinstance(move, dict) or move.keys() - {'child_id', 'remove_parent_ids', 'add_parent_ids'}:
                raise ValueError('Invalid reparent entry')
            child = resolve(move.get('child_id'), allow_ref=False)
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
