"""Conservative Tagger snapshot reuse for hierarchical directory reads."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import Any

from ..flow.ledger import _payload_fingerprint
from ..object_tagging import CATALOG_REFERENCE_FIELDS, DirectoryView


@dataclass(frozen=True)
class TaggerScope:
    root_projection: str
    touched_ids: frozenset[str]
    tree_roots: frozenset[str]
    tree_signatures: dict[str, str]
    calls: tuple[tuple[str, dict[str, Any], dict[str, Any]], ...]
    proposal_matches: dict[str, tuple[str, ...]]


def _directory(index: Any) -> tuple[DirectoryView, dict[str, dict[str, Any]]] | None:
    if not isinstance(index, list):
        return None
    by_id = {}
    try:
        for row in index:
            if not isinstance(row, dict) or not isinstance(row.get('id'), str) or row['id'] in by_id:
                return None
            if not isinstance(row.get('parents'), list) or not isinstance(row.get('aliases'), list):
                return None
            if len(set(row['parents'])) != len(row['parents']):
                return None
            if not isinstance(row.get('name'), str):
                return None
            if any(not isinstance(parent, str) for parent in row['parents']):
                return None
            if any(not isinstance(alias, str) for alias in row['aliases']):
                return None
            by_id[row['id']] = row
        if any(parent not in by_id for row in index for parent in row['parents']):
            return None
        children = {identity: [] for identity in by_id}
        incoming = {identity: len(row['parents']) for identity, row in by_id.items()}
        for row in index:
            for parent in row['parents']:
                children[parent].append(row['id'])
        ready = [identity for identity, count in incoming.items() if count == 0]
        visited = 0
        while ready:
            identity = ready.pop()
            visited += 1
            for child in children[identity]:
                incoming[child] -= 1
                if incoming[child] == 0:
                    ready.append(child)
        if visited != len(index):
            return None
    except (KeyError, TypeError, ValueError, RecursionError):
        return None
    return DirectoryView(index), by_id


def _roots_for_ids(index: list[dict[str, Any]], by_id: dict[str, dict[str, Any]],
                   identities: set[str]) -> set[str]:
    parents = {identity: set(row['parents']) for identity, row in by_id.items()}
    roots = set()
    pending = list(identities)
    visited = set()
    while pending:
        identity = pending.pop()
        if identity not in by_id:
            raise ValueError('unknown object ID')
        if identity in visited:
            continue
        visited.add(identity)
        if not parents[identity]:
            roots.add(identity)
        else:
            pending.extend(parents[identity])
    if identities and not roots:
        raise ValueError('object graph has no root')
    return roots


def _tree_signature(index: list[dict[str, Any]], by_id: dict[str, dict[str, Any]], root: str) -> str:
    children = {identity: [] for identity in by_id}
    for row in index:
        for parent in row['parents']:
            children[parent].append(row['id'])
    descendants = set()
    pending = [root]
    while pending:
        identity = pending.pop()
        if identity in descendants:
            continue
        descendants.add(identity)
        pending.extend(children[identity])
    rows = [by_id[identity] for identity in sorted(descendants)]
    return _payload_fingerprint(rows)


def _proposal_names(attempts: list[Any]) -> set[str] | None:
    names = set()
    for attempt in attempts:
        if not isinstance(attempt, (tuple, list)) or len(attempt) < 2:
            return None
        result, gated = attempt[0], attempt[1]
        for payload in (getattr(result, 'payload', None), gated):
            if not isinstance(payload, dict):
                continue
            proposals = payload.get('proposals', [])
            if not isinstance(proposals, list):
                return None
            for proposal in proposals:
                if not isinstance(proposal, dict) or not isinstance(proposal.get('name'), str):
                    return None
                name = proposal['name'].strip().casefold()
                if name:
                    names.add(name)
            paths = payload.get('paths', [])
            if not isinstance(paths, list):
                return None
            for path in paths:
                if not isinstance(path, dict) or not isinstance(path.get('nodes'), list):
                    return None
                for node in path['nodes']:
                    if not isinstance(node, dict):
                        return None
                    if 'object_id' not in node:
                        if not isinstance(node.get('name'), str):
                            return None
                        name = node['name'].strip().casefold()
                        if name:
                            names.add(name)
    return names


def _proposal_match_ids(by_id: dict[str, dict[str, Any]], names: set[str]) -> dict[str, tuple[str, ...]]:
    return {name: tuple(sorted(row['id'] for row in by_id.values()
                                if name in {row['name'].strip().casefold(),
                                            *(alias.strip().casefold() for alias in row['aliases'])}))
            for name in sorted(names)}


def _candidate_ids(attempts: list[Any], by_id: dict[str, dict[str, Any]]) -> tuple[set[str], set[str]] | None:
    identities, catalog_ids = set(), set()

    def catalog_fields(row):
        parents = row.get('suggested_parent_ids', [])
        if not isinstance(parents, list) or any(not isinstance(ref, str) or ref not in by_id for ref in parents):
            return False
        catalog_ids.update(parents)
        requests = row.get('catalog_requests', [])
        if not isinstance(requests, list):
            return False
        for request in requests:
            if not isinstance(request, dict):
                return False
            for field in CATALOG_REFERENCE_FIELDS:
                if field not in request:
                    continue
                ref = request[field]
                if not isinstance(ref, str) or not ref.strip():
                    return False
                if ref.startswith('new:'):
                    continue  # path-local, never a dependency on a global directory row
                if ref not in by_id:
                    return False
                catalog_ids.add(ref)
        return True

    def path_fields(path):
        if not isinstance(path, dict) or not isinstance(path.get('nodes'), list) or not catalog_fields(path):
            return False
        for node in path['nodes']:
            if not isinstance(node, dict) or not catalog_fields(node):
                return False
            identity = node.get('object_id')
            if identity is None:
                if not isinstance(node.get('name'), str) or not isinstance(node.get('scope_hint'), str):
                    return False
            elif not isinstance(identity, str) or identity not in by_id:
                return False
            else:
                identities.add(identity)
        return True

    for attempt in attempts:
        if not isinstance(attempt, (tuple, list)) or len(attempt) < 2:
            return None
        result, gated = attempt[0], attempt[1]
        for payload in (getattr(result, 'payload', None), gated):
            if not isinstance(payload, dict):
                continue
            tags = payload.get('tags', [])
            proposals = payload.get('proposals', [])
            paths = payload.get('paths', [])
            if not isinstance(tags, list) or not isinstance(proposals, list) or not isinstance(paths, list):
                return None
            for tag in tags:
                if not isinstance(tag, dict) or not isinstance(tag.get('object_id'), str) or not catalog_fields(tag):
                    return None
                identity = tag['object_id']
                if identity not in by_id:
                    return None
                identities.add(identity)
            for proposal in proposals:
                if not isinstance(proposal, dict) or not catalog_fields(proposal):
                    return None
                if 'path' in proposal and not path_fields(proposal['path']):
                    return None
            if any(not path_fields(path) for path in paths):
                return None
    return identities, catalog_ids


def _recorded_calls(attempts: list[Any], view: DirectoryView) -> tuple[
        tuple[str, dict[str, Any], dict[str, Any]], ...] | None:
    calls = []
    for attempt in attempts:
        if not isinstance(attempt, (tuple, list)) or not attempt:
            return None
        result = attempt[0]
        if getattr(result, 'requests', None) is None:
            return None
        tool_calls = getattr(result, 'tool_calls', None)
        if not isinstance(tool_calls, list):
            return None
        for call in tool_calls:
            if not isinstance(call, dict):
                return None
            name, arguments, recorded = call.get('name'), call.get('arguments'), call.get('result')
            if name not in ('object_children', 'object_lookup') or not isinstance(arguments, dict):
                return None
            if not isinstance(recorded, dict):
                return None
            try:
                replayed = view.invoke(name, arguments)
            except Exception:
                return None
            if replayed != recorded:
                return None
            calls.append((name, deepcopy(arguments), deepcopy(recorded)))
    return tuple(calls)


def build_scope(model: Any, index: list[dict[str, Any]], attempts: list[Any]) -> TaggerScope | None:
    """Capture only dependencies that can affect a hierarchical live Tagger result."""
    if (getattr(model, 'mode', None) != 'live'
            or getattr(model, 'taxonomy', None) != 'hierarchical'
            or not isinstance(attempts, list) or not attempts):
        return None
    directory = _directory(index)
    if directory is None:
        return None
    view, by_id = directory
    calls = _recorded_calls(attempts, view)
    candidates = _candidate_ids(attempts, by_id)
    names = _proposal_names(attempts)
    if calls is None or candidates is None or names is None:
        return None

    identities, catalog_ids = candidates
    roots_shown = view.roots()
    tool_observed = set()
    touched = set(identities)
    for name, arguments, recorded in calls:
        if name == 'object_children':
            parent_ids = arguments.get('parent_ids')
            if not isinstance(parent_ids, list) or any(not isinstance(value, str) for value in parent_ids):
                return None
            touched.update(value for value in parent_ids if value in by_id)
            tool_observed.update(row['id'] for rows in recorded.get('children', {}).values() for row in rows)
        else:
            queries = arguments.get('queries')
            matches = recorded.get('matches')
            if not isinstance(queries, list) or any(not isinstance(value, str) for value in queries):
                return None
            if not isinstance(matches, dict):
                return None
            for query in queries:
                rows = matches.get(query)
                if not isinstance(rows, list):
                    return None
                for row in rows:
                    if not isinstance(row, dict) or not isinstance(row.get('id'), str):
                        return None
                    tool_observed.add(row['id'])
    # Call results have already been replayed against DirectoryView's full
    # detail projection. An ID mentioned only as a lookup argument isn't read.
    if not catalog_ids.issubset(tool_observed | {row['id'] for row in roots_shown}):
        return None
    touched.update(tool_observed, catalog_ids)
    try:
        roots = _roots_for_ids(index, by_id, touched)
        signatures = {root: _tree_signature(index, by_id, root) for root in roots}
        root_projection = _payload_fingerprint(roots_shown)
        matches = _proposal_match_ids(by_id, names)
    except Exception:
        return None
    return TaggerScope(root_projection, frozenset(touched), frozenset(roots), signatures,
                       calls, matches)


def can_reuse(scope: Any, index: list[dict[str, Any]]) -> bool:
    """Return true only when root, used-tree, tool and proposal dependencies replay exactly."""
    if not isinstance(scope, TaggerScope):
        return False
    directory = _directory(index)
    if directory is None:
        return False
    view, by_id = directory
    try:
        root_rows = view.roots()
        if _payload_fingerprint(root_rows) != scope.root_projection:
            return False
        roots = _roots_for_ids(index, by_id, set(scope.touched_ids))
        if roots != set(scope.tree_roots):
            return False
        signatures = {root: _tree_signature(index, by_id, root) for root in roots}
        if signatures != scope.tree_signatures:
            return False
        if _proposal_match_ids(by_id, set(scope.proposal_matches)) != scope.proposal_matches:
            return False
        for name, arguments, recorded in scope.calls:
            if view.invoke(name, arguments) != recorded:
                return False
    except Exception:
        return False
    return True
