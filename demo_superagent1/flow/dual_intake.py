"""Build Tagger-origin work descriptors without claims, model calls or writes."""
from collections.abc import Mapping
from copy import deepcopy
import re

from ..db import stable_id
from ..quotes import find_quote
from .cw_routing import _CATALOG_INTENT_FIELDS, classify_tagger_path
from .dual_worker import (AW_CONTEXT_POLICY, CW_CONTEXT_POLICY, DualWorkerContractError,
                          catalog_request_fingerprint, validate_ticket_context)


def _check_evidence(message, row, path_id, loc):
    for key, expected in (('message_id', message['id']), ('source', message['id']), ('path_id', path_id)):
        if key in row and row[key] != expected:
            raise DualWorkerContractError({f'{loc}/{key}': 'Evidence belongs to another message or path.'})
    if not (quote := find_quote(message, row.get('quote'))) or quote != row['quote']:
        raise DualWorkerContractError({f'{loc}/quote': 'Expected a continuous excerpt of the current message.'})


def _catalog_work(aw, requests, message, by_id):
    loc = f'/paths/{aw.path_id}/catalog_requests'
    unique = {}
    for request in requests:
        fingerprint = catalog_request_fingerprint(request)
        _check_evidence(message, request, aw.path_id, loc)
        if unique.setdefault(fingerprint, request) != request:
            raise DualWorkerContractError({loc: 'Conflicting evidence for the same catalog intent.'})

    created = {r['object_ref'] for r in unique.values() if r['operation'] == 'create'}
    for fingerprint, request in unique.items():
        endpoints = ['parent_ref', 'old_parent_ref', 'child_ref', 'target_ref']
        if request['operation'] in ('add_parent', 'reparent', 'withdraw_parent'):
            endpoints.append('object_ref')
        for field in endpoints:
            if field in request and request[field] not in by_id and request[field] not in created:
                raise DualWorkerContractError({f'{loc}/{field}': f'Unresolved endpoint: {request[field]}.'})
        context = validate_ticket_context({
            **aw.to_dict(), 'ticket_type': 'TAGGER_CW', 'worker_role': 'CW', 'context_policy': CW_CONTEXT_POLICY,
            'ticket_id': stable_id('ticket', 'TAGGER_CW', aw.message_id, aw.path_id, fingerprint),
        })
        yield {'context': context, 'request': request, 'request_fingerprint': fingerprint}


def _singleton(mid, proposal):
    # Same identity as gate_objects' one-node path, independent of proposal order and why.
    fields = ('object_id', 'name', 'scope_hint', 'quote')
    node = {field: proposal[field] for field in fields if field in proposal}
    pid = stable_id('path', mid, [tuple(node.get(field) for field in fields)])
    return {'path_id': pid, 'why': proposal.get('why'), 'nodes': [node]}


def _collect(mid, gated, by_id):
    paths, legacy = {}, []

    def register(path, loc):
        if not isinstance(path, Mapping) or not isinstance(pid := path.get('path_id'), str) or not pid.strip():
            raise DualWorkerContractError({loc + '/path_id': 'Expected a stable Tagger path ID.'})
        nodes = path.get('nodes')
        if not isinstance(nodes, list) or not nodes or not all(isinstance(n, Mapping) for n in nodes):
            raise DualWorkerContractError({loc + '/nodes': 'Expected a non-empty path of object nodes.'})
        original, proposals = paths.setdefault(pid, (path, []))
        if original != path and any(original.get(k) != path.get(k) for k in ('nodes', *_CATALOG_INTENT_FIELDS)):
            raise DualWorkerContractError({loc: f'Conflicting path evidence or catalog intent for {pid}.'})
        return proposals

    # gate_objects also puts a flattened union of each direct path in tags.
    # Pending proposal paths have no such projection and may coexist with an
    # independent root tag from the same message.
    projected = set()
    for i, path in enumerate(gated.get('paths', [])):
        register(path, f'/paths/{i}')
        projected.update((node.get('object_id'), node.get('quote')) for node in path['nodes'])
    for i, item in enumerate(gated.get('tags', [])):
        if item.get('kind') != 'object':
            legacy.append(deepcopy(item))
            continue
        identity = item.get('object_id')
        if (identity, item.get('quote')) in projected:
            continue
        tag = dict(item)
        tag.setdefault('scope_hint', by_id.get(identity, {}).get('scope_hint', ''))
        if not (tag.get('why') or '').strip():
            tag['why'] = 'Article evidence for this object.'
        register(_singleton(mid, tag), f'/tags/{i}').append(item)
    for i, item in enumerate(gated.get('proposals', [])):
        if item.get('kind') != 'object':
            legacy.append(deepcopy(item))
        else:
            path = item['path'] if 'path' in item else _singleton(mid, item)
            register(path, f'/proposals/{i}/path').append(item)
    return paths, legacy


def _verification_reasons(path, by_id):
    # A new sibling or a suggested parent already forces CATALOG_FIRST. Check the
    # known projection independently so an unrepresentable conflict cannot hide.
    known = {i: {k: node.get(k) for k in ('object_id', 'name', 'scope_hint')}
             for i, node in enumerate(path['nodes']) if node.get('object_id') is not None}
    if not known or classify_tagger_path({'nodes': list(known.values())}, by_id) == 'PATH_ONLY':
        return {}
    errors, reasons = {}, {}
    for position, node in known.items():
        if classify_tagger_path(node, by_id) == 'PATH_ONLY':
            continue
        identity = node['object_id']
        obj = by_id.get(identity) if isinstance(identity, str) else None
        if not obj or not obj.get('assignable'):
            reason = 'unknown_or_inactive_object'
            if isinstance(identity, str) and identity.strip() and isinstance(node['name'], str) and node['name'].strip():
                reasons[position] = reason
                continue
        elif missing := [pid for pid in obj.get('parents', []) if pid not in by_id]:
            reason = f'missing_parent {missing}'
        else:
            if classify_tagger_path({'object_id': identity}, by_id) != 'PATH_ONLY':
                reason = 'alias_collision'
            elif classify_tagger_path({'object_id': identity, 'name': node['name']}, by_id) != 'PATH_ONLY':
                reason = 'name_conflict'
            else:
                reason = 'scope_conflict'
            reasons[position] = reason
            continue
        errors[f"/paths/{path['path_id']}/nodes/{position}"] = (
            f"{reason}: {identity!r}, quote={path['nodes'][position]['quote']!r}; needs catalog resolution.")
    if errors:
        raise DualWorkerContractError(errors)
    return reasons


def _requests(aw, path, proposals, by_id):
    reasons = _verification_reasons(path, by_id)
    for position, node in enumerate(path['nodes']):
        identity = node.get('object_id')
        target = node['object_ref']
        evidence = {'message_id': aw.message_id, 'source': aw.message_id, 'path_id': aw.path_id,
                    'quote': node['quote'], 'reason': path.get('why'), 'object_ref': target}
        if position in reasons:
            candidate = node.get('name') or identity
            scope = node.get('scope_hint') or '未提供'
            evidence['reason'] = (f'{reasons[position]}: 原候选 {candidate}，原 ID {identity}，范围 {scope}。'
                                  f"请重新核验对象身份与适用范围。{path.get('why') or ''}")
        if reasons.get(position) == 'unknown_or_inactive_object':
            # Stale IDs are evidence only. Re-open the named candidate without
            # guessing which (if any) currently assignable object it refers to.
            yield {**evidence, 'operation': 'create', 'name': node['name']}
        elif position in reasons:
            # Only the active ID explicitly chosen by Tagger is a reuse candidate.
            # A colliding name or alias is never authority to pick another target.
            yield {**evidence, 'operation': 'reuse', 'target_ref': identity}
        elif not identity:
            yield {**evidence, 'operation': 'create', 'name': node.get('name')}
        # A suggestion on the proposal refers to its terminal node, not all prefixes.
        origins = [node]
        if position == len(path['nodes']) - 1:
            origins.extend([path, *proposals])
        for origin in origins:
            loc = f'/paths/{aw.path_id}/nodes/{position}'
            for field in _CATALOG_INTENT_FIELDS:
                if field not in ('catalog_requests', 'suggested_parent_ids') and origin.get(field):
                    raise DualWorkerContractError({f'{loc}/{field}': 'Needs an explicit atomic catalog request.'})
            parents = origin.get('suggested_parent_ids', [])
            if not isinstance(parents, list) or any(not isinstance(p, str) or p not in by_id for p in parents):
                raise DualWorkerContractError({loc + '/suggested_parent_ids': 'Expected known parent IDs.'})
            for parent in parents:
                yield {**evidence, 'operation': 'add_parent', 'parent_ref': parent}
            requests = origin.get('catalog_requests', [])
            if not isinstance(requests, list):
                raise DualWorkerContractError({loc + '/catalog_requests': 'Expected a list of atomic requests.'})
            yield from deepcopy(requests)


def _completeness_paths(message, paths, by_id):
    """Nominate uniquely named source mentions for AW, without asserting ancestry."""
    owners = {}
    for obj in by_id.values():
        for name in (obj.get('name'), *obj.get('aliases', [])):
            if isinstance(name, str) and name.strip():
                owners.setdefault(name.strip().casefold(), set()).add(obj['id'])
    covered = {node.get('object_id') for path, _ in paths.values() for node in path['nodes']}
    proposed = {node['name'].strip().casefold() for path, _ in paths.values() for node in path['nodes']
                if not node.get('object_id') and isinstance(node.get('name'), str)}
    for identity, obj in by_id.items():
        if identity in covered or not obj.get('assignable'):
            continue
        names = [name for name in (obj.get('name'), *obj.get('aliases', []))
                 if isinstance(name, str) and name.strip()]
        if any(name.strip().casefold() in proposed for name in names):
            continue
        for name in sorted(names, key=len, reverse=True):
            name = name.strip()
            if owners[name.casefold()] != {identity}:
                continue
            # ASCII symbols must be whole tokens. Chinese names can adjoin verbs.
            left = r'(?<![A-Za-z0-9_])' if name[0].isascii() and name[0].isalnum() else ''
            right = r'(?![A-Za-z0-9_])' if name[-1].isascii() and name[-1].isalnum() else ''
            matches = (re.search(left + re.escape(name) + right, message.get(field, ''), re.I)
                       for field in ('title', 'body'))
            if match := next((match for match in matches if match is not None), None):
                path = _singleton(message['id'], {
                    'object_id': identity, 'name': obj['name'], 'scope_hint': obj.get('scope_hint', ''),
                    'quote': match.group(),
                    'why': f'完整性补审：原文出现目录对象「{obj["name"]}」，现有文章路径尚未覆盖，请独立判断本文适用性。',
                })
                path['completeness_review'] = {'source': 'catalog_mention'}
                yield path
                break


def build_typed_path_work(message, gated, object_index, catalog_snapshot_id, catalog_fingerprint, *,
                          completeness_review=False):
    """Map validated gate_objects output to detached ``paths`` and ``legacy_items``.

    Each path has a TAGGER_AW context and an ordered list of TAGGER_CW work
    descriptors. The coordinator must schedule all catalog requests before AW;
    these are independent roots, not AW_CHILD_CW or research relationships.
    A DualWorkerContractError invalidates the mapping rather than dropping work.
    ``completeness_review`` additionally nominates unrepresented, uniquely named
    formal objects from source text as independent article applicability reviews.
    """
    mid = message['id']
    by_id = object_index if isinstance(object_index, Mapping) else {row['id']: row for row in object_index}
    paths, legacy = _collect(mid, gated, by_id)
    if completeness_review:
        supplements = list(_completeness_paths(message, paths, by_id))
        paths.update((path['path_id'], (path, [])) for path in supplements)
    work = []
    for path, proposals in paths.values():
        path = deepcopy(path)
        reasons = _verification_reasons(path, by_id)
        for position, node in enumerate(path['nodes']):
            identity = node.get('object_id')
            node['object_ref'] = (identity if identity and position not in reasons
                                  else 'new:' + stable_id('ref', mid, path['path_id'], position))
        aw = validate_ticket_context({
            'ticket_id': stable_id('ticket', 'TAGGER_AW', mid, path['path_id']),
            'ticket_type': 'TAGGER_AW', 'origin': 'tagger', 'parent_ticket_id': None,
            'worker_role': 'AW', 'context_policy': AW_CONTEXT_POLICY,
            'message_id': mid, 'path_id': path['path_id'],
            'catalog_snapshot_id': catalog_snapshot_id, 'catalog_fingerprint': catalog_fingerprint,
        })
        for i, node in enumerate(path['nodes']):
            _check_evidence(message, node, aw.path_id, f'/paths/{aw.path_id}/nodes/{i}')
        cw = list(_catalog_work(aw, _requests(aw, path, proposals, by_id), message, by_id))
        route = 'CATALOG_FIRST' if cw else 'PATH_ONLY'
        work.append({'route': route, 'source': mid,
                     'path': deepcopy(path), 'aw': aw, 'cw': cw})
    return {'paths': work, 'legacy_items': legacy}
