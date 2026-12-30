"""Validate single CW edge dispositions and project explicit changes for FinalGate."""
from __future__ import annotations

from collections import defaultdict

from .review_scope import _explicit_exclusion
from .validation import ValidationIssues


COMPACT_EDGE_FIELDS = {'edge_decisions', 'new_nodes'}
LEGACY_EDGE_FIELDS = {'placement', 'edge_candidates', 'edge_reviews', 'withdrawn_edges', 'edge_checks'}
_ACTIONS = ('add', 'keep', 'reject', 'remove')
_RELATIONS = ('scope_inclusion', 'composition')


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _invalid_edge_binding(errors, loc):
    return loc in errors or any(errors.under(f'{loc}/{field}') for field in (
        'action', 'child_id', 'parent_id', 'relation'))


def validate_edge_decisions(output, *, existing, known_endpoints, normalize_pair, errors):
    """Normalize compact rows, retaining their original wire indices."""
    if not isinstance(rows := output.get('edge_decisions'), list):
        errors['/edge_decisions'] = 'Expected an array of explicit catalog edge decisions.'
        return {}
    seen = set()
    additions, removals = {}, set()
    normalized = {}
    for i, row in enumerate(rows):
        loc = f'/edge_decisions/{i}'
        if not isinstance(row, dict):
            errors[loc] = 'Expected an edge decision object.'
            continue
        action = row.get('action')
        permitted = {'child_id', 'parent_id', 'action', 'reason'}
        if action in ('add', 'keep'):
            permitted.add('relation')
        for key in sorted(row.keys() - permitted):
            errors[f'{loc}/{key}'] = 'Field is not allowed for this edge decision.'
        if action not in _ACTIONS:
            errors[loc + '/action'] = 'Use add, keep, reject or remove.'
        elif output.get('decision') == 'reject' and action in ('add', 'remove'):
            errors[loc + '/action'] = 'A rejected object decision may not mutate the directory.'
        if action in ('add', 'keep') and row.get('relation') not in _RELATIONS:
            errors[loc + '/relation'] = 'Use scope_inclusion or composition for a valid edge.'
        if not _text(row.get('reason')):
            errors[loc + '/reason'] = 'Give the concrete, non-blank edge verdict reason.'
        inputs = row.get('child_id'), row.get('parent_id')
        if not all(_text(endpoint) for endpoint in inputs):
            errors[loc] = 'Expected non-empty child_id and parent_id.'
            continue
        child, parent = pair = normalize_pair(inputs)
        # An invalid earlier proposal may still be explicitly rejected. Unknown
        # endpoints can never create, retain or remove a physical edge.
        bound = True
        if action in ('add', 'keep', 'remove'):
            for field, endpoint in zip(('child_id', 'parent_id'), pair):
                if endpoint == 'target' or (known_endpoints is not None and endpoint not in known_endpoints):
                    bound = False
                    errors[f'{loc}/{field}'] = (
                        '该端点不在冻结目录或本票定义中，前序临时对象不能作边端点。'
                        '删除无效边或改用有效端点，保留请求指定边及其余有效候选的判决。'
                        '返回完整对象判决 JSON（含 decision、reason、edge_decisions），不要只回边数组。')
        if bound:
            if child == parent and action in ('add', 'keep'):
                errors[loc] = 'A valid edge cannot reference the same child and parent.'
            elif pair in seen:
                errors[loc] = 'Each canonical child and parent pair needs exactly one decision.'
            seen.add(pair)
            if existing is None:
                errors[loc + '/action'] = 'An edge verdict requires the frozen catalog edges.'
            elif action in _ACTIONS and ((pair in existing) != (action in ('keep', 'remove'))):
                errors[loc + '/action'] = 'Use keep/remove for an existing edge or add/reject for an absent edge.'
        if not _invalid_edge_binding(errors, loc):
            if action == 'add':
                additions[pair] = loc
            elif action == 'remove':
                removals.add(pair)
        normalized[i] = dict(row, child_id=child, parent_id=parent)
    if existing is not None and additions:
        graph = defaultdict(set)
        for child, parent in (existing - removals) | additions.keys():
            graph[child].add(parent)
        for (child, parent), loc in additions.items():
            seen, queue = set(), [parent]
            while queue:
                endpoint = queue.pop()
                if endpoint == child:
                    errors[loc] = 'The proposed addition creates a catalog cycle.'
                    break
                if endpoint not in seen:
                    seen.add(endpoint)
                    queue.extend(graph.get(endpoint, ()))
    return normalized


def validate_edge_scopes(output, catalog_context, *, indexed_rows=None, errors=None):
    """Check explicit exclusions only for rows whose prerequisites passed."""
    if indexed_rows is None:
        indexed_rows = dict(enumerate(output.get('edge_decisions') or ()))
    if not indexed_rows:
        return
    standalone = errors is None
    if standalone:
        errors = ValidationIssues()
    objects = {row['id']: row for row in catalog_context['object_index']}
    unresolved = set()
    if isinstance(nodes := output.get('new_nodes', ()), (list, tuple)):
        for i, row in enumerate(nodes):
            if not isinstance(row, dict) or not _text(ref := row.get('ref')):
                continue
            if errors.under(f'/new_nodes/{i}'):
                if ref not in objects or ref.startswith('new:'):
                    unresolved.add(ref)
                continue
            objects[ref] = row
    if output.get('decision') == 'create':
        if (_text(target := output.get('object_ref'))
                and not any(errors.under(path) for path in ('/object_ref', '/one_liner', '/scope_hint'))
                and _text(output.get('name'))):
            objects[target] = output
        elif _text(target):
            unresolved.add(target)

    for i, row in indexed_rows.items():
        loc = f'/edge_decisions/{i}'
        if _invalid_edge_binding(errors, loc):
            continue
        action = row['action']
        if action not in ('add', 'keep'):
            continue
        child_id, parent_id = row['child_id'], row['parent_id']
        if child_id in unresolved or parent_id in unresolved:
            continue
        child, parent = objects[child_id], objects[parent_id]
        if clause := _explicit_exclusion(parent, child):
            fix = 'reject' if action == 'add' else 'remove'
            errors[loc + '/action'] = (
                f'父级 {parent["name"]!r}（{parent_id}）的范围明确排除 '
                f'子级 {child["name"]!r}（{child_id}）：{clause}。'
                f'若核对后确认排除，保留这对 child_id、parent_id，将 action 改为 {fix}，'
                '删除 relation，并在 reason 中说明理由。保留其他候选，返回完整判决 JSON。')
    if standalone and errors:
        from .dual_worker import DualWorkerContractError
        raise DualWorkerContractError(errors)


def grouped_edge_operations(outputs, resolve):
    """Coalesce compatible sibling verdicts before deriving one command per child.

    Raw reasons stay on each ticket. Legacy operations remain ticket-local.
    """
    pairs, nodes, legacy = {}, [], []
    for output in outputs:
        if 'edge_decisions' not in output:
            legacy.append(output)
            continue
        nodes.extend(output.get('new_nodes', []))
        for row in output['edge_decisions']:
            child, parent = resolve(row['child_id']), resolve(row['parent_id'])
            pair = child, parent
            prior = pairs.setdefault(pair, dict(row, child_id=child, parent_id=parent))
            if (prior['action'], prior.get('relation')) != (row['action'], row.get('relation')):
                raise ValueError(f'conflicting CW edge decisions for {pair}')
    # With mixed historical/current envelopes, never let a legacy mutation
    # override a no-op from a newer sibling in the same atomic group.
    if pairs:
        for output in legacy:
            target = output.get('target_id') or output.get('object_id') or output.get('object_ref')
            for field in ('edge_reviews', 'withdrawn_edges', 'edge_checks'):
                for row in output.get(field, []):
                    pair = tuple(resolve(target if row[k] == 'target' else row[k])
                                 for k in ('child_id', 'parent_id'))
                    if pair in pairs:
                        raise ValueError(f'conflicting legacy/compact CW edge declarations for {pair}')
    return derive_cw_edge_operations({'edge_decisions': list(pairs.values()), 'new_nodes': nodes})


def derive_cw_edge_operations(output: dict) -> dict:
    """Project validated compact output for the legacy writer, leaving no-op decisions in its source audit."""
    if 'edge_decisions' not in output:
        return output
    result = {key: value for key, value in output.items() if key not in COMPACT_EDGE_FIELDS}
    new_nodes = {row['ref']: dict(row) for row in output.get('new_nodes', [])}
    moves = {}
    for row in output['edge_decisions']:
        action, child = row['action'], row['child_id']
        if action not in ('add', 'remove'):
            continue
        edge = {key: row[key] for key in ('child_id', 'parent_id', 'reason')}
        if action == 'add':
            result.setdefault('edge_reviews', []).append(dict(
                edge, relation_type=row['relation'], fully_covered=True, exclusion_conflict=False))
            if child in new_nodes:
                new_nodes[child].setdefault('parent_ids', []).append(row['parent_id'])
                continue
        else:
            result.setdefault('withdrawn_edges', []).append(edge)
        move = moves.setdefault(child, {'child_id': child})
        move.setdefault(action + '_parent_ids', []).append(row['parent_id'])
    if moves:
        result.setdefault('placement', {})['reparent'] = list(moves.values())
    if new_nodes:
        result.setdefault('placement', {})['new_nodes'] = list(new_nodes.values())
    return result
