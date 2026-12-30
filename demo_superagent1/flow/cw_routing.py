"""Research reuse for typed CatalogPlacementWorker tickets, separate from article chains."""
from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Mapping
from copy import deepcopy

from ..db import Database
from ..objects import load_object_index
from ..output_repair import pointer, string_list_errors
from .dual_cw_tools import CW_TICKET_EVIDENCE_TOOL, CWToolError, _tool, cw_ticket_evidence
from .dual_worker import validate_ticket_context
from .ledger import audit, record_model
from .routing import RouteError, _model_call
from .validation import ValidationIssues


CW_TICKET_TYPES = ('TAGGER_CW', 'AW_CHILD_CW')
_RESEARCH_ACTIONS = ('attach', 'group')
_CATALOG_INTENT_FIELDS = (
    'catalog_requests', 'catalog_intent', 'catalog_operation', 'suggested_parent_ids',
    'parent_ids', 'new_nodes', 'placement', 'new_edge', 'reparent', 'rename', 'merge',
    'insert_intermediate', 'withdrawn_edges', 'missing_parent', 'alias_collision', 'scope_conflict',
)
_REQUEST_SUMMARY_FIELDS = ('operation', 'name', 'new_name', 'proposed_name', 'aliases', 'scope_hint',
                           'object_ref', 'object_id', 'target_ref', 'parent_ref', 'old_parent_ref',
                           'child_ref', 'quote', 'reason')
CW_SEARCH_TOOL = 'search_cw_tickets'
CW_CATALOG_LOOKUP_TOOL = 'lookup_cw_catalog_objects'
_CW_EVIDENCE_NAME = CW_TICKET_EVIDENCE_TOOL['function']['name']
CW_SEARCH_MAX_QUERIES = 8
CW_RESEARCH_TOOLS = [{'type': 'function', 'function': {
    'name': CW_SEARCH_TOOL,
    'description': 'Find eligible CW research tickets by object names, aliases, IDs or request evidence.',
    'parameters': {'type': 'object', 'additionalProperties': False, 'required': ['queries'],
                   'properties': {'queries': {'type': 'array', 'minItems': 1,
                                               'maxItems': CW_SEARCH_MAX_QUERIES, 'items': {'type': 'string'}}}},
}}, CW_TICKET_EVIDENCE_TOOL, _tool(
    CW_CATALOG_LOOKUP_TOOL, '按 ID、名称、别名、定义或适用范围查询正式目录对象。'
    '结果只用于研究消歧，不是可选工单或建边依据；可按需指定 offset、limit。',
    {'query': {'type': 'string'}, 'offset': {'type': 'integer', 'minimum': 0},
     'limit': {'type': 'integer', 'minimum': 1}}, ['query'])]
_ROUTER_TOOL_PARAMETERS = {entry['function']['name']: entry['function']['parameters']
                           for entry in CW_RESEARCH_TOOLS}


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _norm(value):
    return ' '.join(value.split()).casefold()


def _request_identity(request):
    ids = {request[key] for key in ('object_ref', 'object_id') if _text(request.get(key))}
    aliases = request.get('aliases')
    values = [request.get(key) for key in ('name', 'new_name', 'proposed_name')]
    if isinstance(aliases, (list, tuple)):
        values.extend(aliases)
    return ids, {_norm(value) for value in values if _text(value)}


def classify_tagger_path(item, objects, *, expected_catalog_fingerprint=None, current_catalog_fingerprint=None):
    """Route validated Tagger data; article adjacency is not a request for a catalog edge."""
    if (expected_catalog_fingerprint is not None and
            expected_catalog_fingerprint != current_catalog_fingerprint):
        raise RouteError('Tagger path catalog snapshot changed before dispatch', 'catalog_snapshot_stale')
    path = item.get('path') if isinstance(item.get('path'), Mapping) else item
    nodes = path.get('nodes', [path])
    if not isinstance(nodes, (list, tuple)) or not nodes or not all(isinstance(node, Mapping) for node in nodes):
        return 'CATALOG_FIRST'
    if any(entry.get(field) for entry in (item, path, *nodes) for field in _CATALOG_INTENT_FIELDS):
        return 'CATALOG_FIRST'

    rows = objects.values() if isinstance(objects, Mapping) else objects
    by_id = {row['id']: row for row in rows}
    by_name = defaultdict(set)
    object_names = {}
    for identity, row in by_id.items():
        _, names = _request_identity(row)
        object_names[identity] = names
        for name in names:
            by_name[name].add(identity)

    for node in nodes:
        identity = node.get('object_id')
        obj = by_id.get(identity) if _text(identity) else None
        if not obj or not obj.get('assignable') or any(parent not in by_id for parent in obj.get('parents', ())):
            return 'CATALOG_FIRST'
        if any(len(by_name[name]) > 1 for name in object_names[identity]):
            return 'CATALOG_FIRST'
        name, scope = node.get('name'), node.get('scope_hint')
        if _text(name) and _norm(name) not in object_names[identity]:
            return 'CATALOG_FIRST'
        if _text(scope) and _text(obj.get('scope_hint')) and _norm(scope) != _norm(obj['scope_hint']):
            return 'CATALOG_FIRST'
    return 'PATH_ONLY'


def _candidate_preview(source, candidates):
    """Sanitize the coordinator's eligible snapshot; legacy and AW rows never enter context."""
    previews = {}
    for row in candidates:
        if not isinstance(row, Mapping) or row.get('ticket_type') not in CW_TICKET_TYPES:
            continue
        tid = row.get('ticket_id')
        state = row.get('state')
        if (not _text(tid) or tid in (source.ticket_id, source.parent_ticket_id) or
                row.get('eligible') is False or
                (_text(state) and state.casefold() in ('failed', 'cancelled', 'superseded'))):
            continue
        request = row.get('request')
        summary = {key: deepcopy(request[key]) for key in _REQUEST_SUMMARY_FIELDS
                   if isinstance(request, Mapping) and key in request}
        previews[tid] = {'ticket_id': tid, 'ticket_type': row['ticket_type'], 'state': state,
                         'request': summary}
    return previews


def _search_rows(previews, queries):
    def terms(row):
        fields = (row['ticket_id'], *row['request'].values())
        for value in fields:
            if _text(value):
                yield _norm(value)
            elif isinstance(value, (list, tuple)):
                yield from map(_norm, filter(_text, value))

    searchable = [(row, tuple(terms(row))) for row in previews.values()]
    return {'matches': {query: [row for row, values in searchable if any(_norm(query) in term for term in values)]
                        for query in dict.fromkeys(queries)}}


def _lookup_catalog(objects, query, offset, limit):
    term = _norm(query)
    matches = []
    for node in objects:
        identity = (node['id'], node['name'], *node['aliases'])
        names = tuple(map(_norm, filter(_text, identity)))
        details = tuple(map(_norm, filter(_text, (node['one_liner'], node['scope_hint']))))
        if term in names:
            matches.append((0, node))
        elif any(term in value for value in names):
            matches.append((1, node))
        elif any(term in value for value in details):
            matches.append((2, node))
    matches.sort(key=lambda match: match[0])
    end = None if limit is None else offset + limit
    return {'objects': [node for _, node in matches[offset:end]],
            'next_offset': end if end is not None and end < len(matches) else None}


def _persisted_cw(db, ticket_id):
    return db.one('''SELECT cw.rowid AS position, cw.ticket_id, cw.ticket_type, cw.parent_ticket_id,
        cw.message_id, cw.path_id, cw.catalog_snapshot_id, cw.catalog_fingerprint, cw.context_policy,
        cw.origin, cw.worker_role FROM dual_tickets cw
        LEFT JOIN dual_tickets parent ON parent.ticket_id=cw.parent_ticket_id
        WHERE cw.ticket_id=? AND cw.worker_role='CW' AND cw.state!='FAILED'
          AND (cw.ticket_type='TAGGER_CW' OR (cw.ticket_type='AW_CHILD_CW'
            AND parent.ticket_type='TAGGER_AW' AND parent.worker_role='AW'
            AND parent.message_id=cw.message_id AND parent.path_id=cw.path_id))''', (ticket_id,))


def validate_cw_route_record(db, source_ticket, route_record):
    """Raise ValueError unless a Coordinator route is backed by eligible tickets and its Router run."""
    source = validate_ticket_context(source_ticket)
    if source.ticket_type not in CW_TICKET_TYPES or not isinstance(route_record, Mapping):
        raise ValueError('CW route must identify a typed source and an object record')
    if any(key not in route_record or route_record[key] != expected for key, expected in (
        ('source_ticket_id', source.ticket_id), ('ticket_type', source.ticket_type),
        ('parent_ticket_id', source.parent_ticket_id),
    )):
        raise ValueError('CW route source ticket type or AW parent does not match')
    source_row = _persisted_cw(db, source.ticket_id)
    if source_row is None or validate_ticket_context(dict(source_row)) != source:
        raise ValueError('CW route source does not match the current typed ticket')

    shortlist = route_record.get('candidate_ticket_ids')
    if (not isinstance(shortlist, list)
            or any(not _text(tid) or tid in (source.ticket_id, source.parent_ticket_id) for tid in shortlist)
            or len(set(shortlist)) != len(shortlist)):
        raise ValueError('CW route requires a valid recorded candidate shortlist')
    action, target = route_record.get('action'), route_record.get('ticket_id')
    if action == 'new':
        if target is not None:
            raise ValueError('A new CW research route may not carry a target ticket ID')
    elif action in _RESEARCH_ACTIONS:
        if not _text(target) or target not in shortlist:
            raise ValueError('CW route target is not in the recorded candidate shortlist')
        target_row = _persisted_cw(db, target)
        if target_row is None or target_row['position'] >= source_row['position']:
            raise ValueError('CW route target is not an earlier eligible CW ticket')
        validate_ticket_context(dict(target_row))
    else:
        raise ValueError('Invalid CW research route action')

    run_id = route_record.get('model_run_id')
    if not _text(run_id):
        raise ValueError('CW research route requires the model run ID')
    run = db.one('''SELECT response_json FROM model_runs WHERE id=? AND role=? AND error IS NULL''',
                 (run_id, _research_role(source)))
    if run is None:
        raise ValueError('CW route requires a successful model run bound to the source ticket')
    try:
        response = json.loads(run['response_json'] or 'null')
    except (ValueError, TypeError):
        response = None
    payload = response.get('payload') if isinstance(response, dict) and response.get('result_error') is None else None
    if not isinstance(payload, dict) or payload.get('action') != action or payload.get('ticket_id') != target:
        raise ValueError('CW route action or target does not match the successful model run')


def _research_role(source):
    return f'cw-research-route:{source.ticket_type}:{source.ticket_id}'


def route_cw_research(db, ticket, request, message, model, *, candidates=()):
    """Yield the Router model call and return a decision, without mutating ticket state."""
    source = validate_ticket_context(ticket)
    if source.ticket_type not in CW_TICKET_TYPES:
        raise RouteError('Only CW tickets use CWResearchRouter')
    previews = _candidate_preview(source, candidates)
    request_ids, names = _request_identity(request)
    exact = []
    for tid, row in previews.items():
        other_ids, other_names = _request_identity(row['request'])
        if request_ids & other_ids or names & other_names:
            exact.append(tid)
    match = 'none' if not exact else 'unique' if len(exact) == 1 else 'multiple'
    hint = {'match': match, 'candidate_ticket_ids': exact}
    routing = {'ticket': source.to_dict(), 'legal_actions': ['new', *(_RESEARCH_ACTIONS if previews else ())],
               'attach_candidate_ids': list(previews), 'group_candidate_ids': list(previews),
               'pending_query_results': list(previews.values()), 'route_hint': hint}
    tool_reads = []
    # A SQLite in-memory connection cannot be reopened on a model thread. The
    # file-backed path loads a query-only catalog view lazily on the first lookup.
    catalog = load_object_index(db) if db.path == ':memory:' else None
    db_path = db.path

    def read_tool(name, args):
        nonlocal catalog
        parameters = _ROUTER_TOOL_PARAMETERS.get(name) if isinstance(name, str) else None
        operation = name if parameters is not None else 'cw_router_tool_invalid'
        try:
            if parameters is None:
                raise CWToolError('unknown CW research tool')
            if (not isinstance(args, dict) or not set(parameters['required']) <= args.keys()
                    or args.keys() - parameters['properties'].keys()):
                raise CWToolError('invalid tool arguments')
            if name == CW_SEARCH_TOOL:
                queries = args['queries']
                if errors := string_list_errors('queries', queries, CW_SEARCH_MAX_QUERIES):
                    raise CWToolError('。'.join(errors))
                result = _search_rows(previews, queries)
            elif name == _CW_EVIDENCE_NAME:
                if args['ticket_id'] != source.ticket_id:
                    raise CWToolError('CW Router may read only its current ticket source')
                result = cw_ticket_evidence(source.to_dict(), request, message)
            else:
                term, offset, limit = args['query'], args.get('offset', 0), args.get('limit')
                if (not _text(term) or type(offset) is not int or offset < 0
                        or ('limit' in args and (type(limit) is not int or limit < 1))):
                    raise CWToolError('query must be non-empty; offset and limit must be valid integers')
                if catalog is None:
                    with Database.review_reader(db_path) as reader:
                        catalog = load_object_index(reader)
                result = _lookup_catalog(catalog, term, offset, limit)
        except CWToolError as error:
            result = {'error': str(error)}
        # Tool calls execute in the model pool; SQLite audit writes stay on the coordinator.
        tool_reads.append((operation, deepcopy(args), deepcopy(result)))
        return deepcopy(result)

    model_run_ids = []
    previous_result = None
    feedback = None
    repair = None
    for attempt in range(2):
        plan = yield _model_call(model.plan_cw_research, request, message, deepcopy(routing),
                                 local_tool=read_tool, previous_result=previous_result,
                                 optional_kwargs={'validation_feedback': feedback} if repair else None)
        run_id = record_model(db, _research_role(source), plan, repair=repair)
        model_run_ids.append(run_id)
        for operation, args, response in tool_reads:
            audit(db, source.message_id, operation,
                  {'source_ticket_id': source.ticket_id, 'model_run_id': run_id, 'arguments': args}, response)
        tool_reads.clear()
        payload = plan.payload
        result = {'source_ticket_id': source.ticket_id, 'parent_ticket_id': source.parent_ticket_id,
                  'ticket_type': source.ticket_type, 'model_run_id': run_id,
                  'model_run_ids': list(model_run_ids), 'candidate_ticket_ids': list(previews)}
        issues = _research_route_validation(payload, routing) if not plan.error else {}
        error = plan.error or '; '.join(issues.values())
        if error:
            diagnostic = {'validation_feedback': issues} if issues else {}
            audit(db, source.message_id, 'cw_research_route', routing, {**result, 'error': error, **diagnostic})
            invalid_json = isinstance(plan.error, str) and plan.error.startswith('invalid model JSON:')
            if attempt == 0 and (invalid_json or issues):
                previous_result = plan
                feedback = plan.error if invalid_json else issues
                repair = {'kind': 'cw_route_json' if invalid_json else 'cw_route_semantic',
                          'attempt': 1, 'original_model_run_id': run_id, 'validation_feedback': feedback}
                continue
            raise RouteError(error, 'routing_request_error' if plan.error else 'routing_semantic')
        result.update(action=payload['action'], ticket_id=payload.get('ticket_id'), reason=payload.get('reason'))
        audit(db, source.message_id, 'cw_research_route', routing, result)
        return result


def _research_route_validation(payload, routing):
    issues = ValidationIssues()
    if not isinstance(payload, dict):
        issues[''] = 'CW research route must be a JSON object and contain only action, ticket_id and reason'
        return issues
    for key in payload:
        if key not in {'action', 'ticket_id', 'reason'}:
            location = pointer(key)
            issues[location] = f'{location}: CW research route must contain only action, ticket_id and reason'
    action = payload.get('action')
    if not isinstance(action, str) or action not in routing['legal_actions']:
        issues['/action'] = 'CW research router selected an unavailable action'
    target = payload.get('ticket_id')
    if target is not None and not _text(target):
        issues['/ticket_id'] = 'CW research target ticket ID must be non-empty text or null'
    if not issues.under('/action') and not issues.under('/ticket_id'):
        if action == 'new' and target is not None:
            issues['/ticket_id'] = 'A new research route may not carry a target ticket ID'
        elif action in _RESEARCH_ACTIONS and target not in routing[f'{action}_candidate_ids']:
            issues['/ticket_id'] = 'CW research target ticket ID is not eligible for the selected action'
    if payload.get('reason') is not None and not isinstance(payload['reason'], str):
        issues['/reason'] = 'CW research reason must be text'
    return issues
