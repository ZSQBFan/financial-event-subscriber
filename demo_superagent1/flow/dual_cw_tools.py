"""Read-only tools over typed CW tickets; query auditing is the only write.

Use the coordinator DB directly for synchronous calls. A model thread may use
its own frozen Database.review_reader and an audit callback which queues records
for the coordinator. This module never creates or migrates tables.
"""
from __future__ import annotations

import json
from collections import defaultdict, deque
from copy import deepcopy

from ..objects import load_object_index
from ..quotes import find_quote
from .dual_provisional import preceding_provisional_creates
from .dual_worker import DualWorkerContractError, catalog_projection_fingerprint, validate_ticket_context
from .ledger import audit as persist_audit


CW_CHAIN_MAX_DEPTH = 5
CW_CHAIN_MAX_LIMIT = 50
PROVISIONAL_PREVIEW_LIMIT = 8
_REQUEST_FIELDS = ('message_id', 'path_id', 'source', 'quote', 'reason',
                   'object_ref', 'operation', 'name', 'new_name', 'target_ref',
                   'parent_ref', 'old_parent_ref', 'child_ref')


def _tool(name, description, properties, required):
    return {'type': 'function', 'function': {
        'name': name, 'description': description,
        'parameters': {'type': 'object', 'additionalProperties': False,
                       'properties': properties, 'required': required}}}


CW_TICKET_EVIDENCE_TOOL = _tool(
    'get_cw_ticket_evidence', '按需读取当前 CW 工单的原消息、连续引文及来源。'
    '仅 CWWorker 可读取已核验研究范围内的其他 CW 工单。',
    {'ticket_id': {'type': 'string'}}, ['ticket_id'])

CW_TOOL_DEFINITIONS = [
    _tool('get_parent_aw_detail', '读取当前 AW_CHILD_CW 绑定的父 AW 最小目录请求。'
          '不返回文章判决、其他路径或父 AW checkpoint。',
          {'parent_ticket_id': {'type': 'string'}, 'child_ticket_id': {'type': 'string'}},
          ['parent_ticket_id', 'child_ticket_id']),
    CW_TICKET_EVIDENCE_TOOL,
    _tool('get_cw_related_message_chain', '在当前 CW 已核验的 attach/group 研究范围内查询相关原消息。'
          'depth 是最大关系跳数，limit 含起始票据；关系不代表目录边或文章归属。',
          {'ticket_id': {'type': 'string'},
           'depth': {'type': 'integer', 'minimum': 0, 'maximum': CW_CHAIN_MAX_DEPTH, 'default': 2},
           'limit': {'type': 'integer', 'minimum': 1, 'maximum': CW_CHAIN_MAX_LIMIT, 'default': 10}},
          ['ticket_id']),
]
_TOOL_PARAMETERS = {entry['function']['name']: entry['function']['parameters'] for entry in CW_TOOL_DEFINITIONS}


class CWToolError(ValueError):
    """A requested read falls outside the typed evidence contract."""


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _require_request_binding(ticket, request):
    if (not isinstance(request, dict)
            or request.get('message_id') != ticket['message_id']
            or request.get('path_id') != ticket['path_id']
            or request.get('source') != ticket['message_id']
            or not _text(request.get('quote'))):
        raise CWToolError('catalog request evidence does not match the ticket')


def cw_ticket_evidence(ticket, request, message):
    """Expose only the bound source message and its verified verbatim quote."""
    _require_request_binding(ticket, request)
    if message is None or message.get('id') != ticket['message_id']:
        raise CWToolError('catalog request source message is missing')
    quote = find_quote(message, request['quote'])
    if not quote:
        raise CWToolError('catalog request quote is not a continuous source excerpt')
    return {'ticket_id': ticket['ticket_id'], 'ticket_type': ticket['ticket_type'],
            'message': {key: message[key] for key in ('id', 'title', 'body', 'origin') if key in message},
            'path_id': request['path_id'], 'source': request['source'], 'quote': quote}


def _json_object(raw):
    try:
        value = json.loads(raw or 'null')
    except (ValueError, TypeError):
        return None
    return value if isinstance(value, dict) else None


def _neighbor_index(relations):
    neighbors = defaultdict(list)
    for rel in relations:
        source, target = rel['source_ticket_id'], rel['ticket_id']
        neighbors[source].append(target)
        neighbors[target].append(source)
    return neighbors


class CWReadTools:
    def __init__(self, db, *, current_ticket_id, audit=None):
        self.db = db
        self.current = self._cw(current_ticket_id)
        self._audit = audit if audit is not None else self._persist

    def context(self):
        """Project the full formal catalog from the same frozen reader as the tools."""
        objects = load_object_index(self.db)
        edges = [{'child_id': node['id'], 'parent_id': parent}
                 for node in objects for parent in node['parents']]
        roots = [node for node in objects if not node['parents']]
        context = {'snapshot_id': self.current['catalog_snapshot_id'],
                   'catalog_fingerprint': catalog_projection_fingerprint(objects, edges),
                   'object_index': objects, 'edges': edges,
                   'allowed_root_ids': [node['id'] for node in roots], 'root_objects': roots}
        if prior := self._provisional_creates():
            context['provisional_creates'] = [
                {key: value for key, value in row.items() if key != 'aliases'}
                for row in prior[-PROVISIONAL_PREVIEW_LIMIT:]]
            context['name_checks'] = {'prior_creates': [
                {key: row[key] for key in ('ticket_id', 'object_ref', 'name', 'aliases') if key in row}
                for row in prior]}
        return context

    def _provisional_creates(self):
        # Research attach/group is deliberately unrelated to this capability.
        # The durable AW owner and ordered dependency list define the commit group.
        now = self.current
        owners = self.db.all('''SELECT d.aw_ticket_id, d.position
            FROM dual_catalog_dependencies d JOIN dual_tickets aw ON aw.ticket_id=d.aw_ticket_id
            WHERE d.cw_ticket_id=? AND aw.worker_role='AW' AND aw.state='WAITING_CATALOG'
              AND aw.message_id=? AND aw.path_id=?''', (now['ticket_id'], now['message_id'], now['path_id']))
        if len(owners) != 1:
            return []
        owner = owners[0]
        if now['ticket_type'] == 'AW_CHILD_CW' and now['parent_ticket_id'] != owner['aw_ticket_id']:
            return []
        try:
            current_request = self._request(now)
            message = self._evidence(now, current_request)['message']
        except CWToolError:
            return []
        if (current_request.get('operation') != 'create'
                or not current_request.get('object_ref', '').startswith('new:')):
            return []
        rows = self.db.all('''SELECT cw.ticket_id,cw.ticket_type,cw.parent_ticket_id,cw.state,
            cw.message_id,cw.path_id,cw.request_json,cw.request_fingerprint,cw.result_json
            FROM dual_catalog_dependencies d JOIN dual_tickets cw ON cw.ticket_id=d.cw_ticket_id
            WHERE d.aw_ticket_id=? AND d.position<? AND cw.worker_role='CW'
              AND cw.state='PROVISIONAL_SNAPSHOT' AND cw.message_id=? AND cw.path_id=?
            ORDER BY d.position''', (owner['aw_ticket_id'], owner['position'], now['message_id'], now['path_id']))
        return preceding_provisional_creates([
            {**dict(row), 'request': _json_object(row['request_json']), 'result': _json_object(row['result_json'])}
            for row in rows], message=message, path_id=now['path_id'], aw_ticket_id=owner['aw_ticket_id'],
            include_aliases=True)

    def _persist(self, mid, operation, inputs, outputs):
        # Do not commit a caller's business transaction as a side effect.
        persist_audit(self.db, mid, operation, inputs, outputs,
                      commit=not self.db.conn.in_transaction)

    def _ticket(self, ticket_id):
        if not _text(ticket_id):
            raise CWToolError('ticket_id must be a non-empty identifier')
        row = self.db.one('''SELECT ticket_id, ticket_type, parent_ticket_id, message_id,
            path_id, catalog_snapshot_id, catalog_fingerprint, context_policy, origin,
            worker_role, state, CASE WHEN worker_role='CW' THEN request_json END AS request_json
            FROM dual_tickets WHERE ticket_id=?''', (ticket_id,))
        if row is None:
            raise CWToolError('ticket is not available')
        ticket = dict(row)
        try:
            validate_ticket_context(ticket)
        except DualWorkerContractError as exc:
            raise CWToolError('ticket context is invalid') from exc
        return ticket

    def _cw(self, ticket_id):
        ticket = self._ticket(ticket_id)
        if ticket['worker_role'] != 'CW' or ticket['state'] == 'FAILED':
            raise CWToolError('ticket is not an eligible CW ticket')
        return ticket

    def _request(self, ticket):
        try:
            request = json.loads(ticket['request_json'] or 'null')
        except (ValueError, TypeError) as exc:
            raise CWToolError('catalog request is invalid') from exc
        _require_request_binding(ticket, request)
        return {key: request[key] for key in _REQUEST_FIELDS if _text(request.get(key))}

    def _read(self, operation, arguments, read):
        try:
            output = read()
        except CWToolError as exc:
            output = {'error': str(exc)}
        self._audit(self.current['message_id'], operation,
                    {'source_ticket_id': self.current['ticket_id'], 'arguments': deepcopy(arguments)},
                    deepcopy(output))
        return output

    def invoke(self, name, args):
        parameters = _TOOL_PARAMETERS.get(name) if isinstance(name, str) else None
        if parameters is None:
            return self._read('cw_tool_invalid', {'name': name, 'arguments': args},
                              lambda: {'error': 'unknown CW read tool'})
        if (not isinstance(args, dict) or not set(parameters['required']) <= args.keys()
                or args.keys() - parameters['properties'].keys()):
            return self._read(name, args, lambda: {'error': 'invalid tool arguments'})
        return getattr(self, name)(**args)

    __call__ = invoke

    def get_parent_aw_detail(self, parent_ticket_id, child_ticket_id):
        def read():
            if child_ticket_id != self.current['ticket_id']:
                raise CWToolError('parent detail requires the current CW child')
            child = self._cw(child_ticket_id)
            if child['ticket_type'] != 'AW_CHILD_CW' or child['parent_ticket_id'] != parent_ticket_id:
                raise CWToolError('requested AW parent is not bound to the CW child')
            parent = self._ticket(parent_ticket_id)
            if (parent['ticket_type'] != 'TAGGER_AW' or parent['state'] == 'FAILED'
                    or parent['message_id'] != child['message_id'] or parent['path_id'] != child['path_id']):
                raise CWToolError('AW parent does not match the CW child context')
            # A child's atomic catalog request is the only relevant AW output;
            # no decisions, continuations, other paths or sibling evidence.
            request = self._request(child)
            request['quote'] = self._evidence(child, request)['quote']
            return {'parent_ticket_id': parent_ticket_id, 'child_ticket_id': child_ticket_id,
                    'message_id': child['message_id'], 'path_id': child['path_id'],
                    'catalog_request': request}

        return self._read('get_parent_aw_detail', {'parent_ticket_id': parent_ticket_id,
                                                 'child_ticket_id': child_ticket_id}, read)

    def _evidence(self, ticket, request=None):
        if request is None:
            request = self._request(ticket)
        row = self.db.one('SELECT id, title, body, origin FROM messages WHERE id=?', (request['message_id'],))
        return cw_ticket_evidence(ticket, request, dict(row) if row is not None else None)

    def get_cw_ticket_evidence(self, ticket_id):
        def read():
            if ticket_id == self.current['ticket_id']:
                return self._evidence(self._cw(ticket_id))
            evidence, _ = self._scope()
            return self._authorized_root(ticket_id, evidence)

        return self._read('get_cw_ticket_evidence', {'ticket_id': ticket_id}, read)

    def _relation(self, row):
        """Verify a typed edge against both its queue row and persisted Router decision."""
        from .cw_routing import validate_cw_route_record

        if row['state'] not in ('ROUTED_CW', 'RUNNING_CW', 'PROVISIONAL_SNAPSHOT', 'COMMITTED'):
            return None
        route = _json_object(row['route_json'])
        if route is None or route.get('action') not in ('attach', 'group'):
            return None
        try:
            validate_cw_route_record(self.db, dict(row), route)
        except ValueError:
            return None
        return {key: route[key] for key in ('source_ticket_id', 'action', 'ticket_id', 'model_run_id')}

    def _relations(self):
        # Read only typed metadata needed to prove research edges. No AW parent,
        # dependency, article tag-chain, matching name or object IDs form edges.
        tickets = {row['ticket_id']: row for row in self.db.all('''SELECT ticket_id, ticket_type, parent_ticket_id,
                message_id, path_id, catalog_snapshot_id, catalog_fingerprint, context_policy,
                origin, worker_role, state, route_json FROM dual_tickets
                WHERE ticket_type IN ('TAGGER_CW','AW_CHILD_CW') AND worker_role='CW' AND state!='FAILED'
                ORDER BY rowid''')}
        current = tickets.get(self.current['ticket_id'])
        anchor = self._relation(current) if current is not None else None
        if anchor is None:
            return [], None
        relations = [edge for row in tickets.values()
                     if (edge := (anchor if row is current else self._relation(row))) is not None]
        return relations, anchor['ticket_id']

    def _scope(self):
        current = self.current['ticket_id']
        evidence = {current: self._evidence(self._cw(current))}
        relations, anchor = self._relations()
        if anchor is None:
            return evidence, []
        try:
            evidence[anchor] = self._evidence(self._cw(anchor))
        except CWToolError:
            # Neither invalid target evidence nor reverse-only links grant access.
            return evidence, []

        neighbors = _neighbor_index(relations)
        seen = {current, anchor}
        pending = deque([anchor, current])
        while pending:
            for tid in neighbors[pending.popleft()]:
                if tid in seen:
                    continue
                seen.add(tid)
                try:
                    evidence[tid] = self._evidence(self._cw(tid))
                except CWToolError:
                    continue
                pending.append(tid)
        return evidence, [rel for rel in relations if rel['source_ticket_id'] in evidence
                          and rel['ticket_id'] in evidence]

    @staticmethod
    def _authorized_root(ticket_id, evidence):
        if not _text(ticket_id) or ticket_id not in evidence:
            raise CWToolError('ticket is outside the current CW research scope')
        return evidence[ticket_id]

    def get_cw_related_message_chain(self, ticket_id, depth=2, limit=10):
        def read():
            if type(depth) is not int or not 0 <= depth <= CW_CHAIN_MAX_DEPTH:
                raise CWToolError(f'depth must be an integer between 0 and {CW_CHAIN_MAX_DEPTH}')
            if type(limit) is not int or not 1 <= limit <= CW_CHAIN_MAX_LIMIT:
                raise CWToolError(f'limit must be an integer between 1 and {CW_CHAIN_MAX_LIMIT}')
            evidence, relations = self._scope()
            root = self._authorized_root(ticket_id, evidence)
            neighbors = _neighbor_index(relations)
            pending = deque([(ticket_id, 0)])
            rows = {ticket_id: {**root, 'depth': 0}}
            truncated = False
            while pending:
                tid, hops = pending.popleft()
                for neighbor in neighbors[tid]:
                    if neighbor in rows:
                        continue
                    if hops >= depth or len(rows) >= limit:
                        truncated = True
                        continue
                    rows[neighbor] = {**evidence[neighbor], 'depth': hops + 1}
                    pending.append((neighbor, hops + 1))
            return {'ticket_id': ticket_id, 'tickets': list(rows.values()),
                    'relations': [rel for rel in relations if rel['source_ticket_id'] in rows
                                  and rel['ticket_id'] in rows], 'truncated': truncated}

        return self._read('get_cw_related_message_chain', {'ticket_id': ticket_id, 'depth': depth, 'limit': limit}, read)
