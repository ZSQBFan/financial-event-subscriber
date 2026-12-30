"""Pure AW/CW wire contracts: no model calls or persistence side effects."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields
import hashlib
import json

from ..db import stable_id
from ..output_repair import MISSING, describe_value
from ..quotes import find_quote
from .cw_edge_decisions import COMPACT_EDGE_FIELDS, LEGACY_EDGE_FIELDS, validate_edge_decisions, validate_edge_scopes
from .dual_provisional import validate_create_names
from .edge_review import edge_errors, placement_intents
from .validation import ValidationIssues
from .validation import ValidationIssues


class DualWorkerContractError(ValueError):
    """Role or wire schema violation, with machine-readable repair pointers."""

    def __init__(self, feedback: dict[str, str]):
        self.feedback = feedback
        super().__init__('; '.join(f'{key}: {value}' for key, value in feedback.items()))


AW_CONTEXT_POLICY = 'aw_path_only'
CW_CONTEXT_POLICY = 'cw_catalog_only'
_TICKET_ROLES = {
    'TAGGER_AW': ('tagger', 'AW', AW_CONTEXT_POLICY),
    'TAGGER_CW': ('tagger', 'CW', CW_CONTEXT_POLICY),
    'AW_CHILD_CW': ('aw', 'CW', CW_CONTEXT_POLICY),
}


def _text(value):
    return isinstance(value, str) and bool(value.strip())


@dataclass(frozen=True)
class TicketContext:
    ticket_id: str
    ticket_type: str
    parent_ticket_id: str | None
    message_id: str
    path_id: str
    catalog_snapshot_id: str
    catalog_fingerprint: str
    context_policy: str
    origin: str
    worker_role: str

    def __post_init__(self):
        errors = {}
        for field in ('ticket_id', 'message_id', 'path_id', 'catalog_snapshot_id', 'catalog_fingerprint'):
            if not _text(getattr(self, field)):
                errors['/' + field] = 'Must be a non-empty identifier.'
        expected = _TICKET_ROLES.get(self.ticket_type) if _text(self.ticket_type) else None
        if expected is None:
            errors['/ticket_type'] = 'Expected TAGGER_AW, TAGGER_CW or AW_CHILD_CW.'
        else:
            for field, value in zip(('origin', 'worker_role', 'context_policy'), expected):
                if getattr(self, field) != value:
                    errors['/' + field] = f'{self.ticket_type} requires {value!r}.'
        if self.ticket_type == 'AW_CHILD_CW':
            if not _text(self.parent_ticket_id) or self.parent_ticket_id == self.ticket_id:
                errors['/parent_ticket_id'] = 'AW_CHILD_CW requires a distinct parent AW ticket.'
        elif self.parent_ticket_id is not None:
            errors['/parent_ticket_id'] = 'Only AW_CHILD_CW carries an AW parent ticket.'
        if errors:
            raise DualWorkerContractError(errors)

    @classmethod
    def from_mapping(cls, ticket: Mapping) -> TicketContext:
        if not isinstance(ticket, Mapping):
            raise DualWorkerContractError({'/': 'Ticket context must be an object.'})
        names = [field.name for field in fields(cls)]
        missing = [name for name in names if name not in ticket]
        if missing:
            raise DualWorkerContractError({'/' + name: 'Required ticket field.' for name in missing})
        return cls(**{name: ticket[name] for name in names})

    def to_dict(self) -> dict:
        return asdict(self)


def validate_ticket_context(ticket: TicketContext | Mapping) -> TicketContext:
    return ticket if isinstance(ticket, TicketContext) else TicketContext.from_mapping(ticket)


def build_aw_article_context(path: Mapping, dependencies: list[Mapping]) -> dict:
    """Build AW context from frozen dependency rows without copying full catalogs."""
    provisional = []
    for dependency in dependencies:
        result = dependency.get('result')
        result = result if isinstance(result, Mapping) else {}
        provisional.append({
            'ticket_id': dependency.get('ticket_id'),
            'ticket_type': dependency.get('ticket_type'),
            'parent_ticket_id': dependency.get('parent_ticket_id'),
            'message_id': dependency.get('message_id'),
            'path_id': dependency.get('path_id'),
            'state': dependency.get('state'),
            'request_fingerprint': dependency.get('request_fingerprint'),
            'request': dependency.get('request'),
            'cw_output': result.get('cw_output'),
        })
    return {'path': path, 'provisional_catalog_snapshot': {'dependencies': provisional}}


_REQUEST_FIELDS = {
    'create': {'name'},
    'reuse': {'target_ref'},
    'rename': {'new_name'},
    'merge': {'target_ref'},
    'add_parent': {'parent_ref'},
    'reparent': {'old_parent_ref', 'parent_ref'},
    'insert_intermediate': {'child_ref', 'parent_ref'},
    'withdraw_parent': {'parent_ref'},
}
_REQUEST_EVIDENCE = {'message_id', 'path_id', 'quote', 'source', 'reason'}


def _record(value, required, optional, loc, errors):
    """Reject surplus and missing fields instead of silently dropping role violations."""
    if not isinstance(value, dict):
        errors[loc or '/'] = 'Expected an object.'
        return False
    for key in required - value.keys():
        path = f'{loc}/{key}'
        errors[path] = (f'{path} 缺失。请补齐本项必填的 {key}。'
                        if key in ('reason', 'source', 'quote') else 'Required field.')
    for key in value.keys() - required - optional:
        errors[f'{loc}/{key}'] = 'Field is not allowed here.'
    return True


def _rows(value, loc, errors):
    if not isinstance(value, list):
        errors[loc] = 'Expected an array.'
        return []
    return value


def _required_text(row, names, loc, errors):
    for key in names:
        if not _text(row.get(key)):
            path = f'{loc}/{key}'
            instructions = {'reason': '请填写具体、非空的审核理由。', 'source': '请填写当前消息 ID。',
                            'quote': '请从当前消息标题或正文连续摘录逐字引文。'}
            errors[path] = (f'{path} 收到 {describe_value(row.get(key, MISSING))}。{instructions[key]}'
                            if key in instructions else 'Expected non-empty text.')


def _check_evidence(row, loc, errors, context, message):
    expected = context.message_id if context else (message.get('id') if message else None)
    for key in ('message_id', 'source', 'path_id'):
        if key in row:
            identifier = context.path_id if context and key == 'path_id' else expected if key != 'path_id' else None
            if not _text(row[key]) or (identifier is not None and row[key] != identifier):
                path = f'{loc}/{key}'
                errors[path] = (f'{path} 收到 {describe_value(row[key])}。须填写本工单消息 ID {identifier!r}。'
                                if key == 'source' and identifier is not None else
                                'Evidence must belong to this ticket message/path.')
    if 'quote' in row and (not _text(row['quote']) or (message is not None and not find_quote(message, row['quote']))):
        errors[f'{loc}/quote'] = (f'{loc}/quote 收到 {describe_value(row["quote"])}。'
                                 '请从当前消息标题或正文连续摘录逐字引文。')
    if 'reason' in row and not _text(row['reason']):
        _required_text(row, {'reason'}, loc, errors)


def _request_errors(row, loc, errors, context=None, message=None):
    if not isinstance(row, dict):
        errors[loc or '/'] = 'Expected an atomic catalog request object.'
        return
    operation = row.get('operation')
    if not _text(operation) or operation not in _REQUEST_FIELDS:
        errors[f'{loc}/operation'] = 'Unknown catalog operation.'
        return
    required = _REQUEST_FIELDS[operation] | {'operation', 'object_ref'} | _REQUEST_EVIDENCE
    _required_text(row, required, loc, errors)
    _record(row, required, set(), loc, errors)
    _check_evidence(row, loc, errors, context, message)
    if row.get('source') != row.get('message_id') and f'{loc}/message_id' not in errors:
        errors.setdefault(f'{loc}/source', 'Source must identify the same message as message_id.')
    for field in ('target_ref', 'parent_ref', 'old_parent_ref', 'child_ref'):
        if field in row and row[field] == row.get('object_ref'):
            errors[f'{loc}/{field}'] = 'An operation endpoint must differ from its object.'
    if operation == 'reparent' and row.get('old_parent_ref') == row.get('parent_ref'):
        errors[f'{loc}/parent_ref'] = 'Reparent requires different old and new parent references.'
    if operation == 'insert_intermediate' and row.get('child_ref') == row.get('parent_ref'):
        errors[f'{loc}/child_ref'] = 'Intermediate child and parent must differ.'


_AW_FIELDS = {'message_assessments', 'path_review', 'path_adjustments', 'extra_nodes', 'catalog_requests'}
_AW_ASSESSMENT = 'article_assessment'
_AW_APPLICABILITY = ('applies', 'does_not_apply', 'unresolved')


def _bind_compact_aw_rows(article, context, errors):
    """Fill only identities owned by the ticket, preserving original evidence and repair paths."""
    path = {'path_id': context.path_id}
    source = {'source': context.message_id}
    scopes = {
        'path_review': path,
        'path_adjustments': {**path, **source},
        'extra_nodes': path,
        'catalog_requests': {**path, **source, 'message_id': context.message_id},
    }
    for section, scope in scopes.items():
        rows = article.get(section)
        if not isinstance(rows, list):
            continue
        bound = []
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                bound.append(row)
                continue
            fields = scope
            if section == 'path_review' and ('quote' in row or row.get('action') in ('new', 'reject')):
                fields = {**scope, **source}
            for key, expected in fields.items():
                if key in row and row[key] != expected:
                    errors[f'/{section}/{index}/{key}'] = f'Expected the frozen AW ticket {key} {expected!r}.'
            bound.append({**fields, **row})
        article[section] = bound


def _aw_article_verdict(output, context, message, errors):
    """Translate the single model verdict to the existing durable AW representation."""
    loc = '/' + _AW_ASSESSMENT
    assessment = output[_AW_ASSESSMENT]
    if context is None or message is None:
        errors[loc] = 'Compact article assessment requires the current AW ticket and source message.'
    if 'decision' in output or 'message_assessments' in output:
        errors[loc] = 'Use one article_assessment without decision or message_assessments.'
    if _record(assessment, {'applicability', 'reason'}, {'quote'}, loc, errors):
        if assessment.get('applicability') not in (*_AW_APPLICABILITY, 'reject'):
            errors[loc + '/applicability'] = 'Expected applies, does_not_apply, unresolved or reject.'
        elif assessment['applicability'] == 'reject' and output.get('catalog_requests'):
            errors['/catalog_requests'] = 'A whole-path rejection has no new catalog work; omit these requests.'
        _check_evidence(assessment, loc, errors, context, message)
    if context is None or message is None:
        raise DualWorkerContractError(errors)
    article = {key: value for key, value in output.items() if key != _AW_ASSESSMENT}
    _bind_compact_aw_rows(article, context, errors)
    # A malformed verdict blocks dependent coverage checks, not independent rows.
    assessment = assessment if isinstance(assessment, dict) else {}
    applicability = assessment.get('applicability')
    rejected = applicability == 'reject'
    article['decision'] = 'reject' if rejected else 'approve'
    article['message_assessments'] = [{**assessment, 'message_id': context.message_id,
                                      'applicability': 'does_not_apply' if rejected else applicability}]
    return article


def _article_context_path(article_context, context, errors):
    if article_context is None or 'path' not in article_context:
        return None
    path = article_context['path']
    if not isinstance(path, Mapping):
        errors['/article_context/path'] = 'Expected the frozen article path object.'
        return None
    path_id, nodes = path.get('path_id'), path.get('nodes')
    if not _text(path_id) or not isinstance(nodes, list):
        errors['/article_context/path'] = 'Expected a path ID and source node array.'
        return None
    if context is not None and path_id != context.path_id:
        errors['/article_context/path/path_id'] = 'Path does not match the AW ticket.'
    return path


def _has_provisional_create(ref, article_context, ticket, message):
    """A unique source-bound create (or verified create alias) needs no new AW request."""
    if not article_context or not ticket:
        return False
    snapshot = article_context.get('provisional_catalog_snapshot')
    dependencies = snapshot.get('dependencies') if isinstance(snapshot, Mapping) else None
    if not isinstance(dependencies, list):
        return False
    matches = [dep for dep in dependencies if isinstance(dep, Mapping)
               and isinstance(dep.get('request'), dict) and dep['request'].get('operation') == 'create'
               and dep['request'].get('object_ref') == ref]
    if len(matches) != 1:
        return False
    dep = matches[0]
    if (dep.get('message_id'), dep.get('path_id')) != (ticket.message_id, ticket.path_id):
        return False
    if (dep.get('ticket_type'), dep.get('parent_ticket_id')) not in (
            ('TAGGER_CW', None), ('AW_CHILD_CW', ticket.ticket_id)):
        return False
    errors = {}
    _request_errors(dep['request'], '/request', errors, ticket, message)
    output = dep.get('cw_output')
    if errors or not isinstance(output, dict):
        return False
    from .dual_provisional import provisional_create_summary, verified_provisional_bindings

    scope = {'message': message, 'path_id': ticket.path_id, 'aw_ticket_id': ticket.ticket_id}
    if output.get('decision') == 'reuse_provisional':
        return ref in verified_provisional_bindings(dependencies, **scope)
    if output.get('decision') != 'create' or output.get('object_ref') != ref or 'object_id' in output:
        return False
    if dep.get('state') is not None or dep.get('request_fingerprint') is not None:
        return provisional_create_summary(dep, **scope) is not None
    # Legacy callers constructed an article projection without the frozen ticket metadata.
    try:
        validate_cw_output(output, request=dep['request'])
    except DualWorkerContractError:
        return False
    return True


def _bind_frozen_aw_prefixes(output, source_path, article_context, context, message, verified):
    """Bind omitted prefixes and identify an exact terminal echo to leave out of the durable output."""
    from .dual_provisional import provisional_create_summary, verified_formal_reuse, verified_provisional_bindings

    rows = output.get('path_review', [])
    snapshot = article_context.get('provisional_catalog_snapshot')
    dependencies = snapshot.get('dependencies') if isinstance(snapshot, Mapping) else None
    if (not isinstance(rows, list) or not isinstance(dependencies, list)
            or output.get('decision') == 'reject'):
        return
    by_ref = {}
    for dep in dependencies:
        request = dep.get('request') if isinstance(dep, Mapping) else None
        if isinstance(request, Mapping) and _text(ref := request.get('object_ref')):
            by_ref.setdefault(ref, []).append(dep)
    path_id = source_path['path_id']
    explicit = {}
    for index, row in enumerate(rows):
        if isinstance(row, dict) and type(row.get('position')) is int:
            explicit.setdefault(row['position'], []).append((index, row))
    scope = {'message': message, 'path_id': path_id, 'aw_ticket_id': context.ticket_id}
    auto_rows = []
    terminal = len(source_path['nodes']) - 1
    terminal_echo = None
    for position, node in enumerate(source_path['nodes']):
        if not isinstance(node, Mapping) or _text(node.get('object_id')):
            continue
        ref = node.get('object_ref') or 'new:' + stable_id('ref', context.message_id, path_id, position)
        matches = by_ref.get(ref, []) if _text(ref) else []
        if len(matches) != 1:
            continue
        dep, = matches
        request, cw = dep['request'], dep.get('cw_output')
        quote = node.get('quote')
        if not _text(quote) or quote != request.get('quote') or not isinstance(cw, dict):
            continue
        entries = explicit.get(position, [])
        index, row = entries[-1] if entries else (None, None)
        exact_echo = (len(entries) == 1 and node.get('object_ref') == ref
                      and row.keys() == {'position', 'action', 'object_id', 'quote', 'reason', 'path_id', 'source'}
                      and row['action'] == 'reuse' and row['path_id'] == path_id
                      and row['quote'] == quote and find_quote(message, quote) == quote
                      and row['source'] == context.message_id and _text(row['reason']))
        identity = verified_formal_reuse(dep, **scope)
        if identity:
            verified[position] = identity
        if position == terminal:
            assessment, = output['message_assessments']
            if (exact_echo
                    and assessment['applicability'] == 'applies' and assessment.get('quote') == quote
                    and identity is not None
                    and row['object_id'] == identity):
                terminal_echo = index
            continue
        if identity:
            if row is None:
                auto_rows.append({'path_id': path_id, 'position': position, 'action': 'reuse',
                                  'object_id': identity, 'reason': cw['reason']})
            elif ((row.get('action') == 'new' and row.get('ref') == ref and 'object_id' not in row)
                  or (row.get('action') == 'reuse' and row.get('object_id') == identity and 'ref' not in row)):
                # Keeping this exact prefix is not a replacement. The source node owns its evidence.
                if (row.get('quote', quote) == quote and find_quote(message, quote)
                        and row.get('source', context.message_id) == context.message_id):
                    row.pop('ref', None)
                    row.pop('quote', None)
                    row.pop('source', None)
                    row.update(action='reuse', object_id=identity)
                    row.setdefault('reason', cw['reason'])
            continue
        decision = cw.get('decision')
        if row is not None:
            if (exact_echo and decision == 'create' and row['object_id'] == ref
                    and provisional_create_summary(dep, **scope)):
                row.pop('object_id')
                row.update(action='new', ref=ref)
            continue
        if not ((decision == 'create' and provisional_create_summary(dep, **scope))
                or (decision == 'reuse_provisional' and ref in verified_provisional_bindings(dependencies, **scope))):
            continue
        auto_rows.append({'path_id': path_id, 'position': position, 'action': 'new', 'ref': ref,
                          'source': context.message_id, 'quote': quote, 'reason': cw['reason']})
    if auto_rows:
        output['path_review'] = [*rows, *auto_rows]
    return terminal_echo


def _has_provisional_terminal_rejection(path, position, article_context, ticket, message):
    if not isinstance(article_context, Mapping) or ticket is None or message is None:
        return False
    snapshot = article_context.get('provisional_catalog_snapshot')
    dependencies = snapshot.get('dependencies') if isinstance(snapshot, Mapping) else None
    if not isinstance(dependencies, list) or not 0 <= position < len(path.get('nodes', [])):
        return False
    node = path['nodes'][position]
    ref = (node.get('object_ref') or node.get('object_id')
           or 'new:' + stable_id('ref', ticket.message_id, path['path_id'], position))
    for dep in dependencies:
        if not isinstance(dep, Mapping):
            continue
        if (dep.get('message_id'), dep.get('path_id')) != (ticket.message_id, ticket.path_id):
            continue
        if dep.get('ticket_type') not in ('TAGGER_CW', 'AW_CHILD_CW'):
            continue
        if dep.get('ticket_type') == 'TAGGER_CW' and dep.get('parent_ticket_id') is not None:
            continue
        if dep.get('ticket_type') == 'AW_CHILD_CW' and dep.get('parent_ticket_id') != ticket.ticket_id:
            continue
        request = dep.get('request')
        output = dep.get('cw_output')
        if (not isinstance(request, Mapping) or request.get('object_ref') != ref
                or request.get('quote') != node.get('quote') or request.get('message_id') != ticket.message_id
                or request.get('path_id') != ticket.path_id or not isinstance(output, dict)
                or output.get('decision') != 'reject' or output.get('object_ref') != ref):
            continue
        errors = {}
        _request_errors(dict(request), '/request', errors, ticket, message)
        if errors:
            continue
        try:
            validate_cw_output(output)
        except DualWorkerContractError:
            continue
        return True
    return False


def _article_identities(article, context, errors):
    """Siblings describe coverage, not addresses in this transaction."""
    article = article or {}
    def identities(path, field):
        nodes = path.get('nodes') if isinstance(path, Mapping) else None
        return {n[field] for n in nodes if isinstance(n, Mapping) and _text(n.get(field))} \
            if isinstance(nodes, list) else set()

    path = article.get('path')
    formal = identities(path, 'object_id')
    objects = article.get('article_objects')
    if isinstance(objects, list):
        formal.update(r['id'] for r in objects if isinstance(r, Mapping) and _text(r.get('id')))
    reserved = {context.path_id, context.ticket_id} if context else set()
    snapshot = article.get('provisional_catalog_snapshot')
    dependencies = snapshot.get('dependencies') if isinstance(snapshot, Mapping) else None
    if isinstance(dependencies, list):
        reserved.update(d['ticket_id'] for d in dependencies if isinstance(d, Mapping) and _text(d.get('ticket_id')))
    other = set()
    for sibling in _rows(article.get('sibling_paths', []), '/sibling_paths', errors):
        if isinstance(sibling, Mapping) and _text(sibling.get('path_id')):
            reserved.add(sibling['path_id'])
        other.update(identities(sibling, 'object_id') | identities(sibling, 'object_ref'))
    return formal - reserved, reserved, other - formal - identities(path, 'object_ref')


_SIBLING_ERROR = '旁路只说明另一路径已覆盖该对象，不能借用其引用。删除重复补充及对应位置，保留本路径证据。'


def _extra_nodes(value, loc, errors, context, message, pending_refs, article_context, identities):
    formal_ids, path_ids, other = identities
    for i, row in enumerate(_rows(value, loc, errors)):
        item = f'{loc}/{i}'
        if _record(row, {'object_id', 'quote'}, {'path_id', 'source', 'reason'}, item, errors):
            _required_text(row, {'object_id'}, item, errors)
            _check_evidence(row, item, errors, context, message)
            ref = row.get('object_id')
            if _text(ref) and ref in other:
                errors[item + '/object_id'] = _SIBLING_ERROR
                continue
            if _text(ref) and ref.startswith('new:'):
                provisional_create = bool(context and message and article_context and _has_provisional_create(
                    ref, article_context, context, message))
                requires_verified_create = (isinstance(article_context, Mapping)
                                            and article_context.get('require_verified_extra_refs') is True)
                if ((ref not in pending_refs and not provisional_create)
                        or (requires_verified_create and not provisional_create)):
                    errors[item + '/object_id'] = (
                        'Temporary extra-node references require this AW ticket’s create request or an exactly '
                        'bound, verified CW create; reuse/merge refs are not sufficient.')
            elif _text(ref):
                if ref in path_ids:
                    errors[item + '/object_id'] = 'path_id and ticket_id values are identifiers, not formal object IDs.'
                elif ref not in formal_ids:
                    errors[item + '/object_id'] = (
                        'Use only a verified formal object ID visible in this AW article context or a valid CW create '
                        'ref; path_id and ticket_id values are not object IDs.')


def _check_formal_positions(path, output, verified, explicit_count, edits, errors):
    """Diagnose a collision, never infer a merge. Two independent CW receipts may coalesce."""
    nodes = path['nodes']
    terminal = len(nodes) - 1
    selected = {i: node.get('object_id') or verified.get(i) for i, node in enumerate(nodes)
                if isinstance(node, Mapping)}
    if output['message_assessments'][0]['applicability'] != 'applies':
        selected.pop(terminal, None)
    pointers = {}
    for i, row in enumerate(output.get('path_review', [])):
        pos = row['position']
        if row['action'] == 'reject':
            selected.pop(pos, None)
        elif pos != terminal:
            selected[pos] = row.get('object_id')
            if i < explicit_count:
                pointers[pos] = f'/path_review/{i}/action'
    groups = edits[0]['paths'] if edits else [list(selected)]
    for group in groups:
        seen = {}
        for pos in group:
            identity = selected.get(pos)
            if not _text(identity):
                continue
            prior = seen.setdefault(identity, pos)
            if prior == pos or verified.get(prior) == verified.get(pos) == identity:
                continue
            pointer = pointers.get(pos) or pointers.get(prior) or '/path_review'
            errors[pointer] = (f'同链位置 {prior} 和 {pos} 指向同一正式对象 {identity}。核对各位置的 CW 结果；'
                               '误替换时恢复原对象，确属重复才用 reject 加连续引文和理由驳回重复前缀。')


def _check_extra_positions(path, output, edit, loc, errors, aliases, verified):
    """A surviving object has a position already; the writer cannot add it twice."""
    nodes = path['nodes']
    positions = {i: node.get('object_id') or verified.get(i) or node.get('object_ref')
                 for i, node in enumerate(nodes) if isinstance(node, Mapping)}
    if output['message_assessments'][0]['applicability'] != 'applies':
        positions.pop(len(nodes) - 1, None)
    for review in output.get('path_review', []):
        positions[review['position']] = review.get('object_id') or review.get('ref')
    seen = {aliases.get(ref, ref): i for i, ref in positions.items() if _text(ref)}
    for offset, extra in enumerate(edit['extra_nodes']):
        ref = aliases.get(extra['object_id'], extra['object_id'])
        if ref in seen:
            errors[f'{loc}/extra_nodes/{offset}/object_id'] = (
                f'{ref} 已在位置 {seen[ref]}。删除重复补充，直接使用该位置并同步修正 paths；'
                '不同对象需独立审核，不能共用同一 ID。')
        else:
            seen[ref] = len(nodes) + offset


def validate_aw_output(output: dict, ticket: TicketContext | Mapping | None = None, *, message=None,
                       article_context: Mapping | None = None, collect=None) -> dict:
    """Validate the article wire contract; directory mutations must be atomic requests.

    With the frozen ticket/message, also bind every evidence row to its source.
    The existing article path guard remains responsible for approved-position coverage.
    """
    context = validate_ticket_context(ticket) if ticket is not None else None
    errors = ValidationIssues()
    if context and context.worker_role != 'AW':
        errors['/worker_role'] = 'AW output requires an AW ticket.'
    if context and message is not None and message.get('id') not in (None, context.message_id):
        errors['/message_id'] = 'Message does not match the AW ticket.'
    if article_context is not None and not isinstance(article_context, Mapping):
        errors['/article_context'] = 'Article context must be an object.'
        article_context = None
    compact = isinstance(output, dict) and _AW_ASSESSMENT in output
    if compact:
        _record(output, {_AW_ASSESSMENT}, _AW_FIELDS | {'decision'}, '', errors)
        output = _aw_article_verdict(output, context, message, errors)
    elif not _record(output, {'decision'}, _AW_FIELDS, '', errors):
        raise DualWorkerContractError(errors)
    if output.get('decision') not in ('approve', 'approve_with_changes', 'reject'):
        errors['/decision'] = 'Expected an article applicability decision.'
    pending_refs = set()
    identities = _article_identities(article_context, context, errors)
    formal_ids, _, sibling_ids = identities
    requests = _rows(output.get('catalog_requests', []), '/catalog_requests', errors)
    for i, row in enumerate(requests):
        _request_errors(row, f'/catalog_requests/{i}', errors, context, message)
        if isinstance(row, dict):
            if (row.get('operation') == 'rename' and _text(ref := row.get('object_ref'))
                    and (ref.startswith('new:') or (article_context and 'article_objects' in article_context
                                                   and ref not in formal_ids))):
                errors[f'/catalog_requests/{i}/object_ref'] = 'rename 只接受当前可见的正式对象 ID，不能用临时引用改名。'
            for field in ('object_ref', 'target_ref', 'parent_ref', 'old_parent_ref', 'child_ref'):
                if _text(row.get(field)) and row[field] in sibling_ids:
                    errors[f'/catalog_requests/{i}/{field}'] = _SIBLING_ERROR
        if (isinstance(row, dict) and row.get('operation') in ('create', 'reuse', 'merge')
                and _text(ref := row.get('object_ref'))):
            pending_refs.add(ref)
    source_path = _article_context_path(article_context, context, errors)
    terminal_echo = None
    verified = {}
    explicit_count = len(output['path_review']) if isinstance(output.get('path_review'), list) else 0
    if compact and source_path is not None:
        terminal_echo = _bind_frozen_aw_prefixes(output, source_path, article_context, context, message, verified)
    # Never emit synthetic message_assessments pointers into a compact repair draft.
    assessments = [] if compact else _rows(output.get('message_assessments', []), '/message_assessments', errors)
    for i, row in enumerate(assessments):
        loc = f'/message_assessments/{i}'
        if _record(row, {'message_id', 'applicability', 'reason'}, {'quote'}, loc, errors):
            if row.get('applicability') not in _AW_APPLICABILITY:
                errors[loc + '/applicability'] = 'Unknown applicability.'
            elif output.get('decision') == 'reject' and row['applicability'] == 'applies':
                errors[loc + '/applicability'] = 'A whole-path rejection cannot also approve the terminal.'
            _check_evidence(row, loc, errors, context, message)
    if message is not None and assessments:
        expected_message_id = context.message_id if context is not None else message.get('id')
        assessments = output['message_assessments']
        matching = [row for row in assessments if isinstance(row, dict)
                    and row.get('message_id') == expected_message_id]
        if len(matching) != 1:
            errors['/message_assessments'] = (
                f'提交恰好一条当前消息 {expected_message_id!r} 的判断，收到 {len(matching)} 条。')
    reviewed_at, conflicts, redundant_evidence = {}, set(), set()
    for i, row in enumerate(_rows(output.get('path_review', []), '/path_review', errors)):
        if i == terminal_echo:  # Keep positions in diagnostics pointing at the model's original rows.
            continue
        loc = f'/path_review/{i}'
        if not _record(row, {'path_id', 'position', 'action'}, {'object_id', 'ref', 'source', 'quote', 'reason'}, loc, errors):
            continue
        if type(row.get('position')) is not int or row['position'] < 0:
            errors[loc + '/position'] = 'Expected a zero-based source position.'
        elif source_path is not None:
            valid_positions = list(range(max(0, len(source_path['nodes']) - 1)))
            terminal_position = len(source_path['nodes']) - 1
            if row['position'] == terminal_position and row.get('action') == 'reject':
                pass
            elif row['position'] not in valid_positions:
                errors[loc + '/position'] = (
                    f'Expected an available nonterminal prefix position from {valid_positions!r}; '
                    'the original terminal position is only valid with action="reject" and continuous source evidence.')
        if source_path is not None and row.get('path_id') != source_path.get('path_id'):
            errors[loc + '/path_id'] = 'Path review must use the frozen article path ID.'
        action = row.get('action')
        valid_position = loc + '/position' not in errors
        if _text(row.get('path_id')) and valid_position and loc + '/path_id' not in errors:
            key = (row.get('path_id'), row['position'])
            prior, earlier = reviewed_at.setdefault(key, (i, action))
            if prior != i:
                errors[loc + '/position'] = (
                    f'位置 {row["position"]} 已在 /path_review/{prior} 声明 {earlier!r}，此行又是 {action!r}。'
                    '每个位置只保留一个动作，拆分用 paths 表达。')
                if 'reject' in (action, earlier) and action != earlier:
                    conflicts.add(row['position'])
        if action == 'reuse':
            if not _text(row.get('object_id')) or row['object_id'].startswith('new:') or 'ref' in row:
                errors[loc + '/object_id'] = 'Reuse requires a formal object ID and no temporary reference.'
            elif source_path is not None and valid_position:
                original = source_path['nodes'][row['position']]
                original_id = original.get('object_id') if isinstance(original, dict) else None
                if 'article_objects' in article_context and row['object_id'] not in formal_ids:
                    ref = original.get('object_ref') if isinstance(original, dict) else None
                    hint = (f'原位置引用为 {ref}，若 CW 已核准 create，保留原位置可省略此行，或用 new + ref。'
                            if _text(ref) and ref.startswith('new:') else '保留原正式节点可省略此行。')
                    errors[loc + '/object_id'] = (_SIBLING_ERROR if row['object_id'] in sibling_ids else
                        'reuse 只接受当前路径或 article_objects 中的正式 ID，不填名称或猜 ID。' + hint)
                if original_id and row.get('object_id') != original_id:
                    _required_text(row, {'source', 'quote', 'reason'}, loc, errors)
                else:
                    if (compact and original_id and original.get('object_ref', original_id) == original_id
                            and row.get('quote') == original.get('quote') and _text(row.get('quote'))
                            and find_quote(message, row['quote']) and row.get('source') == context.message_id):
                        row.pop('source')
                        row.pop('quote')
                    elif compact and ('source' in row or 'quote' in row):
                        errors[loc] = 'Use no source/quote for reuse that does not replace a formal object.'
                        redundant_evidence.add(loc)
                        if 'quote' in row:
                            errors[loc + '/quote'] = 'Use the original frozen node quote; omit this redundant quote.'
                    if (isinstance(original, dict) and original.get('object_ref')
                            and row.get('object_id') != original.get('object_ref')):
                        # A provisional-to-formal binding changes identity, not the original evidence.
                        _required_text(row, {'reason'}, loc, errors)
        elif action == 'new':
            ref = row.get('ref')
            if not _text(ref) or not ref.startswith('new:') or not ref[4:].strip() or 'object_id' in row:
                errors[loc + '/ref'] = 'Use a non-empty new: reference without object_id.'
            elif ref in sibling_ids:
                errors[loc + '/ref'] = _SIBLING_ERROR
            elif ref not in pending_refs and not _has_provisional_create(ref, article_context, context, message):
                errors[loc + '/ref'] = 'Unresolved article nodes need a temporary new: reference and an atomic request or matching CW create.'
        elif action != 'reject':
            errors[loc + '/action'] = 'Article review may reuse, reject or request an unresolved reference.'
        elif 'ref' in row or 'object_id' in row:
            errors[loc + '/action'] = 'Reject cannot also select a replacement object.'
        if (source_path is not None and valid_position and row.get('position') == len(source_path['nodes']) - 1
                and action == 'reject' and not _has_provisional_terminal_rejection(
                    source_path, row['position'], article_context, context, message)):
            errors[loc + '/action'] = 'Terminal reject requires a matching CW reject for this message, path and object ref.'
        if action in ('new', 'reject'):
            _required_text(row, {'source', 'quote', 'reason'}, loc, errors)
        _check_evidence(row, loc, errors, context, message)
    if source_path is not None and output.get('decision') != 'reject' \
            and (compact or 'path_review' not in output):
        reviewed = output.get('path_review', [])
        reviewed_positions = {row['position'] for row in reviewed if isinstance(row, dict)
                              and type(row.get('position')) is int and row.get('path_id') == source_path['path_id']
                              } if isinstance(reviewed, list) else set()
        for position, node in enumerate(source_path['nodes'][:-1]):
            if isinstance(node, dict) and _text(node.get('object_id')):
                continue
            if position not in reviewed_positions:
                errors[f'/path_review/{position}'] = (
                    'Every unresolved nonterminal article node needs an explicit path_review row.')
    pending_create_refs = {row['object_ref'] for row in requests
                           if isinstance(row, dict) and row.get('operation') == 'create'
                           and _text(row.get('object_ref'))}
    positions_known = not any(p.startswith('/path_review') and p not in redundant_evidence
                              and p.rsplit('/', 1)[-1] not in ('quote', 'reason', 'source') for p in errors)
    verdict_known = '/article_assessment/applicability' not in errors and '/article_assessment' not in errors
    edits = _rows(output.get('path_adjustments', []), '/path_adjustments', errors)
    if context and len(edits) > 1:
        errors['/path_adjustments'] = (
            '当前工单只有一条原路径，path_adjustments 至多一项。将所有拆分结果合在这一项的 paths 中，'
            '相同位置链只保留一次，附一段连续原文和完整理由。不要按句子分成多项。')
    for i, row in enumerate(edits):
        loc = f'/path_adjustments/{i}'
        if not _record(row, {'path_id', 'source', 'quote', 'reason', 'paths'}, {'extra_nodes'}, loc, errors):
            continue
        _check_evidence(row, loc, errors, context, message)
        paths = row.get('paths')
        _extra_nodes(row.get('extra_nodes', []), loc + '/extra_nodes', errors, context, message,
                     pending_create_refs, article_context, identities)
        if source_path is not None:
            from .article_adjustments import position_error
            if conflicts:
                errors[loc + '/paths'] = (
                    f'位置 {sorted(conflicts)} 同时保留和驳回。先统一动作，再同步 paths：'
                    '选择 reuse/new 或默认保留则包含该位置，选择 reject 则从所有链移除；仅拆链不需要 reject。')
            if (compact and positions_known and verdict_known and row.get('extra_nodes')
                    and output['decision'] != 'reject' and not errors.under(loc + '/extra_nodes')):
                from .dual_provisional import verified_provisional_bindings
                snapshot = article_context.get('provisional_catalog_snapshot')
                deps = snapshot.get('dependencies') if isinstance(snapshot, Mapping) else None
                bindings = verified_provisional_bindings(deps, message=message, path_id=context.path_id,
                    aw_ticket_id=context.ticket_id) if isinstance(deps, list) else {}
                aliases = {ref: target['object_ref'] for ref, target in bindings.items()}
                _check_extra_positions(source_path, output, row, loc, errors, aliases, verified)
                if errors.under(loc + '/extra_nodes'):
                    continue  # Do not require retaining the duplicate position in the revision.
            if verdict_known and (error := position_error(source_path, row, output)):
                errors[loc + '/paths'] = error
        elif not isinstance(paths, list) or not paths or any(
            not isinstance(group, list) or not group or any(type(pos) is not int or pos < 0 for pos in group)
            for group in paths
        ):
            errors[loc + '/paths'] = 'Expected non-empty arrays of source positions.'
        if source_path is not None and row.get('path_id') != source_path.get('path_id'):
            errors[loc + '/path_id'] = 'Path adjustment must use the frozen article path ID.'
    _extra_nodes(output.get('extra_nodes', []), '/extra_nodes', errors, context, message,
                  pending_create_refs, article_context, identities)
    if (compact and source_path is not None and positions_known and verdict_known
            and output['decision'] != 'reject' and not errors.under('/path_adjustments')):
        _check_formal_positions(source_path, output, verified, explicit_count, edits, errors)
    if collect is not None:
        # Unknown keys have diagnostics already; never interpret them as legacy
        # placement commands or tag names in a secondary structure check.
        collect({k: v for k, v in output.items() if k in _AW_FIELDS or k == 'decision'}, errors)
    if errors:
        raise DualWorkerContractError(errors)
    if terminal_echo is not None:
        del output['path_review'][terminal_echo]
    return output


def _ids(value, loc, errors):
    if not isinstance(value, list) or any(not _text(item) for item in value):
        errors[loc] = 'Expected an array of non-empty identifiers.'
        return set()
    if len(value) != len(set(value)):
        errors[loc] = 'Identifiers must be unique.'
    return set(value)


def canonicalize_cw_aliases(output):
    """Keep the first alias spelling for each casefolded, trimmed name."""
    aliases = output.get('aliases')
    if not isinstance(aliases, list) or any(not _text(alias) for alias in aliases):
        return output
    name = output.get('new_name') if output.get('decision') == 'rename' else output.get('name')
    seen = {name.strip().casefold()} if _text(name) else set()
    canonical = []
    for alias in aliases:
        alias = alias.strip()
        key = alias.casefold()
        if key not in seen:
            canonical.append(alias)
            seen.add(key)
    return {**output, 'aliases': canonical}


_CW_FIELDS = {'object_ref', 'object_id', 'target_id', 'target_ref', 'name', 'aliases', 'one_liner', 'scope_hint',
              'new_name', 'reason', 'used_root_ids'} | COMPACT_EDGE_FIELDS | LEGACY_EDGE_FIELDS
_CW_COMPACT_OBJECT_FIELDS = (
    ('create', {'name', 'aliases', 'one_liner', 'scope_hint'}),
    ('reuse', {'object_id'}),
    ('merge', {'target_id', 'aliases'}),
    ('rename', {'object_id', 'new_name', 'aliases'}),
    ('reject', set()),
)


def _placement_changes(placement, target, existing, errors):
    """Compare explicit placements/removals to the frozen edge snapshot."""
    loc = '/placement'
    retained, removed, changed = set(), set(), set()
    if not _record(placement, set(), {'parent_ids', 'new_nodes', 'reparent'}, loc, errors):
        return retained, removed

    def change(child, path):
        if child in changed:
            errors[path] = 'Only one placement operation per child.'
        changed.add(child)

    def edges(child, parent_ids, path):
        parents = _ids(parent_ids, path, errors)
        if 'target' in parents:
            errors[path] = 'Use the actual object reference, not the edge-review target placeholder.'
        if child in parents:
            errors[path] = 'Directory edges must not point to the same object.'
        return {(child, parent) for parent in parents}

    if 'parent_ids' in placement:
        change(target, loc + '/parent_ids')
        retained.update(edges(target, placement['parent_ids'], loc + '/parent_ids'))
        if existing is not None:
            removed.update({pair for pair in existing if pair[0] == target} - retained)
    for i, row in enumerate(_rows(placement.get('new_nodes', []), loc + '/new_nodes', errors)):
        path = f'{loc}/new_nodes/{i}'
        if not _record(row, {'ref', 'name', 'one_liner', 'scope_hint'}, {'parent_ids'}, path, errors):
            continue
        _required_text(row, {'ref', 'name', 'one_liner', 'scope_hint'}, path, errors)
        if not _text(ref := row.get('ref')) or not ref.startswith('new:') or not ref[4:].strip():
            errors[path + '/ref'] = 'Expected a non-empty new: reference.'
            continue
        change(ref, path)
        retained.update(edges(ref, row.get('parent_ids', []), path + '/parent_ids'))
    for i, row in enumerate(_rows(placement.get('reparent', []), loc + '/reparent', errors)):
        path = f'{loc}/reparent/{i}'
        if not _record(row, {'child_id'}, {'add_parent_ids', 'remove_parent_ids'}, path, errors):
            continue
        if not _text(child := row.get('child_id')):
            errors[path + '/child_id'] = 'Expected a child ID.'
            continue
        if child == 'target':
            child = target
        change(child, path)
        add = edges(child, row.get('add_parent_ids', []), path + '/add_parent_ids')
        remove = edges(child, row.get('remove_parent_ids', []), path + '/remove_parent_ids')
        if not (add or remove):
            errors[path] = 'Reparent needs at least one explicit edge change.'
        if add & remove:
            errors[path] = 'The same edge cannot be added and removed.'
        retained.update(add)
        removed.update(remove)
    return retained, removed


def _edge_key(row, target, loc, errors):
    if not isinstance(row, dict) or not _text(child := row.get('child_id')) or not _text(parent := row.get('parent_id')):
        errors[loc] = 'Edge needs child_id and parent_id.'
        return None
    pair = (target if child == 'target' else child, target if parent == 'target' else parent)
    if pair[0] == pair[1]:
        errors[loc] = 'An edge cannot reference the same child and parent.'
    return pair


def catalog_edge_candidates(output, request=None, *, canonical=True):
    """Collect CW proposals, optionally keeping the request's stable target reference."""
    if not isinstance(output, Mapping):
        output = {}
    pairs = placement_intents(output)
    for field in ('edge_candidates', 'edge_reviews', 'withdrawn_edges', 'edge_checks', 'edge_decisions'):
        rows = output.get(field)
        for row in rows if isinstance(rows, list) else []:
            if isinstance(row, Mapping) and _text(row.get('child_id')) and _text(row.get('parent_id')):
                pairs.add((row['child_id'], row['parent_id']))
    if isinstance(request, Mapping):
        operation, obj = request.get('operation'), request.get('object_ref')
        proposed = []
        if operation in ('add_parent', 'withdraw_parent', 'reparent', 'insert_intermediate'):
            proposed.append((obj, request.get('parent_ref')))
        if operation == 'reparent':
            proposed.append((obj, request.get('old_parent_ref')))
        if operation == 'insert_intermediate':
            proposed.append((request.get('child_ref'), obj))
        pairs.update(pair for pair in proposed if all(_text(endpoint) for endpoint in pair))
    return _canonical_catalog_edges(pairs, output, request, canonical=canonical)


def _canonical_catalog_edges(pairs, output, request=None, *, canonical=True):
    request = request if isinstance(request, Mapping) else {}
    target = (output.get('target_id') if output.get('decision') == 'merge'
              else output.get('object_id') or output.get('object_ref'))
    if not _text(target):
        target = request.get('object_ref') if _text(request.get('object_ref')) else 'target'
    aliases = {value for value in ('target', output.get('object_ref'), request.get('object_ref')) if _text(value)}
    if not canonical and _text(request.get('object_ref')):
        aliases.add(target)
        target = request['object_ref']
    return {tuple(target if endpoint in aliases else endpoint for endpoint in pair) for pair in pairs}


def _validate_edge_candidates(output, target, retained, withdrawn, checked, errors, request, previous):
    seen = set()
    for i, row in enumerate(_rows(output.get('edge_candidates', []), '/edge_candidates', errors)):
        loc = f'/edge_candidates/{i}'
        if not _record(row, {'child_id', 'parent_id', 'reason'}, set(), loc, errors):
            continue
        pair = _edge_key(row, target, loc, errors)
        _required_text(row, {'reason'}, loc, errors)
        if pair is not None:
            pair, = _canonical_catalog_edges({pair}, output, request)
            if pair in seen:
                errors[loc] = 'One candidate per edge.'
            seen.add(pair)
    expected = catalog_edge_candidates(output, request) | _canonical_catalog_edges(previous, output, request)
    closed = _canonical_catalog_edges(retained | withdrawn | checked, output, request)
    if missing := expected - closed:
        errors['/edge_candidates'] = (
            f'Unresolved catalog edge candidates for {output.get("decision")}: {sorted(missing)!r}. '
            'Resolve every candidate in placement, withdrawn_edges or edge_checks.')


def _validate_edge_checks(output, target, retained, existing, errors, request):
    seen = set()
    for i, row in enumerate(_rows(output.get('edge_checks', []), '/edge_checks', errors)):
        loc = f'/edge_checks/{i}'
        if not _record(row, {'child_id', 'parent_id', 'coverage_acknowledged', 'edge_built',
                             'reason', 'contradiction_check'}, set(), loc, errors):
            continue
        pair = _edge_key(row, target, loc, errors)
        if pair is None:
            continue
        pair, = _canonical_catalog_edges({pair}, output, request)
        if pair in seen:
            errors[loc] = 'One check per edge.'
        seen.add(pair)
        _required_text(row, {'reason'}, loc, errors)
        for field in ('coverage_acknowledged', 'edge_built'):
            if type(row.get(field)) is not bool:
                errors[f'{loc}/{field}'] = 'Expected a boolean.'
        check = row.get('contradiction_check')
        path = loc + '/contradiction_check'
        if not _record(check, {'scope_supported', 'relation_supported', 'exclusion_conflict', 'result'}, set(), path, errors):
            continue
        scope, relation, exclusion = (check.get(key) for key in ('scope_supported', 'relation_supported', 'exclusion_conflict'))
        if any(type(value) is not bool for value in (scope, relation, exclusion)):
            errors[path] = 'Evidence and exclusion checks must be booleans.'
            continue
        built = row.get('edge_built') is True
        if relation and not scope:
            errors[path] = 'Permanent inclusion/composition requires full scope support.'
        if built != (scope and relation and not exclusion):
            errors[path] = 'The proposed edge outcome contradicts the scope/relation/exclusion checks.'
        if check.get('result') != ('build_edge' if built else 'no_edge'):
            errors[path + '/result'] = 'Result must agree with edge_built.'
        if built != (pair in retained):
            errors[loc + '/edge_built'] = 'Edge check must agree with explicit placement.'
        if not built and existing is not None and pair in existing:
            errors[loc + '/edge_built'] = 'A no-edge check is for an absent candidate; existing edges require explicit withdrawal.'
    return seen


def _validate_cw_used_roots(output, allowed_root_ids, errors):
    if 'used_root_ids' not in output:
        return
    used = _ids(output['used_root_ids'], '/used_root_ids', errors)
    if allowed_root_ids is None:
        return
    if not isinstance(allowed_root_ids, list) or any(not _text(item) for item in allowed_root_ids):
        errors['/used_root_ids'] = 'allowed_root_ids must be a generated array of non-empty catalog root IDs.'
    elif invalid := used - set(allowed_root_ids):
        retained = [key for key in output['used_root_ids'] if key not in invalid]
        errors['/used_root_ids'] = (
            f'{sorted(invalid)!r} 不在冻结的 allowed_root_ids 中。正式对象不一定是根；'
            f'从 used_root_ids 移除这些 ID，其余已选根为 {json.dumps(retained, ensure_ascii=False)}。'
            '只保留实际核验过的根；不要因此改动有效的对象或边端点。')


def _validate_provisional_reuse(output, request, provisional_creates, previous_edge_candidates, allowed_root_ids,
                                errors):
    _record(output, {'decision', 'target_ref', 'reason'}, {'object_ref', 'edge_decisions', 'used_root_ids'}, '', errors)
    _required_text(output, {'target_ref', 'reason'}, '', errors)
    _validate_cw_used_roots(output, allowed_root_ids, errors)
    source = request.get('object_ref') if isinstance(request, Mapping) else None
    if not (_text(source) and source.startswith('new:') and source[4:].strip()
            and request.get('operation') == 'create'):
        errors['/decision'] = 'Only an unresolved create request can reuse an earlier provisional create.'
    if 'object_ref' in output and output['object_ref'] != source:
        errors['/object_ref'] = 'Use the frozen source request object_ref.'
    target = output.get('target_ref')
    if not (_text(target) and target.startswith('new:') and target[4:].strip() and target != source
            and isinstance(provisional_creates, (list, tuple))
            and any(isinstance(row, Mapping) and row.get('object_ref') == target for row in provisional_creates)):
        errors['/target_ref'] = 'Choose a distinct earlier create from provisional_creates.'
    if output.get('edge_decisions', []) != [] or previous_edge_candidates:
        errors['/edge_decisions'] = 'Provisional reuse must not issue an edge verdict or omit earlier edge candidates.'
    if errors:
        raise DualWorkerContractError(errors)
    return {**output, 'object_ref': source}


def _validate_cw_new_nodes(output, target, formal_ids, provisional_creates, errors):
    refs = set()
    reserved = {target}
    names = {output['name'].strip().casefold()} if _text(output.get('name')) else set()
    if _text(source_ref := output.get('object_ref')):
        reserved.add(source_ref)
    if formal_ids is not None:
        reserved.update(formal_ids)
    if isinstance(provisional_creates, (list, tuple)):
        reserved.update(row['object_ref'] for row in provisional_creates
                        if isinstance(row, Mapping) and _text(row.get('object_ref')))
        names.update(row['name'].strip().casefold() for row in provisional_creates
                     if isinstance(row, Mapping) and _text(row.get('name')))
    for i, row in enumerate(_rows(output.get('new_nodes', []), '/new_nodes', errors)):
        loc = f'/new_nodes/{i}'
        fields = {'ref', 'name', 'one_liner', 'scope_hint'}
        if not _record(row, fields, set(), loc, errors):
            continue
        _required_text(row, fields, loc, errors)
        if _text(row.get('name')):
            key = row['name'].strip().casefold()
            if key in names:
                errors[loc + '/name'] = ('中间层与本票或前序对象重名。删除重复声明，不得用前序临时引用建边；'
                                         '确为独立对象时须明确区分名称和范围。')
            names.add(key)
        ref = row.get('ref')
        if not (_text(ref) and ref.startswith('new:') and ref[4:].strip()):
            errors[loc + '/ref'] = 'Expected a non-empty new: reference.'
        elif ref in refs or ref in reserved:
            errors[loc + '/ref'] = 'New intermediate references must be unique and not rebind an existing reference.'
        else:
            refs.add(ref)
    return refs


def validate_cw_output(output: dict, *, existing_edges=None, ticket: TicketContext | Mapping | None = None,
                       request: Mapping | None = None, previous_edge_candidates=(),
                       allowed_root_ids=None, allowed_object_ids=None, provisional_creates=(),
                       catalog_context=None) -> dict:
    """Validate catalog-only output and edge consistency, before any placement write.

    Pass the frozen set of (child_id, parent_id) pairs for physical withdrawals
    and no-edge checks. Request and previous candidates prevent silent loss of
    proposed edges during a revision. Live review may supply the frozen catalog
    for independent name and scope feedback; the caller still owns CAS.
    """
    errors = ValidationIssues()
    if ticket is not None and validate_ticket_context(ticket).worker_role != 'CW':
        errors['/worker_role'] = 'CW output requires a CW ticket.'
    if not isinstance(output, dict):
        raise DualWorkerContractError({'/': 'Expected an object.'})
    if output.get('decision') == 'reuse_provisional':
        return _validate_provisional_reuse(output, request, provisional_creates, previous_edge_candidates,
                                           allowed_root_ids, errors)
    if not _record(output, {'decision', 'reason'}, _CW_FIELDS - {'reason', 'target_ref'}, '', errors):
        raise DualWorkerContractError(errors)
    raw_aliases = output.get('aliases')
    output = canonicalize_cw_aliases(output)
    _required_text(output, {'reason'}, '', errors)
    decision = output.get('decision')
    compact = bool(COMPACT_EDGE_FIELDS & output.keys())
    if compact:
        for kind, fields in _CW_COMPACT_OBJECT_FIELDS:
            if decision == kind:
                allowed = fields | COMPACT_EDGE_FIELDS | LEGACY_EDGE_FIELDS | {
                    'decision', 'object_ref', 'reason', 'used_root_ids'}
                for field in sorted(output.keys() - allowed):
                    errors[f'/{field}'] = f'Field is not allowed for the compact {kind} decision.'
                break
    if compact and isinstance(request, Mapping) and _text(source := request.get('object_ref')):
        if 'object_ref' in output and output['object_ref'] != source:
            errors['/object_ref'] = 'Use the frozen source request object_ref.'
        output = {**output, 'object_ref': source}
    elif (catalog_context is not None and isinstance(request, Mapping) and _text(output.get('object_ref'))
          and output['object_ref'] != request.get('object_ref')):
        errors['/object_ref'] = 'CW object reference must match the source request.'
    if allowed_object_ids is not None:
        if (isinstance(allowed_object_ids, (set, frozenset, list, tuple))
                and all(_text(identity) for identity in allowed_object_ids)):
            allowed_object_ids = set(allowed_object_ids)
            field = 'target_id' if decision == 'merge' else 'object_id' if decision in ('reuse', 'rename') else None
            if field is not None and _text(output.get(field)) and output[field] not in allowed_object_ids:
                errors[f'/{field}'] = 'Choose a frozen formal catalog object ID.'
        else:
            errors['/'] = 'Expected frozen catalog object IDs for scope validation.'
            allowed_object_ids = None
    if decision not in ('create', 'reuse', 'merge', 'rename', 'reject'):
        errors['/decision'] = 'Expected create, reuse, merge, rename, reject or reuse_provisional.'
    elif decision == 'create':
        _required_text(output, {'object_ref', 'name', 'one_liner', 'scope_hint'}, '', errors)
        if compact and _text(output.get('object_ref')) and not (
                output['object_ref'].startswith('new:') and output['object_ref'][4:].strip()):
            errors['/object_ref'] = 'A create requires the frozen new: request reference.'
        if compact and _text(output.get('name')) and isinstance(provisional_creates, (list, tuple)):
            for prior in provisional_creates:
                if (isinstance(prior, Mapping) and _text(prior.get('name')) and _text(prior.get('object_ref'))
                        and prior['object_ref'] != output.get('object_ref')
                        and prior['name'].strip().casefold() == output['name'].strip().casefold()):
                    errors['/name'] = (f"与同组 {prior['object_ref']} 同名。若确为同一对象请用 reuse_provisional "
                                       '和 target_ref；不同对象请明确区分名称和范围。')
                    break
    elif decision == 'reuse':
        _required_text(output, {'object_id'}, '', errors)
    elif decision == 'merge':
        _required_text(output, {'object_ref', 'target_id'}, '', errors)
        if output.get('object_ref') == output.get('target_id'):
            errors['/target_id'] = 'Merge requires a distinct equivalent target object.'
    elif decision == 'rename':
        _required_text(output, {'object_ref', 'object_id', 'new_name'}, '', errors)
        if output.get('object_ref') != output.get('object_id'):
            errors['/object_id'] = 'Rename must preserve its formal object identity.'
    elif decision == 'reject' and request is not None:
        if not _text(output.get('object_ref')) or output.get('object_ref') != request.get('object_ref'):
            errors['/object_ref'] = 'CW reject must echo the frozen request object_ref.'
    for key in ('object_ref', 'object_id', 'target_id', 'name', 'one_liner', 'scope_hint'):
        if key in output:
            _required_text(output, {key}, '', errors)
    if 'aliases' in output:
        _ids(output['aliases'], '/aliases', errors)
    _validate_cw_used_roots(output, allowed_root_ids, errors)
    target = output.get('target_id') if decision == 'merge' else output.get('object_id') or output.get('object_ref')
    if not _text(target):
        target = 'target'
    existing = None if existing_edges is None else set(existing_edges)
    if compact:
        for field in sorted(LEGACY_EDGE_FIELDS & output.keys()):
            errors[f'/{field}'] = 'Do not mix legacy placement fields with edge_decisions.'

        def normalize_pair(pair):
            canonical, = _canonical_catalog_edges({pair}, output, request)
            return canonical

        new_refs = _validate_cw_new_nodes(output, target, allowed_object_ids, provisional_creates, errors)
        if decision == 'reject' and new_refs:
            errors['/new_nodes'] = 'A rejected object decision may not create intermediate nodes.'
        local_refs = new_refs | ({target} if decision == 'create' else set())
        endpoints = allowed_object_ids | local_refs if allowed_object_ids is not None else None
        rows = validate_edge_decisions(output, existing=existing, known_endpoints=endpoints,
                                       normalize_pair=normalize_pair, errors=errors)
        expected = catalog_edge_candidates(output, request) | _canonical_catalog_edges(
            previous_edge_candidates, output, request)
        closed = {(row['child_id'], row['parent_id']) for row in rows.values()}
        if missing := expected - closed:
            errors.setdefault('/edge_decisions', f'Unresolved catalog edge candidates: {sorted(missing)!r}. '
                              'Give one edge_decisions entry for each candidate.')
        if catalog_context is not None:
            validate_create_names({**output, 'aliases': raw_aliases}, catalog_context, errors=errors)
            validate_edge_scopes(output, catalog_context, indexed_rows=rows, errors=errors)
        if errors:
            raise DualWorkerContractError(errors)
        return {**output, 'edge_decisions': list(rows.values())}
    retained, removed = _placement_changes(output.get('placement', {}), target, existing, errors)
    if decision == 'reject' and (retained or removed or output.get('placement')):
        errors['/placement'] = 'A rejected object decision may not mutate the directory.'
    for i, row in enumerate(_rows(output.get('edge_reviews', []), '/edge_reviews', errors)):
        _record(row, {'child_id', 'parent_id', 'relation_type', 'fully_covered', 'exclusion_conflict', 'reason'},
                set(), f'/edge_reviews/{i}', errors)
    # Reuse the existing wire-level edge review invariant (``target`` is its
    # legacy placeholder); additionally compare identities after normalization.
    errors.update(edge_errors(output, require=True))
    withdrawn = set()
    for i, row in enumerate(_rows(output.get('withdrawn_edges', []), '/withdrawn_edges', errors)):
        loc = f'/withdrawn_edges/{i}'
        if not _record(row, {'child_id', 'parent_id', 'reason'}, set(), loc, errors):
            continue
        pair = _edge_key(row, target, loc, errors)
        if pair is None:
            continue
        _required_text(row, {'reason'}, loc, errors)
        if pair in retained or pair in withdrawn:
            errors[loc] = 'A retained edge cannot be withdrawn, and withdrawals must be unique.'
        if existing is None or pair not in existing:
            errors[loc] = 'Withdrawal requires the corresponding existing edge in the frozen snapshot.'
        withdrawn.add(pair)
    if removed != withdrawn:
        errors['/withdrawn_edges'] = 'Every physical edge removal must have exactly one explicit existing-edge withdrawal.'
    checked = _validate_edge_checks(output, target, retained, existing, errors, request)
    _validate_edge_candidates(output, target, retained, withdrawn, checked, errors, request,
                              previous_edge_candidates)
    if errors:
        raise DualWorkerContractError(errors)
    return output


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':')).encode('utf-8')).hexdigest()


def catalog_projection_fingerprint(object_index, edges):
    """Hash exact formal definitions and the independently projected directory edges."""
    projection = {'object_index': object_index, 'edges': edges}
    payload = json.dumps(projection, sort_keys=True, ensure_ascii=False).encode('utf-8')
    return hashlib.sha256(payload).hexdigest()


def catalog_request_fingerprint(request: dict, *, canonical_refs: Mapping[str, str] | None = None) -> str:
    """Hash the atomic request intent, not its mutable evidence or path provenance.

    Use the coordinator's frozen canonical reference mapping to identify the
    same operation across sibling paths. Unresolved new: references are local
    to their source path; spelling alone does not establish object identity.
    Keep each original evidence row separately even when child work is shared.
    """
    errors = {}
    _request_errors(request, '', errors)
    if errors:
        raise DualWorkerContractError(errors)
    intent = {key: value for key, value in request.items() if key not in _REQUEST_EVIDENCE}
    for key in ('object_ref', 'target_ref', 'parent_ref', 'old_parent_ref', 'child_ref'):
        if key not in intent:
            continue
        ref = intent[key]
        if canonical_refs is not None and ref in canonical_refs:
            resolved = canonical_refs[ref]
            if not _text(resolved):
                raise DualWorkerContractError({'/' + key: 'Expected a canonical object reference.'})
            intent[key] = resolved
        elif ref.startswith('new:'):
            intent[key] = {'path_id': request['path_id'], 'temporary_ref': ref}
    return _digest(intent)


def catalog_child_ticket_id(message_id: str, request: dict | str, *,
                            canonical_refs: Mapping[str, str] | None = None) -> str:
    """Derive a deterministic child ID from (message ID, request fingerprint)."""
    if not _text(message_id):
        raise DualWorkerContractError({'/message_id': 'Expected a message ID.'})
    if isinstance(request, str):
        fingerprint = request
        if len(fingerprint) != 64 or any(c not in '0123456789abcdef' for c in fingerprint):
            raise DualWorkerContractError({'/catalog_request_fingerprint': 'Expected a SHA-256 hex digest.'})
    else:
        fingerprint = catalog_request_fingerprint(request, canonical_refs=canonical_refs)
        if request['message_id'] != message_id:
            raise DualWorkerContractError({'/message_id': 'Catalog request belongs to another message.'})
    return 'cw_' + _digest([message_id, fingerprint])
