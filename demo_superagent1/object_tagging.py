from __future__ import annotations

from collections import defaultdict
import re
from .config import OBJECT_TAXONOMIES as OBJECT_TAXONOMIES
from .db import stable_id
from .output_repair import MISSING, describe_value, pointer, string_list_errors
from .quotes import find_quote


CATALOG_REFERENCE_FIELDS = ('object_ref', 'target_ref', 'parent_ref', 'old_parent_ref', 'child_ref')


def _tool(name, description, argument):
    return {'type': 'function', 'function': {
        'name': name, 'description': description,
        'parameters': {'type': 'object', 'additionalProperties': False, 'required': [argument],
                       'properties': {argument: {'type': 'array', 'minItems': 1, 'maxItems': 12,
                                                 'items': {'type': 'string'}}}},
    }}


DIRECTORY_TOOLS = [
    _tool('object_children', 'Read complete directory details for one level of children of known parents.', 'parent_ids'),
    _tool('object_lookup', 'Find objects by names or aliases and read their complete directory details.', 'queries'),
]


def _entry(obj):
    return {key: obj[key] for key in ('id', 'name', 'scope_hint', 'assignable', 'has_children')}


def _detail(obj):
    row = {**_entry(obj), 'parents': list(obj['parents']), 'aliases': list(obj['aliases'])}
    if 'one_liner' in obj:
        row['one_liner'] = obj['one_liner']
    return row


class DirectoryView:
    def __init__(self, index):
        self.by_id = {obj['id']: obj for obj in index}
        self.children = defaultdict(list)
        for obj in index:
            for parent_id in obj['parents']:
                self.children[parent_id].append(obj)

    def roots(self):
        return [_detail(obj) for obj in self.by_id.values() if not obj['parents']]

    def full(self):
        return [_detail(obj) for obj in self.by_id.values()]

    def invoke(self, name, args):
        keys = {'object_children': 'parent_ids', 'object_lookup': 'queries'}
        if name not in keys:
            return {'error': f'unknown directory tool: {name}'}
        key = keys[name]
        values = args.get(key, MISSING)
        if errors := string_list_errors(key, values, 12):
            return {'error': '。'.join(errors)}
        if name == 'object_lookup':
            return {'matches': {value: self.lookup(value) for value in dict.fromkeys(values)}}
        return {'children': {value: [_detail(obj) for obj in self.children.get(value, [])]
                             for value in dict.fromkeys(values) if value in self.by_id},
                'unknown_ids': list(dict.fromkeys(value for value in values if value not in self.by_id))}

    def lookup(self, query):
        query = query.strip().casefold()
        matches = []
        for obj in self.by_id.values():
            names = [text.casefold() for text in (obj['name'], *obj['aliases'])]
            if any(query in text for text in names):
                matches.append((query not in names, obj['name'], obj))
        return [_detail(obj) for _, _, obj in sorted(matches, key=lambda item: item[:2])[:12]]


def valid_quote(message, quote):
    return isinstance(quote, str) and bool(quote.strip()) and any(quote in message.get(f, '') for f in ('title', 'body'))


def gate_objects(message, payload, index, *, feedback=None, visible_ids=None, repair_issues=None):
    from .flow.cw_routing import _CATALOG_INTENT_FIELDS
    from .flow.dual_worker import (
        DualWorkerContractError, _REQUEST_FIELDS, _request_errors, _required_text, catalog_request_fingerprint,
    )
    from .flow.validation import ValidationIssues

    tags, proposals, paths, errors = [], [], [], ValidationIssues()

    def invalid(parts, reason, *, kind='fields', paths=None, remove=()):
        location = pointer(*parts)
        if location in errors:
            return
        errors[location] = f'{location or "根节点"} {reason}'
        if feedback is not None:
            feedback.setdefault(location, reason)
        if repair_issues is not None:
            repair_issues.setdefault(location, {'kind': kind, 'paths': [location] if paths is None else paths,
                                                'remove': list(remove)})

    def check_quote(item, path):
        if (quote := find_quote(message, item.get('quote'))) is not None:
            return quote
        value = item.get('quote', MISSING)
        invalid((*path, 'quote'), f'收到 {describe_value(value)}。请从该消息标题或正文原样复制一段非空引文。')
        return None

    if not isinstance(payload, dict):
        invalid((), f'应为 JSON 对象，收到 {describe_value(payload)}。请按 tags/proposals 结构重新输出。', kind='structure')
        return {'tags': tags, 'proposals': proposals}, list(errors.values())
    has_paths = 'paths' in payload
    if not {'tags', 'proposals', 'paths'}.intersection(payload):
        invalid(('tags',), '缺少 tags、proposals 和 paths，请补填数组。仅在没有匹配对象时留空。')
    arrays = {}
    for key in ('tags', 'proposals', 'paths'):
        if key not in payload:
            continue
        if not isinstance(payload[key], list):
            invalid((key,), f'应为数组，收到 {describe_value(payload[key])}。请提交对象数组。', kind='structure')
        else:
            arrays[key] = payload[key]
    invalid_envelope = bool(errors)
    by_id = {obj['id']: obj for obj in index}

    def path_id(item):
        identity = []
        for node in item['nodes']:
            identity.append((node.get('object_id'), node.get('name'), node.get('scope_hint'), node.get('quote')))
        return stable_id('path', message.get('id', ''), identity)

    def has_intent(row):
        return any(field in row for field in _CATALOG_INTENT_FIELDS)

    def normalize_catalog(pid, origins, *, legacy_parents=False):
        # Only explicitly requested operations cross the gate. Neither path
        # adjacency nor an existing node's catalog edges generate requests.
        if not any(has_intent(raw) for raw, _, _, _ in origins):
            return
        source = message.get('id')
        provenance = {'message_id': source, 'source': source}
        if pid is not None:
            provenance['path_id'] = pid
        seen_requests = {}
        refs = set()
        refs_complete = pid is not None
        for raw, _, _, _ in origins:
            if 'catalog_requests' not in raw:
                continue
            requests = raw.get('catalog_requests')
            if not isinstance(requests, list):
                refs_complete = False
                continue
            for row in requests:
                operation = row.get('operation') if isinstance(row, dict) else None
                if not isinstance(operation, str) or operation not in _REQUEST_FIELDS:
                    refs_complete = False
                    continue
                if operation == 'create':
                    ref = row.get('object_ref')
                    if not isinstance(ref, str) or not ref.strip():
                        refs_complete = False
                    elif ref.startswith('new:'):
                        refs.add(ref)

        def check_provenance(row, location):
            mismatched = set()
            for key, expected in provenance.items():
                if key in row and row[key] != expected:
                    invalid((*location, key), '必须与当前消息及程序生成的当前路径一致，可省略以由程序绑定。',
                            remove=[pointer(*location, key)])
                    mismatched.add(key)
            return mismatched

        def visible(ref):
            return isinstance(ref, str) and ref in by_id and (visible_ids is None or ref in visible_ids)

        for raw, clean, location, identity in origins:
            for field in _CATALOG_INTENT_FIELDS:
                if field in raw and field not in ('catalog_requests', 'suggested_parent_ids'):
                    invalid((*location, field), '请移除此字段；以 catalog_requests 明确表达独立目录请求。',
                            paths=[], remove=[pointer(*location, field)])

            if not legacy_parents or 'catalog_requests' in raw:
                check_provenance(raw, location)

            if 'suggested_parent_ids' in raw and not legacy_parents:
                parents = raw['suggested_parent_ids']
                at = (*location, 'suggested_parent_ids')
                if not isinstance(parents, list):
                    invalid(at, '应为本轮已展示的目录父级 ID 数组。', kind='structure', remove=[pointer(*at)])
                else:
                    safe_parents = []
                    for i, ref in enumerate(parents):
                        if not visible(ref) or ref == identity:
                            invalid((*at, i), '应为本轮已展示的其他目录对象 ID。', remove=[pointer(*at, i)])
                        elif ref not in safe_parents:
                            safe_parents.append(ref)
                    clean['suggested_parent_ids'] = safe_parents

            if 'catalog_requests' not in raw:
                continue
            requests = raw['catalog_requests']
            at = (*location, 'catalog_requests')
            if not isinstance(requests, list):
                invalid(at, '应为独立目录请求的数组。', kind='structure', remove=[pointer(*at)])
                continue
            clean['catalog_requests'] = []
            for i, row in enumerate(requests):
                item = (*at, i)
                if not isinstance(row, dict):
                    invalid(item, '应为一个独立目录请求对象。', kind='structure', remove=[pointer(*item)])
                    continue
                before = len(errors)
                mismatched = check_provenance(row, item)
                quote = row.get('quote')
                matched_quote = find_quote(message, quote)
                if matched_quote is None or matched_quote != quote:
                    invalid((*item, 'quote'), '请原样复制当前消息标题或正文单个字段内的连续引文。')
                    mismatched.add('quote')
                request = {**row, **provenance}
                fingerprint = None
                request_errors = ValidationIssues()
                if pid is None:
                    # The field contract is independent of path binding. Do
                    # not compare or fingerprint a path ID that may change.
                    _request_errors(request, '', request_errors)
                    request_errors.pop('/path_id', None)
                else:
                    try:
                        fingerprint = catalog_request_fingerprint(request)
                    except DualWorkerContractError as exc:
                        request_errors.merge(exc.feedback)
                if '/operation' in request_errors:
                    _required_text(request, ('object_ref', 'reason'), '', request_errors)
                for field, reason in sorted(request_errors.items()):
                    field = field.removeprefix('/')
                    loc = (*item, field)
                    if field not in mismatched:
                        invalid(loc, reason, remove=[pointer(*loc)] if reason == 'Field is not allowed here.' else ())
                for field in CATALOG_REFERENCE_FIELDS:
                    # An unrecognized operation does not tell us which
                    # endpoints are in scope. Other errors do not hide a
                    # separately checkable, well-formed reference.
                    if request_errors.under('/' + field) or (field != 'object_ref' and '/operation' in request_errors):
                        continue
                    ref = request.get(field)
                    if not isinstance(ref, str) or not ref.strip() or visible(ref):
                        continue
                    if not ref.startswith('new:') or (refs_complete and ref not in refs):
                        invalid((*item, field), '请填写本轮已展示的目录对象 ID，或当前路径中明确创建的临时引用。')
                if fingerprint is None or len(errors) != before:
                    continue
                prior = seen_requests.setdefault(fingerprint, request)
                if prior != request:
                    invalid(item, '同一路径中的重复目录操作具有不同证据；请保留一条。',
                            kind='structure', paths=[], remove=[pointer(*item)])
                    continue
                clean['catalog_requests'].append(request)

    def valid_existing(node, location):
        identity = node.get('object_id')
        obj = by_id.get(identity) if isinstance(identity, str) else None
        if not obj or not obj.get('assignable') or (visible_ids is not None and identity not in visible_ids):
            reason = ('该对象是目录分组' if obj and not obj.get('assignable') else
                      '该 ID 未在本轮目录结果中展示' if obj else '缺少有效的对象 ID')
            base = pointer(*location)
            invalid((*location, 'object_id'), f'{base}/object_id 收到 {describe_value(identity)}，{reason}。'
                    '期望本轮成功目录查询已展示的 assignable=true 对象 ID；可调用 object_children 或 '
                    'object_lookup 后替换 object_id，或移除 object_id 并填写有原文依据的新节点 name、scope_hint。',
                    kind='identity', paths=[base + '/' + field for field in ('object_id', 'name', 'scope_hint')],
                    remove=[base + '/object_id'])
            return None
        return obj

    def normalize_path(item, location):
        if not isinstance(item, dict):
            invalid(location, f'应为路径对象，收到 {describe_value(item)}。请填写 why 和 nodes。', kind='structure')
            return None
        before = len(errors)
        why = item.get('why')
        if not isinstance(why, str) or not why.strip():
            invalid((*location, 'why'), f'应为非空字符串，收到 {describe_value(why)}。请填写原文路径理由。')
        nodes = item.get('nodes')
        if not isinstance(nodes, list) or not nodes:
            invalid((*location, 'nodes'), f'应为非空数组，收到 {describe_value(nodes)}。请填写有序路径节点。', kind='structure')
            nodes = []
        normalized, node_origins = [], []
        seen = {}
        terminal_identity = None
        for position, node in enumerate(nodes):
            node_location = (*location, 'nodes', position)
            if not isinstance(node, dict):
                invalid(node_location, f'应为路径节点对象，收到 {describe_value(node)}。请填写 object_id 和 quote，'
                        '或新节点 name、scope_hint 和 quote。', kind='structure')
                continue
            node_before = len(errors)
            row = {}
            quote = check_quote(node, node_location)
            identity = node.get('object_id')
            if identity is not None:
                obj = valid_existing(node, node_location)
                if obj is None:
                    node_origins.append((node, row, node_location, None))
                    continue
                identity = obj['id']
                name = obj['name']
                scope = obj.get('scope_hint', '')
                key = identity
            else:
                name, scope = node.get('name'), node.get('scope_hint')
                for field, value in (('name', name), ('scope_hint', scope)):
                    if not isinstance(value, str) or not value.strip():
                        invalid((*node_location, field),
                                f'应为非空字符串，收到 {describe_value(value)}。请填写对象范围。')
                name = name.strip() if isinstance(name, str) else ''
                scope = scope.strip() if isinstance(scope, str) else ''
                key = ('new', name.casefold(), scope.casefold()) if name and scope else None
            node_origins.append((node, row, node_location, identity))
            if position == len(nodes) - 1:
                terminal_identity = identity
            if key in seen:
                base = pointer(*node_location)
                field = 'object_id' if identity is not None else 'name'
                previous = pointer(*location, 'nodes', seen[key])
                invalid((*node_location, field),
                        f'{base}/{field} 收到 {describe_value(node.get(field))}，与 {previous} 重复。'
                        '期望同一条路径中的节点身份互异；可调用 object_children/object_lookup 核对真正子节点并'
                        '替换 object_id，或移除 object_id 后填写新节点 name、scope_hint；确为冗余时仅删除这一节点，保留首次节点。',
                        kind='structure', paths=[base + '/' + value for value in ('object_id', 'name', 'scope_hint')],
                        remove=[base, *(base + '/' + field for field in
                                        ('object_id', 'name', 'scope_hint') if field in node)])
            elif key is not None:
                seen[key] = position
            if len(errors) == node_before:
                row.update(name=name, quote=quote, scope_hint=scope)
                if identity is not None:
                    row['object_id'] = identity
                normalized.append(row)
        pid = path_id(item) if nodes and len(normalized) == len(nodes) else None
        clean = {'path_id': pid, 'why': why.strip() if isinstance(why, str) else why, 'nodes': normalized}
        normalize_catalog(pid, [(item, clean, location, terminal_identity), *node_origins])
        return clean if len(errors) == before else None

    for field in _CATALOG_INTENT_FIELDS:
        if field in payload:
            invalid((field,), '目录请求须放在相应路径或节点内，不使用顶层字段。',
                    paths=[], remove=[pointer(field)])

    normalized_paths = []
    source_locations = {}
    for i, item in enumerate(arrays.get('paths', [])):
        normalized = normalize_path(item, ('paths', i))
        if normalized is None:
            continue
        normalized_paths.append(normalized)
        source_locations[id(normalized)] = ('paths', i)

    def is_direct(path):
        nodes = path['nodes']
        if any('object_id' not in node for node in nodes):
            return False
        first = by_id[nodes[0]['object_id']]
        if first.get('parents', []) != []:
            return False
        return all(previous['object_id'] in by_id[current['object_id']].get('parents', [])
                   for previous, current in zip(nodes, nodes[1:]))

    direct_candidates = {id(path): is_direct(path) for path in normalized_paths}
    # A root can have multiple legitimate facts. Only request a correction if
    # the rationale explicitly claims a distinct component but names no child.
    singletons = defaultdict(set)
    for path in normalized_paths:
        if direct_candidates[id(path)] and len(path['nodes']) == 1:
            node = path['nodes'][0]
            singletons[node['object_id']].add(node['quote'])
    seen_path_ids = {}
    for path in normalized_paths:
        if path['path_id'] in seen_path_ids:
            location = source_locations[id(path)]
            here, first = pointer(*location), seen_path_ids[path['path_id']]
            invalid(location, f'{here} 收到路径 ID {path["path_id"]!r}，与 {first} 重复。'
                    '期望每条路径结构唯一；请仅删除这一重复路径，保留首次路径及其他链。',
                    kind='structure', paths=[], remove=[here])
            continue
        seen_path_ids[path['path_id']] = pointer(*source_locations[id(path)])
        if direct_candidates[id(path)]:
            node = path['nodes'][0]
            if (len(path['nodes']) == 1 and len(singletons[node['object_id']]) > 1
                    and re.search(r'(?:独立|单独)分项|分项(?:的)?(?:单独|独立)数据|\b(?:separate|independent) component\b',
                                  path['why'], re.I)):
                location = (*source_locations[id(path)], 'nodes')
                invalid(location, f'理由声称有独立分项，但与其他引文一样仅给出根对象 {node["name"]!r}。'
                        '请核对原文和子级，保留有据的根节点，追加已有子级 ID 或有引文的新分项；'
                        '若只是同一指标的另一条事实，则仅纠正理由，不增造分项。',
                        kind='structure', paths=[pointer(*location), pointer(*source_locations[id(path)], 'why')])
                continue
            paths.append(path)
            for node in path['nodes']:
                tags.append({'object_id': node['object_id'], 'name': node['name'], 'kind': 'object',
                             'quote': node['quote'], 'why': path['why']})
            continue
        terminal = path['nodes'][-1]
        proposal = {'name': terminal['name'], 'kind': 'object', 'quote': terminal['quote'],
                    'source': 'model', 'scope_hint': terminal.get('scope_hint', ''),
                    'why': path['why'], 'path': path}
        proposals.append(proposal)

    # Keep old singleton output available for independent facts in a paths response.
    seen_tag_ids = {tag['object_id'] for tag in tags}
    seen = set(seen_tag_ids)
    for i, item in enumerate(arrays.get('tags', [])):
        path = ('tags', i)
        if not isinstance(item, dict):
            invalid(path, f'应为标签对象，收到 {describe_value(item)}。请填写 object_id 和逐字 quote。')
            continue
        identity = item.get('object_id')
        obj = by_id.get(identity) if isinstance(identity, str) else None
        valid_id = obj and obj['assignable'] and (visible_ids is None or identity in visible_ids)
        if not valid_id:
            reason = ('该对象是目录分组' if obj and not obj['assignable'] else
                      '该 ID 未在本轮目录结果中展示' if obj else '缺少有效的对象 ID')
            invalid((*path, 'object_id'), f'收到 {describe_value(item.get("object_id", MISSING))}，{reason}。'
                    '请从本轮已展示的目录结果中选择 assignable=true 且符合原文范围的对象 ID。')
        quote = check_quote(item, path)
        if not valid_id or quote is None:
            normalize_catalog(None, [(item, {}, path, identity if valid_id else None)])
            continue
        why = item.get('why') if isinstance(item.get('why'), str) else ''
        explicit = has_intent(item)
        if identity in seen and not explicit:
            continue
        if obj.get('parents') or explicit:
            node = {'object_id': identity, 'name': obj['name'], 'scope_hint': obj.get('scope_hint', ''), 'quote': quote}
            singleton = {'why': why or 'Article evidence for this object.', 'nodes': [node]}
            singleton['path_id'] = path_id(singleton)
            if explicit:
                accepted = [*paths, *(proposal['path'] for proposal in proposals if 'path' in proposal)]
                singleton = next((candidate for candidate in accepted if len(candidate['nodes']) == 1 and
                                  all(candidate['nodes'][0].get(key) == value for key, value in node.items())),
                                 singleton)
            proposal = {'name': obj['name'], 'kind': 'object', 'quote': quote,
                        'source': 'model', 'scope_hint': obj.get('scope_hint', ''),
                        'why': singleton['why'], 'path': singleton}
            before = len(errors)
            normalize_catalog(singleton['path_id'], [(item, proposal, path, identity)])
            if len(errors) != before:
                continue
            proposals.append(proposal)
            seen.add(identity)
            continue
        entry = {'object_id': identity, 'name': obj['name'], 'kind': 'object', 'quote': quote,
                 'why': why}
        tags.append(entry)
        seen.add(identity)
    proposed = {item['name'].casefold() for item in proposals}
    for i, item in enumerate(arrays.get('proposals', [])):
        path = ('proposals', i)
        if not isinstance(item, dict):
            invalid(path, f'应为提案对象，收到 {describe_value(item)}。请填写 name、scope_hint 和逐字 quote。')
            continue
        # Compare using the proposal's scope in review. A name match alone does not approve an attachment.
        name, scope = item.get('name'), item.get('scope_hint')
        errors_before = len(errors)
        for field, value in (('name', name), ('scope_hint', scope)):
            if not isinstance(value, str) or not value.strip():
                expected = '对象名称' if field == 'name' else '对象范围'
                invalid((*path, field), f'应为非空字符串，收到 {describe_value(item.get(field, MISSING))}。请填写{expected}。')
        quote = check_quote(item, path)
        if len(errors) != errors_before:
            normalize_catalog(None, [(item, {}, path, None)], legacy_parents=True)
            continue
        name = name.strip()
        if name in proposed and not any(field in item for field in _CATALOG_INTENT_FIELDS
                                        if field != 'suggested_parent_ids'):
            continue
        why = item.get('why') if isinstance(item.get('why'), str) else ''
        entry = {'name': name, 'kind': 'object', 'quote': quote, 'source': 'model',
                 'scope_hint': scope.strip(), 'why': f'{why}\nProposed scope: {scope.strip()}'.strip()}
        parents = item.get('suggested_parent_ids', [])
        if isinstance(parents, list):
            entry['suggested_parent_ids'] = list(dict.fromkeys(value for value in parents
                                                                if isinstance(value, str) and value in by_id
                                                                and (visible_ids is None or value in visible_ids)))
        before = len(errors)
        normalize_catalog(path_id({'nodes': [entry]}), [(item, entry, path, None)], legacy_parents=True)
        if len(errors) != before:
            continue
        proposals.append(entry)
        proposed.add(name)
    # Malformed envelopes never produce a usable draft, even though their
    # well-shaped sibling arrays still contribute repair diagnostics.
    result = {'tags': [] if invalid_envelope else tags, 'proposals': [] if invalid_envelope else proposals}
    if has_paths:
        result['paths'] = [] if invalid_envelope else paths
    return result, list(errors.values())
