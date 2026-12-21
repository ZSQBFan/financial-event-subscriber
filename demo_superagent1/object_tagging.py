from __future__ import annotations

from collections import defaultdict
import re
from .config import OBJECT_TAXONOMIES as OBJECT_TAXONOMIES
from .db import stable_id
from .output_repair import MISSING, describe_value, pointer, string_list_errors
from .quotes import find_quote


def _tool(name, description, argument):
    return {'type': 'function', 'function': {
        'name': name, 'description': description,
        'parameters': {'type': 'object', 'additionalProperties': False, 'required': [argument],
                       'properties': {argument: {'type': 'array', 'minItems': 1, 'maxItems': 12,
                                                 'items': {'type': 'string'}}}},
    }}


DIRECTORY_TOOLS = [
    _tool('object_children', 'Read one level of children for several known parent IDs.', 'parent_ids'),
    _tool('object_lookup', 'Find objects anywhere by specific names or aliases.', 'queries'),
]


def _entry(obj):
    return {key: obj[key] for key in ('id', 'name', 'scope_hint', 'assignable', 'has_children')}


class DirectoryView:
    def __init__(self, index):
        self.by_id = {obj['id']: obj for obj in index}
        self.children = defaultdict(list)
        for obj in index:
            for parent_id in obj['parents']:
                self.children[parent_id].append(_entry(obj))

    def roots(self):
        return [_entry(obj) for obj in self.by_id.values() if not obj['parents']]

    def full(self):
        return [{**_entry(obj), 'parents': obj['parents'], 'aliases': obj['aliases']}
                for obj in self.by_id.values()]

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
        return {'children': {value: self.children.get(value, []) for value in dict.fromkeys(values)
                             if value in self.by_id},
                'unknown_ids': list(dict.fromkeys(value for value in values if value not in self.by_id))}

    def lookup(self, query):
        query = query.strip().casefold()
        matches = []
        for obj in self.by_id.values():
            names = [text.casefold() for text in (obj['name'], *obj['aliases'])]
            if any(query in text for text in names):
                matches.append((query not in names, obj['name'], _entry(obj)))
        return [entry for _, _, entry in sorted(matches, key=lambda item: item[:2])[:12]]


def valid_quote(message, quote):
    return isinstance(quote, str) and bool(quote.strip()) and any(quote in message.get(f, '') for f in ('title', 'body'))


def gate_objects(message, payload, index, *, feedback=None, visible_ids=None, repair_issues=None):
    tags, proposals, paths, errors = [], [], [], []

    def invalid(parts, reason, *, kind='fields', paths=None, remove=()):
        location = pointer(*parts)
        errors.append(f'{location or "根节点"} {reason}')
        if feedback is not None:
            feedback[location] = reason
        if repair_issues is not None:
            repair_issues[location] = {'kind': kind, 'paths': [location] if paths is None else paths,
                                       'remove': list(remove)}

    def check_quote(item, path):
        if (quote := find_quote(message, item.get('quote'))) is not None:
            return quote
        value = item.get('quote', MISSING)
        invalid((*path, 'quote'), f'收到 {describe_value(value)}。请从该消息标题或正文原样复制一段非空引文。')
        return None

    if not isinstance(payload, dict):
        invalid((), f'应为 JSON 对象，收到 {describe_value(payload)}。请按 tags/proposals 结构重新输出。', kind='structure')
        return {'tags': tags, 'proposals': proposals}, errors
    has_paths = 'paths' in payload
    if not {'tags', 'proposals', 'paths'}.intersection(payload):
        invalid(('tags',), '缺少 tags、proposals 和 paths，请补填数组。仅在没有匹配对象时留空。')
    for key in ('tags', 'proposals', 'paths'):
        if key not in payload:
            continue
        if not isinstance(payload.get(key, []), list):
            invalid((key,), f'应为数组，收到 {describe_value(payload[key])}。请提交对象数组。', kind='structure')
    if errors:
        result = {'tags': tags, 'proposals': proposals}
        if has_paths:
            result['paths'] = paths
        return result, errors
    by_id = {obj['id']: obj for obj in index}

    def path_id(item):
        identity = []
        for node in item['nodes']:
            identity.append((node.get('object_id'), node.get('name'), node.get('scope_hint'), node.get('quote')))
        return stable_id('path', message.get('id', ''), identity)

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
        why = item.get('why')
        if not isinstance(why, str) or not why.strip():
            invalid((*location, 'why'), f'应为非空字符串，收到 {describe_value(why)}。请填写原文路径理由。')
            return None
        nodes = item.get('nodes')
        if not isinstance(nodes, list) or not nodes:
            invalid((*location, 'nodes'), f'应为非空数组，收到 {describe_value(nodes)}。请填写有序路径节点。', kind='structure')
            return None
        normalized = []
        seen = {}
        valid = True
        for position, node in enumerate(nodes):
            node_location = (*location, 'nodes', position)
            if not isinstance(node, dict):
                invalid(node_location, f'应为路径节点对象，收到 {describe_value(node)}。请填写 object_id 和 quote，'
                        '或新节点 name、scope_hint 和 quote。', kind='structure')
                valid = False
                continue
            quote = check_quote(node, node_location)
            identity = node.get('object_id')
            obj = None
            if identity is not None:
                obj = valid_existing(node, node_location)
                if obj is None:
                    valid = False
                    continue
                identity = obj['id']
                name = obj['name']
                scope = obj.get('scope_hint', '')
            else:
                name, scope = node.get('name'), node.get('scope_hint')
                for field, value in (('name', name), ('scope_hint', scope)):
                    if not isinstance(value, str) or not value.strip():
                        invalid((*node_location, field),
                                f'应为非空字符串，收到 {describe_value(value)}。请填写对象范围。')
                        valid = False
                name = name.strip() if isinstance(name, str) else ''
                scope = scope.strip() if isinstance(scope, str) else ''
            if quote is None:
                valid = False
            key = identity if identity is not None else ('new', name.casefold(), scope.casefold())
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
                valid = False
            else:
                seen[key] = position
            if valid and quote is not None:
                row = {'name': name, 'quote': quote, 'scope_hint': scope}
                if identity is not None:
                    row['object_id'] = identity
                normalized.append(row)
        if not valid or len(normalized) != len(nodes):
            return None
        return {'path_id': path_id(item), 'why': why.strip(), 'nodes': normalized}

    normalized_paths = []
    source_locations = {}
    for i, item in enumerate(payload.get('paths', [])):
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
    for i, item in enumerate(payload.get('tags', [])):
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
            continue
        if identity in seen:
            continue
        why = item.get('why') if isinstance(item.get('why'), str) else ''
        if obj.get('parents'):
            singleton = {
                'path_id': stable_id('path', message.get('id', ''),
                                     [(identity, obj['name'], obj.get('scope_hint', ''), quote)]),
                'why': why or 'Article evidence for this object.',
                'nodes': [{'object_id': identity, 'name': obj['name'],
                           'scope_hint': obj.get('scope_hint', ''), 'quote': quote}],
            }
            proposals.append({'name': obj['name'], 'kind': 'object', 'quote': quote,
                              'source': 'model', 'scope_hint': obj.get('scope_hint', ''),
                              'why': singleton['why'], 'path': singleton})
            seen.add(identity)
            continue
        entry = {'object_id': identity, 'name': obj['name'], 'kind': 'object', 'quote': quote,
                 'why': why}
        tags.append(entry)
        seen.add(identity)
    proposed = {item['name'].casefold() for item in proposals}
    for i, item in enumerate(payload.get('proposals', [])):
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
            continue
        name = name.strip()
        if name in proposed:
            continue
        why = item.get('why') if isinstance(item.get('why'), str) else ''
        entry = {'name': name, 'kind': 'object', 'quote': quote, 'source': 'model',
                 'scope_hint': scope.strip(), 'why': f'{why}\nProposed scope: {scope.strip()}'.strip()}
        parents = item.get('suggested_parent_ids', [])
        if isinstance(parents, list):
            entry['suggested_parent_ids'] = list(dict.fromkeys(value for value in parents
                                                               if isinstance(value, str) and value in by_id
                                                               and (visible_ids is None or value in visible_ids)))
        proposals.append(entry)
        proposed.add(name)
    result = {'tags': tags, 'proposals': proposals}
    if has_paths:
        result['paths'] = paths
    return result, errors
