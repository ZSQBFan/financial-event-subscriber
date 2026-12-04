from __future__ import annotations

from collections import defaultdict

from .output_repair import MISSING, describe_value, pointer, string_list_errors

OBJECT_TAXONOMIES = ('hierarchical', 'hierarchical-full')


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


def load_tagger_index(db, model):
    if getattr(model, 'taxonomy', 'legacy') not in OBJECT_TAXONOMIES:
        from .pipeline import load_index
        return load_index(db)
    from .objects import load_object_index

    return load_object_index(db)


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


def gate_objects(message, payload, index, *, feedback=None, visible_ids=None):
    tags, proposals, errors = [], [], []

    def invalid(parts, reason):
        location = pointer(*parts)
        errors.append(f'{location or "根节点"} {reason}')
        if feedback is not None:
            feedback[location] = reason

    def check_quote(item, path):
        if valid_quote(message, item.get('quote')):
            return True
        value = item.get('quote', MISSING)
        invalid((*path, 'quote'), f'收到 {describe_value(value)}。请从该消息标题或正文原样复制一段非空引文。')
        return False

    if not isinstance(payload, dict):
        invalid((), f'应为 JSON 对象，收到 {describe_value(payload)}。请按 tags/proposals 结构重新输出。')
        return {'tags': tags, 'proposals': proposals}, errors
    if not {'tags', 'proposals'}.intersection(payload):
        invalid(('tags',), '缺少 tags 和 proposals，请补填 tags 数组。仅在没有匹配对象时留空。')
    for key in ('tags', 'proposals'):
        if not isinstance(payload.get(key, []), list):
            invalid((key,), f'应为数组，收到 {describe_value(payload[key])}。请提交对象数组。')
    if errors:
        return {'tags': tags, 'proposals': proposals}, errors
    by_id = {obj['id']: obj for obj in index}

    seen = set()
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
        quote_ok = check_quote(item, path)
        if not valid_id or not quote_ok:
            continue
        if identity in seen:
            continue
        entry = {'object_id': identity, 'name': obj['name'], 'kind': 'object', 'quote': item['quote'],
                 'why': item.get('why') if isinstance(item.get('why'), str) else ''}
        tags.append(entry)
        seen.add(identity)
    proposed = set()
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
        check_quote(item, path)
        if len(errors) != errors_before:
            continue
        name = name.strip()
        if name in proposed:
            continue
        why = item.get('why') if isinstance(item.get('why'), str) else ''
        entry = {'name': name, 'kind': 'object', 'quote': item['quote'], 'source': 'model',
                 'scope_hint': scope.strip(), 'why': f'{why}\nProposed scope: {scope.strip()}'.strip()}
        parents = item.get('suggested_parent_ids', [])
        if isinstance(parents, list):
            entry['suggested_parent_ids'] = list(dict.fromkeys(value for value in parents
                                                               if isinstance(value, str) and value in by_id))
        proposals.append(entry)
        proposed.add(name)
    return {'tags': tags, 'proposals': proposals}, errors
