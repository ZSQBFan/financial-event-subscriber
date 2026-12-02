from __future__ import annotations

from collections import defaultdict

from .output_repair import pointer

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
        values = args.get(keys[name])
        if (not isinstance(values, list) or not 1 <= len(values) <= 12
                or any(not isinstance(value, str) or not value.strip() for value in values)):
            return {'error': f'{keys[name]} must contain 1–12 nonempty strings'}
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
        errors.append(reason)
        if feedback is not None:
            feedback[pointer(*parts)] = reason

    if not isinstance(payload, dict):
        return {'tags': tags, 'proposals': proposals}, ['invalid object output schema']
    if not {'tags', 'proposals'}.intersection(payload):
        invalid(('tags',), 'Provide a tags array (empty only if no object applies).')
    for key in ('tags', 'proposals'):
        if not isinstance(payload.get(key, []), list):
            invalid((key,), f'{key} must be an array')
    if errors:
        return {'tags': tags, 'proposals': proposals}, errors
    by_id = {obj['id']: obj for obj in index}

    seen = set()
    for i, item in enumerate(payload.get('tags', [])):
        path = ('tags', i)
        if not isinstance(item, dict):
            invalid(path, 'A tag entry must be an object.')
            continue
        identity = item.get('object_id')
        obj = by_id.get(identity) if isinstance(identity, str) else None
        valid_id = obj and obj['assignable'] and (visible_ids is None or identity in visible_ids)
        quote_ok = valid_quote(message, item.get('quote'))
        if not valid_id:
            invalid((*path, 'object_id'), f'{identity!r} must be an assignable=true ID shown in this directory snapshot '
                    'whose scope matches the original evidence; never substitute a merely similar object.')
        if not quote_ok:
            invalid((*path, 'quote'), 'Use a verbatim quote from the original title or body.')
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
            invalid(path, 'A proposal entry must be an object.')
            continue
        # Compare using the proposal's scope in review. A name match alone does not approve an attachment.
        name, scope = item.get('name'), item.get('scope_hint')
        errors_before = len(errors)
        for field, value in (('name', name), ('scope_hint', scope)):
            if not isinstance(value, str) or not value.strip():
                invalid((*path, field), f'Provide a nonblank proposal {field}.')
        if not valid_quote(message, item.get('quote')):
            invalid((*path, 'quote'), 'Use a verbatim quote from the original title or body.')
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
