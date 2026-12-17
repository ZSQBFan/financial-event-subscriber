"""Snapshot-local Worker catalogue views and replayable read dependencies."""
from __future__ import annotations

from copy import deepcopy

from ..output_repair import string_list_errors
from .ledger import _payload_fingerprint
from .review_changes import catalog_lookup
from .review_trees import DirectoryTrees, ticket_roots


CATALOG_TOOLS = [
    {'type': 'function', 'function': {
        'name': name, 'description': description,
        'parameters': {'type': 'object', 'additionalProperties': False, 'required': [argument],
                       'properties': {argument: {'type': 'array', 'minItems': 1, 'maxItems': 8,
                                                 'items': {'type': 'string'}}}},
    }} for name, description, argument in (
        ('review_catalog', 'Find exact IDs, canonical names or aliases across all trees; returns full details.', 'queries'),
        ('object_lookup', 'Find canonical names or aliases by substring across all trees; returns full details.', 'queries'),
        ('object_children', 'Read full details of direct children of known object IDs.', 'parent_ids'),
        ('object_details', 'Read full details of object IDs, including nonassignable navigation groups.', 'object_ids'),
    )
]


def _norm(value):
    return value.strip().casefold()


class ScopedReviewIndex(list):
    """A list-compatible visible view; full rows never serialize with the list."""

    def __init__(self, db, detail, catalog, canonical_tags=None):
        self.catalog = deepcopy(catalog)
        self.trees = DirectoryTrees(self.catalog)
        self.roots = set(ticket_roots(db, detail, self.trees))
        self.node_reads = set(self.roots)
        self.queries = []
        self.candidate_names = set()
        self.canonical_tags = canonical_tags or {}
        self.inspection_targets = {}
        self._tree_signatures = {}
        roots = [row for row in self.catalog if not row['parents']]
        visible = self.trees.descendants(self.roots) | {row['id'] for row in roots}
        super().__init__(deepcopy([row for row in self.catalog if row['id'] in visible]))
        self.root_objects = deepcopy(roots)
        self.other_root_children = {
            row['id']: [{key: child[key] for key in ('id', 'name', 'has_children')}
                        for identity in sorted(self.trees.children.get(row['id'], ()))
                        for child in [self.trees.nodes[identity]]]
            for row in roots if row['id'] not in self.roots
        }

    def context(self):
        self.read_nodes(row['object']['id'] for row in self.inspection_targets.values())
        return {'full_tag_index': [row for row in self if row['parents']], 'root_objects': self.root_objects,
                'related_root_ids': sorted(self.roots), 'other_root_children': self.other_root_children,
                'inspection_targets': list(self.inspection_targets.values())}

    def read_nodes(self, ids):
        self.node_reads.update(identity for identity in ids if isinstance(identity, str))
        self.roots.update(self.trees.roots_for_nodes(self.node_reads))

    def invoke(self, name, args):
        key = {'review_catalog': 'queries', 'object_lookup': 'queries',
               'object_children': 'parent_ids', 'object_details': 'object_ids'}.get(name)
        if key is None:
            return {'error': 'Unknown Worker catalogue tool'}
        values = args.get(key)
        if errors := string_list_errors(key, values, 8):
            return {'error': '。'.join(errors)}
        values = list(dict.fromkeys(values))
        normalized = {key: values}
        result = self._lookup(name, normalized)
        entry = {'name': name, 'arguments': normalized, 'result': result}
        if key == 'queries':
            entry['normalized_queries'] = list(dict.fromkeys(_norm(value) for value in values))
        if entry not in self.queries:
            self.queries.append(deepcopy(entry))
        if key == 'queries':
            self.read_nodes(row['id'] for matches in result['matches'].values() for row in matches)
        else:
            self.read_nodes(values)
            if name == 'object_children':
                self.read_nodes(row['id'] for rows in result['children'].values() for row in rows)
        return result

    def _lookup(self, name, args):
        if name == 'review_catalog':
            return catalog_lookup(self.catalog, args)
        if name == 'object_lookup':
            return {'matches': {query: [deepcopy(row) for row in self.catalog
                                        if any(_norm(query) in _norm(value) for value in (row['name'], *row['aliases']))]
                                for query in args['queries']}}
        key = 'parent_ids' if name == 'object_children' else 'object_ids'
        values = args[key]
        if name == 'object_children':
            return {'children': {identity: [deepcopy(row) for row in self.catalog if identity in row['parents']]
                                 for identity in values if identity in self.trees.nodes},
                    'unknown_ids': [identity for identity in values if identity not in self.trees.nodes]}
        return {'objects': {identity: deepcopy(self.trees.nodes[identity]) for identity in values
                            if identity in self.trees.nodes},
                'unknown_ids': [identity for identity in values if identity not in self.trees.nodes]}

    def inherit(self, other):
        """Rebase all earlier reads onto this round's immutable directory snapshot."""
        self.read_nodes(other.node_reads)
        self.candidate_names.update(other.candidate_names)
        for query in other.queries:
            self.invoke(query['name'], query['arguments'])

    def candidate_nodes(self, decision, proposed_name):
        if not isinstance(decision, dict):
            return set(), set()
        values = [proposed_name, decision.get('tag_name'), decision.get('merge_to_existing')]
        aliases = decision.get('aliases', [])
        if isinstance(aliases, list):
            values.extend(aliases)
        names = {_norm(value) for value in values if isinstance(value, str) and value.strip()}
        ids = set()
        def items(value):
            return value if isinstance(value, list) else []
        placement = decision.get('placement')
        if isinstance(placement, dict):
            ids.update(value for value in items(placement.get('parent_ids')) if isinstance(value, str))
            for node in items(placement.get('new_nodes')):
                if isinstance(node, dict):
                    ids.update(value for value in items(node.get('parent_ids')) if isinstance(value, str))
                    if isinstance(node.get('name'), str):
                        names.add(_norm(node['name']))
            for move in items(placement.get('reparent')):
                if isinstance(move, dict):
                    ids.update(value for value in [move.get('child_id'), *items(move.get('add_parent_ids')),
                                                    *items(move.get('remove_parent_ids'))] if isinstance(value, str))
        used = decision.get('used_root_ids', [])
        if isinstance(used, list):
            ids.update(value for value in used if isinstance(value, str))
        ids.update(row['id'] for row in self.catalog
                   if names & {_norm(value) for value in (row['name'], *row['aliases'])})
        return ids, names

    def observe_candidate(self, decision, proposed_name):
        ids, names = self.candidate_nodes(decision, proposed_name)
        self.read_nodes(ids)
        self.candidate_names.update(names)

    def canonical_conflicts(self, names):
        return {name: row for name, row in self.canonical_tags.items()
                if names & {_norm(value) for value in (name, *row['aliases'])}}

    def signatures(self, roots=None):
        selected = sorted(self.roots if roots is None else roots)
        for root in selected:
            if root not in self._tree_signatures:
                descendants = self.trees.descendants([root])
                self._tree_signatures[root] = _payload_fingerprint([
                    self.trees.nodes[identity] for identity in sorted(descendants)])
        return {root: self._tree_signatures[root] for root in selected}

    def metadata(self):
        return {'schema': 2, 'node_ids': sorted(self.node_reads), 'roots': self.signatures(),
                'queries': deepcopy(self.queries), 'candidate_names': sorted(self.candidate_names),
                'canonical_conflicts': deepcopy(self.canonical_conflicts(self.candidate_names))}

    def restore(self, metadata):
        if not isinstance(metadata, dict) or metadata.get('schema') != 2:
            return False
        ids = metadata.get('node_ids', [])
        roots = set(metadata.get('roots', {}))
        if self.signatures(roots) != metadata.get('roots') or self.trees.roots_for_nodes(ids) != roots:
            return False
        names = set(metadata.get('candidate_names', []))
        if self.canonical_conflicts(names) != metadata.get('canonical_conflicts'):
            return False
        for query in metadata.get('queries', []):
            if self._lookup(query['name'], query['arguments']) != query['result']:
                return False
        self.read_nodes(ids)
        self.queries = deepcopy(metadata.get('queries', []))
        self.candidate_names.update(names)
        return True


def catalog_unchanged(old, new, decision):
    """Compare observed trees and actual write targets, keeping unrelated roots independent."""
    if old.detail != new.detail or old.related_evidence != new.related_evidence:
        return False
    before, after = old.index, new.index
    if not isinstance(before, ScopedReviewIndex) or not isinstance(after, ScopedReviewIndex):
        return False
    old_ids, names = before.candidate_nodes(decision, old.detail['proposed_name'])
    new_ids, _ = after.candidate_nodes(decision, new.detail['proposed_name'])
    ids = before.node_reads | old_ids | new_ids
    roots = before.roots | set(before.trees.roots_for_nodes(ids))
    current_roots = set(after.trees.roots_for_nodes(ids))
    if current_roots != roots or before.signatures(roots) != after.signatures(roots):
        return False
    for query in before.queries:
        if after._lookup(query['name'], query['arguments']) != query['result']:
            return False
    # Include inactive/non-object canonical tags, which may not be object nodes.
    def collisions(tags):
        return {name: row for name, row in tags.items()
                if names & {_norm(value) for value in (name, *row['aliases'])}}
    return collisions(old.tags) == collisions(new.tags)


def relevant_catalog_ids(old, new, decision):
    ids = set()
    for view in (old.index, new.index):
        selected, _ = view.candidate_nodes(decision, old.detail['proposed_name'])
        ids.update(selected)
        roots = set(view.roots) | set(view.trees.roots_for_nodes(selected))
        ids.update(view.trees.descendants(roots))
    return ids
