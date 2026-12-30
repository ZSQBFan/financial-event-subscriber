"""Snapshot-local Worker catalogue views and replayable read dependencies."""
from __future__ import annotations

from copy import deepcopy
import re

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


def _list(value):
    return value if isinstance(value, list) else []


def _full_result_rows(result):
    """Return detail rows emitted by catalogue tools, excluding selector IDs."""
    rows = list(result.get('objects', {}).values())
    rows.extend(row for field in ('matches', 'children')
                for found in result.get(field, {}).values() for row in found)
    return rows


def _explicit_exclusion(parent, child):
    """Match explicit names and limited class exclusions, not arbitrary entailment."""
    def scope_name(value):
        value = ' '.join(_norm(value.strip(' ：:"\'“”‘’「」')).split())
        return re.sub(r'(?<=[\u3400-\u9fff]) | (?=[\u3400-\u9fff])', '', value)

    names = {scope_name(name) for name in (child.get('name'), *_list(child.get('aliases')))
             if isinstance(name, str) and name.strip()}
    names.discard('')
    for field in ('scope_hint', 'one_liner'):
        value = parent.get(field)
        if not isinstance(value, str):
            continue
        for clause in re.split(r'[。；;\n!！？?]|\.(?=\s|$)', value):
            clause = clause.strip()
            denied = re.search(r'(?:^|[、,，:：]\s*)(?:不包含|不包括|不涵盖|不覆盖|不含|排除|'
                               r'\b(?:excludes?|does not (?:include|cover))\b)',
                               clause, re.IGNORECASE)
            if denied is None:
                continue
            # A generic prohibition on individual component objects also applies
            # when the child definition explicitly classifies it as a component.
            boundary = clause[denied.end():]
            if re.search(r'(?:单一|各|单个|独立|单独)分项(?:自身|本身|(?:的单独)?指数)', boundary):
                kind = ' '.join(str(child.get(k) or '') for k in ('name', 'one_liner'))
                if re.search(r'分项|\bcomponent\b', kind, re.I) and not re.search(r'仅.*贡献', kind):
                    return clause
            component = re.match(r'\s*(?:(?P<owner>[A-Za-z0-9_-]+)\s*)?'
                                 r'(?:单一|单个|独立)(?:零)?部件(?:（[^）]*）)?(?:层面)?的?独立对象', boundary)
            if component:
                definition = str(child.get('one_liner') or '')
                owner = component.group('owner')
                # A restriction about one product's parts does not extend to
                # every product. Leave uncertain membership to semantic review.
                belongs = not owner or re.search(
                    r'(?:^|[\s，,。])' + re.escape(owner) + r'(?![A-Za-z0-9_-])',
                    re.sub(r'(?:非|不属于|不含)\s*' + re.escape(owner or ''), '', definition, flags=re.I), re.I)
                if belongs and re.search(r'(?:零?部件|组件|零件|配件|\bcomponent\b)', definition, re.I):
                    return clause
            entries = re.split(r'[、,，]|\s+(?:and|or)\s+|或|以及', clause[denied.end():], flags=re.IGNORECASE)
            if scope_name(clause[denied.end():]) in names or any(scope_name(entry) in names for entry in entries):
                return clause
    return None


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
        self.suggested_parent_ids = tuple(dict.fromkeys(
            identity for evidence in detail.get('evidence', ())
            for identity in _list(evidence.get('candidate', {}).get('suggested_parent_ids'))
            if isinstance(identity, str) and identity in self.trees.nodes))
        self.full_detail_reads = set()
        self.context_details = {}
        self.snapshot_id = _payload_fingerprint(self.catalog)
        self.detail_receipts = {}
        self.placement_ids = set(self.suggested_parent_ids)
        for ev in detail.get('evidence', ()):
            path = ev.get('candidate', {}).get('path')
            if isinstance(path, dict):
                self.placement_ids.update(n['object_id'] for n in _list(path.get('nodes'))
                                          if isinstance(n, dict) and isinstance(n.get('object_id'), str)
                                          and n['object_id'] in self.trees.nodes)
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
        context = {'full_tag_index': [deepcopy(row) for row in self if row['parents']],
                   'root_objects': deepcopy(self.root_objects),
                   'related_root_ids': sorted(self.roots), 'other_root_children': deepcopy(self.other_root_children),
                   'inspection_targets': deepcopy(list(self.inspection_targets.values())), **self.parent_context()}
        self.record_context_reads(context)
        return context

    def record_context_reads(self, context):
        """Count complete current rows, never IDs, light navigation rows or stale copies."""
        for field in ('root_objects', 'full_tag_index', 'suggested_parent_objects', 'placement_objects'):
            for row in _list(context.get(field)):
                self.register_detail_receipt(row, source=field)
        for row in _list(context.get('inspection_targets')):
            if isinstance(row, dict):
                self.register_detail_receipt(row.get('object'), source='inspection_targets')

    def register_detail_receipt(self, row, source='context'):
        """Register one complete current catalogue row and its provenance receipt."""
        if not isinstance(row, dict) or not isinstance(row.get('id'), str):
            return False
        identity = row['id']
        current = self.trees.nodes.get(identity)
        if (row != current or not all(isinstance(row.get(field), str) and row[field].strip()
                                      for field in ('id', 'name', 'one_liner', 'scope_hint'))):
            return False
        content_hash = _payload_fingerprint(row)
        self.full_detail_reads.add(identity)
        # Roots outside the related tree were shown as rows, not expanded
        # trees. Preserve that narrower dependency for cross-tree reuse.
        self.context_details[identity] = content_hash
        self.detail_receipts.setdefault(identity, {
            'object_id': identity,
            'snapshot_id': self.snapshot_id,
            'source': source if isinstance(source, str) and source else 'context',
            'field_set': sorted(row),
            'content_hash': content_hash,
        })
        return True

    def include_placement(self, decision, proposed_name=None):
        """Collect actual endpoints for a repair without crediting them as shown yet."""
        if not isinstance(decision, dict):
            return
        placement = decision.get('placement')
        if not isinstance(placement, dict):
            return
        target = decision.get('merge_to_existing') or decision.get('tag_name', proposed_name)
        self.placement_ids.update(row['id'] for row in self.catalog if row['name'] == target)
        for row in [placement, *_list(placement.get('new_nodes')), *_list(placement.get('reparent'))]:
            if not isinstance(row, dict):
                continue
            ids = [row.get('child_id')]
            for field in ('parent_ids', 'add_parent_ids', 'remove_parent_ids'):
                ids.extend(_list(row.get(field)))
            self.placement_ids.update(key for key in ids if isinstance(key, str) and key in self.trees.nodes)

    def parent_context(self):
        """Send known parent candidates, existing children and original parent scopes."""
        self.read_nodes(self.suggested_parent_ids)
        ids = set(self.placement_ids)
        for identity in self.placement_ids:
            ids.update(self.trees.nodes[identity]['parents'])
            ids.update(self.trees.children.get(identity, ()))
        self.read_nodes(self.placement_ids)
        context = {'placement_objects': [deepcopy(self.trees.nodes[i]) for i in sorted(ids)],
                   'suggested_parent_objects': [deepcopy(self.trees.nodes[identity])
                                               for identity in self.suggested_parent_ids]}
        self.record_context_reads(context)
        return context

    def read_nodes(self, ids):
        self.node_reads.update(identity for identity in ids if isinstance(identity, str))
        self.roots.update(self.trees.roots_for_nodes(self.node_reads))

    def invoke(self, name, args, *, replay=False):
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
        if not replay:
            for row in _full_result_rows(result):
                self.register_detail_receipt(row, source=name)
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
        # A replayed lookup is still a dependency, but a changed row must be
        # explicitly shown or fetched again before it can support a new edge.
        self.full_detail_reads.update(identity for identity in other.full_detail_reads
                                      if self.trees.nodes.get(identity) == other.trees.nodes.get(identity))
        self.context_details.update({identity: fingerprint for identity, fingerprint in other.context_details.items()
                                     if _payload_fingerprint(self.trees.nodes.get(identity)) == fingerprint})
        self.detail_receipts.update({identity: deepcopy(receipt) for identity, receipt in other.detail_receipts.items()
                                     if self._receipt_matches_current(identity, receipt)})
        for query in other.queries:
            self.invoke(query['name'], query['arguments'], replay=True)

    def validate_new_parent_scope(self, decision, proposed_name, *, all_edges=False,
                                  local_catalog_nodes=()):
        """New verdicts check both endpoints; old snapshots only tracked newly created children."""
        all_edges = all_edges or 'edge_reviews' in decision
        placement = decision.get('placement') if isinstance(decision, dict) else None
        if not isinstance(placement, dict):
            return
        new_nodes = _list(placement.get('new_nodes'))
        local_nodes = {row['ref']: row for row in [*_list(decision.get('path_review')), *new_nodes,
                                                   *local_catalog_nodes]
                       if isinstance(row, dict) and isinstance(row.get('ref'), str)}
        errors = {}

        def check(child, parents, path):
            issues = []
            for identity in _list(parents):
                if not isinstance(identity, str):
                    continue  # Shape and unknown-reference errors belong to placement validation.
                parent = self.trees.nodes.get(identity)
                if parent is not None and identity not in self.full_detail_reads:
                    issues.append(f'{path} 收到 {parents!r}：父级 {parent["name"]!r}（{identity}）尚无已展示的当前完整详情；'
                                  '期望已读取其完整定义及范围。请用 object_details 补查该父级，或调整父级列表。')
                    continue
                if parent is None:
                    parent = local_nodes.get(identity)
                if parent is not None and (clause := _explicit_exclusion(parent, child)):
                    issues.append(f'{path} 收到 {parents!r}：父级 {parent["name"]!r} 的范围明确排除 '
                                  f'{child["name"]!r}（{clause}）；期望父级范围容纳该子对象，请移除或调整此父边。')
            if issues:
                errors[path] = '；'.join(issues)

        target = decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing' else decision.get('tag_name', proposed_name)
        if decision.get('decision') in ('approve', 'approve_with_changes') and isinstance(target, str):
            child = next((row for row in self.catalog if row['name'] == target), None)
            if all_edges and child and 'parent_ids' in placement and child['id'] not in self.full_detail_reads:
                errors['/placement/parent_ids'] = f'请用 object_details 读取待调整对象 {child["id"]} 完整定义及范围。'
            if all_edges or child is None:
                check(child or {**decision, 'name': target}, placement.get('parent_ids'), '/placement/parent_ids')
            if all_edges and child and isinstance(placement.get('parent_ids'), list):
                removed = [pid for pid in child['parents'] if pid not in placement['parent_ids']]
                if removed:
                    loc = '/placement/parent_ids'
                    errors[loc] = errors.get(loc, '') + (
                        f'复用 {target!r} 时 parent_ids 将隐式删除现有父级 {removed!r}。'
                        f'归属不变请省略 parent_ids；明确迁移请改用 reparent，child_id={child["id"]!r}，'
                        '逐项提供 remove_parent_ids、add_parent_ids 并说明原因。')
        for i, node in enumerate(new_nodes):
            if isinstance(node, dict):
                check(node, node.get('parent_ids'), f'/placement/new_nodes/{i}/parent_ids')
        for i, move in enumerate(_list(placement.get('reparent'))):
            if not isinstance(move, dict) or not isinstance(move.get('child_id'), str):
                continue
            child = local_nodes.get(move['child_id'])
            if all_edges and child is None:
                child = self.trees.nodes.get(move['child_id'])
            if child is not None:
                if move['child_id'] in self.trees.nodes and move['child_id'] not in self.full_detail_reads:
                    errors[f'/placement/reparent/{i}/child_id'] = f'请用 object_details 读取待回挂对象 {move["child_id"]} 的完整定义及范围。'
                check(child, move.get('add_parent_ids'), f'/placement/reparent/{i}/add_parent_ids')
                if all_edges:
                    for pid in _list(move.get('remove_parent_ids')):
                        if isinstance(pid, str) and pid not in self.full_detail_reads:
                            errors[f'/placement/reparent/{i}/remove_parent_ids'] = (
                                f'须先用 object_details 核对待移除的原父级 {pid!r} 的定义。')
        if errors:
            from .worker import WorkerFormatError
            raise WorkerFormatError('；'.join(errors.values()), errors)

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
        path_review = decision.get('path_review', [])
        for row in items(path_review):
            if not isinstance(row, dict):
                continue
            if row.get('action') == 'reuse' and isinstance(row.get('object_id'), str):
                ids.add(row['object_id'])
            if row.get('action') == 'new' and isinstance(row.get('name'), str):
                names.add(_norm(row['name']))
        for edit in _list(decision.get('path_adjustments')):
            if isinstance(edit, dict):
                ids.update(n['object_id'] for n in _list(edit.get('extra_nodes'))
                           if isinstance(n, dict) and isinstance(n.get('object_id'), str)
                           and n['object_id'] in self.trees.nodes)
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
                'full_detail_ids': sorted(self.full_detail_reads),
                'context_details': dict(self.context_details),
                'detail_receipts': deepcopy(self.detail_receipts),
                'queries': deepcopy(self.queries), 'candidate_names': sorted(self.candidate_names),
                'canonical_conflicts': deepcopy(self.canonical_conflicts(self.candidate_names))}

    def _receipt_matches_current(self, identity, receipt):
        if not isinstance(identity, str) or not isinstance(receipt, dict):
            return False
        current = self.trees.nodes.get(identity)
        if not isinstance(current, dict) or receipt.get('object_id') != identity:
            return False
        if not isinstance(receipt.get('snapshot_id'), str) or not receipt['snapshot_id']:
            return False
        if not isinstance(receipt.get('source'), str) or not receipt['source']:
            return False
        field_set = receipt.get('field_set')
        if not isinstance(field_set, list) or field_set != sorted(current):
            return False
        return receipt.get('content_hash') == _payload_fingerprint(current)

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
        context_details = metadata.get('context_details', {})
        if not isinstance(context_details, dict) or any(
                _payload_fingerprint(self.trees.nodes.get(identity)) != fingerprint
                for identity, fingerprint in context_details.items()):
            return False
        receipts = metadata.get('detail_receipts', {})
        if not isinstance(receipts, dict) or any(
                not self._receipt_matches_current(identity, receipt)
                or (identity in context_details and receipt.get('content_hash') != context_details[identity])
                for identity, receipt in receipts.items()):
            return False
        for query in metadata.get('queries', []):
            if self._lookup(query['name'], query['arguments']) != query['result']:
                return False
        self.read_nodes(ids)
        self.queries = deepcopy(metadata.get('queries', []))
        full_detail_ids = set(metadata.get('full_detail_ids', ())) & {*ids, *context_details}
        self.full_detail_reads.update(full_detail_ids | set(receipts))
        self.context_details.update(context_details)
        self.detail_receipts.update(deepcopy(receipts))
        self.candidate_names.update(names)
        return True


def catalog_unchanged(old, new, decision):
    """Compare observed trees and actual write targets, keeping unrelated roots independent."""
    if old.detail != new.detail or old.related_evidence != new.related_evidence:
        return False
    before, after = old.index, new.index
    if not isinstance(before, ScopedReviewIndex) or not isinstance(after, ScopedReviewIndex):
        return False
    if any(_payload_fingerprint(after.trees.nodes.get(identity)) != fingerprint
           for identity, fingerprint in before.context_details.items()):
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
        ids.update(view.context_details)
        selected, _ = view.candidate_nodes(decision, old.detail['proposed_name'])
        ids.update(selected)
        roots = set(view.roots) | set(view.trees.roots_for_nodes(selected))
        ids.update(view.trees.descendants(roots))
    return ids
