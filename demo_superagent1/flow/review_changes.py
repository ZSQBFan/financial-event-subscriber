"""Describe a review snapshot change without resending the full directory."""
from __future__ import annotations

from ..output_repair import string_list_errors
from .tickets import _research_sources, ticket_detail

REVIEW_TOOLS = [
    {'type': 'function', 'function': {
        'name': 'review_catalog',
        'description': 'Look up up to eight exact IDs, names or aliases in the current tag directory.',
        'parameters': {'type': 'object', 'required': ['queries'], 'additionalProperties': False,
                       'properties': {'queries': {'type': 'array', 'minItems': 1, 'maxItems': 8,
                                                  'items': {'type': 'string'}}}},
    }},
    {'type': 'function', 'function': {
        'name': 'review_ticket',
        'description': 'Read the evidence, decision and sources of a related ticket listed in the review context.',
        'parameters': {'type': 'object', 'properties': {'ticket_id': {'type': 'string'}},
                       'required': ['ticket_id'], 'additionalProperties': False},
    }},
]


def catalog_lookup(index, args):
    queries = args.get('queries')
    if errors := string_list_errors('queries', queries, 8):
        return {'error': '。'.join(errors)}
    return {'matches': {query: [_catalog_entry(row) for row in index
                                if query.strip().casefold() in {str(value).casefold() for value in
                                    (row.get('id'), row['name'], *row['aliases']) if value is not None}]
                        for query in dict.fromkeys(queries)}}


def web_research(calls):
    sources = []
    for call in calls or []:
        if (call.get('name') in ('web_search', 'web_fetch') and isinstance(call.get('result'), dict)
                and not call['result'].get('error')):
            source = {key: call.get(key) for key in ('name', 'arguments', 'result')}
            if source not in sources:
                sources.append(source)
    return sources


def review_ticket(db, ticket_id):
    if db.one('SELECT 1 FROM tickets WHERE id=?', (ticket_id,)) is None:
        return {'error': 'Related review ticket no longer exists'}
    detail = ticket_detail(db, ticket_id)
    keys = ('id', 'status', 'proposed_name', 'kind', 'question', 'evidence', 'decision_json', 'research_body')
    return {**{key: detail[key] for key in keys}, 'sources': _research_sources(db, ticket_id)}


def inspection_targets(db, ticket_id, catalog):
    """Resolve inspected tickets to usable terminal and approved path objects."""
    from .group_research import inspection_links
    linked = inspection_links(db, [ticket_id])[ticket_id]
    objects = {row['id']: row for row in catalog if row['assignable']}
    targets = {}
    for offset in range(0, len(linked), 400):
        ids = sorted(linked)[offset:offset + 400]
        marks = ','.join('?' for _ in ids)
        rows = db.all(f'''SELECT d.ticket_id,d.id AS decision_id,d.action,d.tag_name,t.proposed_name,n.id AS object_id
                         FROM worker_decisions d JOIN tickets t ON t.id=d.ticket_id
                         JOIN object_nodes n ON n.tag_name=d.tag_name
                         WHERE t.status='completed' AND t.kind='object' AND t.id IN ({marks})
                           AND d.action IN ('new','merge','attach')
                         UNION ALL
                         SELECT d.ticket_id,d.id AS decision_id,d.action,n.tag_name,t.proposed_name,n.id AS object_id
                         FROM worker_decisions d JOIN tickets t ON t.id=d.ticket_id
                         JOIN message_tag_paths p ON p.decision_id=d.id
                         JOIN message_tag_path_nodes pn ON pn.path_id=p.path_id
                         JOIN object_nodes n ON n.id=pn.object_id
                         WHERE t.status='completed' AND t.kind='object' AND t.id IN ({marks})
                         ORDER BY decision_id,object_id''', [*ids, *ids])
        for row in rows:
            if obj := objects.get(row['object_id']):
                key = f"{row['ticket_id']}:{row['object_id']}"
                targets[key] = {**dict(row), 'object': dict(obj)}
    return targets


def creates_object(snapshot, decision):
    if snapshot.detail['kind'] != 'object' or not isinstance(decision, dict):
        return False
    if decision.get('decision') not in ('approve', 'approve_with_changes'):
        return False
    if decision.get('change') == 'merge_to_existing':
        return False
    name = decision.get('tag_name', snapshot.detail['proposed_name'])
    return isinstance(name, str) and name not in snapshot.tags


def row_changes(before, after, key):
    old = {key(row): row for row in before}
    new = {key(row): row for row in after}
    return [(old.get(identity), new.get(identity)) for identity in dict.fromkeys([*old, *new])
            if old.get(identity) != new.get(identity)]


def _changes(before, after):
    return {key: {'before': before.get(key), 'after': after.get(key)}
            for key in dict.fromkeys([*before, *after]) if before.get(key) != after.get(key)}


def _catalog_entry(row):
    if row is None:
        return None
    fields = ('id', 'name', 'kind', 'status', 'aliases', 'one_liner', 'scope_hint', 'assignable', 'parents', 'has_children')
    return {key: row[key] for key in fields if key in row}


def _source_tickets(db, before, after, old_tags, new_tags):
    rows = ((before, old_tags), (after, new_tags))
    proposals = {tag['source_proposal_id'] for row, tags in rows if row is not None
                 and (tag := tags.get(row['name'])) and tag['source_proposal_id']}
    result = {item['ticket_id'] for proposal in proposals for item in db.all(
        'SELECT DISTINCT ticket_id FROM ticket_evidence WHERE proposal_id=?', (proposal,))}
    if after and 'id' in after:
        result.update(row['ticket_id'] for row in db.all(
            '''SELECT d.ticket_id FROM object_nodes n JOIN worker_decisions d ON d.id=n.created_by_decision_id
               WHERE n.id=?''', (after['id'],)))
        new_parents = set(after.get('parents', [])) - set((before or {}).get('parents', []))
        for parent_id in new_parents:
            result.update(row['ticket_id'] for row in db.all(
                '''SELECT d.ticket_id FROM object_edges e JOIN worker_decisions d ON d.id=e.decision_id
                   WHERE e.child_id=? AND e.parent_id=?''', (after['id'], parent_id)))
    return result


def review_changes(db, old, new, *, relevant_ids=None):
    changes = {}
    related = set()
    directory = []
    names = set()
    old_index = getattr(old.index, 'catalog', old.index)
    new_index = getattr(new.index, 'catalog', new.index)
    for before, after in row_changes(old_index, new_index, lambda row: row.get('id', row['name'])):
        if relevant_ids is not None and (after or before)['id'] not in relevant_ids:
            continue
        names.update(row['name'] for row in (before, after) if row is not None)
        ticket_ids = _source_tickets(db, before, after, old.tags, new.tags)
        related.update(ticket_ids)
        directory.append({'before': _catalog_entry(before), 'after': _catalog_entry(after),
                          'originating_ticket_ids': sorted(ticket_ids)})
    if directory:
        changes['catalog'] = directory

    canonical = []
    relevant_names = ({row['name'] for row in [*old_index, *new_index] if row['id'] in relevant_ids}
                      if relevant_ids is not None else None)
    for before, after in row_changes(old.tags.values(), new.tags.values(), lambda row: row['name']):
        name = (after or before)['name']
        if relevant_names is not None and name not in relevant_names:
            continue
        if name in names and all(row is None or row['status'] == 'active' for row in (before, after)):
            continue  # Already explained by the directory delta.
        ticket_ids = _source_tickets(db, before, after, old.tags, new.tags)
        related.update(ticket_ids)
        canonical.append({'before': _catalog_entry(before), 'after': _catalog_entry(after),
                          'originating_ticket_ids': sorted(ticket_ids)})
    if canonical:
        changes['canonical_tags'] = canonical

    excluded = {'evidence', 'group', 'prior_rounds'}
    if ticket := _changes({k: v for k, v in old.detail.items() if k not in excluded},
                          {k: v for k, v in new.detail.items() if k not in excluded}):
        changes['ticket'] = ticket
    # The current ticket's full message evidence is sent separately.
    if old.detail['evidence'] != new.detail['evidence']:
        changes['current_evidence_changed'] = True
    if evidence := row_changes(old.related_evidence, new.related_evidence,
                               lambda row: (row['id'], row['proposal_id'], row['ticket_id'])):
        rows = []
        for before, after in evidence:
            row = after or before
            related.add(row['ticket_id'])
            fields = _changes(before or {}, after or {})
            fields.pop('raw_json', None)
            rows.append({'message_id': row['id'], 'proposal_id': row['proposal_id'],
                         'ticket_id': row['ticket_id'], 'changes': fields})
        changes['related_evidence'] = rows
    if old.detail.get('group') != new.detail.get('group'):
        changes['group_research_changed'] = True
    if rounds := row_changes(old.detail.get('prior_rounds', []), new.detail.get('prior_rounds', []),
                             lambda row: row['id']):
        changes['updated_group_ticket_ids'] = [row['id'] for before, after in rounds if (row := after or before)]
        related.update(changes['updated_group_ticket_ids'])
    return changes, related


def unrelated_catalog_additions(old, new, decision):
    """Allow only append-only object changes unrelated to the actual candidate."""
    if old.detail != new.detail or old.related_evidence != new.related_evidence:
        return False
    if hasattr(old.index, 'catalog'):
        # Scoped views must honor queried misses and every observed tree.
        from .review_scope import catalog_unchanged
        return catalog_unchanged(old, new, decision)
    if old.detail['kind'] != 'object' or not isinstance(decision, dict):
        return False
    if decision.get('decision') not in ('approve', 'approve_with_changes'):
        return False
    if any(new.tags.get(name) != row for name, row in old.tags.items()):
        return False
    before = {row['id']: row for row in old.index}
    after = {row['id']: row for row in new.index}
    added = after.keys() - before.keys()
    if not added or not before.keys() <= after.keys():
        return False
    for identity, row in before.items():
        current = after[identity]
        if any(current.get(k) != v for k, v in row.items() if k != 'has_children'):
            return False
        if row['has_children'] and not current['has_children']:
            return False
    if new.tags.keys() - old.tags.keys() != {after[i]['name'] for i in added if after[i]['assignable']}:
        return False

    def names(values):
        return {v.strip().casefold() for v in values if isinstance(v, str) and v.strip()}

    target = (decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing'
              else decision.get('tag_name', old.detail['proposed_name']))
    aliases = decision.get('aliases', [])
    if not isinstance(target, str) or not isinstance(aliases, list):
        return False
    candidate_names = names([target, old.detail['proposed_name'], *aliases])
    roots = set()
    for identity, row in before.items():
        if row['name'] == target:
            roots.add(identity)
            candidate_names.update(names(row['aliases']))
    placement = decision.get('placement') or {}
    # Changes to existing edges or new navigation groups need normal review.
    if not isinstance(placement, dict) or placement.keys() - {'parent_ids'}:
        return False
    parents = placement.get('parent_ids', [])
    if not isinstance(parents, list) or any(not isinstance(i, str) or i not in before for i in parents):
        return False
    roots.update(parents)

    def ancestors(ids):
        visited = set()
        pending = list(ids)
        while pending:
            identity = pending.pop()
            if identity not in visited:
                visited.add(identity)
                pending.extend(after[identity]['parents'])
        return visited

    related = ancestors(roots)
    for identity in added:
        row = after[identity]
        if candidate_names & names([row['name'], *row['aliases']]):
            return False
        if related & ancestors([identity]):
            return False
    return True
