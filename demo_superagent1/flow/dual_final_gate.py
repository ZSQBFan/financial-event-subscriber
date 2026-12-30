"""Apply a frozen article decision on the dual coordinator's SQLite writer."""
from copy import deepcopy
import json

from ..db import now, stable_id
from ..objects import _atomic, ensure_object, load_object_index
from ..quotes import find_quote
from .cw_edge_decisions import grouped_edge_operations
from .dual_provisional import preceding_provisional_creates
from .dual_worker import (build_aw_article_context, catalog_request_fingerprint, validate_aw_output,
                          validate_cw_output, catalog_projection_fingerprint, validate_ticket_context,
                          canonicalize_cw_aliases)
from .ledger import _json
from .path_review import apply_path_review
from .review_scope import ScopedReviewIndex
from .worker import validate_worker_decision


def dual_catalog_fingerprint(db):
    """Hash full formal definitions together with the independently projected edge set."""
    objects = load_object_index(db)
    edges = [{'child_id': node['id'], 'parent_id': parent}
             for node in objects for parent in node['parents']]
    return catalog_projection_fingerprint(objects, edges)


def _frozen_outputs(store, ticket, aw_output, cw_outputs):
    if ticket['result'] != aw_output:
        raise ValueError('AW output differs from the persisted candidate')
    dependencies = store.catalog_dependencies(ticket['ticket_id'])
    if len(dependencies) != len(cw_outputs):
        raise ValueError('wrong number of CW dependencies')
    for cw, supplied in zip(dependencies, cw_outputs):
        context = validate_ticket_context(cw)
        envelope = cw['result']
        if (context.worker_role != 'CW' or context.message_id != ticket['message_id']
                or context.path_id != ticket['path_id']
                or (context.ticket_type == 'AW_CHILD_CW' and context.parent_ticket_id != ticket['ticket_id'])
                or context.catalog_fingerprint != ticket['catalog_fingerprint']
                or cw['state'] != 'PROVISIONAL_SNAPSHOT' or not isinstance(envelope, dict)
                or 'cw_output' not in envelope or supplied not in (envelope, envelope['cw_output'])):
            raise ValueError('CW output differs from the frozen dependency')
        if (not envelope.get('catalog_snapshot_id') or not isinstance(envelope.get('catalog_context'), dict)
                or context.catalog_snapshot_id != ticket['catalog_snapshot_id']):
            raise ValueError('invalid CW provisional snapshot')
        cw['result'] = {**envelope, 'cw_output': canonicalize_cw_aliases(envelope['cw_output'])}
    return dependencies


def _source_path(db, context, evidence, frozen_request):
    if len(evidence) != 1 or not isinstance(evidence[0], dict):
        raise ValueError('one typed AW ticket requires one evidence path')
    ev = evidence[0]
    source = db.one('SELECT id,title,body FROM messages WHERE id=?', (context.message_id,))
    message = ev.get('message')
    if (not source or ev.get('message_id') != context.message_id or not isinstance(message, dict)
            or any(message.get(key, '') != source[key] for key in source.keys())):
        raise ValueError('message evidence differs from the stored source')
    path = ev.get('candidate', {}).get('path')
    if (not isinstance(path, dict) or path.get('path_id') != context.path_id
            or not isinstance(path.get('nodes'), list) or not path['nodes']
            or not isinstance(path.get('why'), str) or not path['why'].strip()):
        raise ValueError('invalid evidence path for typed AW ticket')
    # Ticket request is the immutable intake/checkpoint copy.
    frozen_path = None
    if isinstance(frozen_request, dict):
        frozen_path = frozen_request.get('path')
        if frozen_path is None and isinstance(frozen_request.get('checkpoint'), dict):
            frozen_path = frozen_request['checkpoint'].get('path')
    if frozen_path is None or frozen_path != path:
        raise ValueError('evidence path differs from the frozen typed ticket')
    for node in path['nodes']:
        if not isinstance(node, dict) or not find_quote(message, node.get('quote')):
            raise ValueError('invalid path node quote')
        if node.get('object_id') is not None:
            current = db.one("""SELECT tag_name FROM object_nodes n JOIN tags t ON t.name=n.tag_name
                WHERE n.id=? AND t.kind='object' AND t.status='active'""", (node['object_id'],))
            if not current or current[0] != node.get('name'):
                raise ValueError('path node does not identify an active object')
    if ev.get('quote') != path['nodes'][-1]['quote']:
        raise ValueError('evidence quote must match the terminal quote')
    return path


def _definitions(dependencies, contexts, message, *, aw_ticket_id):
    definitions, defining_requests = {}, {}
    reserved_refs = {dep['request']['object_ref'] for dep in dependencies}
    bindings, outputs = {}, []
    for position, cw in enumerate(dependencies):
        request = cw['request']
        catalog_context = cw['result'].get('catalog_context')
        object_index = catalog_context.get('object_index') if isinstance(catalog_context, dict) else None
        allowed_root_ids = None
        if isinstance(object_index, list):
            allowed_root_ids = [row['id'] for row in object_index
                                if isinstance(row, dict) and isinstance(row.get('parents'), list)
                                and not row['parents']]
        if (catalog_request_fingerprint(request) != cw['request_fingerprint']
                or request['message_id'] != message['id'] or request.get('source') != message['id']
                or request['path_id'] != cw['path_id']
                or not find_quote(message, request['quote'])):
            raise ValueError('invalid CW request evidence')
        candidates = cw['result'].get('edge_candidates', [])
        if not isinstance(candidates, list) or any(
                not isinstance(row, dict) or set(row) != {'child_id', 'parent_id'}
                or any(not isinstance(row[key], str) or not row[key].strip() for key in row)
                for row in candidates):
            raise ValueError('invalid CW edge candidate ledger')
        previous = {(row['child_id'], row['parent_id']) for row in candidates}
        frozen_output = cw['result']['cw_output']
        provisional = {}
        prior = (preceding_provisional_creates(dependencies[:position], message=message,
                                              path_id=cw['path_id'], aw_ticket_id=aw_ticket_id)
                 if frozen_output.get('decision') == 'reuse_provisional' or frozen_output.get('new_nodes') else [])
        if prior:
            provisional['provisional_creates'] = prior
        if frozen_output.get('decision') == 'reuse_provisional':
            target = frozen_output.get('target_ref')
            live_summary = next((row for row in prior if row['object_ref'] == target), None)
            exposed = catalog_context.get('provisional_creates', ()) if isinstance(catalog_context, dict) else ()
            matches = [row for row in exposed if isinstance(row, dict) and row.get('object_ref') == target
                       ] if isinstance(exposed, (list, tuple)) else []
            if live_summary is None or len(matches) != 1 or matches[0] != live_summary:
                raise ValueError('CW provisional reuse requires an unchanged, verified earlier sibling create')
            provisional['provisional_creates'] = matches
        frozen_objects, frozen_edges = contexts[position]
        if 'edge_decisions' in frozen_output:
            provisional['allowed_object_ids'] = {row['id'] for row in frozen_objects}
        output = validate_cw_output(frozen_output, existing_edges=frozen_edges, ticket=cw, request=request,
                                     previous_edge_candidates=previous,
                                     **({'allowed_root_ids': allowed_root_ids}
                                        if allowed_root_ids is not None else {}), **provisional)
        ref = request['object_ref']
        for node in output.get('new_nodes', ()):
            if node['ref'] in reserved_refs:
                raise ValueError('CW intermediate ref conflicts with another definition in this commit group')
            reserved_refs.add(node['ref'])
        if output.get('object_ref', ref) != ref:
            raise ValueError('CW object reference differs from the source request')
        if request.get('operation') == 'rename':
            if (output['decision'] != 'rename' or ref.startswith('new:')
                    or output.get('object_id') != ref):
                raise ValueError('CW rename must explicitly preserve the requested formal object identity')
        elif output['decision'] == 'rename':
            raise ValueError('CW rename requires an AW rename request')
        if output['decision'] == 'reuse_provisional':
            target = output['target_ref']
            if ref in definitions or definitions.get(target, {}).get('decision') != 'create':
                raise ValueError('conflicting CW provisional reuse definition')
            bindings[ref] = target
        if output['decision'] in ('create', 'reuse', 'merge', 'rename', 'reuse_provisional'):
            if ref in definitions:
                original = definitions[ref]
                source = defining_requests[ref]
                # An AW child can review another edge of an already-bound object.
                # Both compact outputs have independently verified the formal ID;
                # keep the original definition and let both edge verdicts reach the gate.
                if not (cw['ticket_type'] == 'AW_CHILD_CW'
                        and request['operation'] in ('add_parent', 'reparent', 'withdraw_parent')
                        and source['operation'] in ('create', 'reuse')
                        and source['quote'] == request['quote']
                        and original['decision'] == output['decision'] == 'reuse'
                        and original['object_id'] == output['object_id']
                        and 'edge_decisions' in original and 'edge_decisions' in output
                        and not output.get('new_nodes')):
                    raise ValueError('conflicting CW definition')
                outputs.append(output)
                continue
            if output['decision'] == 'create' and not ref.startswith('new:'):
                raise ValueError('conflicting CW definition')
            if output['decision'] == 'merge' and (request.get('operation') != 'create' or not ref.startswith('new:')):
                raise ValueError('CW merge is unsupported for a formal-object directory operation')
            if output['decision'] == 'reuse' and not ref.startswith('new:') and output['object_id'] != ref:
                raise ValueError('CW reuse changed an explicit formal object identity')
            definitions[ref] = output
            defining_requests[ref] = request
        outputs.append(output)
    return definitions, bindings, outputs


def _check_created_names(db, outputs):
    occupied = {}
    for row in db.all('SELECT name,aliases_json FROM tags'):
        for value in (row['name'], *json.loads(row['aliases_json'])):
            if isinstance(value, str) and value.strip():
                occupied.setdefault(value.strip().casefold(), set()).add(row['name'])
    created = {}
    for output in outputs:
        output = canonicalize_cw_aliases(output)
        decision = output.get('decision')
        if decision not in ('create', 'merge', 'rename'):
            continue
        if decision == 'merge':
            target = db.one('SELECT tag_name FROM object_nodes WHERE id=?', (output['target_id'],))
            if target is None:
                raise ValueError('merged object target is not an active formal object')
            target_name = target['tag_name']
            values = output.get('aliases', [])
        elif decision == 'rename':
            target = db.one('''SELECT t.name FROM object_nodes n JOIN tags t ON t.name=n.tag_name
                WHERE n.id=? AND t.kind='object' AND t.status='active' ''', (output['object_id'],))
            if target is None:
                raise ValueError('renamed object is not an active formal object')
            target_name = target['name']
            new_name = output['new_name'].strip()
            if new_name == target_name:
                raise ValueError('CW rename must change the formal object name')
            values = [new_name, *output.get('aliases', [])]
        else:
            target_name = output['name']
            values = [output['name'], *output.get('aliases', [])]
        for value in values:
            normalized = value.strip().casefold()
            owners = occupied.get(normalized, set()) | created.get(normalized, set())
            if owners and (decision == 'create' or owners - {target_name}):
                raise ValueError(f'created object name or alias conflicts with {sorted(owners)!r}')
            created.setdefault(normalized, set()).add(target_name)


def _catalog_context_rows(db, dependency):
    context = dependency['result'].get('catalog_context')
    ticket = validate_ticket_context(dependency)
    if not isinstance(context, dict):
        raise ValueError('CW catalog context 缺少父级完整详情及目录边快照')
    objects, edges = context.get('object_index'), context.get('edges')
    if (context.get('snapshot_id') != ticket.catalog_snapshot_id
            or not isinstance(objects, list) or not isinstance(edges, list)):
        raise ValueError('CW catalog context 缺少父级完整详情、snapshot 标识或目录边')
    if context.get('catalog_fingerprint') != catalog_projection_fingerprint(objects, edges):
        raise ValueError('CW catalog context fingerprint does not match its exact object/edge projection')
    try:
        identities = [row['id'] for row in objects if isinstance(row, dict)]
        if (len(identities) != len(objects) or len(identities) != len(set(identities))
                or any(not isinstance(identity, str) or not identity for identity in identities)
                or any(not isinstance(row.get('parents'), list)
                       or any(not isinstance(parent, str) or not parent for parent in row['parents'])
                       for row in objects)):
            raise ValueError('malformed object index')
        indexed_edges = {(row['id'], parent) for row in objects for parent in row['parents']}
        supplied_edges = {(row['child_id'], row['parent_id']) for row in edges
                          if isinstance(row, dict) and isinstance(row.get('child_id'), str)
                          and isinstance(row.get('parent_id'), str)}
    except (KeyError, TypeError):
        raise ValueError('CW catalog context edges are malformed') from None
    if supplied_edges != indexed_edges or len(supplied_edges) != len(edges):
        raise ValueError('CW catalog context edges do not match its full object index')
    return objects, supplied_edges


_FORMAL_REFERENCE_FIELDS = {
    'id', 'ref', 'object_ref', 'object_id', 'target_ref', 'target_id', 'child_ref', 'child_id',
    'parent_ref', 'parent_id', 'old_parent_ref', 'old_parent_id', 'parent_ids', 'add_parent_ids',
    'remove_parent_ids', 'used_root_ids', 'root_ids', 'suggested_parent_ids',
}


def _formal_references(*values):
    references = set()

    def visit(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key in _FORMAL_REFERENCE_FIELDS:
                    if isinstance(item, str):
                        references.add(item)
                    elif isinstance(item, list):
                        references.update(entry for entry in item if isinstance(entry, str))
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    for value in values:
        visit(value)
    return references


def _reviewed_edge_pairs(output):
    target = (output.get('target_id') if output.get('decision') == 'merge'
              else output.get('object_id') or output.get('object_ref'))

    def endpoint(value):
        return target if value == 'target' else value

    pairs = set()

    def add(child, parent):
        child, parent = endpoint(child), endpoint(parent)
        if isinstance(child, str) and isinstance(parent, str) and child != parent:
            pairs.add((child, parent))

    placement = output.get('placement')
    if isinstance(placement, dict):
        for parent in placement.get('parent_ids', []):
            add(target, parent)
        for node in placement.get('new_nodes', []):
            if isinstance(node, dict):
                for parent in node.get('parent_ids', []):
                    add(node.get('ref'), parent)
        for move in placement.get('reparent', []):
            if isinstance(move, dict):
                child = move.get('child_id')
                for parent in (*move.get('add_parent_ids', []), *move.get('remove_parent_ids', [])):
                    add(child, parent)
    for field in ('edge_reviews', 'withdrawn_edges', 'edge_checks', 'edge_decisions'):
        for row in output.get(field, []):
            if isinstance(row, dict):
                add(row.get('child_id'), row.get('parent_id'))
    return pairs


def catalog_read_sets(dependencies, evidence, aw_output):
    """Attach each CW reference to its reader, never to every sibling via the merged verdict."""
    shared = _formal_references(evidence, aw_output)
    reads = []
    for dep in dependencies:
        output = (dep.get('result') or {}).get('cw_output') or {}
        own = _formal_references(dep.get('request'), output)
        own.update(endpoint for edge in _reviewed_edge_pairs(output) for endpoint in edge)
        shared.difference_update(own)
        reads.append(own)
    return [own | shared for own in reads]


def _validate_catalog_drift(live_rows, dependencies, evidence, aw_output, contexts):
    live_by_id = {row['id']: row for row in live_rows}
    live_edges = {(row['id'], parent) for row in live_rows for parent in row['parents']}
    checked = {}
    reads = catalog_read_sets(dependencies, evidence, aw_output)
    for dependency, (objects, frozen_edges), references in zip(dependencies, contexts, reads):
        frozen_by_id = {row['id']: row for row in objects}
        output = dependency['result']['cw_output']
        for identity in references:
            frozen, live = frozen_by_id.get(identity), live_by_id.get(identity)
            if frozen != live:
                raise ValueError(f'stale catalog endpoint definition: {identity}')
            if frozen is not None:
                checked[identity] = frozen
        for child, parent in _reviewed_edge_pairs(output):
            if ((child in frozen_by_id or child in live_by_id)
                    and (parent in frozen_by_id or parent in live_by_id)
                    and ((child, parent) in frozen_edges) != ((child, parent) in live_edges)):
                raise ValueError(f'stale reviewed catalog edge: {(child, parent)!r}')
    return checked


def build_dual_candidate(db, ticket, *, aw_output, cw_outputs, evidence):
    """Adapt AW and ordered CW dependency rows to the existing article/path validators."""
    decision, _ = _build_dual_candidate(db, ticket, aw_output=aw_output, cw_outputs=cw_outputs, evidence=evidence)
    return decision


def _build_dual_candidate(db, ticket, *, aw_output, cw_outputs, evidence):
    context = validate_ticket_context(ticket)
    path = _source_path(db, context, evidence, ticket.get('request'))
    catalog = load_object_index(db)
    article_context = build_aw_article_context(path, cw_outputs)
    article_context['article_objects'] = catalog
    article_context['require_verified_extra_refs'] = True
    article = validate_aw_output(deepcopy(aw_output), context, message=evidence[0]['message'],
                                 article_context=article_context)
    # A whole-article rejection is an audit outcome.  Its raw path rows may
    # describe provisional work, but they must never be adapted into the
    # legacy candidate validator or materialized by the final gate.
    if article['decision'] == 'reject':
        article['path_review'] = []
        article['path_adjustments'] = []
        article['extra_nodes'] = []
    for row in article.get('message_assessments', []):
        if row.get('applicability') == 'unresolved':
            row['applicability'] = 'does_not_apply'
    assessments = article.get('message_assessments')
    applicable = (article['decision'] != 'reject' and (assessments is None or any(
        row.get('message_id') == context.message_id and row.get('applicability') == 'applies'
        for row in assessments)))
    review_prefixes = article['decision'] != 'reject'
    terminal_position = len(path['nodes']) - 1
    terminal_rejection = next((row for row in article.get('path_review', [])
                               if isinstance(row, dict) and row.get('path_id') == context.path_id
                               and row.get('position') == terminal_position and row.get('action') == 'reject'), None)
    contexts = [_catalog_context_rows(db, dep) for dep in cw_outputs] if review_prefixes else []
    definitions, bindings, outputs = (_definitions(cw_outputs, contexts, evidence[0]['message'],
        aw_ticket_id=context.ticket_id) if review_prefixes else ({}, {}, []))
    endpoints = {**bindings, **{ref: value['target_id'] if value['decision'] == 'merge' else value['object_id']
                               for ref, value in definitions.items() if value['decision'] in ('merge', 'reuse')}}

    def resolve(ref):
        return endpoints.get(ref, ref)

    def definition_for(ref):
        return definitions.get(bindings.get(ref, ref))

    if review_prefixes:
        for row in article.get('path_review', []):
            if row is terminal_rejection:
                continue
            if row['action'] == 'reuse' and path['nodes'][row['position']].get('object_id') in (
                    None, row['object_id']):
                # Legacy responses may repeat source evidence. It has already passed AW
                # checks and stays in the raw audit, not in the writer's replacement fields.
                row.pop('source', None)
                row.pop('quote', None)
            if row.get('action') != 'new':
                continue
            definition = definition_for(row.get('ref'))
            if definition is None:
                raise ValueError('unresolved article prefix has no CW definition')
            if definition['decision'] in ('reuse', 'merge'):
                identity = definition.get('target_id') if definition['decision'] == 'merge' else definition['object_id']
                obj = db.one("""SELECT t.name FROM object_nodes n JOIN tags t ON t.name=n.tag_name
                    WHERE n.id=? AND t.kind='object' AND t.status='active'""", (identity,))
                if obj is None:
                    raise ValueError('CW prefix reuse target is not an active object')
                row.pop('ref', None)
                row.update(action='reuse', object_id=identity)
                if path['nodes'][row['position']].get('object_id') in (None, identity):
                    row.pop('source', None)
                    row.pop('quote', None)
            else:
                row.update(name=definition['name'], one_liner=definition['one_liner'],
                           scope_hint=definition['scope_hint'])
                if definition.get('aliases'):
                    row['aliases'] = definition['aliases']
                if not path['nodes'][row['position']].get('object_id'):
                    row.pop('source', None)
                    row.pop('quote', None)
    terminal = path['nodes'][-1]
    target = terminal['name']
    prefix_reviews = [row for row in article.get('path_review', []) if row is not terminal_rejection]
    decision = dict(article, path_review=prefix_reviews, kind='object', research_body=path['why'])
    if decision['decision'] == 'approve_with_changes':
        decision['decision'] = 'approve'
    if applicable and not terminal_rejection:
        decision.update(tag_name=target, aliases=[])
    else:
        decision['decision'] = 'reject'
        if terminal_rejection:
            decision['research_body'] += '\n\nAW 明确驳回原路径末端：' + terminal_rejection['reason']
    terminal_ref = (terminal.get('object_ref') or terminal.get('object_id')
                     or 'new:' + stable_id('ref', context.message_id, context.path_id, len(path['nodes']) - 1))
    canonical_terminal_ref = resolve(terminal_ref)
    if applicable:
        if terminal_rejection:
            pass
        elif terminal.get('object_id') and (obj := definitions.get(terminal_ref)) and obj['decision'] == 'rename':
            stored = db.one('''SELECT t.one_liner,t.scope_hint,t.aliases_json FROM tags t
                JOIN object_nodes n ON n.tag_name=t.name WHERE n.id=? AND t.kind='object' AND t.status='active' ''',
                            (terminal_ref,))
            if stored is None:
                raise ValueError('CW rename target is not an active object')
            decision.update(decision='approve_with_changes', change='rename', tag_name=obj['new_name'],
                            one_liner=stored['one_liner'], scope_hint=stored['scope_hint'],
                            aliases=json.loads(stored['aliases_json']))
        elif not terminal.get('object_id'):
            obj = definition_for(terminal_ref)
            if not obj:
                raise ValueError('unresolved terminal object')
            if obj['decision'] in ('reuse', 'merge'):
                identity = obj.get('target_id') if obj['decision'] == 'merge' else obj['object_id']
                reused = db.one("""SELECT t.name,t.kind,t.status,t.aliases_json FROM tags t
                    JOIN object_nodes n ON n.tag_name=t.name WHERE n.id=?""", (identity,))
                if not reused or reused['kind'] != 'object' or reused['status'] != 'active':
                    raise ValueError('CW reuse target is not an active object')
                aliases = json.loads(reused['aliases_json'])
                decision['aliases'] = list(dict.fromkeys([*aliases, *obj.get('aliases', [])]))
                if obj['decision'] == 'merge':
                    decision.update(decision='approve_with_changes', change='merge_to_existing',
                                    merge_to_existing=reused['name'])
                    decision.pop('tag_name', None)
                else:
                    decision.update(tag_name=reused['name'])
            else:
                decision.update(tag_name=obj['name'], aliases=obj.get('aliases', []), one_liner=obj['one_liner'],
                                scope_hint=obj['scope_hint'])
        operations = grouped_edge_operations(outputs, resolve)
        placement = operations.pop('placement', {})
        placement.setdefault('reparent', [])
        new_nodes = placement.get('new_nodes', [])
        decision.update(operations)
        for cw, output in zip(cw_outputs, outputs):
            decision.setdefault('used_root_ids', []).extend(output.get('used_root_ids', []))
            if 'edge_decisions' in output:
                continue
            # Legacy attached placements use a ticket-local target placeholder.
            request = cw['request']
            ref = request['object_ref']
            endpoint_ref = resolve(ref)
            terminal_owner = ref in (terminal_ref, bindings.get(terminal_ref))
            raw_placement = output.get('placement') or {}
            if terminal_owner:
                if 'parent_ids' in raw_placement:
                    placement['parent_ids'] = [resolve(p) for p in raw_placement['parent_ids']]
            elif raw_placement.get('parent_ids'):
                placement['reparent'].append({'child_id': endpoint_ref,
                                              'add_parent_ids': [resolve(p) for p in raw_placement['parent_ids']]})
            for node in raw_placement.get('new_nodes', []):
                new_nodes.append({**node, **({'parent_ids': [resolve(p) for p in node['parent_ids']]}
                                             if 'parent_ids' in node else {})})
            for move in raw_placement.get('reparent', []):
                placement['reparent'].append({
                    'child_id': endpoint_ref if move['child_id'] == 'target' else resolve(move['child_id']),
                    **{key: [resolve(parent) for parent in move[key]]
                       for key in ('add_parent_ids', 'remove_parent_ids') if key in move}})
            edge_target = 'target' if terminal_owner and 'parent_ids' in raw_placement else endpoint_ref
            for field in ('edge_reviews', 'withdrawn_edges', 'edge_checks'):
                rows = output.get(field, [])
                normalized = []
                for row in rows:
                    copy = dict(row)
                    for endpoint in ('child_id', 'parent_id'):
                        if copy.get(endpoint) == 'target':
                            copy[endpoint] = edge_target if endpoint == 'child_id' else endpoint_ref
                        elif endpoint == 'child_id' and terminal_owner and resolve(copy.get(endpoint)) == endpoint_ref:
                            copy[endpoint] = edge_target
                        else:
                            copy[endpoint] = resolve(copy.get(endpoint))
                    normalized.append(copy)
                decision.setdefault(field, []).extend(normalized)
        if new_nodes:
            placement['new_nodes'] = new_nodes
        if placement.get('parent_ids') or placement['reparent'] or new_nodes:
            decision['placement'] = placement
        elif not placement['reparent']:
            decision.pop('placement', None)
        decision['used_root_ids'] = list(dict.fromkeys(decision.get('used_root_ids', [])))
    # AW validated the adjustment positions against this path. Only the
    # verified CW creates those positions actually consume can become endpoints.
    consumed_extras = {bindings.get(node['object_id'], node['object_id'])
                       for edit in decision.get('path_adjustments', []) for node in edit.get('extra_nodes', [])}
    extra_creates = {ref: definition for ref, definition in definitions.items()
                     if ref in consumed_extras and definition['decision'] == 'create'}
    detail = {'id': context.ticket_id, 'kind': 'object', 'proposed_name': target, 'evidence': evidence}
    if decision['decision'] == 'reject':
        # The dual wire contract has already validated the raw AW evidence.
        # Legacy worker validation assumes a materialized article path and
        # would reject harmless provisional rows even though this branch writes
        # no article, object, edge, tag, or delivery state.
        if bindings:
            decision['provisional_ref_bindings'] = bindings
        return decision, extra_creates
    effective_target = (decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing'
                        else decision.get('tag_name', target))
    # External catalog definitions supplement the prefix and placement
    # definitions already consumed by the legacy validator.
    catalog_nodes = dict(extra_creates)
    if canonical_terminal_ref.startswith('new:') and all(
            row.get('ref') != canonical_terminal_ref for row in prefix_reviews):
        catalog_nodes[canonical_terminal_ref] = next((row for row in catalog if row['name'] == effective_target),
                                                     decision)
    # Only distinct, source-bound CW requests can prove two positions are
    # the same existing object. AW edits and name matches alone cannot.
    reuse_ids = {(dep['request']['object_ref'], dep['request']['quote']): out['object_id']
                 for dep, out in zip(cw_outputs, outputs) if out['decision'] == 'reuse'
                 and dep['request']['operation'] == 'create'}
    path_refs = [node.get('object_ref') or node.get('object_id') or 'new:' + stable_id(
        'ref', context.message_id, context.path_id, pos) for pos, node in enumerate(path['nodes'])]
    formal_positions = {pos: identity for pos, ref in enumerate(path_refs) if path_refs.count(ref) == 1
                        and (identity := reuse_ids.get((ref, path['nodes'][pos]['quote'])))}
    terminal_matches = {(pos, oid) for pos, oid in formal_positions.items()
                        if pos != terminal_position and oid == formal_positions.get(terminal_position)}
    equivalent_prefix_refs = {ref for ref in set(bindings) | set(bindings.values())
                              if ref != terminal_ref and resolve(ref) == canonical_terminal_ref}
    validate_worker_decision(db, detail, decision, live=True, evidence=evidence, normalize=True,
                             catalog_refs=catalog_nodes, coalesced_prefix_refs=equivalent_prefix_refs,
                             terminal_matches=terminal_matches)
    local_catalog_nodes = [{'ref': ref, 'name': node.get('name', effective_target),
                            'one_liner': node['one_liner'], 'scope_hint': node['scope_hint']}
                           for ref, node in catalog_nodes.items()]
    retained = {(resolve(row['child_id']), resolve(row['parent_id'])) for output in outputs
                for row in output.get('edge_decisions', ()) if row['action'] == 'keep'}
    complete = _validate_catalog_drift(catalog, cw_outputs, evidence, aw_output, contexts)
    if decision.get('placement') or retained:
        index = ScopedReviewIndex(db, detail, catalog)
        index.record_context_reads({'full_tag_index': list(complete.values())})
        index.validate_new_parent_scope(decision, effective_target, all_edges=True,
                                         local_catalog_nodes=local_catalog_nodes)
        if retained:
            index.validate_new_parent_scope({**decision, 'placement': {'reparent': [
                {'child_id': child, 'add_parent_ids': [parent]} for child, parent in sorted(retained)]}},
                effective_target, all_edges=True, local_catalog_nodes=local_catalog_nodes)
    if bindings:
        decision['provisional_ref_bindings'] = bindings
    if len(set(formal_positions.values())) < len(formal_positions):
        decision['formal_reuse_positions'] = formal_positions
    return decision, extra_creates


def _rename_formal_object(conn, object_id, new_name, added_aliases=()):
    row = conn.execute('''SELECT t.name,t.kind,t.aliases_json,t.one_liner,t.scope_hint,t.status,
            t.created_by,t.created_at,t.source_proposal_id
        FROM object_nodes n JOIN tags t ON t.name=n.tag_name WHERE n.id=?''', (object_id,)).fetchone()
    if row is None or row['kind'] != 'object' or row['status'] != 'active':
        raise ValueError('CW rename target is not an active formal object')
    old_name = row['name']
    if new_name == old_name:
        raise ValueError('CW rename must change the formal object name')
    new_key = new_name.strip().casefold()
    aliases, seen = [], set()
    for alias in (*json.loads(row['aliases_json']), *added_aliases):
        key = alias.strip().casefold()
        if key == new_key or key in seen:
            continue
        aliases.append(alias)
        seen.add(key)
    if old_name.strip().casefold() not in seen | {new_key}:
        aliases.append(old_name)
    path_nodes = [dict(node) for node in conn.execute(
        'SELECT path_id,position,object_id,name,quote,scope_hint FROM message_tag_path_nodes WHERE object_id=?',
        (object_id,))]
    conn.execute('DELETE FROM message_tag_path_nodes WHERE object_id=?', (object_id,))
    conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                 (new_name, row['kind'], _json(aliases), row['one_liner'], row['scope_hint'], row['status'],
                  row['created_by'], row['created_at'], row['source_proposal_id']))
    conn.execute('UPDATE message_tags SET tag_name=? WHERE tag_name=?', (new_name, old_name))
    conn.execute('UPDATE object_nodes SET tag_name=? WHERE id=? AND tag_name=?', (new_name, object_id, old_name))
    conn.execute('DELETE FROM tags WHERE name=?', (old_name,))
    conn.executemany('''INSERT INTO message_tag_path_nodes
            (path_id,position,object_id,name,quote,scope_hint) VALUES (?,?,?,?,?,?)''',
                     [(node['path_id'], node['position'], node['object_id'], new_name,
                       node['quote'], node['scope_hint']) for node in path_nodes])


def _create_reviewed_object(conn, name, definition, decision_id, proposal_id):
    conn.execute("INSERT INTO tags VALUES(?,'object',?,?,?,'active','worker',?,?)",
                 (name, _json(definition.get('aliases', [])), definition['one_liner'], definition['scope_hint'],
                  now(), proposal_id))
    identity = ensure_object(conn, name)
    conn.execute('UPDATE object_nodes SET created_by_decision_id=? WHERE id=?', (decision_id, identity))
    return identity


def commit_dual_review(db, store, ticket_id, token, *, aw_output, cw_outputs, evidence, catalog_fingerprint,
                       model_run_ids=None):
    """Join the caller's transaction or take the writer before reading the claim."""
    conn = db.conn
    with (_atomic(conn, 'dual_final_gate') if conn.in_transaction else db.transaction(immediate=True)):
        ticket = store.get(ticket_id)
        if (store.db.conn is not conn or not ticket or ticket['state'] != 'RUNNING_FINAL_GATE'
                or not token or ticket['claim_token'] != token):
            raise ValueError('stale final gate claim')
        if ticket['catalog_fingerprint'] != catalog_fingerprint:
            raise ValueError('stale catalog snapshot')
        dependencies = _frozen_outputs(store, ticket, aw_output, cw_outputs)
        evidence = deepcopy(evidence)
        decision, extra_creates = _build_dual_candidate(
            db, ticket, aw_output=aw_output, cw_outputs=dependencies, evidence=evidence)
        evidence[0].setdefault('proposal_id', None)
        raw = [row['result']['cw_output'] for row in dependencies]
        _check_created_names(db, raw)
        assessments = aw_output.get('message_assessments')
        article_applicable = (aw_output.get('decision') != 'reject' and (assessments is None or any(
            isinstance(row, dict) and row.get('message_id') == ticket['message_id']
            and row.get('applicability') == 'applies' for row in assessments)))
        # _source_path has already proved equality against either the direct
        # request or the catalog-first request's frozen checkpoint path.
        path = evidence[0]['candidate']['path']
        terminal_position = len(path['nodes']) - 1
        applicable = article_applicable and decision['decision'] != 'reject'
        # Assessments judge the original terminal. Approved prefixes remain
        # independent article objects unless AW rejects the entire path.
        write_article_paths = aw_output['decision'] != 'reject'
        if applicable:
            for output in raw:
                if output.get('decision') == 'rename':
                    _rename_formal_object(conn, output['object_id'], output['new_name'], output.get('aliases', []))
        did = stable_id('decision', ticket_id, aw_output, raw, decision)
        target = (decision.get('merge_to_existing') if decision.get('change') == 'merge_to_existing'
                  else decision.get('tag_name')) if decision['decision'] != 'reject' else None
        if ('one_liner' in decision and applicable
                and conn.execute('SELECT 1 FROM object_nodes WHERE tag_name=?', (target,)).fetchone() is None):
            _create_reviewed_object(conn, target, decision, did, evidence[0]['proposal_id'])
        elif applicable and decision.get('change') == 'merge_to_existing':
            existing_aliases = json.loads(conn.execute('SELECT aliases_json FROM tags WHERE name=?', (target,)).fetchone()[0])
            aliases = canonicalize_cw_aliases({'name': target,
                'aliases': [*existing_aliases, *decision.get('aliases', [])]})['aliases']
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?', (_json(aliases), target))
        if write_article_paths:
            catalog_refs = {}
            bindings = decision.get('provisional_ref_bindings', {})
            ref = None
            if applicable and not path['nodes'][-1].get('object_id'):
                ref = (path['nodes'][-1].get('object_ref')
                       or 'new:' + stable_id('ref', ticket['message_id'], ticket['path_id'], terminal_position))
                catalog_refs[ref] = ensure_object(conn, target)
                if ref in bindings:
                    catalog_refs[bindings[ref]] = catalog_refs[ref]
            for key, definition in extra_creates.items():
                if key not in catalog_refs:
                    catalog_refs[key] = _create_reviewed_object(
                        conn, definition['name'], definition, did, evidence[0]['proposal_id'])
            apply_path_review(conn, evidence, decision, did, target, {ticket['message_id']},
                              catalog_refs=catalog_refs, coalesced_refs=bindings, terminal_ref=ref,
                              formal_positions=decision.get('formal_reuse_positions'))
        result = {'ticket_id': ticket_id, 'decision_id': did, 'tag_name': target, 'decision': decision,
                  'aw_output': aw_output, 'cw_outputs': raw, 'model_run_ids': model_run_ids or {}}
        if not store.finish_final_gate(ticket_id, token, committed=True, result=result, conn=conn):
            raise ValueError('stale final gate claim')
        return result
