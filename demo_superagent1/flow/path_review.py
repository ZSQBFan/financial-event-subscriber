"""Review article path nodes independently of the persistent directory graph."""
from __future__ import annotations

import json

from ..db import now
from ..objects import apply_placement, ensure_object
from ..output_repair import MISSING, describe_value
from ..quotes import find_quote


def evidence_paths(evidence):
    return [(ev, ev.get('candidate', {}).get('path')) for ev in evidence
            if isinstance(ev.get('candidate', {}).get('path'), dict)]


def article_structure_errors(db, evidence, decision):
    """Validate article path coverage without applying catalog or edge rules.

    This is intentionally smaller than ``validate_path_review``: raw AW output
    still contains provisional refs, while the full path validator runs after
    CW definitions have been materialized by the Final Gate.
    """
    from .article_adjustments import adjustment_errors

    errors = adjustment_errors(evidence_paths(evidence), decision, normalize=False)
    expected = {}
    for ev, path in evidence_paths(evidence):
        pid, nodes = path.get('path_id'), path.get('nodes')
        if not isinstance(pid, str) or not isinstance(nodes, list) or not nodes:
            continue
        for position, node in enumerate(nodes[:-1]):
            if isinstance(node, dict):
                expected[(pid, position)] = (ev, node)

    rows = decision.get('path_review', [])
    reviewed = {(row.get('path_id'), row.get('position')) for row in rows
                if isinstance(row, dict)} if isinstance(rows, list) else set()
    terminal_names = set()
    if decision.get('decision') == 'approve':
        terminal_names.add(decision.get('tag_name'))
    elif decision.get('decision') == 'approve_with_changes':
        terminal_names.add(decision.get('merge_to_existing' if decision.get('change') == 'merge_to_existing'
                                       else 'tag_name'))
    for key, (ev, node) in expected.items():
        if key in reviewed:
            continue
        object_id = node.get('object_id')
        if not isinstance(object_id, str) or not object_id.strip():
            errors['/path_review'] = (
                f'path_review 缺少待解析前缀 {[key]!r}；有效正式前缀默认保留，末端由主判决审核。')
            continue
        row = db.one('''SELECT t.name FROM object_nodes n JOIN tags t ON t.name=n.tag_name
                        WHERE n.id=? AND t.kind='object' AND t.status='active' ''', (object_id,))
        if row is not None and row[0] in terminal_names and ev['message_id'] not in {
                item.get('message_id') for item in decision.get('message_assessments', [])
                if isinstance(item, dict) and item.get('applicability') in ('does_not_apply', 'unresolved')
        }:
            errors['/path_review'] = (
                f'默认保留前缀 {[key]!r} 与末端指向同一对象。请核对末端判决；'
                '确需删除重复前缀时，以 reject 行给出 source、quote 和 reason。')
    return errors


def _active_object(conn, identity):
    if not isinstance(identity, str) or not identity.strip():
        return None
    return conn.execute(
        "SELECT t.name FROM object_nodes n JOIN tags t ON t.name=n.tag_name "
        "WHERE n.id=? AND t.kind='object' AND t.status='active'", (identity,)).fetchone()


def validate_path_review(db, evidence, decision, *, normalize=False, catalog_refs=()):
    """Return pointer-addressed defects; prefix actions never imply directory edges."""
    from .article_adjustments import adjustment_errors
    errors = adjustment_errors(evidence_paths(evidence), decision, normalize=normalize)
    if (decision.get('decision') == 'reject' and isinstance(decision.get('placement'), dict)
            and 'parent_ids' in decision['placement']):
        errors['/placement/parent_ids'] = '末端驳回后 parent_ids 没有明确目标，请用 reparent.child_id 显式指定对象。'
    expected = {}
    for ev, path in evidence_paths(evidence):
        pid, nodes = path.get('path_id'), path.get('nodes')
        if not isinstance(pid, str) or not pid.strip() or not isinstance(nodes, list) or not nodes:
            errors['/path_review'] = '工单路径缺少有效 path_id 或 nodes，请重建路径工单。'
            continue
        for position, node in enumerate(nodes):
            if not isinstance(node, dict) or not (quote := find_quote(ev['message'], node.get('quote'))):
                errors['/path_review'] = f'路径 {pid} 第 {position} 级缺少标题或正文逐字引文。'
            elif normalize:
                node['quote'] = quote
            if position < len(nodes) - 1:
                expected[(pid, position)] = (ev, node)
    rows = decision.get('path_review', [])
    if not isinstance(rows, list):
        return {**errors, '/path_review': 'path_review 须为数组。'}
    seen, refs, prefix_names = set(), set(catalog_refs), set()
    action_fields = {'object_id', 'name', 'one_liner', 'scope_hint', 'aliases', 'ref', 'source', 'quote'}
    for index, row in enumerate(rows):
        base = f'/path_review/{index}'
        if not isinstance(row, dict):
            errors[base] = '路径判决须为对象。'
            continue
        unknown = row.keys() - ({'path_id', 'position', 'action', 'reason'} | action_fields)
        for key in sorted(unknown):
            errors[f'{base}/{key}'] = '未定义字段，请使用路径判决协议。'
        position = row.get('position')
        key = (row.get('path_id'), position) if isinstance(row.get('path_id'), str) and type(position) is int else None
        if key not in expected or key in seen:
            errors[f'{base}/position'] = (f'{base}/position 只允许合法的前缀位置 (path_id, position)，'
                                         f'当前可用值为 {list(expected)}。'
                                         '若是重复声明，请删除这一行并保留第一行；末端仅在顶层 decision 判决。')
        else:
            seen.add(key)
        action = row.get('action')
        if action not in ('reuse', 'new', 'reject'):
            errors[f'{base}/action'] = 'action 仅允许 reuse、new、reject。'
        prior = expected[key][1] if key in expected else None
        prior_id = prior.get('object_id') if isinstance(prior, dict) else None
        known_identity = isinstance(prior_id, str) and bool(prior_id.strip())
        same_identity = known_identity and action == 'reuse' and row.get('object_id') == prior_id
        removes_original = action == 'reject' or (known_identity and (
            action == 'new' or (action == 'reuse' and not same_identity)))
        if not same_identity or 'reason' in row:
            if not isinstance(row.get('reason'), str) or not row['reason'].strip():
                errors[f'{base}/reason'] = (f'{base}/reason 收到 {describe_value(row.get("reason", MISSING))}。'
                                           '请给出非空审核理由。')
        allowed = {'reuse': {'object_id'}, 'new': {'name', 'one_liner', 'scope_hint', 'aliases', 'ref'}}
        permitted = allowed.get(action, set()) if isinstance(action, str) else set()
        if removes_original:
            permitted |= {'source', 'quote'}
        for field in (action_fields & row.keys()) - permitted:
            errors[f'{base}/{field}'] = f'{action!r} 判决不使用该字段，请移除冲突字段。'
        if removes_original and key in expected:
            ev, _ = expected[key]
            if row.get('source') != ev['message_id']:
                errors[f'{base}/source'] = (f'{base}/source 收到 {describe_value(row.get("source", MISSING))}。'
                                           f'删除或替换路径节点须引用本路径所属的消息 ID {ev["message_id"]!r}。')
            if not (quote := find_quote(ev['message'], row.get('quote'))):
                errors[f'{base}/quote'] = (f'{base}/quote 收到 {describe_value(row.get("quote", MISSING))}。'
                                          '请从本路径所属消息的标题或正文连续摘录能支持本项冲突理由的逐字引文。')
            elif normalize:
                row['quote'] = quote
        if action == 'reuse':
            if _active_object(db.conn, row.get('object_id')) is None:
                errors[f'{base}/object_id'] = 'reuse 仅可填已有正式对象 ID。缺少对象时改为 new 并提供定义和范围，局部 ref 不可用于 reuse。'
            elif key in expected and not same_identity:
                # Literal identity is checkable. Non-literal synonym judgments
                # still use the normal scope and evidence review.
                import json
                reason = row.get('reason')
                if isinstance(reason, str) and any(s in reason for s in (
                        '逐字命中', '逐字一致', '字面完全相同', 'exact name match')):
                    record = db.one('SELECT t.name,t.aliases_json,t.scope_hint FROM tags t '
                                    'JOIN object_nodes n ON n.tag_name=t.name WHERE n.id=?', (row['object_id'],))
                    message = expected[key][0]['message']
                    names = [record[0], *json.loads(record[1])]
                    if not any(name and name.casefold() in (message.get(field) or '').casefold()
                               for name in names for field in ('title', 'body')):
                        errors[base + '/object_id'] = (
                            f'声称逐字命中，但 {row["object_id"]} 的真实名称与别名 {names!r} 均未出现在本消息。'
                            f'实际范围：{record[2]}。原始候选：{prior.get("name")!r}。请重新核对，不能用较宽的'
                            '采购或行业描述推断具体项目。若确属同义，说明原文如何支持同一主体和范围；'
                            '否则改为正确对象、按原文新建或带本条引文驳回该前缀。')
        if action == 'new':
            if isinstance(row.get('name'), str):
                prefix_names.add(row['name'].strip().casefold())
            for field in ('name', 'one_liner', 'scope_hint'):
                if not isinstance(row.get(field), str) or not row[field].strip():
                    errors[f'{base}/{field}'] = '新建前缀须给出非空名称、定义与范围。'
            aliases = row.get('aliases', [])
            if not isinstance(aliases, list):
                errors[f'{base}/aliases'] = '新建前缀别名须为字符串数组。'
            else:
                seen_aliases = set()
                for alias_index, alias in enumerate(aliases):
                    alias_path = f'{base}/aliases/{alias_index}'
                    if not isinstance(alias, str) or not alias.strip():
                        errors[alias_path] = '新建前缀别名须为非空字符串。'
                        continue
                    normalized = alias.strip().casefold()
                    if normalized == row.get('name', '').strip().casefold() or normalized in seen_aliases:
                        errors[alias_path] = '别名不得与规范名或同组别名重复。'
                    seen_aliases.add(normalized)
        if 'ref' in row:
            ref = row['ref']
            if action != 'new' or not isinstance(ref, str) or not ref.startswith('new:') or ref == 'new:' or ref in refs:
                errors[f'{base}/ref'] = 'ref 须为唯一 new: 局部引用，且仅用于新建前缀。'
            else:
                refs.add(ref)
    terminal = None
    if decision.get('decision') == 'approve':
        terminal = decision.get('tag_name')
    elif decision.get('decision') == 'approve_with_changes':
        terminal = decision.get('merge_to_existing' if decision.get('change') == 'merge_to_existing' else 'tag_name')
    assessments = decision.get('message_assessments')
    excluded = [row.get('message_id') for row in assessments if isinstance(row, dict)
                and row.get('applicability') in ('does_not_apply', 'unresolved')] if isinstance(assessments, list) else []
    missing, duplicates = [], []
    for key, (ev, node) in expected.items():
        if key in seen or not isinstance(node, dict):
            continue
        stored = _active_object(db.conn, node.get('object_id'))
        if stored is None:
            missing.append(key)
        elif stored[0] == terminal and ev['message_id'] not in excluded:
            duplicates.append(key)
    if missing:
        errors['/path_review'] = f'path_review 缺少待解析前缀 {sorted(missing)!r}；有效正式前缀默认保留，末端由主判决审核。'
    if duplicates:
        errors['/path_review'] = (errors.get('/path_review', '') +
                                  f' 默认保留前缀 {sorted(duplicates)!r} 与末端指向同一对象。请核对末端判决；'
                                  '确需删除重复前缀时，以 reject 行给出 source、quote 和 reason。').strip()
    placement = decision.get('placement')
    errors.update(validate_placement(db, placement, refs))
    if isinstance(placement, dict) and isinstance(placement.get('new_nodes'), list):
        for i, node in enumerate(placement['new_nodes']):
            if (isinstance(node, dict) and isinstance(node.get('name'), str)
                    and node['name'].strip().casefold() in prefix_names):
                errors[f'/placement/new_nodes/{i}'] = (
                    f'/placement/new_nodes/{i} 与 /path_review 中的 new 声明重复。'
                    '删除该 placement/new_nodes 项，保留 path_review 的 ref；'
                    '如须调整前缀父级，用 reparent 显式指定。')
    return errors


def validate_placement(db, placement, prefix_refs):
    """Check directory shapes and references before the model repair boundary."""
    if placement is None:
        return {}
    errors = {}
    if not isinstance(placement, dict):
        return {'/placement': 'placement 须为对象。'}
    for key in placement.keys() - {'parent_ids', 'new_nodes', 'reparent'}:
        errors[f'/placement/{key}'] = '未定义的目录操作字段。'
    identities = {row[0] for row in db.all(
        "SELECT n.id FROM object_nodes n JOIN tags t ON t.name=n.tag_name WHERE t.kind='object' AND t.status='active'")}
    refs = set(prefix_refs)

    def entries(field):
        value = placement.get(field, [])
        if not isinstance(value, list):
            errors[f'/placement/{field}'] = '须为数组。'
            return []
        return value

    new_nodes = entries('new_nodes')
    for index, node in enumerate(new_nodes):
        base = f'/placement/new_nodes/{index}'
        if not isinstance(node, dict):
            errors[base] = '新目录节点须为对象。'
            continue
        for field in node.keys() - {'ref', 'name', 'one_liner', 'scope_hint', 'parent_ids'}:
            errors[f'{base}/{field}'] = '未定义的目录节点字段。'
        for field in ('name', 'one_liner', 'scope_hint'):
            if not isinstance(node.get(field), str) or not node[field].strip():
                errors[f'{base}/{field}'] = '新目录节点须给出非空名称、定义与范围。'
        ref = node.get('ref')
        if not isinstance(ref, str) or not ref.startswith('new:') or ref == 'new:' or ref in refs:
            errors[f'{base}/ref'] = '须为唯一 new: 局部引用，且与前缀引用不同。'
        else:
            refs.add(ref)

    def identity(value, path):
        if not isinstance(value, str) or value not in identities | refs:
            errors[path] = '请选择有效正式对象 ID 或本次审核声明的 new: 引用。'

    def parents(value, path):
        if not isinstance(value, list):
            errors[path] = '父级 ID 须为数组。'
            return
        for index, value in enumerate(value):
            identity(value, f'{path}/{index}')

    if 'parent_ids' in placement:
        parents(placement['parent_ids'], '/placement/parent_ids')
    assigned = set()
    for index, node in enumerate(new_nodes):
        if isinstance(node, dict) and 'parent_ids' in node:
            parents(node['parent_ids'], f'/placement/new_nodes/{index}/parent_ids')
            if isinstance(node.get('ref'), str):
                assigned.add(node['ref'])
    for index, move in enumerate(entries('reparent')):
        base = f'/placement/reparent/{index}'
        if not isinstance(move, dict):
            errors[base] = '回挂操作须为对象。'
            continue
        for field in move.keys() - {'child_id', 'remove_parent_ids', 'add_parent_ids'}:
            errors[f'{base}/{field}'] = '未定义的回挂字段。'
        identity(move.get('child_id'), f'{base}/child_id')
        child = move.get('child_id')
        if not isinstance(child, str) or not child.strip():
            errors[f'{base}/child_id'] = (
                f'{base}/child_id 缺失或为空；允许填写已有正式对象 ID 或 new: 局部引用（须为本次审核声明）。'
                f'请删除该 placement 项，或补齐 child_id 后再保留 remove_parent_ids/add_parent_ids。')
        if isinstance(child, str):
            if child in assigned:
                previous = next((i for i, prior in enumerate(entries('reparent')[:index])
                                 if isinstance(prior, dict) and prior.get('child_id') == child), None)
                previous_path = f'/placement/reparent/{previous}' if previous is not None else '/placement/new_nodes/*/parent_ids'
                errors[f'{base}/child_id'] = (
                    f'{base}/child_id 与已有父级命令冲突；同一 child_id 只能有一条父级声明。'
                    f'保留 {previous_path}，删除本项，或将 remove_parent_ids/add_parent_ids 合并到同一行；'
                    '新节点也可改为只在 new_nodes.parent_ids 一次列全父级。')
            assigned.add(child)
        for field in ('remove_parent_ids', 'add_parent_ids'):
            if field in move:
                parents(move[field], f'{base}/{field}')
    return errors


def path_changes(decision):
    """Whether path or directory work requires research citations."""
    rows = decision.get('path_review')
    return bool(decision.get('placement')) or any(row.get('action') == 'new'
        for row in (rows if isinstance(rows, list) else []) if isinstance(row, dict))


def _coalesce_positions(group, positions, position_refs, bindings, terminal, formal_positions):
    """Fold only identities independently verified by CW in this output chain."""
    by_identity = {}
    for position in group:
        by_identity.setdefault(positions[position]['object_id'], []).append(position)
    omit = set()
    for identity, duplicates in by_identity.items():
        if len(duplicates) < 2:
            continue
        refs = {position_refs.get(position) for position in duplicates}
        canonical = {bindings.get(ref, ref) for ref in refs}
        formal = all(formal_positions.get(p) == identity for p in duplicates)
        provisional = (None not in refs and len(refs) == len(duplicates) and len(canonical) == 1
                       and refs.intersection(bindings))
        if not formal and not provisional:
            raise ValueError('/path_review 审核后同一路径出现重复对象，请合并重复层或驳回该级。')
        keep = terminal if terminal in duplicates else duplicates[0]
        omit.update(position for position in duplicates if position != keep)
    return [positions[position] for position in group if position not in omit]


def apply_path_review(conn, evidence, decision, decision_id, target_name, applicable, *, catalog_refs=None,
                      coalesced_refs=None, terminal_ref=None, formal_positions=None):
    """Write reviewed objects, explicit placement and article paths in the caller transaction."""
    from ..paths import save_path

    reviews = {(row['path_id'], row['position']): row for row in decision.get('path_review', [])}
    refs, resolved, created = dict(catalog_refs or {}), {}, {}
    bindings = coalesced_refs or {}
    shared = set(bindings) | set(bindings.values())
    for key, row in reviews.items():
        if row['action'] == 'reject':
            continue
        if row['action'] == 'new':
            name = row['name']
            metadata = (row['one_liner'], row['scope_hint'])
            wire_ref = row.get('ref')
            canonical = bindings.get(wire_ref, wire_ref) if wire_ref in shared else None
            if canonical in refs:
                identity = refs[canonical]
                if (stored := _active_object(conn, identity)) is None or stored[0] != name:
                    raise ValueError('/path_review 本组临时复用的对象定义已变化。')
            elif name in created:
                identity, previous = created[name]
                if previous != metadata:
                    raise ValueError(f'/path_review 同名新前缀 {name!r} 的定义或范围冲突。')
            # A concurrent equal name must be reviewed as reuse; never silently merge scopes.
            elif conn.execute('SELECT 1 FROM tags WHERE lower(name)=lower(?) OR EXISTS (SELECT 1 FROM json_each(tags.aliases_json) WHERE lower(value)=lower(?))',
                            (name, name)).fetchone():
                raise ValueError(f'/path_review 新建名称 {name!r} 已存在或命中别名，请核对范围并改为显式复用。')
            else:
                conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                             (name, 'object', json.dumps(row.get('aliases', []), ensure_ascii=False,
                                                         separators=(',', ':')),
                              row['one_liner'], row['scope_hint'], 'active', 'worker', now(),
                              next(ev['proposal_id'] for ev, path in evidence_paths(evidence) if path['path_id'] == key[0])))
                identity = ensure_object(conn, name)
                conn.execute('UPDATE object_nodes SET created_by_decision_id=? WHERE id=?', (decision_id, identity))
                created[name] = identity, metadata
            if canonical is not None:
                refs[canonical] = identity
        else:
            identity = row['object_id']
            stored = _active_object(conn, identity)
            if stored is None:
                raise ValueError('/path_review 复用对象已失效，请重审。')
            name = stored[0]
        resolved[key] = {'object_id': identity, 'name': name}
        if row.get('ref'):
            refs[row['ref']] = identity
    for source, target in bindings.items():
        if target in refs:
            refs[source] = refs[target]
    for _, original in evidence_paths(evidence):
        for position, node in enumerate(original['nodes'][:-1]):
            key = original['path_id'], position
            if key in reviews:
                continue
            identity = node.get('object_id')
            stored = _active_object(conn, identity)
            if stored is None:
                raise ValueError(f'/path_review 默认保留的对象 {key!r} 已失效，请重审。')
            resolved[key] = {'object_id': identity, 'name': stored[0]}
    placement = decision.get('placement')
    if placement:
        if not target_name and 'parent_ids' in placement:
            raise ValueError('/placement/parent_ids 末端驳回后须以 reparent.child_id 指定操作对象。')
        placement_target = ensure_object(conn, target_name) if target_name else next(
            (node['object_id'] for node in resolved.values()), None)
        if placement_target is None:
            raise ValueError('/placement 需要一个获批正式对象作为目录操作目标。')
        apply_placement(conn, placement_target, placement, decision_id, refs=refs)
    adjustments = {row['path_id']: row for row in decision.get('path_adjustments', [])}
    for ev in evidence:
        original = ev.get('candidate', {}).get('path')
        positions = {}
        position_refs = {}
        last = None
        if original:
            for position, node in enumerate(original['nodes'][:-1]):
                if approved := resolved.get((original['path_id'], position)):
                    positions[position] = {**approved, 'quote': node['quote']}
                    position_refs[position] = reviews.get((original['path_id'], position), {}).get('ref')
        if target_name and ev['message_id'] in applicable:
            assessment = next((row for row in decision.get('message_assessments', [])
                               if row['message_id'] == ev['message_id']), {})
            last = len(original['nodes']) - 1 if original else 0
            positions[last] = {'object_id': ensure_object(conn, target_name), 'name': target_name,
                               'quote': assessment.get('quote', ev['quote'])}
            position_refs[last] = terminal_ref
        edit = adjustments.get(original['path_id']) if original else None
        if edit:
            for offset, extra in enumerate(edit.get('extra_nodes', [])):
                key = extra['object_id']
                identity = refs.get(key, key)
                if key.startswith('new:') and key not in refs:
                    local = next((n for n in (placement or {}).get('new_nodes', []) if n['ref'] == key), None)
                    if local:
                        stored = conn.execute('SELECT id FROM object_nodes WHERE tag_name=? AND created_by_decision_id=?',
                                              (local['name'], decision_id)).fetchone()
                        if stored:
                            identity = stored[0]
                obj = _active_object(conn, identity)
                if obj is None or any(n['object_id'] == identity for n in positions.values()):
                    raise ValueError('/path_adjustments 补充节点须指向独立有效的正式对象或本判决审核的新建对象。')
                positions[len(original['nodes']) + offset] = dict(object_id=identity, name=obj[0], quote=extra['quote'])
        if edit and set().union(*edit['paths']) != positions.keys():
            raise ValueError('/path_adjustments 实际批准位置发生变化，请重新审核。')
        groups = edit['paths'] if edit else [list(positions)] if positions else []
        for group in groups:
            nodes = _coalesce_positions(group, positions, position_refs, bindings, last, formal_positions or {})
            path = {'why': original['why'] if original else decision['research_body'], 'nodes': nodes}
            if edit:
                from ..db import stable_id
                path['path_id'] = stable_id('path', ev['message_id'], original['path_id'], group)
                path['why'] = edit['reason']
            elif original:
                path['path_id'] = original['path_id']
            save_path(conn, ev['message_id'], path, source='worker',
                      proposal_id=ev['proposal_id'], decision_id=decision_id)
