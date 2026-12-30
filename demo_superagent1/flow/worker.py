"""Validate and apply review decisions to the tag directory and messages."""
from __future__ import annotations

import json
from typing import Any

from ..citation_audit import external_citation_errors, store_citations
from ..db import Database, now, stable_id
from ..object_tagging import valid_quote
from ..quotes import find_quote
from ..output_repair import MISSING, describe_value, legacy_pointer, pointer, worker_fields
from .handoff import refresh_handoff
from .ledger import _json, set_stage
from .tickets import ticket_detail
from .path_review import apply_path_review, validate_path_review

KINDS = {'entity', 'theme', 'asset'}


def _nonblank(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _material_rows(value) -> list[dict]:
    if not isinstance(value, list):
        return []
    return [{key: row[key] for key in ('source_url', 'quote', 'source_type') if _nonblank(row.get(key))}
            if isinstance(row, dict) else {} for row in value]


def _complete_materials(value) -> list[dict]:
    return [row for row in _material_rows(value) if 'source_url' in row and 'quote' in row]


def _missing_materials(value) -> list[str]:
    if isinstance(value, list) and not value:
        return []
    if _complete_materials(value):
        return []
    return [f'external_citations[{i}].{key}' for i, row in enumerate(_material_rows(value) or [{}])
            for key in ('quote', 'source_url') if key not in row]


def _merge_materials(original: dict, supplement: dict, *, research=None) -> dict:
    combined = [row for row in _material_rows(original.get('external_citations'))
                if ('source_url' in row or 'quote' in row)
                and (research is None or not external_citation_errors([row], research))]
    for row in _complete_materials(supplement.get('external_citations')):
        if any(prior.get('source_url') == row['source_url'] and prior.get('quote') == row['quote']
               for prior in combined):
            continue
        incomplete = [i for i, prior in enumerate(combined)
                      if ('quote' not in prior and prior['source_url'] == row['source_url'])
                      or ('source_url' not in prior and prior['quote'] == row['quote'])]
        if len(incomplete) == 1:
            i = incomplete[0]
            combined[i] = {**combined[i], **row}
        else:
            combined.append(row)
    revised = {**original, 'external_citations': combined}
    if _nonblank(support := supplement.get('research_support')):
        revised['research_body'] = original['research_body'] + '\n\n外引如何支持变更：' + support
    return revised


class WorkerFormatError(ValueError):
    """Shape errors eligible for bounded model repair."""

    def __init__(self, message: str, feedback=None):
        super().__init__(message)
        self.feedback = feedback or {'': message}


class MissingMaterials(WorkerFormatError):
    def __init__(self, fields, feedback=None):
        self.fields = fields
        message = '缺少同一组外引中的资料片段或来源：' + '、'.join(fields)
        if feedback is None:
            feedback = {legacy_pointer(field): message for field in fields}
        super().__init__(message, feedback)


class WorkerRewriteRequired(WorkerFormatError):
    """Unknown result fields can contain information the full rewrite must retain."""


def _check_worker_output_fields(decision, kind):
    if not isinstance(decision, dict):
        return
    feedback = {
        pointer(key): f'{pointer(key)} 是未定义字段，收到 {describe_value(decision[key])}。'
                      '请保留其中有依据的信息，将其归入合法字段后重写完整结果。'
        for key in sorted(decision.keys() - set(worker_fields(kind)))
    }
    if feedback:
        raise WorkerRewriteRequired('；'.join(feedback.values()), feedback)


class WorkerKindConflict(ValueError):
    """The worker explicitly chose a valid category different from the ticket's."""

    def __init__(self, ticket_kind: str, model_kind: str, original_research_body):
        self.details = {'ticket_kind': ticket_kind, 'model_kind': model_kind,
                        'original_research_body': original_research_body}
        super().__init__(f'/kind 收到 {model_kind!r}，与工单类别 {ticket_kind!r} 冲突。'
                         '若研究支持不同类别，请给出 reject 并说明依据，省略 kind')


def _worker_action(db: Database, ticket, decision: dict, *, live: bool, multiple_messages: bool):
    dtype = decision.get('decision')
    action, target, existing = dtype, None, None
    required = {'decision', 'research_body'}
    if dtype in ('approve', 'approve_with_changes'):
        action, target_field = 'new', 'tag_name'
        if dtype == 'approve_with_changes':
            if decision.get('change') == 'merge_to_existing':
                action, target_field = 'merge', 'merge_to_existing'
            required.update(('change', target_field))
        target = decision.get(target_field, ticket['proposed_name'] if dtype == 'approve' else None)
        if isinstance(target, str) and target.strip():
            existing = db.one('SELECT * FROM tags WHERE name=?', (target,))
            if action == 'new' and not existing:
                required.update(('one_liner', 'scope_hint'))
            elif action == 'new' and dtype == 'approve':
                action = 'attach'
        if live:
            required.update(('aliases', 'kind'))
            if multiple_messages:
                required.add('message_assessments')
    return action, target, existing, required


def validate_worker_decision(db: Database, ticket, decision, *, live: bool = False, evidence=None, normalize=False,
                              research=(), catalog_refs=(), coalesced_prefix_refs=(), terminal_matches=()):
    errors = {}

    def fail(path, message):
        errors[path] = message

    def raise_errors():
        raise WorkerFormatError('；'.join(errors.values()),
                                {path if path.startswith('/') else legacy_pointer(path): reason
                                 for path, reason in errors.items()})

    def expect(field, value, description, ok):
        if ok:
            return
        location = legacy_pointer(field) or '根节点'
        actual = describe_value(value)
        fail(field, f'{location} 缺失，请补填{description}' if value is MISSING else
             f'{location} 期望{description}，收到 {actual}，请改为符合要求的值')

    def nonblank(value):
        return isinstance(value, str) and bool(value.strip())

    def text(container, key, path):
        value = container.get(key, MISSING)
        expect(path, value, '非空字符串', nonblank(value))

    def rows(field, keys):
        values = decision.get(field, [])
        expect(field, values, '数组', isinstance(values, list))
        if isinstance(values, list):
            for i, value in enumerate(values):
                path = f'{field}[{i}]'
                expect(path, value, '对象', isinstance(value, dict))
                if isinstance(value, dict):
                    for key in keys:
                        text(value, key, f'{path}.{key}')

    expect('', decision, 'JSON 对象', isinstance(decision, dict))
    if errors:
        raise_errors()
    dtype = decision.get('decision', MISSING)
    if 'used_root_ids' in decision:
        value = decision['used_root_ids']
        expect('used_root_ids', value, '根对象 ID 的字符串数组',
               isinstance(value, list) and all(isinstance(identity, str) and identity.strip() for identity in value))
        if isinstance(value, list):
            roots = {row['id'] for row in db.all(
                'SELECT id FROM object_nodes n WHERE NOT EXISTS (SELECT 1 FROM object_edges e WHERE e.child_id=n.id)')}
            for i, identity in enumerate(value):
                if isinstance(identity, str) and identity not in roots:
                    fail(f'used_root_ids[{i}]', '使用本轮目录的有效顶层对象 ID。')
    expect('decision', dtype, 'approve、approve_with_changes 或 reject',
           dtype in ('approve', 'approve_with_changes', 'reject'))
    evidence = ticket_detail(db, ticket['id'])['evidence'] if evidence is None else evidence
    if ticket['kind'] == 'object':
        from .edge_review import edge_errors
        errors.update(validate_path_review(db, evidence, decision, normalize=normalize, catalog_refs=catalog_refs))
        errors.update(edge_errors(decision))
    messages = {row['message_id']: row['message'] for row in evidence}
    message_ids = set(messages)
    action, target, existing, required = _worker_action(db, ticket, decision, live=live,
                                                          multiple_messages=len(message_ids) > 1)
    missing_material_fields = None
    materials = decision.get('external_citations', [])
    # A nonempty citation claim requests outside support; empty lists are valid
    # when the message and catalog already support the decision.
    if live and ('external_citations' in decision or materials):
        citation_errors = external_citation_errors(materials, research)
        if citation_errors:
            fields = []
            for path in citation_errors:
                parts = path.split('/')
                fields.append(f'external_citations[{parts[2]}].{parts[3]}' if len(parts) == 4
                              else 'external_citations')
            missing_material_fields = fields
        errors.update(citation_errors)
    if live and ticket['kind'] == 'object' and isinstance(target, str):
        placement = decision.get('placement')
        parents = placement.get('parent_ids') if isinstance(placement, dict) else None
        if existing and isinstance(parents, list):
            node = db.one('SELECT id FROM object_nodes WHERE tag_name=?', (target,))
            if node and node[0] in parents:
                fail('/placement/parent_ids', f'末端已复用 {target!r}（{node[0]}），不能作为自己的父级。'
                     '无需改变归属时请省略 placement，保留原有全部父级。')
            moves = placement.get('reparent')
            if node and isinstance(moves, list):
                for i, move in enumerate(moves):
                    if isinstance(move, dict) and move.get('child_id') == node[0]:
                        fail(f'/placement/reparent/{i}/child_id',
                             f'末端 {target!r} 已用 parent_ids 设置父级。请只保留一种操作，'
                             '用 parent_ids 列出所有有效父级，或仅用 reparent 增删指定边。')
        if isinstance(placement, dict) and isinstance(placement.get('new_nodes'), list):
            for i, row in enumerate(placement['new_nodes']):
                if (isinstance(row, dict) and isinstance(row.get('name'), str)
                        and row['name'].strip().casefold() == target.strip().casefold()):
                    fail(f'/placement/new_nodes/{i}', f'末端 {target!r} 已由顶层判决声明，请删除重复目录项；'
                         '将其有效父级迁入 placement.parent_ids，审核边的 child_id 使用 target。')
        if action == 'merge' and not existing:
            obj = db.one('SELECT tag_name FROM object_nodes WHERE id=?', (target,))
            if obj:
                fail('/merge_to_existing', f'需要规范名而非 ID，请核对是否应填写 {obj[0]!r}。')
        prefix_rows = decision.get('path_review')
        for i, row in enumerate(prefix_rows if isinstance(prefix_rows, list) else []):
            if not isinstance(row, dict) or row.get('action') == 'reject':
                continue
            if row.get('action') == 'reuse' and isinstance(row.get('object_id'), str):
                if type(row.get('position')) is int and (row['position'], row['object_id']) in terminal_matches:
                    continue
                obj = db.one('SELECT tag_name FROM object_nodes WHERE id=?', (row['object_id'],))
                prefix = obj[0] if obj else None
            else:
                prefix = row.get('name')
            if (isinstance(prefix, str) and prefix.strip().casefold() == target.strip().casefold()
                    and not (row.get('action') == 'new' and row.get('ref') in coalesced_prefix_refs)):
                fail(f'/path_review/{i}/action', '前缀与末端指向同一对象。主判决仅审核末端，分别判断上级，若重复则驳回重复前缀。')
    for field in ('research_body', 'tag_name', 'merge_to_existing', 'one_liner', 'scope_hint'):
        if field in decision or field in required:
            text(decision, field, field)
    if ticket['kind'] == 'object' and dtype != 'approve_with_changes' and (
            decision.get('change') is not None or decision.get('merge_to_existing') is not None):
        fail('/change', f'判决 {dtype!r} 与变更指令冲突。若确需合并，请完整重答：decision="approve_with_changes"、'
             'change="merge_to_existing"，merge_to_existing 填已有规范名，省略 tag_name。'
             '若只批准或驳回原提案，请移除 change 与 merge_to_existing。')
    if 'change' in decision or 'change' in required:
        change = decision.get('change', MISSING)
        expect('change', change, '字符串字面量 "rename" 或 "merge_to_existing"，不是对象或 ID。'
               '改名时顶层填 "change":"rename","tag_name":"新规范名"；合并时顶层填 '
               '"change":"merge_to_existing","merge_to_existing":"已有规范名"', change in ('rename', 'merge_to_existing'))
        merge = decision.get('merge_to_existing')
        if isinstance(merge, str) and ticket['kind'] == 'object' and live and change != 'merge_to_existing':
            node = db.one('SELECT tag_name FROM object_nodes WHERE id=?', (merge,))
            canonical = node[0] if node else merge
            fail('/merge_to_existing', f'合并须同时在顶层填写 change="merge_to_existing" 和 merge_to_existing={canonical!r}；'
                 '若只是改名，移除合并字段。')
    if 'kind' in decision or 'kind' in required:
        kind = decision.get('kind', MISSING)
        valid_kind = isinstance(kind, str) and kind in (KINDS | {'object'})
        if valid_kind and kind != ticket['kind']:
            raise WorkerKindConflict(ticket['kind'], kind, decision.get('research_body'))
        expect('kind', kind, f'与工单一致的类别 {ticket["kind"]!r}', valid_kind)
    if 'aliases' in decision or 'aliases' in required:
        aliases = decision.get('aliases', MISSING)
        expect('aliases', aliases, '字符串数组', isinstance(aliases, list))
        if isinstance(aliases, list):
            for i, alias in enumerate(aliases):
                expect(f'aliases[{i}]', alias, '非空字符串', nonblank(alias))
    rows('citations', ('message_id', 'quote'))
    rows('message_assessments', ('message_id', 'applicability', 'reason'))
    assessments = decision.get('message_assessments')
    if 'message_assessments' in required and 'message_assessments' not in decision:
        fail('message_assessments', f'message_assessments 缺失，必须逐条判断 {sorted(message_ids)}')
    seen = set()
    if isinstance(assessments, list):
        for i, row in enumerate(assessments):
            if not isinstance(row, dict) or not nonblank(mid := row.get('message_id')):
                continue
            path = f'message_assessments[{i}].message_id'
            if mid not in message_ids:
                fail(path, f'{legacy_pointer(path)} 收到 {describe_value(mid)}，不属于此工单。请选择 {sorted(message_ids)!r}')
            elif mid in seen:
                fail(path, f'{legacy_pointer(path)} 的值 {describe_value(mid)} 与前一条记录重复。'
                     f'每条消息只评一次，请填写尚未评估的 ID。工单消息为 {sorted(message_ids)!r}')
            else:
                seen.add(mid)
        if len(assessments) > len(message_ids):
            for path in list(errors):
                if path.startswith('message_assessments['):
                    errors.pop(path)
            fail('message_assessments', f'/message_assessments 收到 {len(assessments)} 条判断，'
                 f'请提交恰好 {len(message_ids)} 条，对以下每个 ID 各填一次 {sorted(message_ids)!r}')
        if missing := sorted(message_ids - seen):
            for i in range(len(assessments), len(message_ids)):
                fail(f'message_assessments[{i}]', f'message_assessments 缺少 message_id: {missing}; append one missing judgment')
    if 'message_assessments' not in errors:
        for i, row in enumerate(assessments if isinstance(assessments, list) else []):
            if isinstance(row, dict) and nonblank(row.get('applicability')):
                value = row['applicability']
                expect(f'message_assessments[{i}].applicability', value, 'applies 或 does_not_apply',
                       value in ('applies', 'does_not_apply'))

    for field in ('citations', 'message_assessments'):
        entries = decision.get(field)
        if not isinstance(entries, list) or field in errors:
            continue
        for i, entry in enumerate(entries):
            if not isinstance(entry, dict):
                continue
            base = f'{field}[{i}]'
            if not nonblank(mid := entry.get('message_id')):
                errors.pop(f'{base}.quote', None)
                continue
            if mid not in messages:
                fail(f'{base}.message_id', f'{legacy_pointer(base + ".message_id")} 收到 {describe_value(mid)}，'
                     f'请选择工单消息 {sorted(message_ids)!r}')
                errors.pop(f'{base}.quote', None)
                continue
            if field == 'message_assessments' and 'quote' not in entry:
                continue
            quote = entry.get('quote', MISSING)
            if original := find_quote(messages[mid], quote):
                if normalize:
                    entry['quote'] = original
            else:
                sample = next((row['quote'] for row in evidence if row['message_id'] == mid
                               and valid_quote(messages[mid], row['quote'])), None)
                example = f'。已核对的原文片段为 {sample!r}' if sample else ''
                path = f'{base}.quote'
                fail(path, f'{legacy_pointer(path)} 收到 {describe_value(quote)}。'
                     f'请从消息 {mid!r} 的标题或正文连续摘录{example}')

    if errors and live and ticket['kind'] == 'object':
        from .article_adjustments import terminal_guidance
        for key, reason in list(errors.items()):
            if (key in ('merge_to_existing', '/merge_to_existing', 'change', '/change')
                    or ('前缀' in reason and '末端' in reason and '同一对象' in reason)):
                errors[key] = reason + '。' + terminal_guidance(evidence, target, ticket['proposed_name'])
    if errors:
        if missing_material_fields:
            feedback = {path if path.startswith('/') else legacy_pointer(path): reason
                        for path, reason in errors.items()}
            raise MissingMaterials(missing_material_fields, feedback)
        raise_errors()
    return action, target, existing


def _binary_assessments(decision):
    """Accept the old model spelling while retaining the exact response in model_runs."""
    rows = decision.get('message_assessments') if isinstance(decision, dict) else None
    if not isinstance(rows, list) or not any(isinstance(r, dict) and r.get('applicability') == 'unresolved' for r in rows):
        return decision
    return {**decision, 'message_assessments': [
        {**row, 'applicability': 'does_not_apply'}
        if isinstance(row, dict) and row.get('applicability') == 'unresolved' else row
        for row in rows]}


def _object_index_decision(decision):
    """Normalize older object replies without changing the model trace."""
    if not isinstance(decision, dict):
        return decision
    clean = {key: value for key, value in decision.items() if key != 'observations'}
    rows = clean.get('message_assessments')
    if isinstance(rows, list):
        clean['message_assessments'] = [
            {key: value for key, value in row.items() if key != 'observations'} if isinstance(row, dict) else row
            for row in rows
        ]
    return clean


def apply_worker_decision(db: Database, ticket_id: str, decision: dict[str, Any],
                          model_result: ModelResult | None = None, *, write_guard=None,
                          rejection_resolution=None, replacement_research=()) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?',(ticket_id,))
    if not ticket: raise KeyError(ticket_id)
    from copy import deepcopy

    decision = _binary_assessments(deepcopy(decision))
    if ticket['kind'] == 'object':
        decision = _object_index_decision(decision)
    evidence = ticket_detail(db, ticket_id)['evidence']
    live = model_result is not None and model_result.mode == 'live'
    research = model_result.tool_calls if live else ()
    action, target, existing = validate_worker_decision(db, ticket, decision, live=live,
                                                          evidence=evidence, normalize=True, research=research)
    if live and ticket['kind'] == 'object' and (model_result.params or {}).get('edge_contract'):
        from .edge_review import edge_errors
        if issues := edge_errors(decision, require=True):
            raise WorkerRewriteRequired('；'.join(issues.values()), issues)
    original_decision = decision
    dtype = decision['decision']
    if rejection_resolution is not None:
        if dtype != 'reject' or ticket['kind'] != 'object':
            raise ValueError('only rejected object proposals can use a rejection resolution')
        original_decision = {**decision, 'rejection_resolution': deepcopy(rejection_resolution)}
    if ticket['status'] == 'completed':
        if write_guard:
            write_guard()
        saved = _binary_assessments(json.loads(ticket['decision_json']))
        if ticket['kind'] == 'object':
            saved = _object_index_decision(saved)
        if saved != original_decision:
            raise ValueError('conflicting decision on completed ticket')
        for row in db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?',(ticket_id,)): refresh_handoff(db,row['message_id'])
        return {'ticket_id':ticket_id,'idempotent':True}
    if rejection_resolution is not None:
        resolution = original_decision['rejection_resolution']
        resolution_action = resolution['action']
        if resolution_action in ('existing', 'new'):
            decision = {key: value for key, value in resolution.items() if key not in ('reason', 'action')}
            decision.update(decision='approve', kind='object', aliases=[], research_body=resolution['reason'])
            decision = _merge_materials(decision, original_decision)
            for key in ('path_adjustments', 'edge_reviews', 'withdrawn_edges'):
                if key in original_decision:
                    decision[key] = original_decision[key]
            if 'path_review' in original_decision:
                decision['path_review'] = original_decision['path_review']
                decision['research_body'] = original_decision['research_body'] + '\n\n' + decision['research_body']
            if isinstance(original_decision.get('placement'), dict):
                if 'placement' in decision:
                    decision['placement'] = {**original_decision['placement'], **decision['placement'],
                        'new_nodes': [*original_decision['placement'].get('new_nodes', []),
                                      *decision['placement'].get('new_nodes', [])],
                        'reparent': [*original_decision['placement'].get('reparent', []),
                                     *decision['placement'].get('reparent', [])]}
                else:
                    decision['placement'] = original_decision['placement']
            action, target, existing = validate_worker_decision(db, ticket, decision, live=live,
                                                                 evidence=evidence, normalize=True,
                                                                 research=[*(research or []), *replacement_research])
            expected = 'attach' if resolution_action == 'existing' else 'new'
            if action != expected:
                raise ValueError(f'replacement target changed before commit: {target!r}')
        elif resolution_action != 'none':
            raise ValueError('a rejection resolution must have a final action')
    target_field = '/merge_to_existing' if action == 'merge' else '/tag_name'
    if action == 'merge' and not existing:
        raise ValueError(f'{target_field} 收到 {describe_value(target)}，目录没有该目标。'
                         f'请从 full_tag_index 选择类别为 {ticket["kind"]!r} 的有效标签规范名')
    if existing and (existing['kind'] != ticket['kind'] or existing['status'] != 'active'):
        raise ValueError(f'{target_field} 收到 {describe_value(target)}，其类别为 {existing["kind"]!r}，'
                         f'状态为 {existing["status"]!r}。请选择类别 {ticket["kind"]!r} 的有效目标')

    messages = {ev['message_id']: ev['message'] for ev in evidence}
    assessments = decision.get('message_assessments')
    applicable = set(messages)
    if assessments is not None:
        by_message = {row['message_id']: row['applicability'] for row in assessments}
        applicable = {mid for mid, applicability in by_message.items() if applicability == 'applies'}
    if action in ('new', 'merge', 'attach'):
        if not evidence:
            raise ValueError('worker ticket has no associated message evidence')
        if any(not valid_quote(ev['message'], ev['quote']) for ev in evidence):
            raise ValueError('invalid original evidence quote')

    external = _complete_materials(decision.get('external_citations'))
    existing_aliases = json.loads(existing['aliases_json']) if existing else []
    aliases = list(dict.fromkeys(existing_aliases + decision.get('aliases', []))) if action != 'reject' else []
    is_object = ticket['kind'] == 'object'
    if is_object and action != 'reject' and not applicable:
        raise ValueError('object approval requires at least one applicable message。'
                         '/message_assessments 中至少一条须有原文依据且 applicability=applies。'
                         '若所有消息均不适用，请调整 /decision 为 reject 并说明原因')
    did = stable_id('decision',ticket_id,original_decision)
    object_assessments = {row['message_id']: row for row in assessments or []} if is_object else {}
    with db.transaction(immediate=write_guard is not None) as c:
        if write_guard:
            write_guard()
        if action != 'reject':
            if not existing:
                c.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',(target,ticket['kind'],_json(aliases),decision['one_liner'],decision['scope_hint'],'active','worker',now(),evidence[0]['proposal_id']))
            elif set(aliases) != set(existing_aliases):
                c.execute('UPDATE tags SET aliases_json=? WHERE name=?', (_json(aliases), target))
        c.execute('INSERT INTO worker_decisions VALUES(?,?,?,?,?,?,?,?,?,?)',(did,ticket_id,dtype,action,target if action!='reject' else None,ticket['proposed_name'],original_decision['research_body'],_json(original_decision.get('citations',[])),_json(original_decision),now()))
        if is_object:
            try:
                apply_path_review(c, evidence, decision, did, target if action != 'reject' else None, applicable)
            except ValueError as exc:
                raise ValueError(f'{exc}。请核对逐级判决、有效目录 ID、局部引用及父子关系') from exc
        for ev in evidence:
            c.execute('UPDATE tag_proposals SET status=? WHERE id=?',('rejected' if dtype == 'reject' or ev['message_id'] not in applicable else 'approved', ev['proposal_id']))
            mid = ev['message_id']
            if action == 'reject' or mid not in applicable:
                continue
            assessment = object_assessments.get(mid, {})
            quote = assessment.get('quote', ev['quote'])
            if not valid_quote(ev['message'], quote):
                index = next(i for i, row in enumerate(assessments or []) if row['message_id'] == mid)
                raise ValueError(f'/message_assessments/{index}/quote 收到 {describe_value(quote)}。'
                                 f'请从消息 {mid!r} 标题或正文原样复制引文，或省略以沿用有效原引文')
            if not is_object:
                c.execute('INSERT OR IGNORE INTO message_tags VALUES(?,?,?,?,?,?,?)',
                          (mid,target,'worker',decision['research_body'],quote,ev['proposal_id'],did))
        store_citations(c, ticket_id, external, verified=live)
        if ticket['group_id'] and external:
            c.execute("""UPDATE ticket_groups SET research_body=?,research_decision_id=?
                         WHERE id=? AND research_decision_id IS NULL""",
                      (decision['research_body'], did, ticket['group_id']))
        c.execute("UPDATE tickets SET status='completed',decision_json=?,research_body=?,completed_at=?,last_activity_at=? WHERE id=?",(_json(original_decision),original_decision['research_body'],now(),now(),ticket_id))
        if write_guard:
            for mid in messages:
                set_stage(db, mid, 'worker', 'completed', result={'ticket_id': ticket_id, 'decision_id': did}, commit=False)
    for ev in evidence: refresh_handoff(db,ev['message_id'])
    output = {'ticket_id':ticket_id,'decision_id':did,'action':action,'tag_name':target if action!='reject' else None}
    return output
