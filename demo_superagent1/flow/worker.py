"""Validate and apply review decisions to the tag directory and messages."""
from __future__ import annotations

import json
from typing import Any

from ..citation_audit import store_citations
from ..db import Database, now, stable_id
from ..object_tagging import valid_quote
from ..quotes import find_quote
from ..output_repair import MISSING, describe_value, legacy_pointer, pointer, worker_fields
from .handoff import refresh_handoff
from .ledger import _json, set_stage
from .tickets import ticket_detail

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
    if _complete_materials(value):
        return []
    return [f'external_citations[{i}].{key}' for i, row in enumerate(_material_rows(value) or [{}])
            for key in ('quote', 'source_url') if key not in row]


def _merge_materials(original: dict, supplement: dict) -> dict:
    combined = _material_rows(original.get('external_citations'))
    for row in _complete_materials(supplement.get('external_citations')):
        same_url = [i for i, prior in enumerate(combined) if prior.get('source_url') == row['source_url']]
        if any(combined[i].get('quote') == row['quote'] for i in same_url):
            continue
        if len(same_url) == 1 and 'quote' not in combined[same_url[0]]:
            i = same_url[0]
            combined[i] = {**combined[i], **row}
        else:
            combined.append(row)
    revised = {**original, 'external_citations': combined}
    if _nonblank(support := supplement.get('research_support')):
        revised['research_body'] = original['research_body'] + '\n\n外引如何支持变更：' + support
    return revised


class MissingMaterials(ValueError):
    def __init__(self, fields):
        self.fields = fields
        super().__init__('缺少同一组外引中的资料片段或来源：' + '、'.join(fields))


class WorkerFormatError(ValueError):
    """Shape errors eligible for bounded model repair."""

    def __init__(self, message: str, feedback=None):
        super().__init__(message)
        self.feedback = feedback or {'': message}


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


def validate_worker_decision(db: Database, ticket, decision, *, live: bool = False, evidence=None, normalize=False):
    errors = {}

    def fail(path, message):
        errors[path] = message

    def raise_errors():
        raise WorkerFormatError('；'.join(errors.values()),
                                {legacy_pointer(path): reason for path, reason in errors.items()})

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
    messages = {row['message_id']: row['message'] for row in evidence}
    message_ids = set(messages)
    action, target, existing, required = _worker_action(db, ticket, decision, live=live,
                                                         multiple_messages=len(message_ids) > 1)
    for field in ('research_body', 'tag_name', 'merge_to_existing', 'one_liner', 'scope_hint'):
        if field in decision or field in required:
            text(decision, field, field)
    if 'change' in decision or 'change' in required:
        change = decision.get('change', MISSING)
        expect('change', change, 'rename 或 merge_to_existing', change in ('rename', 'merge_to_existing'))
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

    if errors:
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
                          rejection_resolution=None) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?',(ticket_id,))
    if not ticket: raise KeyError(ticket_id)
    from copy import deepcopy

    decision = _binary_assessments(deepcopy(decision))
    if ticket['kind'] == 'object':
        decision = _object_index_decision(decision)
    evidence = ticket_detail(db, ticket_id)['evidence']
    live = model_result is not None and model_result.mode == 'live'
    action, target, existing = validate_worker_decision(db, ticket, decision, live=live,
                                                         evidence=evidence, normalize=True)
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
            action, target, existing = validate_worker_decision(db, ticket, decision, live=live,
                                                                evidence=evidence, normalize=True)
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
    placement = decision.get('placement') if is_object else None
    if placement is not None and (action != 'new' or existing or not applicable):
        raise ValueError(f'/placement 仅用于新建对象且至少一条消息适用，当前动作是 {action!r}。'
                         '复用或合并对象时省略此字段')
    changes_tag = action != 'reject' and (action != 'attach' or set(aliases) != set(existing_aliases))
    if changes_tag and (missing := _missing_materials(decision.get('external_citations'))):
        raise MissingMaterials(missing)
    did = stable_id('decision',ticket_id,original_decision)
    object_assessments = {row['message_id']: row for row in assessments or []} if is_object else {}
    if is_object:
        from ..objects import apply_placement, ensure_object

    with db.transaction(immediate=write_guard is not None) as c:
        if write_guard:
            write_guard()
        if action != 'reject':
            if not existing:
                c.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',(target,ticket['kind'],_json(aliases),decision['one_liner'],decision['scope_hint'],'active','worker',now(),evidence[0]['proposal_id']))
            elif set(aliases) != set(existing_aliases):
                c.execute('UPDATE tags SET aliases_json=? WHERE name=?', (_json(aliases), target))
        c.execute('INSERT INTO worker_decisions VALUES(?,?,?,?,?,?,?,?,?,?)',(did,ticket_id,dtype,action,target if action!='reject' else None,ticket['proposed_name'],original_decision['research_body'],_json(original_decision.get('citations',[])),_json(original_decision),now()))
        if is_object and action != 'reject':
            object_id = ensure_object(c, target)
            if placement is not None:
                try:
                    apply_placement(c, object_id, placement, did)
                except ValueError as exc:
                    raise ValueError(f'/placement {exc}。请核对有效目录 ID、组引用及父子关系') from exc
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
            c.execute('INSERT OR IGNORE INTO message_tags VALUES(?,?,?,?,?,?,?)',
                      (mid,target,'worker',decision['research_body'],quote,ev['proposal_id'],did))
        store_citations(c, ticket_id, external)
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
