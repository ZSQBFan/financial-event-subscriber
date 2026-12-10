"""Resolve a rejected object proposal inside the original Worker claim."""
from __future__ import annotations

import json
from copy import deepcopy
from functools import partial

from ..config import REPAIR_LIMIT
from ..output_repair import format_error
from ..quotes import find_quote
from .ledger import _payload_fingerprint, _stored_worker_result, record_model
from .worker import _missing_materials


class RejectionResolutionError(ValueError):
    def __init__(self, message, *, transport=False):
        super().__init__(message)
        self.transport = transport


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _norm(value):
    return ' '.join(value.split()).casefold()


def validate_resolution(reply, phase, messages, index, reserved_names):
    """Validate the phase contract and normalize quotes before any directory write."""
    if not isinstance(reply, dict):
        return {'': '请返回本阶段的 JSON 对象。'}
    action = reply.get('action')
    allowed = ('existing', 'research', 'none') if phase == 'lookup' else ('new', 'none')
    if action not in allowed:
        return {'/action': f'本阶段只接受 {", ".join(allowed)}。'}
    errors = {}
    keys = {'action', 'reason'}
    if not _text(reply.get('reason')):
        errors['/reason'] = '填写选择此动作的具体理由。'
    if action != 'research':
        keys.add('message_assessments')
        rows = reply.get('message_assessments')
        seen, applied = set(), False
        if not isinstance(rows, list):
            errors['/message_assessments'] = '提交逐条消息的原文引文及适用理由。'
        else:
            for i, row in enumerate(rows):
                path = f'/message_assessments/{i}'
                if not isinstance(row, dict) or set(row) != {'message_id', 'quote', 'reason', 'applicability'}:
                    errors[path] = '只填 message_id、quote、reason 和 applicability。'
                    continue
                mid = row['message_id']
                if not isinstance(mid, str) or mid not in messages or mid in seen:
                    errors[path + '/message_id'] = '使用未重复的工单消息 ID。'
                    continue
                seen.add(mid)
                if original := find_quote(messages[mid], row['quote']):
                    row['quote'] = original
                else:
                    errors[path + '/quote'] = '填写当前消息标题或正文中的连续原文。'
                if not _text(row['reason']):
                    errors[path + '/reason'] = '说明原文为何适用或为何不补挂。'
                applicable = ('does_not_apply',) if action == 'none' else ('applies', 'does_not_apply')
                if row['applicability'] not in applicable:
                    errors[path + '/applicability'] = f'只接受 {", ".join(applicable)}。'
                applied |= row['applicability'] == 'applies'
            if seen != messages.keys():
                errors['/message_assessments'] = '逐条覆盖工单消息，且每条恰好一次。'
            elif action != 'none' and not applied:
                errors['/message_assessments'] = '替代标签至少适用一条消息，否则选择 none。'
    if action in ('existing', 'new'):
        keys.add('tag_name')
        name = reply.get('tag_name')
        if not _text(name):
            errors['/tag_name'] = '填写非空的规范标签名。'
        elif action == 'existing' and not any(node['name'] == name and node['assignable'] for node in index):
            errors['/tag_name'] = '选择目录中可挂载的已有对象规范名。'
        elif action == 'new' and _norm(name) in reserved_names:
            errors['/tag_name'] = '新对象名称须不同于原提案、现有对象规范名和别名。'
    if action == 'new':
        keys.update(('one_liner', 'scope_hint', 'external_citations', 'placement'))
        for field in ('one_liner', 'scope_hint'):
            if not _text(reply.get(field)):
                errors[f'/{field}'] = '填写非空的定义或范围。'
        if _missing_materials(reply.get('external_citations')):
            errors['/external_citations'] = '至少一条外引须同时提供资料链接与逐字引文。'
        if 'placement' in reply:
            valid_parents = {node['id'] for node in index}
            value = reply['placement']
            parents = value.get('parent_ids') if isinstance(value, dict) else None
            if (not isinstance(parents, list) or set(value) != {'parent_ids'} or
                    any(not isinstance(parent, str) or parent not in valid_parents for parent in parents)):
                errors['/placement'] = '仅可指定已有目录对象 ID 作为父级。'
    for key in reply.keys() - keys:
        errors[f'/{key}'] = '此阶段没有该字段。'
    return errors


def resolve_rejection(db, model, ticket, evidence, index, rejection, original_id, *, guard, resume):
    # Do not send the earlier prompts or unrelated evidence/research traces again.
    messages = {row['message_id']: row['message'] for row in evidence}
    reserved_names = {_norm(ticket['proposed_name'])}
    reserved_names.update(_norm(node['name']) for node in index)
    for row in db.all('SELECT name,aliases_json FROM tags'):
        reserved_names.update(_norm(value) for value in (row['name'], *json.loads(row['aliases_json'])))
    context = {
        'ticket': {key: ticket[key] for key in ('id', 'proposed_name', 'kind')},
        'messages': [{**row['message'], 'id': row['message_id'], 'observed_tags': row.get('observed_tags', []),
                      'proposal': {key: row.get('candidate', {}).get(key) for key in ('scope_hint', 'suggested_parent_ids')},
                      'proposal_quote': row['quote']} for row in evidence],
        'rejection': {key: rejection[key] for key in ('research_body', 'message_assessments', 'citations')
                      if key in rejection},
        'full_tag_index': index,
    }

    def run_phase(phase, base):
        role = f'worker:{ticket["id"]}:replacement-{phase}'
        signature = _payload_fingerprint(base)
        saved = _stored_worker_result(db, role, original_id=original_id) if resume else None
        if saved and saved[2].get('context_fingerprint') == signature and not saved[1].error:
            previous = deepcopy(saved[1].payload)
            if not validate_resolution(previous, phase, messages, index, reserved_names):
                return previous
        feedback = {}
        for attempt in range(REPAIR_LIMIT + 1):
            guard()
            result = yield partial(model.resolve_rejected_tag, phase, {**base, 'validation_feedback': feedback})
            run_id = record_model(db, role, result, repair={'original_model_run_id': original_id,
                                                           'context_fingerprint': signature, 'attempt': attempt + 1})
            guard()
            if result.error and not format_error(result.error):
                exhausted = (any(row.get('exhausted') for row in result.requests or []) or
                             any(row.get('exhausted') for call in result.tool_calls or [] for row in call.get('requests', [])))
                raise RejectionResolutionError(result.error, transport=exhausted)
            draft = deepcopy(result.payload)
            feedback = ({'': result.error} if result.error else
                        validate_resolution(draft, phase, messages, index, reserved_names))
            if not feedback:
                return draft
            error = '；'.join(feedback.values())
            db.conn.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?', (error, run_id))
            db.conn.commit()
        raise RejectionResolutionError('替代标签阶段修复次数已用尽：' + error)

    result = yield from run_phase('lookup', context)
    if result['action'] == 'research':
        return (yield from run_phase('research', {**context, 'lookup_reason': result['reason']}))
    return result
