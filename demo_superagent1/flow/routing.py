"""Route a Tagger proposal to a new or existing review ticket."""
from __future__ import annotations

import json
import inspect
from functools import partial
from datetime import datetime, timedelta, timezone

from ..config import REPAIR_LIMIT, concluded_ticket_reuse_days
from ..db import Database, now, stable_id
from fes_shared.llm.repair import RepairSession
from fes_shared.llm.repair.patches import apply_repair_response
from ..model import ModelAdapter
from ..objects import load_object_index
from ..output_repair import MISSING, describe_value, pointer
from .ledger import _json, audit, record_model
from .tickets import ticket_detail, ticket_outline


def _model_call(method, *args, previous_result=None, **kwargs):
    """Keep pre-conversation fixture adapters usable without swallowing call errors."""
    target = getattr(method, 'side_effect', None)
    target = target if callable(target) else method
    parameters = inspect.signature(target).parameters.values()
    if any(parameter.name == 'previous_result' or parameter.kind == parameter.VAR_KEYWORD
           for parameter in parameters):
        kwargs['previous_result'] = previous_result
    return partial(method, *args, **kwargs)


def _scope(value):
    return ' '.join((value or '').split()).casefold()


def _parent_summary(objects, parent_ids, source, status):
    parents = [{'id': pid, 'name': objects.get(pid, {}).get('name')}
               for pid in dict.fromkeys(parent_ids)]
    if any(parent['name'] is None for parent in parents):
        status = 'unknown'
    return {'source': source, 'status': status, 'parents': parents}


def _suggested_parents(proposal, objects):
    parent_ids = proposal.get('suggested_parent_ids') or []
    status = 'tagger_suggested' if parent_ids else 'no_parent_suggestion'
    return _parent_summary(objects, parent_ids, 'tagger', status)


def _reviewed_parents(row, decision, objects, active_objects):
    verdict = decision.get('decision')
    if verdict in ('reject', 'defer'):
        return _parent_summary(objects, [], 'worker', 'no_approved_object')
    if verdict == 'approve':
        target = decision.get('tag_name', row['proposed_name'])
    elif verdict == 'approve_with_changes':
        field = 'merge_to_existing' if decision.get('change') == 'merge_to_existing' else 'tag_name'
        target = decision.get(field)
    else:
        target = None
    approved = active_objects.get(target) if isinstance(target, str) else None
    if approved is None:
        return _parent_summary(objects, [], 'worker', 'unknown')
    parent_ids = approved['parents']
    status = 'worker_confirmed' if parent_ids else 'confirmed_top_level'
    return _parent_summary(objects, parent_ids, 'worker', status)


def _ticket_candidates(db, mid, item, days, *, objects=None):
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    rows = db.all("""SELECT t.id,t.proposed_name,t.kind,t.status,t.title,t.group_id,t.reused_from,t.round,
                      t.last_activity_at,t.decision_json,
                      (SELECT p.raw_json FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id
                       WHERE e.ticket_id=t.id ORDER BY e.created_at,e.proposal_id LIMIT 1) AS proposal,
                      EXISTS(SELECT 1 FROM ticket_evidence e WHERE e.ticket_id=t.id AND e.message_id=?) AS same_message
                     FROM tickets t WHERE type='tag_review' AND kind=? AND
                       (status IN ('queued','running') OR
                        (status='completed' AND ? > 0 AND julianday(last_activity_at)>=julianday(?)))
                     ORDER BY created_at,id""", (mid, item['kind'], days, cutoff))
    candidates, actions = {}, {'attach': [], 'group': []}
    active_objects = {node['name']: node for node in objects.values() if node['assignable']} if objects is not None else {}
    for source in rows:
        row = dict(source)
        proposal = json.loads(row.pop('proposal') or '{}')
        row['scope_hint'] = proposal.get('scope_hint', '')
        decision = json.loads(row.pop('decision_json') or '{}')
        fields = ('decision', 'tag_name', 'merge_to_existing')
        row['decision_summary'] = {key: decision.get(key) for key in fields} if decision else None
        same = (_scope(row['proposed_name']) == _scope(item['name']) and
                _scope(row['scope_hint']) == _scope(item.get('scope_hint')))
        if same and not row['same_message']:
            actions['attach'].append(row['id'])
        elif not same:
            actions['group'].append(row['id'])
        if objects is not None:
            row['parent_context'] = (_reviewed_parents(row, decision, objects, active_objects)
                                     if row['status'] == 'completed' else _suggested_parents(proposal, objects))
        candidates[row['id']] = row
    return candidates, actions


class RouteError(ValueError):
    def __init__(self, message: str, kind: str = 'routing_semantic'):
        super().__init__(message)
        self.kind = kind


class InvalidAttach(RouteError):
    pass


def _ensure_group(conn, target):
    if target['group_id']:
        return target['group_id']
    group_id = stable_id('group', target['id'])
    prior = conn.execute("""SELECT d.id,d.research_body FROM worker_decisions d WHERE d.ticket_id=?
        AND EXISTS(SELECT 1 FROM external_citations c WHERE c.ticket_id=d.ticket_id)
        ORDER BY d.created_at DESC,d.id DESC LIMIT 1""", (target['id'],)).fetchone()
    conn.execute('INSERT INTO ticket_groups VALUES(?,?,?,?,?,?)',
                 (group_id, target['kind'], target['title'], prior['research_body'] if prior else '',
                  prior['id'] if prior else None, now()))
    conn.execute('UPDATE tickets SET group_id=? WHERE id=?', (group_id, target['id']))
    return group_id


def _persist_route(db: Database, mid: str, item: dict, action: str, ticket_id: str | None, days=None,
                   *, inspected_ticket_ids=()) -> None:
    pid = stable_id('proposal', mid, item['name'], item['kind'], item['quote'], item.get('scope_hint'))
    with db.transaction(immediate=True) as conn:
        if db.one('SELECT 1 FROM ticket_evidence WHERE message_id=? AND proposal_id=?', (mid, pid)):
            return
        current = now()
        group_id = reused_from = None
        round_number = 1
        if action != 'new':
            days = concluded_ticket_reuse_days() if days is None else days
            candidates, allowed = _ticket_candidates(db, mid, item, days)
            if ticket_id not in allowed[action]:
                raise InvalidAttach(f'/ticket_id 收到 {describe_value(ticket_id)}，此工单当前不支持 {action!r}')
            target = candidates[ticket_id]
            group_id = _ensure_group(conn, target)
            if action == 'attach' and target['status'] == 'completed':
                reused_from = target['id']
                round_number = target['round'] + 1
        tid = stable_id('ticket', pid)
        conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at,
                            group_id,reused_from,round) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
                         (tid, 'tag_review', 'queued', f'Review {item["name"]}',
                          f'Should {item["name"]} be approved, renamed, merged, or rejected?',
                          item['name'], item['kind'], current, current, group_id, reused_from, round_number))
        conn.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                     (pid, item['name'], item['kind'], item.get('why', ''), item['quote'],
                      item.get('source', 'model'), 'pending', _json(item), current))
        conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                     (tid, mid, pid, item['quote'], item.get('why', ''), current))
        for inspected_id in dict.fromkeys(inspected_ticket_ids):
            if inspected_id != tid:
                conn.execute('''INSERT OR IGNORE INTO ticket_inspections(ticket_id,inspected_ticket_id)
                                SELECT ?,id FROM tickets WHERE id=?''', (tid, inspected_id))
        conn.execute('UPDATE tickets SET last_activity_at=? WHERE id=?', (current, tid))


def _route_proposal(db: Database, mid: str, message: dict, item: dict, model: ModelAdapter):
    days = concluded_ticket_reuse_days()
    inspected = {}
    session = RepairSession(limit=REPAIR_LIMIT, result_key='action',
                            apply_response=_apply_route_repair_response)
    attempt = 0
    previous_result = None
    while True:
        objects = {node['id']: node for node in load_object_index(db)} if item['kind'] == 'object' else None
        current, actions = _ticket_candidates(db, mid, item, days, objects=objects)
        proposal = {**item, 'parent_context': _suggested_parents(item, objects)} if objects is not None else item
        if not attempt:
            audit(db, mid, 'list_tag_review_tickets', {'kind': item['kind']}, list(current.values()))
        request = session.request
        inspection = {tid: ([f'inspect_{level}' for level in ('outline', 'detail')
                             if level not in inspected.get(tid, {})]
                            if request is None and 'detail' not in inspected.get(tid, {}) else [])
                       for tid in current}
        available = {action for options in inspection.values() for action in options}
        legal = ['new', *(action for action, ids in actions.items() if ids)]
        examples = [{'action': 'new'}]
        examples.extend({'action': action, 'ticket_id': ids[0]} for action, ids in actions.items() if ids)
        choice_hint = '本轮最终动作示例：' + ' 或 '.join(json.dumps(example, ensure_ascii=False, separators=(',', ':'))
                                                     for example in examples)
        if len(legal) > 1:
            choice_hint += '。关联动作使用对应名单中的工单 ID'
        context = {
            'pending_query_results': [
                {**row, **inspected.get(tid, {}), 'available_inspections': inspection[tid]}
                for tid, row in current.items()
            ],
            'attach_candidate_ids': actions['attach'], 'group_candidate_ids': actions['group'],
            'concluded_reuse_window_days': days,
            'legal_actions': [*legal, *sorted(available)], 'final_choice_required': not available,
            'validation_feedback': None,
        }
        if request is not None:
            context.update(
                attempt=request.attempt,
                repair_mode=request.mode,
                draft=request.draft,
                allowed_paths=request.allowed_paths,
                allowed_remove_paths=request.allowed_remove_paths,
                field_feedback=request.feedback,
                repair_response_error=request.previous_error,
                validation_feedback=f'{"；".join(request.feedback.values())}。{choice_hint}',
                revision_instructions=_route_revision_instructions(request.mode, request.allowed_remove_paths),
            )
        attempt += 1
        plan = yield _model_call(model.plan_proposal, proposal, message, context,
                                 previous_result=request.previous_result if request else previous_result)
        repair = request.metadata() if request is not None else None
        step = session.advance(response=plan)
        previous_result = plan
        model_run = record_model(db, f'proposal-plan:{mid}:{item["name"]}:{attempt}', plan, repair=repair)
        if step.status == 'failed':
            if step.failure_kind == 'budget':
                raise RouteError(f'{step.error}。{choice_hint}', 'routing_semantic')
            lower = (step.error or '').lower()
            kind = 'transport_timeout' if 'timed out' in lower or 'timeout' in lower else 'routing_request_error'
            raise RouteError(step.error or 'routing model call failed', kind)
        if step.status == 'repair':
            continue

        payload = step.draft
        fields = ({'': step.previous_error} if payload is None and step.previous_error else
                  _route_validation(payload, context, actions, inspection) if payload is not None else {})
        if step.previous_error and payload is not None and not fields:
            fields[''] = step.previous_error
        remove_fields = _route_remove_paths(payload)
        if fields:
            allowed_paths = [path for path in fields if path.startswith('/')]
            if payload is not None and payload.get('action') in ('inspect_outline', 'inspect_detail') \
                    and '/ticket_id' in fields:
                # An incomplete inspection has no executable target, so let the
                # model choose another currently legal route action.
                allowed_paths.append('/action')
            repair_step = session.advance(
                feedback=fields,
                allowed_paths=allowed_paths,
                allowed_remove_paths=remove_fields,
            )
            if repair_step.status == 'failed':
                raise RouteError(f'{repair_step.error}。{choice_hint}')
            continue

        action, tid = payload['action'], payload.get('ticket_id')
        if action in ('inspect_outline', 'inspect_detail'):
            level = action.removeprefix('inspect_')
            expanded = ticket_outline(db, tid) if level == 'outline' else ticket_detail(db, tid)
            inspected.setdefault(tid, {})[level] = expanded
            audit(db, mid, f'get_tag_review_ticket_{level}', {'id': tid, 'proposal': item}, expanded)
            session.advance(feedback={})
            session = RepairSession(limit=REPAIR_LIMIT, result_key='action',
                                    apply_response=_apply_route_repair_response)
            continue

        try:
            _persist_route(db, mid, item, action, None if action == 'new' else tid, days,
                           inspected_ticket_ids=[candidate for candidate, levels in inspected.items()
                                                 if 'detail' in levels])
        except InvalidAttach as exc:
            refreshed, refreshed_actions = _ticket_candidates(db, mid, item, days, objects=objects)
            refreshed_inspection = {candidate: inspection.get(candidate, []) for candidate in refreshed}
            refreshed_legal = ['new', *(name for name, ids in refreshed_actions.items() if ids)]
            refreshed_available = {name for options in refreshed_inspection.values() for name in options}
            refreshed_context = {
                **context,
                'legal_actions': [*refreshed_legal, *sorted(refreshed_available)],
                'attach_candidate_ids': refreshed_actions['attach'],
                'group_candidate_ids': refreshed_actions['group'],
            }
            fields = _route_validation(payload, refreshed_context, refreshed_actions, refreshed_inspection)
            fields.setdefault('/ticket_id', str(exc))
            repair_step = session.advance(
                feedback=fields,
                allowed_paths=[path for path in fields if path.startswith('/')],
                allowed_remove_paths=_route_remove_paths(payload),
            )
            if repair_step.status == 'failed':
                raise RouteError(f'{repair_step.error}。{choice_hint}', 'routing_semantic') from exc
            continue
        session.advance(feedback={})
        audit(db, mid, 'proposal_plan', {'proposal': item, 'candidate_ids': actions['attach'], 'model_run_id': model_run}, payload)
        return


def _route_revision_instructions(mode, remove_paths):
    if mode == 'regenerate':
        return ('上轮未得到可校验的路由对象。请根据 validation_feedback 重新生成完整 JSON 对象，'
                '包含合法 action，关联动作还需提供 ticket_id。只输出完整 JSON 对象，不输出 patches。')
    instructions = (
        '仅修改 allowed_paths 中指出的路径。字段修订请只输出 '
        '{"patches":[{"path":"/path","value":...}]}，'
        '保留其他合法字段原值，不得改 action 以绕过 ticket_id 校验。')
    if remove_paths:
        instructions += (
            ' 仅允许删除 allowed_remove_paths 中列出的路径，删除操作格式为 '
            '{"patches":[{"path":"/path","op":"remove"}]}，不得包含 value。')
    return instructions


def _apply_route_repair_response(draft, response, allowed_paths, *, result_key, allowed_remove_paths):
    if isinstance(response, dict) and result_key in response and 'patches' not in response \
            and 'final_choice' in draft and '/final_choice' in allowed_remove_paths:
        response = {**response, 'final_choice': draft['final_choice']}
    updated = apply_repair_response(
        draft, response, allowed_paths, result_key=result_key,
        allowed_remove_paths=allowed_remove_paths,
    )
    if result_key in updated and '/final_choice' in allowed_remove_paths:
        updated.pop('final_choice', None)
    return updated


def _route_validation(payload, context, actions, inspection):
    """Authorize conditional route fields together, preserving unrelated draft data."""
    fields = {}
    for key in payload.keys() - {'action', 'ticket_id', 'reason'}:
        location = pointer(key)
        fields[location] = (f'{location} 是多余字段，请删除或放入合法字段。'
                             '路线响应只保留 action、ticket_id、reason')
    action, tid = payload.get('action', MISSING), payload.get('ticket_id', MISSING)
    if action is MISSING:
        wrong_keys = [f'收到键 {json.dumps(key, ensure_ascii=False)}，值为 {describe_value(payload[key])}'
                      for key in ('/action', 'final_choice') if key in payload]
        detail = '。' + '；'.join(wrong_keys) + '。请使用键 "action"' if wrong_keys else ''
        fields['/action'] = f'{json.dumps("/action")} 缺失' + detail
    elif not isinstance(action, str) or action not in context['legal_actions']:
        fields['/action'] = f'/action 收到 {describe_value(action)}，动作不在可选范围'
    if '/action' in fields:
        if tid is not MISSING or any(actions.values()):
            fields['/ticket_id'] = '/ticket_id 与 /action 联动；关联动作填写对应名单的 ID，new 可填写 null'
    elif action != 'new':
        permitted = actions[action] if action in actions else [
            candidate for candidate, options in inspection.items() if action in options]
        if not isinstance(tid, str) or tid not in permitted:
            issue = '/ticket_id 缺失' if tid is MISSING else f'/ticket_id 收到 {describe_value(tid)}'
            fields['/ticket_id'] = f'{issue}，请选择允许执行 {action!r} 的工单 ID：{permitted!r}'
    elif tid is not MISSING and tid is not None:
        fields['/ticket_id'] = f'/ticket_id 收到 {describe_value(tid)}，new 动作应填写 null 或省略此字段'
    return fields


def _route_remove_paths(payload):
    """Return only malformed top-level fields that a route repair may remove."""
    if not isinstance(payload, dict):
        return []
    return [pointer(key) for key in payload
            if key not in {'action', 'ticket_id', 'reason'}]
