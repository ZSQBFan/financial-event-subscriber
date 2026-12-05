"""Route a Tagger proposal to a new or existing review ticket."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from ..config import REPAIR_LIMIT, concluded_ticket_reuse_days
from ..db import Database, now, stable_id
from ..model import ModelAdapter
from ..output_repair import MISSING, describe_value
from .ledger import _json, audit, record_model
from .tickets import ticket_detail, ticket_outline


def _scope(value):
    return ' '.join((value or '').split()).casefold()


def _ticket_candidates(db, mid, item, days):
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
    candidates, actions = {}, {'attach': [], 'reopen': [], 'group': []}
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
            action = 'reopen' if row['status'] == 'completed' else 'attach'
            actions[action].append(row['id'])
        elif not same:
            actions['group'].append(row['id'])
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


def _persist_route(db: Database, mid: str, item: dict, action: str, ticket_id: str | None, days=None) -> None:
    pid = stable_id('proposal', mid, item['name'], item['kind'], item['quote'], item.get('scope_hint'))
    with db.transaction(immediate=True) as conn:
        if db.one('SELECT 1 FROM ticket_evidence WHERE message_id=? AND proposal_id=?', (mid, pid)):
            return
        current = now()
        if action != 'new':
            days = concluded_ticket_reuse_days() if days is None else days
            _, allowed = _ticket_candidates(db, mid, item, days)
            if ticket_id not in allowed[action]:
                raise InvalidAttach(f'/ticket_id 收到 {describe_value(ticket_id)}，此工单当前不支持 {action!r}')
            target = db.one('SELECT * FROM tickets WHERE id=?', (ticket_id,))
        tid = stable_id('ticket', pid)
        group_id = _ensure_group(conn, target) if action != 'new' else None
        reused_from = ticket_id if action == 'reopen' else None
        round_number = target['round'] + 1 if reused_from else 1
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
        conn.execute('UPDATE tickets SET last_activity_at=? WHERE id=?', (current, tid))


def _route_proposal(db: Database, mid: str, message: dict, item: dict, model: ModelAdapter) -> None:
    days = concluded_ticket_reuse_days()
    inspected = {}
    corrections = attempt = 0
    feedback = None
    while True:
        current, actions = _ticket_candidates(db, mid, item, days)
        if not attempt:
            audit(db, mid, 'list_tag_review_tickets', {'kind': item['kind']}, list(current.values()))
        inspection = {tid: ([f'inspect_{level}' for level in ('outline', 'detail')
                             if level not in inspected.get(tid, {})]
                            if not corrections and 'detail' not in inspected.get(tid, {}) else [])
                      for tid in current}
        available = {action for options in inspection.values() for action in options}
        legal = ['new', *(action for action, ids in actions.items() if ids)]
        examples = [{'action': 'new'}]
        examples.extend({'action': action, 'ticket_id': ids[0]} for action, ids in actions.items() if ids)
        choice_hint = '本轮最终动作示例：' + ' 或 '.join(json.dumps(example, ensure_ascii=False, separators=(',', ':'))
                                                     for example in examples)
        if len(legal) > 1:
            choice_hint += '。关联动作使用对应名单中的工单 ID'
        context = {'pending_query_results': [{**row, **inspected.get(tid, {}), 'available_inspections': inspection[tid]}
                                             for tid, row in current.items()],
                   'attach_candidate_ids': actions['attach'], 'concluded_candidate_ids': actions['reopen'],
                   'group_candidate_ids': actions['group'], 'concluded_reuse_window_days': days,
                   'legal_actions': [*legal, *sorted(available)], 'final_choice_required': not available,
                   'validation_feedback': f'{feedback}。{choice_hint}' if feedback else None}
        attempt += 1
        plan = model.plan_proposal(item, message, context)
        model_run = record_model(db, f'proposal-plan:{mid}:{item["name"]}:{attempt}', plan)
        try:
            if plan.error:
                lower = plan.error.lower()
                kind = ('transport_timeout' if 'timed out' in lower or 'timeout' in lower else
                        'routing_semantic' if lower.startswith(('invalid model json:', 'empty model response')) else
                        'routing_request_error')
                raise RouteError(plan.error, kind)
            if not isinstance(plan.payload, dict):
                raise RouteError(f'路由响应根节点应为含 action 的对象，收到 {describe_value(plan.payload)}')
            payload = plan.payload
            action, tid = payload.get('action', MISSING), payload.get('ticket_id', MISSING)
            if action is MISSING:
                wrong_keys = [f'收到键 {json.dumps(key, ensure_ascii=False)}，值为 {describe_value(payload[key])}'
                              for key in ('/action', 'final_choice') if key in payload]
                detail = '。' + '；'.join(wrong_keys) + '。请使用键 "action"' if wrong_keys else ''
                raise RouteError('/action 缺失' + detail)
            if action not in context['legal_actions']:
                raise RouteError(f'/action 收到 {describe_value(action)}，动作不在可选范围')
            if action != 'new':
                permitted = actions[action] if action in actions else [
                    candidate for candidate, options in inspection.items() if action in options]
                if not isinstance(tid, str) or tid not in permitted:
                    issue = '/ticket_id 缺失' if tid is MISSING else f'/ticket_id 收到 {describe_value(tid)}'
                    raise InvalidAttach(f'{issue}，请选择允许执行 {action!r} 的工单 ID：{permitted!r}')
            if action in ('inspect_outline', 'inspect_detail'):
                level = action.removeprefix('inspect_')
                expanded = ticket_outline(db, tid) if level == 'outline' else ticket_detail(db, tid)
                inspected.setdefault(tid, {})[level] = expanded
                audit(db, mid, f'get_tag_review_ticket_{level}', {'id': tid, 'proposal': item}, expanded)
                continue
            _persist_route(db, mid, item, action, None if action == 'new' else tid, days)
        except RouteError as exc:
            if exc.kind != 'routing_semantic':
                raise
            if corrections >= REPAIR_LIMIT:
                raise type(exc)(f'{exc}。{choice_hint}') from exc
            corrections += 1
            feedback = str(exc)
            continue
        audit(db, mid, 'proposal_plan', {'proposal': item, 'candidate_ids': actions['attach'], 'model_run_id': model_run}, payload)
        return
