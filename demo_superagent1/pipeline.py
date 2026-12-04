from __future__ import annotations

import json
import hashlib
import os
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from functools import partial
from typing import Any

from .citation_audit import store_citations
from .tag_history import tag_history
from .db import Database, content_hash, now, stable_id
from .model import ModelAdapter, ModelResult, PROMPT_VERSION
from .object_tagging import OBJECT_TAXONOMIES, gate_objects, load_tagger_index
from .output_repair import (MISSING, REPAIR_LIMIT, apply_field_patches, describe_value,
                            format_error as _format_error, legacy_pointer, pointer, worker_fields)

KINDS = {'entity', 'theme', 'asset'}

def _json(v: Any) -> str:
    return json.dumps(v, ensure_ascii=False, sort_keys=True)

def load_index(db: Database) -> list[dict[str, Any]]:
    return [{**dict(r), 'aliases': json.loads(r['aliases_json'])} for r in db.all(
        "SELECT * FROM tags WHERE status='active' AND kind!='object' ORDER BY name")]

def fixed_match(message: dict[str, Any], index: list[dict[str, Any]]) -> list[dict[str, Any]]:
    fields = [message.get('title', ''), message.get('body', '')]
    out = []
    for tag in index:
        anchor = next((a for a in [tag['name'], *tag.get('aliases', [])] if a and any(a in f for f in fields)), None)
        if anchor: out.append({'name': tag['name'], 'kind': tag['kind'], 'quote': anchor, 'why': 'fixed name/alias prefilter'})
    return out

def valid_quote(message: dict[str, Any], quote: Any) -> bool:
    return isinstance(quote, str) and bool(quote.strip()) and any(quote in message.get(f, '') for f in ('title', 'body'))

def gate(message: dict[str, Any], payload: dict[str, Any], index: list[dict[str, Any]]) -> tuple[dict[str, Any], list[str]]:
    by_name = {t['name']: t for t in index}
    tags, proposals, errors = [], [], []
    empty = {'tags': tags, 'proposals': proposals}
    if not isinstance(payload, dict):
        return empty, [f'根节点应为 JSON 对象，收到 {describe_value(payload)}']
    for field in ('tags', 'proposals'):
        if field in payload and not isinstance(payload[field], list):
            errors.append(f'/{field} 应为数组，收到 {describe_value(payload[field])}')
    if errors:
        return empty, errors

    def text_problem(item, key, path):
        return f'{path} 应为非空字符串，收到 {describe_value(item.get(key, MISSING))}'

    def quote_problem(item, path):
        return (f'{path}/quote 收到 {describe_value(item.get("quote", MISSING))}。'
                '请从该消息标题或正文原样复制一段非空引文')

    pending = []
    for i, item in enumerate(payload.get('tags', [])):
        path = pointer('tags', i)
        if not isinstance(item, dict):
            errors.append(f'{path} 应为标签对象，收到 {describe_value(item)}')
            continue
        name, quote, kind = item.get('name'), item.get('quote'), item.get('kind')
        known = by_name.get(name) if isinstance(name, str) else None
        problems = []
        if not known:
            problems.append(f'{path}/name 收到 {describe_value(item.get("name", MISSING))}。'
                            '请填写目录中的规范名，新对象请放入 proposals')
        elif known['kind'] != kind:
            problems.append(f'{path}/kind 应与目录一致，填写 {known["kind"]!r}，'
                            f'收到 {describe_value(item.get("kind", MISSING))}')
        if not valid_quote(message, quote):
            problems.append(quote_problem(item, path))
        if not isinstance(item.get('why', ''), str):
            problems.append(f'{path}/why 应为字符串，收到 {describe_value(item["why"])}')
        if not problems:
            tags.append(item)
        else:
            errors.extend(problems)
            pending.append((path, {**item, 'source': 'gate'}))
    pending.extend((pointer('proposals', i), item) for i, item in enumerate(payload.get('proposals', [])))
    seen = set()
    for path, item in pending:
        if not isinstance(item, dict):
            errors.append(f'{path} 应为提案对象，收到 {describe_value(item)}')
            continue
        name_field = 'proposed_name' if item.get('proposed_name') else 'name'
        name, quote, kind = item.get(name_field), item.get('quote'), item.get('kind')
        problems = []
        if not isinstance(name, str) or not name.strip():
            problems.append(text_problem(item, name_field, f'{path}/{name_field}'))
        if not isinstance(kind, str) or kind not in KINDS:
            problems.append(f'{path}/kind 应为 entity、theme 或 asset，收到 {describe_value(item.get("kind", MISSING))}')
        if not valid_quote(message, quote):
            problems.append(quote_problem(item, path))
        for field, default in (('why', ''), ('source', 'model')):
            if not isinstance(item.get(field, default), str):
                problems.append(f'{path}/{field} 应为字符串，收到 {describe_value(item[field])}')
        if problems:
            errors.extend(problem for problem in problems if problem not in errors)
            continue
        identity = (name, kind, quote)
        if identity not in seen:
            proposals.append({**item, 'name': name, 'source': item.get('source', 'model')})
            seen.add(identity)
    if not tags and not proposals: errors.append('/tags 和 /proposals 都没有可用条目。请按原文提交至少一条标签或提案')
    return {'proposals':proposals,'tags':tags}, errors

def record_model(db: Database, role: str, result: ModelResult, *, repair: dict | None = None) -> str:
    rid = stable_id('run', role, result.prompt, result.elapsed_ms, now())
    response = {'payload': result.payload, 'raw': result.raw, 'result_error': result.error}
    if repair is not None:
        response['repair'] = repair
    if result.tool_calls:
        response['tool_calls'] = result.tool_calls
    if result.requests is not None:
        response['requests'] = result.requests
    db.conn.execute('INSERT INTO model_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)', (rid, role, result.mode, result.model, _json(result.params or {}), PROMPT_VERSION, result.prompt, _json(response), _json(result.usage) if result.usage else None, result.elapsed_ms, result.error, now()))
    db.conn.commit()
    return rid

def audit(db: Database, mid: str, op: str, inputs: Any, outputs: Any) -> None:
    db.conn.execute('INSERT INTO query_audit VALUES(?,?,?,?,?,?)', (stable_id('query',mid,op,now()),mid,op,_json(inputs),_json(outputs),now()))
    db.conn.commit()

def stage_row(db: Database, mid: str, stage: str) -> dict[str, Any] | None:
    row = db.one('SELECT * FROM stage_ledger WHERE message_id=? AND stage=?', (mid, stage))
    return dict(row) if row else None


def set_stage(db: Database, mid: str, stage: str, status: str, *, input_fingerprint: str | None = None,
              result: Any = None, error: str | None = None, commit: bool = True) -> None:
    old = stage_row(db, mid, stage)
    attempt = (old['attempt'] if old else 0) + (1 if status in ('running', 'failed') else 0)
    db.conn.execute('''INSERT INTO stage_ledger(message_id,stage,status,attempt,input_fingerprint,result_json,error,updated_at)
                       VALUES(?,?,?,?,?,?,?,?)
                       ON CONFLICT(message_id,stage) DO UPDATE SET status=excluded.status,
                       attempt=excluded.attempt,input_fingerprint=excluded.input_fingerprint,
                       result_json=excluded.result_json,error=excluded.error,updated_at=excluded.updated_at''',
                   (mid, stage, status, attempt, input_fingerprint, _json(result) if result is not None else None, error, now()))
    if commit:
        db.conn.commit()


def archive_session(db: Database, mid: str) -> None:
    stages = [dict(r) for r in db.all('SELECT stage,status,attempt,error FROM stage_ledger WHERE message_id=? ORDER BY stage', (mid,))]
    db.conn.execute('INSERT OR REPLACE INTO session_archives VALUES(?,?,?)', (mid, now(), _json(stages)))
    db.conn.commit()


def _payload_fingerprint(payload: dict[str, Any]) -> str:
    return hashlib.sha256(_json(payload).encode()).hexdigest()

def ticket_detail(db: Database, tid: str) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    if not ticket: raise ValueError(f'unknown ticket: {tid}')
    evidence = []
    for ev in db.all('SELECT e.*,m.raw_json,p.proposed_name,p.kind FROM ticket_evidence e JOIN messages m ON m.id=e.message_id JOIN tag_proposals p ON p.id=e.proposal_id WHERE ticket_id=? ORDER BY e.created_at,e.message_id,e.proposal_id', (tid,)):
        row = dict(ev)
        row['message'] = json.loads(row.pop('raw_json'))
        if row['kind'] == 'object':
            stage = stage_row(db, row['message_id'], 'tagger') or {}
            candidates = json.loads(stage.get('result_json') or '{}').get('proposals', [])
            key = (row['proposed_name'], row['kind'], row['quote'])
            candidate = next((item for item in candidates if _proposal_key(item) == key), {})
            row['candidate'] = {field: value for field, value in candidate.items() if field != 'observations'}
        evidence.append(row)
    return {**dict(ticket), 'evidence':evidence}

def ticket_outline(db: Database, tid: str) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    if not ticket: raise ValueError(f'unknown ticket: {tid}')
    return {k: ticket[k] for k in ('id','status','kind','proposed_name','title','question','last_activity_at')}


def _appendable_tickets(db: Database, mid: str, item: dict) -> list[dict[str, Any]]:
    rows = db.all("""SELECT id,proposed_name,kind,status,title FROM tickets AS t
                     WHERE type='tag_review' AND status IN ('queued','running') AND kind=?
                       AND NOT EXISTS (
                           SELECT 1 FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id
                           WHERE e.ticket_id=t.id AND e.message_id=? AND e.quote!=?
                             AND p.status='pending' AND p.proposed_name=? AND p.kind=t.kind)
                     ORDER BY created_at,id""", (item['kind'], mid, item['quote'], item['name']))
    return [dict(row) for row in rows]


class RouteError(ValueError):
    def __init__(self, message: str, kind: str = 'routing_semantic'):
        super().__init__(message)
        self.kind = kind


class InvalidAttach(RouteError):
    pass


def _persist_route(db: Database, mid: str, item: dict, action: str, ticket_id: str | None) -> str:
    with db.transaction() as c:
        if action == 'attach':
            target = db.one("""SELECT 1 FROM tickets WHERE id=? AND kind=? AND type='tag_review'
                               AND status IN ('queued','running')""", (ticket_id, item['kind']))
            if not target:
                raise InvalidAttach(f'/ticket_id 收到 {describe_value(ticket_id)}，该工单已不可追加，重新选择目标')
            tid = ticket_id
        else:
            tid = stable_id('ticket', mid, item['name'], item['kind'])
            if db.one('SELECT 1 FROM tickets WHERE id=?', (tid,)):
                tid = stable_id('ticket', mid, item['name'], item['kind'], item['quote'])
            c.execute('INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at) VALUES(?,?,?,?,?,?,?,?,?)',
                      (tid, 'tag_review', 'queued', f'Review {item["name"]}',
                       f'Should {item["name"]} be approved, renamed, merged, or rejected?',
                       item['name'], item['kind'], now(), now()))
        old = db.one("SELECT id FROM tag_proposals WHERE proposed_name=? AND kind=? AND status='pending'",
                     (item['name'], item['kind']))
        pid = old['id'] if old else stable_id('proposal', mid, item['name'], item['kind'], item['quote'])
        if not old:
            c.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                      (pid, item['name'], item['kind'], item.get('why', ''), item['quote'],
                       item.get('source', 'model'), 'pending', _json(item), now()))
        old_link = db.one('SELECT quote FROM ticket_evidence WHERE ticket_id=? AND message_id=? AND proposal_id=?',
                          (tid, mid, pid))
        if old_link and old_link['quote'] != item['quote']:
            raise InvalidAttach(f'/ticket_id 收到 {describe_value(tid)}，同一消息与提案在该工单已有不同引文，重新选择目标')
        if not old_link:
            c.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)', (tid, mid, pid, item['quote'], item.get('why', ''), now()))
        c.execute('UPDATE tickets SET last_activity_at=? WHERE id=?', (now(), tid))
    return tid


def _route_proposal(db: Database, mid: str, message: dict, item: dict, model: ModelAdapter) -> str:
    listing = _appendable_tickets(db, mid, item)
    audit(db, mid, 'list_tag_review_tickets', {'kind': item['kind']}, listing)
    candidates = {row['id']: row for row in listing}
    feedback = None
    final_only = choice_retried = False
    attempt = 0
    while True:
        # Keep previously shown data when a candidate closes, but stop offering it.
        current = listing if attempt == 0 else _appendable_tickets(db, mid, item)
        live_ids = {row['id'] for row in current}
        attach_ids = [tid for tid in candidates if tid in live_ids]
        inspection = {tid: [f'inspect_{level}' for level in ('outline', 'detail') if level not in row]
                      if tid in live_ids and 'detail' not in row and not final_only else []
                      for tid, row in candidates.items()}
        available = {action for actions in inspection.values() for action in actions}
        def final_choices():
            if not attach_ids:
                return '当前没有可追加工单，请设置 /action 为 "new"'
            return (f'最终请选择 /action="new"，或 /action="attach" 且 /ticket_id 从 '
                    f'attach_candidate_ids 中选择（前 8 项 {attach_ids[:8]!r}）')

        context = {'pending_query_results': [{**row, 'available_inspections': inspection[tid]}
                                             for tid, row in candidates.items()],
                   'attach_candidate_ids': attach_ids,
                   'legal_actions': ['new', *(['attach'] if attach_ids else []), *sorted(available)],
                   'final_choice_required': not available, 'validation_feedback': f'{feedback}。{final_choices()}' if feedback else None}
        attempt += 1
        plan = model.plan_proposal(item, message, context)
        model_run = record_model(db, f'proposal-plan:{mid}:{item["name"]}:{attempt}', plan)
        if plan.error:
            lower = plan.error.lower()
            kind = ('transport_timeout' if 'timed out' in lower or 'timeout' in lower else
                    'routing_semantic' if lower.startswith(('invalid model json:', 'empty model response')) else
                    'routing_request_error')
            if kind == 'routing_semantic' and not choice_retried:
                feedback, final_only, choice_retried = plan.error, True, True
                continue
            raise RouteError(plan.error, kind)
        if not isinstance(plan.payload, dict):
            error = f'路由响应根节点应为含 action 的对象，收到 {describe_value(plan.payload)}'
            if choice_retried:
                raise RouteError(f'{error}。{final_choices()}')
            feedback, final_only, choice_retried = error, True, True
            continue
        payload = plan.payload
        action, tid = payload.get('action', MISSING), payload.get('ticket_id', MISSING)

        def ticket_problem(valid_ids):
            if tid is MISSING:
                return f'/ticket_id 缺失。/action={action!r} 时应填写一个工单 ID'
            if not isinstance(tid, str) or not tid.strip():
                return f'/ticket_id 应是非空工单 ID 字符串，收到 {describe_value(tid)}'
            if tid not in valid_ids:
                return f'/ticket_id 收到 {describe_value(tid)}，该 ID 不允许执行 /action={action!r}'
            return None

        if action in ('inspect_outline', 'inspect_detail'):
            inspect_ids = [candidate for candidate, actions in inspection.items() if action in actions]
            problem = ticket_problem(inspect_ids)
            if problem is None:
                level = action.removeprefix('inspect_')
                expanded = ticket_outline(db, tid) if level == 'outline' else ticket_detail(db, tid)
                candidates[tid][level] = expanded
                audit(db, mid, f'get_tag_review_ticket_{level}', {'id': tid, 'proposal': item}, expanded)
                continue
            if isinstance(tid, str) and tid in candidates:
                seen = [level for level in ('outline', 'detail') if level in candidates[tid]]
                problem += f'。该工单已读取 {seen!r}，当前 available_inspections 为 {inspection[tid]!r}'
            error = f'{problem}。{final_choices()}'
            if choice_retried:
                raise RouteError(error)
            feedback, final_only, choice_retried = problem, True, True
            continue
        if action not in ('attach', 'new'):
            problem = '/action 缺失' if action is MISSING else f'/action 收到 {describe_value(action)}，动作不在可选范围'
            if choice_retried:
                raise RouteError(f'{problem}。{final_choices()}')
            feedback, final_only, choice_retried = problem, True, True
            continue
        try:
            if action == 'attach' and (problem := ticket_problem(attach_ids)):
                raise InvalidAttach(problem)
            persisted_id = _persist_route(db, mid, item, action, tid if action == 'attach' else None)
        except InvalidAttach as exc:
            if choice_retried:
                raise InvalidAttach(f'{exc}。{final_choices()}') from exc
            feedback, final_only, choice_retried = str(exc), True, True
            continue
        audit(db, mid, 'proposal_plan', {'proposal': item, 'candidate_ids': attach_ids, 'model_run_id': model_run}, payload)
        return persisted_id


@dataclass
class TaggerWork:
    index_version: str
    attempts: list


def _tagger_attempts(model, message, index):
    if getattr(model, 'taxonomy', 'legacy') in OBJECT_TAXONOMIES:
        yield from _object_tagger_attempts(model, message, index)
        return
    errors = []
    for attempt in range(2):
        result = model.tag(message, index, errors) if attempt else model.tag(message, index)
        if result.error:
            yield result, None, [], None
            return
        gated, errors = gate(message, result.payload or {}, index)
        yield result, gated, errors, None
        if gated['tags'] or gated['proposals']:
            return


def _object_tagger_attempts(model, message, index):
    original = model.tag(message, index)
    draft, feedback, patch_error = None, {}, None
    visible_ids = {obj['id'] for obj in index if not obj['parents'] or model.taxonomy == 'hierarchical-full'}
    for call in original.tool_calls or []:
        result = call.get('result', {})
        key = {'object_children': 'children', 'object_lookup': 'matches'}.get(call.get('name'))
        if key and isinstance(result, dict):
            for entries in result.get(key, {}).values():
                visible_ids.update(entry['id'] for entry in entries)
    for attempt in range(REPAIR_LIMIT + 1):
        repair = None
        if attempt:
            repair = {'attempt': attempt, 'mode': 'fields' if draft is not None else 'regenerate',
                      'validation_feedback': feedback, 'fields': [path for path in feedback if path],
                      'previous_error': patch_error}
            result = model.repair_tag(message, index, original, feedback, draft=draft)
        else:
            result = original
        if result.error and not _format_error(result.error):
            yield result, None, [result.error], repair
            return
        patch_error = None
        if result.error:
            patch_error = result.error
        elif draft is None:
            if isinstance(result.payload, dict):
                draft = result.payload
            else:
                patch_error = f'根节点应为 JSON 对象，收到 {describe_value(result.payload)}。请重出完整 JSON 对象。'
        else:
            try:
                draft = apply_field_patches(draft, result.payload, [path for path in feedback if path])
            except ValueError as exc:
                patch_error = str(exc)
        if draft is None:
            feedback = {'': patch_error}
            yield result, None, [patch_error], repair
            continue
        violations = {}
        # Durable live responses carry the request trace; fixture adapters can supply a pre-vetted object.
        checked_ids = visible_ids if original.mode == 'live' and (attempt or original.requests is not None) else None
        gated, warnings = gate_objects(message, draft, index, feedback=violations, visible_ids=checked_ids)
        if patch_error:
            feedback = {**violations, '': patch_error}
            yield result, None, [patch_error, *warnings], repair
        elif violations:
            feedback = violations
            yield result, None, warnings, repair
        else:
            yield result, gated, warnings, repair
            return


def prepare_tagger(model, message, index):
    version = _payload_fingerprint(index)
    return TaggerWork(version, list(_tagger_attempts(model, message, index)))


def needs_tagger(db, message):
    existing = db.one('SELECT status, content_hash FROM messages WHERE id=?', (message['id'],))
    if not existing:
        return True
    if existing['content_hash'] != content_hash(message) or existing['status'] not in ('pending', 'failed', 'needs_review'):
        return False
    if existing['status'] == 'pending' and (stage_row(db, message['id'], 'route') or {}).get('status') == 'completed':
        return False
    stage = stage_row(db, message['id'], 'tagger')
    return not (stage and stage['status'] == 'completed' and stage['result_json'])


def ingest_batch(db, messages, model, *, concurrency=None, on_error=None):
    """Yield results in input order. Each invocation is one intake phase."""
    concurrency = int(os.getenv('LLM_TAGGER_CONCURRENCY', '4')) if concurrency is None else concurrency
    if concurrency < 1:
        raise ValueError('tagger concurrency must be positive')
    def process(message, future=None):
        try:
            if future is None:
                return ingest_message(db, message, model)
            return ingest_message(db, message, model, prepared=future.result())
        except Exception as exc:
            if on_error is None:
                raise
            return on_error(message, exc)

    if concurrency == 1:
        for message in messages:
            yield process(message)
        return
    index = load_tagger_index(db, model)
    pending = deque()
    source = iter(messages)
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        def enqueue():
            if (source_message := next(source, None)) is not None:
                message = {'revision': 1, **source_message}
                future = pool.submit(prepare_tagger, model, message, index) if needs_tagger(db, message) else None
                pending.append((message, future))

        for _ in range(concurrency):
            enqueue()
        while pending:
            message, future = pending.popleft()
            yield process(message, future)
            enqueue()


def ingest_message(db: Database, message: dict[str, Any], model: ModelAdapter, worker_decisions: dict[str, dict[str, Any]] | None = None, *,
                   prepared: TaggerWork | None = None) -> dict[str, Any]:
    message = dict(message); message.setdefault('revision', 1); mid = message['id']
    input_fp = content_hash(message)
    existing = db.one('SELECT * FROM messages WHERE id=?', (mid,))
    if existing:
        if existing['content_hash'] != input_fp: raise ValueError(f'immutable message conflict: {mid}')
        route = stage_row(db, mid, 'route')
        interrupted = existing['status'] == 'pending' and (not route or route['status'] != 'completed')
        if not interrupted and existing['status'] not in ('failed', 'needs_review'):
            return {'message_id':mid,'status':'already_processed','processing_status':existing['status'],
                    'tags':[r['tag_name'] for r in db.all('SELECT tag_name FROM message_tags WHERE message_id=?',(mid,))]}
        message = json.loads(existing['raw_json'])
    else:
        with db.transaction() as c:
            c.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) VALUES(?,?,?,?,?,?,?,?)',
                      (mid,message.get('origin','fixture'),message.get('etype','event'),message.get('title',''),message.get('body',''),_json(message),input_fp,now()))
    if not stage_row(db, mid, 'intake'):
        set_stage(db, mid, 'intake', 'completed', input_fingerprint=input_fp, result={'message_id':mid})
    index = load_tagger_index(db, model)
    use_objects = getattr(model, 'taxonomy', 'legacy') in OBJECT_TAXONOMIES
    pref = [] if use_objects else fixed_match(message, index)
    if not use_objects:
        audit(db, mid, 'fixed_match', {'index_size': len(index)}, pref)
    tag_stage = stage_row(db, mid, 'tagger')
    gated, errors = None, []
    if tag_stage and tag_stage['status'] == 'completed' and tag_stage.get('result_json'):
        gated = json.loads(tag_stage['result_json'])
        if use_objects:
            gated = {key: [{field: value for field, value in row.items() if field != 'observations'}
                           for row in gated[key]] for key in ('tags', 'proposals')}
    else:
        set_stage(db, mid, 'tagger', 'running', input_fingerprint=input_fp)
        if prepared and prepared.index_version == _payload_fingerprint(index):
            attempts = prepared.attempts
        else:
            if prepared:
                audit(db, mid, 'tagger_snapshot_conflict', {'old': prepared.index_version},
                      {'current': _payload_fingerprint(index), 'action': 'retag'})
            attempts = _tagger_attempts(model, message, index)
        for attempt, (result, gated, errors, repair) in enumerate(attempts, 1):
            record_model(db, f'superagent-1:{mid}:attempt-{attempt}', result, repair=repair)
            audit(db, mid, 'gate', {'attempt': attempt}, {'output': gated, 'errors': errors})
        if result.error and (not use_objects or not _format_error(result.error) or
                             (repair or {}).get('mode') == 'regenerate'):
            db.conn.execute("UPDATE messages SET status='failed' WHERE id=?", (mid,)); db.conn.commit()
            set_stage(db, mid, 'tagger', 'failed', input_fingerprint=input_fp, error=result.error)
            archive_session(db, mid)
            return {'message_id': mid, 'status': 'model_failed', 'error': result.error}
        if not gated or (not gated['tags'] and not gated['proposals'] and (errors or not use_objects)):
            db.conn.execute("UPDATE messages SET status='needs_review' WHERE id=?",(mid,)); db.conn.commit()
            set_stage(db, mid, 'tagger', 'failed', input_fingerprint=input_fp, result=gated or {}, error='; '.join(errors))
            archive_session(db, mid)
            return {'message_id':mid,'status':'needs_review','errors':errors}
        set_stage(db, mid, 'tagger', 'completed', input_fingerprint=input_fp, result=gated)
    set_stage(db, mid, 'manifest', 'completed', input_fingerprint=input_fp,
              result={'manifest_ref':stable_id('manifest',mid), 'proposal_count':len(gated['proposals'])})
    with db.transaction() as conn:
        for item in gated['tags']:
            conn.execute('INSERT OR IGNORE INTO message_tags(message_id,tag_name,source,why,quote) VALUES(?,?,?,?,?)',
                         (mid,item['name'],'superagent-1',item.get('why',''),item['quote']))
    set_stage(db, mid, 'route', 'running', input_fingerprint=input_fp)
    routed = {_proposal_key(row): row['ticket_id'] for row in _routed_evidence(db, mid)
              if row['ticket_id'] is not None}
    for item in gated['proposals']:
        if _proposal_key(item) in routed:
            # Evidence commits per proposal, so retries can resume after the last successful link.
            tid = routed[_proposal_key(item)]
            if worker_decisions and (tid in worker_decisions or item['name'] in worker_decisions):
                apply_worker_decision(db, tid, worker_decisions.get(tid) or worker_decisions[item['name']])
            continue
        try:
            tid = _route_proposal(db, mid, message, item, model)
        except RouteError as exc:
            semantic = exc.kind == 'routing_semantic'
            error = str(exc)
            details = {'failure_kind': exc.kind, 'proposal': item, 'routed_proposals': len(routed)}
            with db.transaction():
                set_stage(db, mid, 'route', 'failed', input_fingerprint=input_fp,
                          result=details, error=error, commit=False)
                _mark_handoff_blocked(db, mid, 'needs_review' if semantic else 'failed')
            archive_session(db, mid)
            return {'message_id': mid, 'status': 'route_failed' if semantic else 'model_failed',
                    'stage': 'route', 'error': error, **details}
        routed[_proposal_key(item)] = tid
        if worker_decisions and (tid in worker_decisions or item['name'] in worker_decisions):
            apply_worker_decision(db,tid,worker_decisions.get(tid) or worker_decisions[item['name']])
    set_stage(db, mid, 'route', 'completed', input_fingerprint=input_fp, result={'proposal_count':len(gated['proposals'])})
    handoff = finish_intake(db, mid, gated, input_fp)
    status = db.one('SELECT status FROM messages WHERE id=?',(mid,))['status']
    return {'message_id':mid,'status':status,'prefilter':pref,'tags':[r['tag_name'] for r in db.all('SELECT tag_name FROM message_tags WHERE message_id=?',(mid,))],
            'proposals':gated['proposals'],'handoff':handoff}

def finish_intake(db, mid, gated, input_fp):
    if not gated['proposals'] and not stage_row(db, mid, 'worker'):
        set_stage(db, mid, 'worker', 'completed', input_fingerprint=input_fp, result={'skipped': 'no proposals'})
    handoff = refresh_handoff(db, mid)
    archive_session(db, mid)
    return handoff


def ticket_review_state(ticket, db: Database | None = None) -> str:
    """Interpret legacy decisions without rewriting their original audit rows."""
    if ticket['status'] != 'failed':
        return ticket['status']
    decision = json.loads(ticket['decision_json'] or '{}')
    if (not isinstance(decision, dict) or decision.get('decision') != 'defer'
            or decision.get('failure_kind') or decision.get('error')):
        return 'failed'
    reason = (decision.get('defer_reason') or decision.get('research_body') or '').lower()
    technical = ('timeout', 'timed out', 'connection', 'network', 'fetch failed', 'http ',
                 'urlopen', 'stream ended', '超时', '断开', '网络错误')
    if any(marker in reason for marker in technical):
        return 'failed'
    if db is not None and reason.startswith('citation audit:'):
        rows = db.all('SELECT fetch_status FROM external_citations WHERE ticket_id=?', (ticket['id'],))
        if any(any(marker in (row['fetch_status'] or '').lower() for marker in technical)
               for row in rows if not (row['fetch_status'] or '').startswith('HTTP 200')):
            return 'failed'
    return 'completed'


def _open_message_tickets(db: Database, mid: str) -> list:
    return db.all("""SELECT DISTINCT t.id FROM tickets t JOIN ticket_evidence e ON t.id=e.ticket_id
                     WHERE e.message_id=? AND t.status IN ('queued','running') ORDER BY t.id""", (mid,))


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
    first = _material_rows(original.get('external_citations'))
    extra = _material_rows(supplement.get('external_citations'))
    combined = list(first)
    for i, row in enumerate(extra):
        # A partial answer can fill the blank in the matching original row only.
        if i < len(first) and not any(k in first[i] and first[i][k] != v for k, v in row.items()):
            combined[i] = {**first[i], **row}
        elif row:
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


def validate_worker_decision(db: Database, ticket, decision, *, live: bool = False):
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
    expect('decision', dtype, 'approve、approve_with_changes 或 reject',
           dtype in ('approve', 'approve_with_changes', 'reject'))
    message_ids = {row['message_id'] for row in db.all(
        'SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (ticket['id'],))}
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
                          model_result: ModelResult | None = None, *, write_guard=None) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?',(ticket_id,))
    if not ticket: raise KeyError(ticket_id)
    decision = _binary_assessments(decision)
    if ticket['kind'] == 'object':
        decision = _object_index_decision(decision)
    if ticket['status'] == 'completed':
        if write_guard:
            write_guard()
        saved = _binary_assessments(json.loads(ticket['decision_json']))
        if ticket['kind'] == 'object':
            saved = _object_index_decision(saved)
        if saved != decision:
            raise ValueError('conflicting decision on completed ticket')
        for row in db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?',(ticket_id,)): refresh_handoff(db,row['message_id'])
        return {'ticket_id':ticket_id,'idempotent':True}
    action, target, existing = validate_worker_decision(
        db, ticket, decision, live=model_result is not None and model_result.mode == 'live')
    dtype = decision['decision']
    target_field = '/merge_to_existing' if action == 'merge' else '/tag_name'
    if action == 'merge' and not existing:
        raise ValueError(f'{target_field} 收到 {describe_value(target)}，目录没有该目标。'
                         f'请从 full_tag_index 选择类别为 {ticket["kind"]!r} 的有效标签规范名')
    if existing and (existing['kind'] != ticket['kind'] or existing['status'] != 'active'):
        raise ValueError(f'{target_field} 收到 {describe_value(target)}，其类别为 {existing["kind"]!r}，'
                         f'状态为 {existing["status"]!r}。请选择类别 {ticket["kind"]!r} 的有效目标')

    evidence = ticket_detail(db, ticket_id)['evidence']
    messages = {ev['message_id']: ev['message'] for ev in evidence}
    assessments = decision.get('message_assessments')
    applicable = set(messages)
    if assessments is not None:
        by_message = {row['message_id']: row['applicability'] for row in assessments}
        applicable = {mid for mid, applicability in by_message.items() if applicability == 'applies'}
    for i, citation in enumerate(decision.get('citations', [])):
        mid = citation['message_id']
        if mid not in messages:
            raise ValueError(f'/citations/{i}/message_id 收到 {describe_value(mid)}，请选择工单消息 {sorted(messages)!r}')
        if not valid_quote(messages[mid], citation['quote']):
            raise ValueError(f'/citations/{i}/quote 收到 {describe_value(citation["quote"])}。'
                             f'请从消息 {mid!r} 的标题或正文原样复制一段引文')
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
    did = stable_id('decision',ticket_id,decision)
    object_assessments = {row['message_id']: row for row in assessments or []} if is_object else {}
    if is_object:
        from .objects import apply_placement, ensure_object

    with db.transaction(immediate=write_guard is not None) as c:
        if write_guard:
            write_guard()
        if action != 'reject':
            if not existing:
                c.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',(target,ticket['kind'],_json(aliases),decision['one_liner'],decision['scope_hint'],'active','worker',now(),evidence[0]['proposal_id']))
            elif set(aliases) != set(existing_aliases):
                c.execute('UPDATE tags SET aliases_json=? WHERE name=?', (_json(aliases), target))
        c.execute('INSERT INTO worker_decisions VALUES(?,?,?,?,?,?,?,?,?,?)',(did,ticket_id,dtype,action,target if action!='reject' else None,ticket['proposed_name'],decision['research_body'],_json(decision.get('citations',[])),_json(decision),now()))
        if is_object and action != 'reject':
            object_id = ensure_object(c, target)
            if placement is not None:
                try:
                    apply_placement(c, object_id, placement, did)
                except ValueError as exc:
                    raise ValueError(f'/placement {exc}。请核对有效目录 ID、组引用及父子关系') from exc
        for ev in evidence:
            c.execute('UPDATE tag_proposals SET status=? WHERE id=?',('rejected' if action=='reject' else 'approved',ev['proposal_id']))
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
        c.execute("UPDATE tickets SET status='completed',decision_json=?,research_body=?,completed_at=?,last_activity_at=? WHERE id=?",(_json(decision),decision['research_body'],now(),now(),ticket_id))
        if write_guard:
            for mid in messages:
                set_stage(db, mid, 'worker', 'completed', result={'ticket_id': ticket_id, 'decision_id': did}, commit=False)
    for ev in evidence: refresh_handoff(db,ev['message_id'])
    output = {'ticket_id':ticket_id,'decision_id':did,'action':action,'tag_name':target if action!='reject' else None}
    return output

def _stored_worker_result(db: Database, role: str, *, original_id: str | None = None, repair_attempt=None):
    for row in db.all('SELECT * FROM model_runs WHERE role=? ORDER BY created_at DESC', (role,)):
        response = json.loads(row['response_json'] or '{}')
        if 'result_error' not in response:
            continue  # Pre-policy runs do not contain a replayable checkpoint.
        metadata = response.get('repair') or {}
        if original_id is not None and metadata.get('original_model_run_id') != original_id:
            continue
        if repair_attempt is not None and metadata.get('attempt') != repair_attempt:
            continue
        result = ModelResult(response.get('payload'), row['mode'], row['model'], row['prompt_text'],
                             row['elapsed_ms'], json.loads(row['usage_json'] or 'null'), response['result_error'],
                             json.loads(row['params_json']), response.get('raw'), response.get('tool_calls'),
                             response.get('requests'))
        return row['id'], result, metadata
    return None


def _transport_exhausted(result: ModelResult) -> bool:
    return (any(row.get('exhausted') for row in result.requests or [])
            or any(row.get('exhausted') for call in result.tool_calls or [] for row in call.get('requests', [])))


def review_pending(db: Database, model: ModelAdapter, retry_failed: bool = False, *,
                   concurrency: int | None = None) -> list[dict[str, Any]]:
    from .review_batch import review_batch
    return review_batch(db, model, retry_failed, concurrency=concurrency)


def _review_tickets(db, model, tickets, *, prepared=None, write_guard=None):
    output = []
    touched_messages = set()
    for ticket in tickets:
        tid = ticket['id']
        evidence_rows = db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (tid,))
        detail, index, original_id, original, resume = prepared
        role = f'worker:{tid}'
        touched_messages.update(row['message_id'] for row in evidence_rows)
        rid, current = original_id, original
        repair_id = repair_mode = supplement_id = None
        repair_fields = []

        def apply(result):
            if result.error:
                if _format_error(result.error):
                    raise WorkerFormatError(result.error)
                raise ValueError(result.error)
            return apply_worker_decision(db, tid, result.payload, model_result=result, write_guard=write_guard)

        def apply_or_supplement(result):
            nonlocal rid, current, supplement_id
            try:
                if not result.error and result.mode == 'live':
                    _check_worker_output_fields(result.payload, ticket['kind'])
                return apply(result)
            except MissingMaterials as exc:
                base_id = rid
                saved = _stored_worker_result(db, role + ':citation-supplement', original_id=original_id) if resume else None
                if (saved and saved[2].get('base_model_run_id') == base_id and
                        (not saved[1].error or _format_error(saved[1].error))):
                    supplement_id, supplemented, _ = saved
                else:
                    previous_research = [*(original.tool_calls or [])]
                    if result is not original:
                        previous_research.extend(result.tool_calls or [])
                    supplemented = model.supplement_review(dict(ticket), detail['evidence'], index,
                                                          result.payload, previous_research, exc.fields)
                    supplement_id = record_model(db, role + ':citation-supplement', supplemented, repair={
                        'original_model_run_id': original_id, 'base_model_run_id': base_id,
                        'missing_fields': exc.fields})
                rid, current = supplement_id, supplemented
                if supplemented.error and not _format_error(supplemented.error):
                    raise ValueError(supplemented.error)
                revised = _merge_materials(result.payload, supplemented.payload or {})
                if missing := _missing_materials(revised.get('external_citations')):
                    rejected = {**revised, 'decision': 'reject',
                                'research_body': revised['research_body'] + '\n\n补充后仍缺少：' + '、'.join(missing),
                                'material_rejection': {'missing_fields': missing, 'original_decision': result.payload['decision']}}
                    return apply_worker_decision(db, tid, rejected, write_guard=write_guard)
                return apply_worker_decision(db, tid, revised, model_result=result, write_guard=write_guard)

        try:
            draft = original.payload if isinstance(original.payload, dict) else None
            candidate = original
            patch_error = None
            rewrite_source = None
            for attempt in range(REPAIR_LIMIT + 1):
                try:
                    if patch_error:
                        raise patch_error
                    result_item = apply_or_supplement(candidate)
                    break
                except WorkerFormatError as exc:
                    db.conn.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?',
                                    ('worker validation: ' + str(exc), rid))
                    db.conn.commit()
                    if attempt == REPAIR_LIMIT:
                        raise
                    feedback = exc.feedback if patch_error is None else {**feedback, '': str(exc)}
                    if isinstance(exc, WorkerRewriteRequired) and rewrite_source is None:
                        rewrite_source = candidate.payload
                    repair_mode = ('rewrite' if rewrite_source is not None else
                                   'fields' if draft is not None else 'regenerate')
                    repair_fields = [path for path in feedback if path] if repair_mode != 'rewrite' else []
                    repair_audit = {'original_model_run_id': original_id, 'mode': repair_mode, 'fields': repair_fields,
                                    'attempt': attempt + 1, 'validation_feedback': feedback}
                    saved = (_stored_worker_result(db, role + ':format-repair', original_id=original_id,
                                                   repair_attempt=attempt + 1) if resume else None)
                    if (saved and saved[2].get('mode') == repair_mode and
                            (not saved[1].error or _format_error(saved[1].error))):
                        repair_id, repaired, _ = saved
                    else:
                        repaired = model.repair_review(dict(ticket), detail['evidence'], index, original, feedback,
                                                       draft=rewrite_source if repair_mode == 'rewrite' else draft,
                                                       rewrite=repair_mode == 'rewrite')
                        repair_id = record_model(db, role + ':format-repair', repaired, repair=repair_audit)
                    rid, current = repair_id, repaired
                    patch_error = None
                    if repaired.error and not _format_error(repaired.error):
                        raise ValueError(repaired.error)
                    if draft is None or repair_mode == 'rewrite':
                        if isinstance(repaired.payload, dict) and not repaired.error:
                            draft = repaired.payload
                        candidate = repaired
                    else:
                        try:
                            if repaired.error:
                                raise ValueError(repaired.error)
                            draft = apply_field_patches(draft, repaired.payload, repair_fields)
                        except ValueError as error:
                            patch_error = WorkerFormatError(str(error))
                        candidate = replace(repaired, payload=draft, error=None)
            result_item.update(model_run_id=rid)
            if repair_id:
                result_item.update(original_model_run_id=original_id, repair_mode=repair_mode, repair_fields=repair_fields)
            if supplement_id:
                result_item.update(original_model_run_id=original_id, supplement_model_run_id=supplement_id)
            for row in evidence_rows:
                set_stage(db, row['message_id'], 'worker', 'completed',
                          result={'ticket_id': tid, 'decision_id': result_item.get('decision_id')})
                archive_session(db, row['message_id'])
            output.append(result_item)
        except ValueError as exc:
            error = str(exc)
            failure = {'failure_kind': ('kind_conflict' if isinstance(exc, WorkerKindConflict) else
                                         'format' if isinstance(exc, WorkerFormatError) else
                                        'transport' if _transport_exhausted(current) else
                                        'operational_limit' if error.startswith('worker operational limit:') else 'worker_error'),
                        'error': error, 'original_model_run_id': original_id}
            if isinstance(exc, WorkerKindConflict):
                failure.update(exc.details)
            if repair_id:
                failure.update(repair_model_run_id=repair_id, repair_mode=repair_mode, repair_fields=repair_fields)
            if supplement_id:
                failure['supplement_model_run_id'] = supplement_id
            with db.transaction(immediate=True) as c:
                write_guard()
                c.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?', ('worker validation: ' + error, rid))
                c.execute("UPDATE tickets SET status='failed',research_body=?,decision_json=?,last_activity_at=? WHERE id=?",
                          (error, _json(failure), now(), tid))
                for row in evidence_rows:
                    set_stage(db, row['message_id'], 'worker', 'failed', result={'ticket_id': tid}, error=error, commit=False)
            output.append({'ticket_id': tid, 'status': 'failed', 'model_run_id': rid, **failure})
    for mid in sorted(touched_messages):
        refresh_worker_handoff(db, mid)
    return output


def refresh_worker_handoff(db, mid):
    unresolved = _open_message_tickets(db, mid)
    failed_rows = db.all("""SELECT DISTINCT t.* FROM tickets t JOIN ticket_evidence e ON t.id=e.ticket_id
                           WHERE e.message_id=? AND t.status='failed' ORDER BY t.id""", (mid,))
    failures = [row for row in failed_rows if ticket_review_state(row, db) == 'failed']
    if unresolved or failures:
        set_stage(db, mid, 'worker', 'pending' if unresolved else 'failed',
                  result={'unresolved_tickets': [row['id'] for row in unresolved],
                          'failed_tickets': [row['id'] for row in failures]},
                  error='; '.join(row['research_body'] or '' for row in failures) or None)
    refresh_handoff(db, mid)
    archive_session(db, mid)
    with db.transaction() as conn:
        conn.execute('DELETE FROM handoff_refresh_queue WHERE message_id=?', (mid,))


def _proposal_key(proposal: dict[str, Any]) -> tuple[str, str, str]:
    return proposal['name'], proposal['kind'], proposal['quote']


def _routed_evidence(db: Database, mid: str) -> list:
    return db.all('''SELECT p.proposed_name AS name,p.kind,e.quote,t.id AS ticket_id,t.status AS ticket_status
                     FROM ticket_evidence e
                     LEFT JOIN tag_proposals p ON p.id=e.proposal_id
                     LEFT JOIN tickets t ON t.id=e.ticket_id
                     WHERE e.message_id=? ORDER BY e.ticket_id,e.proposal_id''', (mid,))


def _handoff_blocker(db: Database, mid: str) -> str | None:
    route = stage_row(db, mid, 'route')
    tagger = stage_row(db, mid, 'tagger')
    if not route or route['status'] != 'completed' or not tagger or not tagger['result_json']:
        return 'needs_review'
    proposals = json.loads(tagger['result_json']).get('proposals')
    evidence = _routed_evidence(db, mid)
    covered = {(r['name'], r['kind'], r['quote']) for r in evidence if r['ticket_id'] is not None}
    if proposals is None or any(_proposal_key(p) not in covered for p in proposals):
        return 'needs_review'
    if any(r['ticket_id'] is None for r in evidence):
        return 'needs_review'
    if _open_message_tickets(db, mid):
        return 'waiting_review'
    failed = {row['stage'] for row in db.all("SELECT stage FROM stage_ledger WHERE message_id=? AND status='failed'", (mid,))}
    if failed == {'worker'} and db.one('''SELECT 1 FROM tickets t JOIN ticket_evidence e ON t.id=e.ticket_id
                                         WHERE e.message_id=? AND t.status='failed' ''', (mid,)):
        # The review failed terminally. Keep its audit record and release any approved tags.
        failed.remove('worker')
    if failed:
        return 'needs_review'
    return None


def refresh_handoff(db: Database, mid: str) -> dict[str, Any] | None:
    message = json.loads(db.one('SELECT raw_json FROM messages WHERE id=?',(mid,))['raw_json'])
    return create_handoff(db,message)


def create_handoff(db: Database, message: dict[str, Any]) -> dict[str, Any] | None:
    # Reserve the writer before taking the snapshot used to construct the handoff.
    with db.transaction(immediate=True):
        return _persist_handoff(db, message)


def _mark_handoff_blocked(db: Database, mid: str, message_status: str) -> None:
    # Revoke delivery eligibility while keeping historical payloads and event IDs intact.
    db.conn.execute("UPDATE handoffs SET status='needs_review' WHERE message_id=? AND status='ready'", (mid,))
    db.conn.execute('UPDATE messages SET status=? WHERE id=? AND status!=?', (message_status, mid, message_status))


def _persist_handoff(db: Database, message: dict[str, Any]) -> dict[str, Any] | None:
    mid = message['id']
    blocker = _handoff_blocker(db, mid)
    if blocker:
        _mark_handoff_blocked(db, mid, blocker)
        return None
    # Older databases left the worker ledger pending for a completed ticket's
    # uncertain assessment. All linked reviews and routing passed the gate above.
    worker = stage_row(db, mid, 'worker')
    if worker and worker['status'] == 'pending' and db.one("""SELECT 1 FROM ticket_evidence e
        JOIN worker_decisions d ON d.ticket_id=e.ticket_id
        JOIN json_each(d.raw_json,'$.message_assessments') a
        WHERE e.message_id=? AND CASE WHEN a.type='object' THEN
        json_extract(a.value,'$.message_id')=e.message_id AND
        json_extract(a.value,'$.applicability')='unresolved' ELSE 0 END LIMIT 1""", (mid,)):
        set_stage(db, mid, 'worker', 'completed', result={'legacy_applicability_resolved': True}, commit=False)
    tags = [dict(r) for r in db.all('SELECT mt.*,t.kind FROM message_tags mt JOIN tags t ON t.name=mt.tag_name AND t.status=\'active\' WHERE message_id=? ORDER BY tag_name',(mid,))]
    proposals = [dict(r) for r in db.all('SELECT p.id AS proposal_id,p.proposed_name,p.kind,p.status,e.ticket_id,e.quote,e.why FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id WHERE e.message_id=? ORDER BY e.ticket_id,e.proposal_id',(mid,))]
    attachments = [dict(r) for r in db.all('SELECT mt.tag_name,mt.source,mt.proposal_id,mt.decision_id,p.proposed_name FROM message_tags mt LEFT JOIN tag_proposals p ON p.id=mt.proposal_id WHERE mt.message_id=? ORDER BY mt.tag_name',(mid,))]
    decisions = [dict(r) for r in db.all('SELECT DISTINCT d.id,d.ticket_id,d.decision,d.tag_name FROM worker_decisions d JOIN ticket_evidence e ON e.ticket_id=d.ticket_id WHERE e.message_id=? ORDER BY d.id',(mid,))]
    evidence_ids = [dict(r) for r in db.all('SELECT ticket_id,proposal_id,quote FROM ticket_evidence WHERE message_id=? ORDER BY ticket_id,proposal_id',(mid,))]
    input_fp = content_hash(message)
    manifest_ref = stable_id('manifest', mid)
    status = 'tagged' if tags else 'needs_review'
    payload = {'message_id':mid,'schema_version':'1.1','manifest_ref':manifest_ref,'input_fingerprint':input_fp,
               'tags':tags,'new_tag_proposals':proposals,'tag_attachments':attachments,'worker_decisions':decisions,
               'suspicions':[],'covered_evidence':evidence_ids,'covered_tag_revision':_json(sorted({t['tag_name'] for t in tags})),
               'unresolved':[],'failure_reason':None,'supersedes':None,'status':status}
    result_fp = _payload_fingerprint(payload)
    payload['result_fingerprint'] = result_fp
    delivery_status = 'ready' if tags else 'needs_review'
    if not tags:
        db.conn.execute("UPDATE handoffs SET status='needs_review' WHERE message_id=? AND status='ready'", (mid,))
    previous = db.one('SELECT * FROM handoffs WHERE message_id=? ORDER BY revision DESC LIMIT 1',(mid,))
    if previous and previous['status'] == delivery_status:
        old = json.loads(previous['payload_json'])
        metadata = {'event_id','revision','payload_hash','supersedes','result_fingerprint'}
        if {k:v for k,v in old.items() if k not in metadata} == {k:v for k,v in payload.items() if k not in metadata}:
            db.conn.execute('UPDATE messages SET status=? WHERE id=? AND status!=?', (status, mid, status))
            return old
    rev = previous['revision'] + 1 if previous else 1
    payload_hash = _payload_fingerprint(payload)
    payload['payload_hash'] = payload_hash
    payload['supersedes'] = previous['event_id'] if previous else None
    payload['event_id'] = stable_id('event',mid,rev,payload_hash)
    payload['revision'] = rev
    db.conn.execute('''INSERT INTO handoffs(message_id,revision,event_id,payload_json,status,created_at,schema_version,manifest_ref,
                 input_fingerprint,result_fingerprint,payload_hash,covered_evidence_json,covered_tag_revision,
                 unresolved_json,failure_reason,supersedes) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
              (mid,rev,payload['event_id'],_json(payload),delivery_status,now(),payload['schema_version'],manifest_ref,
               input_fp,result_fp,payload_hash,_json(evidence_ids),payload['covered_tag_revision'],'[]',None,payload['supersedes']))
    db.conn.execute('UPDATE messages SET status=?,revision=? WHERE id=?',(status,rev,mid))
    set_stage(db, mid, 'commit', 'completed', input_fingerprint=input_fp, result=payload, commit=False)
    set_stage(db, mid, 'handoff', 'completed', input_fingerprint=input_fp,
              result={'event_id': payload['event_id'], 'revision': rev}, commit=False)
    return payload


def handoff_is_eligible(db, hand, payload):
    return (hand['status'] == 'ready' and payload.get('status') == 'tagged' and bool(payload.get('tags'))
            and payload.get('unresolved') == [] and not _handoff_blocker(db, hand['message_id'])
            and db.one("SELECT 1 FROM message_tags mt JOIN tags t ON t.name=mt.tag_name AND t.status='active' WHERE mt.message_id=?",
                       (hand['message_id'],)) is not None)


def receive_handoff(db: Database, event_id: str) -> dict[str, Any]:
    with db.transaction() as c:
        hand = db.one('SELECT * FROM handoffs WHERE event_id=?', (event_id,))
        if not hand:
            raise KeyError(event_id)
        payload = json.loads(hand['payload_json'])
        if not handoff_is_eligible(db, hand, payload):
            raise ValueError('handoff is not ready')
        old = db.one('SELECT result FROM handoff_receipts WHERE event_id=?', (event_id,))
        if old:
            return {'event_id': event_id, 'result': old['result'], 'idempotent': True}
        c.execute('INSERT INTO handoff_receipts VALUES(?,?,?,?,?)',
                  (event_id, hand['message_id'], hand['revision'], now(), 'accepted'))
    return {'event_id': event_id, 'result': 'accepted', 'idempotent': False}

def list_tags(db: Database) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all('SELECT * FROM tags ORDER BY name')]

def search_tags(db: Database, query: str) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all('SELECT * FROM tags WHERE name LIKE ? OR aliases_json LIKE ? ORDER BY name',(f'%{query}%',f'%{query}%'))]

def list_pending_tickets(db: Database) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all("SELECT * FROM tickets WHERE status IN ('queued','running') ORDER BY created_at,id")]
