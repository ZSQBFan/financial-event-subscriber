"""Prepare Tagger results and checkpoint message intake."""
from __future__ import annotations

import json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from typing import Any

from ..config import REPAIR_LIMIT, tagger_concurrency
from ..db import Database, content_hash, now, stable_id
from ..model import ModelAdapter
from ..object_tagging import gate_objects
from ..objects import load_object_index
from ..output_repair import apply_field_patches, describe_value, format_error as _format_error
from .handoff import _mark_handoff_blocked, refresh_handoff
from .ledger import (_json, _payload_fingerprint, archive_session, audit, record_model,
                     set_stage, stage_row)
from .model_wait import TaggerCall, run_inline
from .routing import RouteError, _route_proposal
from .tickets import _proposal_key, _routed_evidence


@dataclass
class TaggerWork:
    index_version: str
    attempts: list


def _tagger_attempts(model, message, index):
    repairs = 0
    original = model.tag(message, index)
    for result, gated, warnings, repair in _validate_tagger_attempts(model, message, index, original, REPAIR_LIMIT):
        yield result, gated, warnings, repair
        repairs += repair is not None
    if (model.mode == 'live' and gated == {'tags': [], 'proposals': []}
            and not warnings and not result.error):
        reconsidered = model.reconsider_empty_tag(message, index)
        attempts = _validate_tagger_attempts(model, message, index, reconsidered, REPAIR_LIMIT - repairs)
        for i, (result, gated, warnings, repair) in enumerate(attempts):
            if i == 0:
                repair = {'mode': 'reconsider_empty', 'reason': 'valid_empty_tags_and_proposals'}
            yield result, gated, warnings, repair


def _validate_tagger_attempts(model, message, index, original, budget):
    draft, feedback, patch_error = None, {}, None
    visible_ids = {obj['id'] for obj in index if not obj['parents'] or model.taxonomy == 'hierarchical-full'}
    for call in original.tool_calls or []:
        result = call.get('result', {})
        key = {'object_children': 'children', 'object_lookup': 'matches'}.get(call.get('name'))
        if key and isinstance(result, dict):
            for entries in result.get(key, {}).values():
                visible_ids.update(entry['id'] for entry in entries)
    for attempt in range(budget + 1):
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


def ingest_batch(db, messages, model, *, concurrency=None):
    """Yield results in input order. Each invocation is one intake phase."""
    concurrency = tagger_concurrency(concurrency)
    if concurrency < 1:
        raise ValueError('tagger concurrency must be positive')

    if concurrency == 1:
        for message in messages:
            yield ingest_message(db, message, model)
        return
    index = load_object_index(db)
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
            prepared = future.result() if future is not None else None
            yield ingest_message(db, message, model, prepared=prepared)
            enqueue()


def ingest_message(db: Database, message: dict[str, Any], model: ModelAdapter, *,
                   prepared: TaggerWork | None = None) -> dict[str, Any]:
    return run_inline(intake_steps(db, message, model, prepared=prepared))


def intake_steps(db, message, model, *, prepared=None):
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
    index = load_object_index(db)
    tag_stage = stage_row(db, mid, 'tagger')
    gated, errors = None, []
    if tag_stage and tag_stage['status'] == 'completed' and tag_stage.get('result_json'):
        gated = json.loads(tag_stage['result_json'])
        gated = {key: [{field: value for field, value in row.items() if field != 'observations'}
                       for row in gated[key]] for key in ('tags', 'proposals')}
    else:
        set_stage(db, mid, 'tagger', 'running', input_fingerprint=input_fp)
        version = _payload_fingerprint(index)
        while prepared is None or prepared.index_version != version:
            if prepared is not None:
                audit(db, mid, 'tagger_snapshot_conflict', {'old': prepared.index_version},
                      {'current': version, 'action': 'retag'})
            prepared = yield TaggerCall(partial(prepare_tagger, model, message, index))
            index = load_object_index(db)
            version = _payload_fingerprint(index)
        attempts = prepared.attempts
        for attempt, (result, gated, errors, repair) in enumerate(attempts, 1):
            record_model(db, f'superagent-1:{mid}:attempt-{attempt}', result, repair=repair)
            audit(db, mid, 'gate', {'attempt': attempt}, {'output': gated, 'errors': errors})
        if result.error and (not _format_error(result.error) or
                             (repair or {}).get('mode') == 'regenerate'):
            db.conn.execute("UPDATE messages SET status='failed' WHERE id=?", (mid,)); db.conn.commit()
            set_stage(db, mid, 'tagger', 'failed', input_fingerprint=input_fp, error=result.error)
            archive_session(db, mid)
            return {'message_id': mid, 'status': 'model_failed', 'error': result.error}
        if not gated or (not gated['tags'] and not gated['proposals'] and errors):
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
    # Evidence commits per proposal, so retries can resume after the last successful link.
    routed = {_proposal_key(row) for row in _routed_evidence(db, mid) if row['ticket_id'] is not None}
    for item in gated['proposals']:
        key = _proposal_key(item)
        if key in routed:
            continue
        try:
            yield from _route_proposal(db, mid, message, item, model)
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
        routed.add(key)
    set_stage(db, mid, 'route', 'completed', input_fingerprint=input_fp, result={'proposal_count':len(gated['proposals'])})
    handoff = finish_intake(db, mid, gated, input_fp)
    status = db.one('SELECT status FROM messages WHERE id=?',(mid,))['status']
    return {'message_id':mid,'status':status,'tags':[r['tag_name'] for r in db.all('SELECT tag_name FROM message_tags WHERE message_id=?',(mid,))],
            'proposals':gated['proposals'],'handoff':handoff}

def finish_intake(db, mid, gated, input_fp):
    if not gated['proposals'] and not stage_row(db, mid, 'worker'):
        set_stage(db, mid, 'worker', 'completed', input_fingerprint=input_fp, result={'skipped': 'no proposals'})
    handoff = refresh_handoff(db, mid)
    archive_session(db, mid)
    return handoff
