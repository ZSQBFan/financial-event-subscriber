"""Prepare Tagger results and checkpoint message intake."""
from __future__ import annotations

import json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import dataclass
from functools import partial
from typing import Any

from ..config import REPAIR_LIMIT, tagger_concurrency
from ..db import Database, content_hash, now, stable_id
from ..model import ModelAdapter
from ..object_tagging import gate_objects
from ..tagger_repair import repair_permissions, update_visible_ids
from ..objects import load_object_index
from fes_shared.llm.repair import RepairSession
from . import chains
from .handoff import _mark_handoff_blocked, refresh_handoff
from .ledger import (_json, _payload_fingerprint, archive_session, audit, record_model,
                     record_tagger_disposition, set_stage, stage_row)
from .model_wait import TaggerCall, run_inline
from .routing import RouteError, _model_call, _route_proposal
from .tickets import _proposal_key, _routed_evidence
from .tagger_scope import build_scope, can_reuse
from .validation import ValidationIssues


@dataclass
class TaggerWork:
    index_version: str
    attempts: list
    scope: Any = None


def _tagger_attempts(model, message, index):
    original = model.tag(message, index)
    yield from _validate_tagger_attempts(model, message, index, original, REPAIR_LIMIT)


def _validate_tagger_attempts(model, message, index, original, budget):
    visible_ids = {obj['id'] for obj in index if not obj['parents'] or model.taxonomy == 'hierarchical-full'}
    update_visible_ids(visible_ids, original, index)
    session = RepairSession(limit=budget, result_key=('tags', 'proposals', 'paths'))
    result = original
    step = session.advance(response=result)
    attempt = 0
    repair = None
    repair_kind = 'fields'
    while True:
        response_yielded = False
        if step.status == 'failed':
            yield result, None, [step.error or result.error], repair
            return
        if step.status == 'validate':
            draft = step.draft
            violations = ValidationIssues()
            issues = {}
            checked_ids = visible_ids if original.mode == 'live' and (attempt or original.requests is not None) else None
            gated, warnings = gate_objects(message, draft, index, feedback=violations, visible_ids=checked_ids,
                                          repair_issues=issues)
            patch_error = step.previous_error
            if patch_error:
                feedback = {**violations, '': patch_error}
                yield result, None, [patch_error, *warnings], repair
            elif violations:
                feedback = violations
                if session.attempt >= session.limit:
                    isolated, diagnostics = _isolate_tagger_paths(message, draft, index, violations,
                                                                  visible_ids=checked_ids)
                    if diagnostics:
                        repair = {**(repair or {}), 'path_isolation': diagnostics}
                    yield result, isolated, warnings, repair
                    return
                yield result, None, warnings, repair
            else:
                yield result, gated, warnings, repair
                return
            response_yielded = True
            repair_kind, allowed_paths, remove_paths = repair_permissions(feedback, issues)
            step = session.advance(feedback=feedback, allowed_paths=allowed_paths,
                                   allowed_remove_paths=remove_paths)
            if step.status == 'failed':
                return

        if step.status == 'repair' and not response_yielded:
            yield result, None, [step.request.previous_error or result.error], repair

        request = step.request
        repair = {
            'attempt': request.attempt,
            'mode': request.mode,
            'validation_feedback': request.feedback,
            'fields': request.allowed_paths,
            'allowed_remove_paths': request.allowed_remove_paths,
            'previous_error': request.previous_error,
            'repair_kind': repair_kind,
        }
        options = dict(repair_kind=repair_kind, allowed_paths=request.allowed_paths,
                       allowed_remove_paths=request.allowed_remove_paths)
        result = _model_call(model.repair_tag, message, index, original, request.feedback,
                             draft=request.draft, previous_result=request.previous_result,
                             optional_kwargs=options)()
        update_visible_ids(visible_ids, result, index)
        attempt = request.attempt
        step = session.advance(response=result)


def _isolate_tagger_paths(message, draft, index, feedback, *, visible_ids=None):
    from .path_isolation import isolate_tagger_paths
    return isolate_tagger_paths(message, draft, index, feedback, visible_ids=visible_ids)


def prepare_tagger(model, message, index):
    version = _payload_fingerprint(index)
    attempts = list(_tagger_attempts(model, message, index))
    return TaggerWork(version, attempts, build_scope(model, index, attempts))


def prepared_is_current(prepared, index, stats=None):
    version = _payload_fingerprint(index)
    if prepared.index_version == version:
        return True
    reusable = can_reuse(prepared.scope, index)
    record_tagger_disposition(prepared, 'snapshot_reused' if reusable else 'snapshot_discarded',
                              old_fingerprint=prepared.index_version, new_fingerprint=version)
    if stats is not None:
        stats['tagger_snapshot_conflicts'] += 1
        stats['tagger_snapshot_reuses' if reusable else 'tagger_retags'] += 1
    if reusable:
        prepared.index_version = version
    return reusable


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
    if hasattr(model, 'bind_audit'):
        model.bind_audit(db.path)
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


def _enqueue_typed_paths(db, message, gated, store, conn):
    from .dual_final_gate import dual_catalog_fingerprint
    from .dual_intake import build_typed_path_work
    from .dual_worker import catalog_request_fingerprint

    catalog_fingerprint = dual_catalog_fingerprint(db)
    snapshot_id = stable_id('catalog-snapshot', message['id'], catalog_fingerprint)
    isolated = db.one("SELECT 1 FROM query_audit WHERE message_id=? AND operation='tagger_path_isolation' LIMIT 1",
                      (message['id'],))
    mapped = build_typed_path_work(message, gated, load_object_index(db), snapshot_id, catalog_fingerprint,
                                  completeness_review=isolated is None)
    paths = mapped['paths']
    path_rows = [row['path'] for row in paths]
    typed_paths = []
    typed_object_ids = set()
    for row in paths:
        path = row['path']
        typed_object_ids.update(node['object_id'] for node in path['nodes'] if node.get('object_id'))
        evidence = {'message_id': message['id'], 'message': deepcopy(message),
                    'quote': path['nodes'][-1]['quote'], 'candidate': {'path': deepcopy(path)}}
        article_context = {'path': deepcopy(path),
                           'sibling_paths': [deepcopy(other) for other in path_rows
                                             if other['path_id'] != path['path_id']]}
        checkpoint = {'path': deepcopy(path), 'article_context': article_context, 'evidence': [evidence]}
        children = [(child['context'], child['request'], child['request_fingerprint'])
                    for child in row['cw']]
        if children:
            aw, _ = store.enqueue_catalog_batch(row['aw'], children, continuation=checkpoint, conn=conn)
        else:
            aw = store.enqueue(row['aw'], request=checkpoint, conn=conn)
        typed_paths.append({'path_id': path['path_id'], 'ticket_id': aw['ticket_id']})
    gated['typed_paths'] = typed_paths
    gated['typed_path_object_ids'] = sorted(typed_object_ids)
    gated['legacy_proposal_keys'] = [list(_proposal_key(row)) for row in mapped['legacy_items']]


def legacy_proposals(gated):
    keys = gated.get('legacy_proposal_keys')
    if keys is None:
        return list(gated.get('proposals', []))
    selected = {tuple(row) for row in keys if isinstance(row, list)}
    return [row for row in gated.get('proposals', []) if _proposal_key(row) in selected]


def route_result(gated):
    proposals = legacy_proposals(gated)
    return {'proposal_count': len(proposals),
            'typed_paths': deepcopy(gated.get('typed_paths', [])),
            'legacy_proposal_keys': [list(_proposal_key(row)) for row in proposals]}


def _has_typed_object_work(gated):
    return (bool(gated.get('paths'))
            or any(row.get('kind') == 'object' for row in gated.get('proposals', []))
            or any(row.get('kind') == 'object' for row in gated.get('tags', [])))


def intake_steps(db, message, model, *, prepared=None, tagger_only=False, dual_store=None):
    from ..output_repair import format_error as _format_error

    if hasattr(model, 'bind_audit'):
        model.bind_audit(db.path)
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
        gated = {key: ([{field: value for field, value in row.items() if field != 'observations'}
                        for row in value] if key in ('tags', 'proposals') else value)
                 for key, value in gated.items()}
    else:
        set_stage(db, mid, 'tagger', 'running', input_fingerprint=input_fp)
        version = _payload_fingerprint(index)
        while prepared is None or not prepared_is_current(prepared, index):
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
            if (repair or {}).get('path_isolation'):
                audit(db, mid, 'tagger_path_isolation', {'attempt': attempt}, repair['path_isolation'])
        if result.error and (not _format_error(result.error) or
                             (repair or {}).get('mode') == 'regenerate'):
            db.conn.execute("UPDATE messages SET status='failed' WHERE id=?", (mid,)); db.conn.commit()
            set_stage(db, mid, 'tagger', 'failed', input_fingerprint=input_fp, error=result.error)
            archive_session(db, mid)
            return {'message_id': mid, 'status': 'model_failed', 'error': result.error}
        if not gated or (not gated.get('tags') and not gated.get('proposals')
                         and not gated.get('paths') and errors):
            db.conn.execute("UPDATE messages SET status='needs_review' WHERE id=?",(mid,)); db.conn.commit()
            set_stage(db, mid, 'tagger', 'failed', input_fingerprint=input_fp, result=gated or {}, error='; '.join(errors))
            archive_session(db, mid)
            return {'message_id':mid,'status':'needs_review','errors':errors}
    if dual_store is None and _has_typed_object_work(gated):
        raise ValueError('typed object work requires the persistent Pipeline dual store')

    with db.transaction(immediate=True) as conn:
        if dual_store is not None and 'typed_paths' not in gated:
            _enqueue_typed_paths(db, message, gated, dual_store, conn)
        set_stage(db, mid, 'tagger', 'completed', input_fingerprint=input_fp, result=gated, commit=False)
        set_stage(db, mid, 'manifest', 'completed', input_fingerprint=input_fp,
                  result={'manifest_ref': stable_id('manifest', mid),
                          'proposal_count': len(gated['proposals'])}, commit=False)
        from ..paths import save_path
        path_object_ids = {node['object_id'] for path in gated.get('paths', [])
                           for node in path['nodes']}
        typed_object_ids = set(gated.get('typed_path_object_ids', []))
        typed_path_ids = {row['path_id'] for row in gated.get('typed_paths', [])}
        for path in gated.get('paths', []):
            if dual_store is not None and path.get('path_id') in typed_path_ids:
                continue
            save_path(conn, mid, path, source='superagent-1')
        for item in gated['tags']:
            if dual_store is not None and item.get('object_id') in typed_object_ids:
                continue
            if item['object_id'] in path_object_ids:
                continue
            save_path(conn, mid, {
                'why': item.get('why') or 'Article evidence for this object.',
                'nodes': [{'object_id': item['object_id'], 'name': item['name'],
                           'quote': item['quote']}],
            }, source='superagent-1')
        if (stage_row(db, mid, 'route') or {}).get('status') != 'completed':
            set_stage(db, mid, 'route', 'pending', input_fingerprint=input_fp, commit=False)
            if legacy_proposals(gated) and tagger_only:
                conn.execute('''INSERT INTO tagger_handoffs(message_id,status,created_at) VALUES(?,'pending',?)
                                ON CONFLICT(message_id) DO UPDATE SET status='pending' ''', (mid, now()))
                chains.register(conn, mid, legacy_proposals(gated))
    if tagger_only and legacy_proposals(gated):
        return {'message_id': mid, 'status': 'routing_pending'}
    return (yield from route_steps(db, message, model, gated=gated, dual_store=dual_store))


def finish_route_failure(db, mid, input_fp, item, kind, error, routed_count, *, inbox_sequence=None):
    semantic = kind == 'routing_semantic'
    details = {'failure_kind': kind, 'proposal': item, 'routed_proposals': routed_count}
    with db.transaction(immediate=True) as conn:
        set_stage(db, mid, 'route', 'failed', input_fingerprint=input_fp,
                  result=details, error=error, commit=False)
        conn.execute("UPDATE tagger_handoffs SET status='failed' WHERE message_id=?", (mid,))
        if inbox_sequence is not None:
            conn.execute("UPDATE pipeline_inbox SET status='failed',error=?,updated_at=? WHERE sequence=?",
                         (error, now(), inbox_sequence))
        _mark_handoff_blocked(db, mid, 'needs_review' if semantic else 'failed')
    archive_session(db, mid)
    return {'message_id': mid, 'status': 'route_failed' if semantic else 'model_failed',
            'stage': 'route', 'error': error, **details}


def route_steps(db, message, model, *, gated=None, dual_store=None):
    if hasattr(model, 'bind_audit'):
        model.bind_audit(db.path)
    mid = message['id']
    input_fp = content_hash(message)
    if gated is None:
        gated = json.loads(stage_row(db, mid, 'tagger')['result_json'])
    set_stage(db, mid, 'route', 'running', input_fingerprint=input_fp)
    # Evidence commits per proposal, so retries can resume after the last successful link.
    routed = {_proposal_key(row) for row in _routed_evidence(db, mid) if row['ticket_id'] is not None}
    proposals = legacy_proposals(gated)
    for item in proposals:
        key = _proposal_key(item)
        if key in routed:
            continue
        try:
            yield from _route_proposal(db, mid, message, item, model)
        except RouteError as exc:
            chains.fail_route(db, chains.route_id(mid, item), None, str(exc), failure_kind=exc.kind)
            return finish_route_failure(db, mid, input_fp, item, exc.kind, str(exc), len(routed))
        except Exception as exc:
            chains.fail_route(db, chains.route_id(mid, item), None, f'{type(exc).__name__}: {exc}')
            raise
        routed.add(key)
    with db.transaction(immediate=True) as conn:
        set_stage(db, mid, 'route', 'completed', input_fingerprint=input_fp,
                  result=route_result(gated), commit=False)
        conn.execute("UPDATE tagger_handoffs SET status='completed' WHERE message_id=?", (mid,))
    handoff = finish_intake(db, mid, gated, input_fp)
    status = db.one('SELECT status FROM messages WHERE id=?',(mid,))['status']
    return {'message_id':mid,'status':status,'tags':[r['tag_name'] for r in db.all('SELECT tag_name FROM message_tags WHERE message_id=?',(mid,))],
            'proposals':gated['proposals'],'handoff':handoff}

def finish_intake(db, mid, gated, input_fp):
    worker = stage_row(db, mid, 'worker')
    if gated.get('typed_paths') and (not worker or worker['status'] != 'completed'):
        set_stage(db, mid, 'worker', 'pending', input_fingerprint=input_fp,
                  result={'typed_path_ticket_ids': [row['ticket_id'] for row in gated['typed_paths']]})
    elif not gated['proposals'] and not worker:
        set_stage(db, mid, 'worker', 'completed', input_fingerprint=input_fp, result={'skipped': 'no proposals'})
    handoff = refresh_handoff(db, mid)
    archive_session(db, mid)
    return handoff
