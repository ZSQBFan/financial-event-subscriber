"""Persist stage checkpoints, audit records and model runs."""
from __future__ import annotations

import hashlib
import json
from typing import Any

from ..db import Database, now, stable_id
from ..model import ModelResult
from ..prompts import PROMPT_VERSION
from fes_shared.llm.audit import AuditWriteError, ModelAudit


def _json(v: Any) -> str:
    return json.dumps(v, ensure_ascii=False, sort_keys=True)


def record_model(db: Database, role: str, result: ModelResult, *, repair: dict | None = None) -> str:
    rid = stable_id('run', role, result.prompt, result.elapsed_ms, now())
    response = {'payload': result.payload, 'raw': result.raw, 'result_error': result.error}
    if result.conversation is not None:
        response['conversation'] = result.conversation
    if repair is not None:
        response['repair'] = repair
    if result.tool_calls:
        response['tool_calls'] = result.tool_calls
    if result.requests is not None:
        response['requests'] = result.requests
    db.conn.execute('INSERT INTO model_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)', (rid, role, result.mode, result.model, _json(result.params or {}), PROMPT_VERSION, result.prompt, _json(response), _json(result.usage) if result.usage else None, result.elapsed_ms, result.error, now()))
    db.conn.commit()
    record_model_disposition(result, 'model_run_linked', model_run_id=rid, role=role)
    return rid


def record_model_disposition(result: ModelResult, kind: str, **metadata) -> None:
    """Append a result disposition; transport evidence remains immutable."""
    params = result.params or {}
    request_id, path = params.get('audit_request_id'), params.get('audit_ledger_path')
    if request_id and path:
        try:
            ModelAudit(path)({'kind': kind, 'request_id': request_id, **metadata})
        except Exception:
            raise AuditWriteError(request_id, kind) from None


def record_tagger_disposition(prepared, kind: str, **metadata) -> None:
    for result, *_ in prepared.attempts:
        record_model_disposition(result, kind, **metadata)


def audit(db: Database, mid: str, op: str, inputs: Any, outputs: Any, *, commit: bool = True) -> None:
    db.conn.execute('INSERT INTO query_audit VALUES(?,?,?,?,?,?)', (stable_id('query',mid,op,now()),mid,op,_json(inputs),_json(outputs),now()))
    if commit:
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


def validate_handoff_paths(payload: dict[str, Any]) -> None:
    """Check the article's own paths, independently of the current directory."""
    paths = payload.get('tag_paths')
    if not isinstance(paths, list):
        raise ValueError('tag_paths must be a list')
    path_ids, names = set(), set()
    names_by_id, ids_by_name = {}, {}
    for path in paths:
        if not isinstance(path, dict) or not isinstance(path.get('path_id'), str) or not path['path_id']:
            raise ValueError('invalid tag path ID')
        if path['path_id'] in path_ids:
            raise ValueError('duplicate tag path ID')
        path_ids.add(path['path_id'])
        if not isinstance(path.get('why'), str) or not path['why'].strip():
            raise ValueError('tag path requires a reason')
        nodes = path.get('nodes')
        if not isinstance(nodes, list) or not nodes:
            raise ValueError('tag path requires nodes')
        seen = set()
        for node in nodes:
            if not isinstance(node, dict) or any(
                    not isinstance(node.get(key), str) or not node[key].strip()
                    for key in ('object_id', 'name', 'quote')):
                raise ValueError('invalid tag path node reference or evidence')
            if node['object_id'] in seen:
                raise ValueError('duplicate tag path node')
            seen.add(node['object_id'])
            if (names_by_id.setdefault(node['object_id'], node['name']) != node['name']
                    or ids_by_name.setdefault(node['name'], node['object_id']) != node['object_id']):
                raise ValueError('inconsistent tag path object reference identity')
            names.add(node['name'])
    tags = payload.get('tags')
    if not isinstance(tags, list) or any(not isinstance(tag, dict)
                                        or not isinstance(tag.get('tag_name'), str)
                                        or not tag['tag_name'].strip() for tag in tags):
        raise ValueError('invalid direct tags')
    if len({tag['tag_name'] for tag in tags}) != len(tags):
        raise ValueError('duplicate direct tags')
    has_kind = [isinstance(tag.get('kind'), str) and bool(tag['kind'].strip()) for tag in tags]
    if any(has_kind) and not all(has_kind):
        raise ValueError('invalid direct tag kinds')
    direct_objects = ({tag['tag_name'] for tag in tags if tag['kind'] == 'object'}
                      if all(has_kind) else {tag['tag_name'] for tag in tags})
    if names != direct_objects:
        raise ValueError('tag path nodes differ from direct object tags')


def handoff_result_fingerprint(payload: dict[str, Any]) -> str:
    metadata = {'event_id', 'revision', 'payload_hash', 'supersedes', 'result_fingerprint'}
    return _payload_fingerprint({key: value for key, value in payload.items() if key not in metadata})


def handoff_payload_hash(payload: dict[str, Any]) -> str:
    return _payload_fingerprint({key: value for key, value in payload.items()
                                 if key not in {'payload_hash', 'event_id'}})


def validate_handoff_payload(payload: dict[str, Any]) -> None:
    validate_handoff_paths(payload)
    if payload.get('schema_version') != '1.2':
        raise ValueError('unsupported handoff schema version')
    if payload.get('result_fingerprint') != handoff_result_fingerprint(payload):
        raise ValueError('handoff result fingerprint mismatch')
    if payload.get('payload_hash') != handoff_payload_hash(payload):
        raise ValueError('handoff payload hash mismatch')
    if payload.get('event_id') != stable_id('event', payload.get('message_id'),
                                             payload.get('revision'), payload['payload_hash']):
        raise ValueError('handoff event ID mismatch')


def _stored_worker_result(db: Database, role: str, *, original_id: str | None = None, repair_attempt=None):
    for row in db.all('SELECT * FROM model_runs WHERE role=? ORDER BY created_at DESC', (role,)):
        response = json.loads(row['response_json'] or '{}')
        if 'result_error' not in response:
            continue  # Pre-policy runs do not contain a replayable checkpoint.
        metadata = response.get('repair') or {}
        if metadata.get('incremental') and row['error']:
            return None  # A marked continuation is no longer a resumable candidate.
        if original_id is not None and metadata.get('original_model_run_id') != original_id:
            continue
        if repair_attempt is not None and metadata.get('attempt') != repair_attempt:
            continue
        result = ModelResult(response.get('payload'), row['mode'], row['model'], row['prompt_text'],
                             row['elapsed_ms'], json.loads(row['usage_json'] or 'null'), response['result_error'],
                             json.loads(row['params_json']), response.get('raw'), response.get('tool_calls'),
                             response.get('requests'), response.get('conversation'))
        return row['id'], result, metadata
    return None
