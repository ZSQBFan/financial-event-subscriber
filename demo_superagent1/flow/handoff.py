"""Build, refresh and acknowledge message handoffs."""
from __future__ import annotations

import json
from typing import Any

from ..db import Database, content_hash, now, stable_id
from ..paths import load_paths
from .ledger import (_json, archive_session, handoff_payload_hash, handoff_result_fingerprint,
                     set_stage, stage_row, validate_handoff_paths, validate_handoff_payload)
from .tickets import _open_message_tickets, _proposal_key, _routed_evidence, ticket_review_state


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


def _validate_message_paths(db: Database, mid: str) -> None:
    paths = load_paths(db, mid)
    tags = [dict(row) for row in db.all('''SELECT mt.*,t.kind FROM message_tags mt
                                         JOIN tags t ON t.name=mt.tag_name AND t.status='active'
                                         WHERE mt.message_id=?''', (mid,))]
    validate_handoff_paths({'tag_paths': paths, 'tags': tags})
    message = db.one('SELECT title,body FROM messages WHERE id=?', (mid,))
    for path in paths:
        for node in path['nodes']:
            current = db.one('''SELECT t.name,t.kind,t.status FROM object_nodes n
                                JOIN tags t ON t.name=n.tag_name WHERE n.id=?''', (node['object_id'],))
            if not current or tuple(current) != (node['name'], 'object', 'active'):
                raise ValueError('tag path requires an active object reference')
            if not any(node['quote'] in text for text in message):
                raise ValueError('tag path evidence is absent from the original message')


def _typed_handoff_tickets(db: Database, mid: str, route_result: dict[str, Any]):
    """Return committed typed AW rows, or a handoff blocker for incomplete work."""
    if 'typed_paths' not in route_result:
        return None, None
    typed_paths = route_result['typed_paths']
    if not isinstance(typed_paths, list):
        return 'needs_review', None
    rows, ticket_ids, path_ids = [], set(), set()
    for item in typed_paths:
        if (not isinstance(item, dict) or not isinstance(item.get('path_id'), str)
                or not item['path_id'].strip() or not isinstance(item.get('ticket_id'), str)
                or not item['ticket_id'].strip() or item['ticket_id'] in ticket_ids
                or item['path_id'] in path_ids):
            return 'needs_review', None
        ticket_ids.add(item['ticket_id'])
        path_ids.add(item['path_id'])
        row = db.one('''SELECT ticket_id,ticket_type,parent_ticket_id,message_id,path_id,worker_role,
                        context_policy,state,result_json FROM dual_tickets WHERE ticket_id=?''',
                     (item['ticket_id'],))
        if (not row or row['ticket_type'] != 'TAGGER_AW' or row['parent_ticket_id'] is not None
                or row['message_id'] != mid or row['path_id'] != item['path_id'] or row['worker_role'] != 'AW'
                or row['context_policy'] != 'aw_path_only'):
            return 'needs_review', None
        if row['state'] in ('FAILED', 'CANCELLED'):
            return 'needs_review', None
        if row['state'] != 'COMMITTED':
            return 'waiting_review', None
        try:
            result = json.loads(row['result_json'] or '{}')
        except (TypeError, json.JSONDecodeError):
            return 'needs_review', None
        if (not isinstance(result, dict) or result.get('ticket_id') != item['ticket_id']
                or not isinstance(result.get('decision_id'), str) or not isinstance(result.get('decision'), dict)):
            return 'needs_review', None
        rows.append({**dict(row), 'result': result})
    return None, rows


def _legacy_route_keys(value):
    if not isinstance(value, list):
        return None
    keys = set()
    for item in value:
        if not isinstance(item, list) or len(item) != 4 or any(
                not isinstance(part, str) and part is not None for part in item):
            return None
        keys.add(tuple(item))
    return keys


def _handoff_blocker(db: Database, mid: str) -> str | None:
    route = stage_row(db, mid, 'route')
    tagger = stage_row(db, mid, 'tagger')
    if not route or route['status'] != 'completed' or not tagger or not tagger['result_json']:
        return 'needs_review'
    tagger_result = json.loads(tagger['result_json'])
    proposals = tagger_result.get('proposals')
    evidence = _routed_evidence(db, mid)
    route_result = json.loads(route['result_json'] or '{}')
    typed_blocker, _ = _typed_handoff_tickets(db, mid, route_result)
    if typed_blocker:
        return typed_blocker
    if 'typed_paths' in route_result:
        if proposals is None:
            return 'needs_review'
        legacy = [p for p in proposals if p.get('kind') != 'object']
        expected = {_proposal_key(p) for p in legacy}
        route_keys = _legacy_route_keys(route_result.get('legacy_proposal_keys'))
        if route_keys is None or route_keys != expected:
            return 'needs_review'
        relevant = [r for r in evidence if _proposal_key(dict(r)) in expected]
        covered = {_proposal_key(dict(r)) for r in relevant if r['ticket_id'] is not None}
        if any(key not in covered for key in expected) or any(r['ticket_id'] is None for r in relevant):
            return 'needs_review'
    else:
        covered = {_proposal_key(dict(r)) for r in evidence if r['ticket_id'] is not None}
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
    try:
        _validate_message_paths(db, mid)
    except ValueError:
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
    route = stage_row(db, mid, 'route')
    route_result = json.loads(route['result_json'] or '{}') if route else {}
    _, typed_rows = _typed_handoff_tickets(db, mid, route_result)
    if typed_rows:
        decisions.extend({'id': row['result']['decision_id'], 'ticket_id': row['ticket_id'],
                          'decision': row['result']['decision'].get('decision'),
                          'tag_name': row['result'].get('tag_name')} for row in typed_rows)
        decisions.sort(key=lambda row: row['id'])
    evidence_ids = [dict(r) for r in db.all('SELECT ticket_id,proposal_id,quote FROM ticket_evidence WHERE message_id=? ORDER BY ticket_id,proposal_id',(mid,))]
    input_fp = content_hash(message)
    manifest_ref = stable_id('manifest', mid)
    status = 'tagged' if tags else 'needs_review'
    payload = {'message_id':mid,'schema_version':'1.2','manifest_ref':manifest_ref,'input_fingerprint':input_fp,
               'tags':tags,'tag_paths':load_paths(db, mid),
               'new_tag_proposals':proposals,'tag_attachments':attachments,'worker_decisions':decisions,
               'suspicions':[],'covered_evidence':evidence_ids,'covered_tag_revision':_json(sorted({t['tag_name'] for t in tags})),
               'unresolved':[],'failure_reason':None,'supersedes':None,'status':status}
    result_fp = handoff_result_fingerprint(payload)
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
    payload['supersedes'] = previous['event_id'] if previous else None
    payload['revision'] = rev
    payload_hash = handoff_payload_hash(payload)
    payload['payload_hash'] = payload_hash
    payload['event_id'] = stable_id('event',mid,rev,payload_hash)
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
    if (hand['status'] != 'ready' or payload.get('status') != 'tagged' or not payload.get('tags')
            or payload.get('unresolved') != [] or _handoff_blocker(db, hand['message_id'])):
        return False
    try:
        validate_handoff_payload(payload)
    except ValueError:
        return False
    if (payload['message_id'] != hand['message_id'] or payload['event_id'] != hand['event_id']
            or payload['revision'] != hand['revision']):
        return False
    if db.one('SELECT 1 FROM handoffs WHERE message_id=? AND revision>?',
              (hand['message_id'], hand['revision'])):
        return False
    tags = [dict(row) for row in db.all('''SELECT mt.*,t.kind FROM message_tags mt JOIN tags t
        ON t.name=mt.tag_name AND t.status='active' WHERE mt.message_id=? ORDER BY tag_name''',
                                      (hand['message_id'],))]
    return payload['tags'] == tags and payload['tag_paths'] == load_paths(db, hand['message_id'])


def receive_handoff(db: Database, event_id: str) -> dict[str, Any]:
    with db.transaction() as c:
        hand = db.one('SELECT * FROM handoffs WHERE event_id=?', (event_id,))
        if not hand:
            raise KeyError(event_id)
        payload = json.loads(hand['payload_json'])
        validate_handoff_payload(payload)
        if not handoff_is_eligible(db, hand, payload):
            raise ValueError('handoff is not ready')
        old = db.one('SELECT result FROM handoff_receipts WHERE event_id=?', (event_id,))
        if old:
            return {'event_id': event_id, 'result': old['result'], 'idempotent': True}
        c.execute('INSERT INTO handoff_receipts VALUES(?,?,?,?,?)',
                  (event_id, hand['message_id'], hand['revision'], now(), 'accepted'))
    return {'event_id': event_id, 'result': 'accepted', 'idempotent': False}
