"""Persist proposal ownership, routing decisions and strict review chains."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from ..db import now, stable_id


def _proposal_id(mid, item):
    identity = [mid, item['name'], item['kind'], item['quote'], item.get('scope_hint')]
    path_id = (item.get('path') or {}).get('path_id')
    if path_id:
        identity.append(path_id)
    return stable_id('proposal', *identity)


def route_id(mid, item):
    return stable_id('ticket', _proposal_id(mid, item))


def register(conn, mid, proposals):
    """Register in the caller's Tagger transaction, preserving first-seen order."""
    for position, item in enumerate(proposals):
        tid = route_id(mid, item)
        routed = conn.execute('SELECT 1 FROM ticket_evidence WHERE message_id=? AND proposal_id=?',
                              (mid, _proposal_id(mid, item))).fetchone()
        conn.execute('''INSERT OR IGNORE INTO proposal_routes
            (tid,mid,pid,item_json,position,state,chain_id) VALUES(?,?,?,?,?,?,?)''',
                     (tid, mid, _proposal_id(mid, item), json.dumps(item, ensure_ascii=False), position,
                      'routed' if routed else 'pending', tid))


def get_proposal(db, tid):
    row = db.one('SELECT * FROM proposal_routes WHERE tid=?', (tid,))
    if row is None:
        return None
    return _entry(row)


def _entry(row):
    result = dict(row)
    result['item'] = json.loads(result.pop('item_json'))
    result['eligible'] = result['state'] in ('routing', 'routed')
    return result


def _resolve_inspections(conn):
    conn.execute('''INSERT OR IGNORE INTO ticket_inspections(ticket_id,inspected_ticket_id)
        SELECT p.ticket_id,p.inspected_ticket_id FROM proposal_inspections p
        JOIN tickets a ON a.id=p.ticket_id JOIN tickets b ON b.id=p.inspected_ticket_id''')


def _typed_message_ids(db):
    """Return messages with durable typed-worker checkpoints, if present."""
    if db.one("SELECT 1 FROM sqlite_master WHERE type='table' AND name='dual_tickets'") is None:
        return set()
    return {row['message_id'] for row in db.all(
        """SELECT DISTINCT message_id FROM dual_tickets
           WHERE ticket_type IN ('TAGGER_AW','TAGGER_CW','AW_CHILD_CW')""")}


def _proposal_key(item):
    path = item.get('path') or {}
    return item.get('name'), item.get('kind'), item.get('quote'), \
        path.get('path_id') or item.get('path_id')


def _legacy_keys(value):
    if not isinstance(value, list):
        return None
    keys = set()
    for key in value:
        if isinstance(key, (list, tuple)) and len(key) == 4:
            keys.add(tuple(key))
        else:
            return None
    return keys


def _typed_recovery_proposals(db, mid, tagger_result, typed_messages):
    """Keep legacy proposals while excluding typed object work on restart."""
    proposals = tagger_result.get('proposals', [])
    route = db.one("""SELECT status,result_json FROM stage_ledger
                      WHERE message_id=? AND stage='route'""", (mid,))
    route_result = None
    if route and route['status'] == 'completed' and route['result_json']:
        try:
            decoded = json.loads(route['result_json'])
        except (TypeError, json.JSONDecodeError):
            decoded = None
        if isinstance(decoded, dict) and 'typed_paths' in decoded:
            route_result = decoded if isinstance(decoded['typed_paths'], list) else {}

    typed = mid in typed_messages or 'typed_paths' in tagger_result or route_result is not None
    if not typed:
        return proposals

    if route_result is not None:
        keys = _legacy_keys(route_result.get('legacy_proposal_keys'))
        if keys is not None:
            return [item for item in proposals if _proposal_key(item) in keys]

    return [item for item in proposals if item.get('kind') != 'object']


def recover(db, retry_failed=False):
    with db.transaction(immediate=True) as conn:
        typed_messages = _typed_message_ids(db)
        stages = db.all("""SELECT s.message_id,s.result_json FROM stage_ledger s
            LEFT JOIN tagger_handoffs h ON h.message_id=s.message_id
            WHERE s.stage='tagger' AND s.status='completed' AND s.result_json IS NOT NULL
            ORDER BY h.sequence,s.updated_at,s.message_id""")
        for stage in stages:
            result = json.loads(stage['result_json'])
            register(conn, stage['message_id'],
                     _typed_recovery_proposals(db, stage['message_id'], result, typed_messages))
        # Legacy routed evidence is authoritative even when Tagger checkpoints are absent.
        for row in db.all('''SELECT e.ticket_id,e.message_id,e.quote,e.why,p.id AS pid,p.raw_json,
                p.proposed_name,p.kind,p.source,t.group_id FROM ticket_evidence e
                JOIN tag_proposals p ON p.id=e.proposal_id JOIN tickets t ON t.id=e.ticket_id
                WHERE NOT EXISTS(SELECT 1 FROM proposal_routes r WHERE r.tid=e.ticket_id)
                ORDER BY e.created_at,e.ticket_id'''):
            _register_legacy(conn, row)
        _restore_legacy_groups(conn)
        conn.execute("UPDATE proposal_routes SET state='pending',token=NULL WHERE state='routing'")
        if retry_failed:
            conn.execute("UPDATE proposal_routes SET state='pending',token=NULL,error=NULL,failure_kind=NULL WHERE state='failed'")
        conn.execute('DELETE FROM review_claims')
        _resolve_inspections(conn)


def _register_legacy(conn, row):
    item = {'name': row['proposed_name'], 'kind': row['kind'], 'quote': row['quote'],
            'why': row['why'], 'source': row['source'], **json.loads(row['raw_json'] or '{}')}
    seq = conn.execute('SELECT MIN(COALESCE(MIN(seq),0),0)-1 FROM proposal_routes').fetchone()[0]
    conn.execute('''INSERT OR IGNORE INTO proposal_routes
        (tid,mid,pid,item_json,position,state,seq,chain_id,group_id) VALUES(?,?,?,?,?,'routed',?,?,?)''',
                 (row['ticket_id'], row['message_id'], row['pid'], json.dumps(item, ensure_ascii=False),
                  0, seq, row['ticket_id'], row['group_id']))


def _restore_legacy_groups(conn):
    groups = conn.execute('''SELECT t.group_id FROM tickets t JOIN proposal_routes p ON p.tid=t.id
        WHERE t.group_id IS NOT NULL GROUP BY t.group_id
        HAVING COUNT(DISTINCT p.chain_id)>1''').fetchall()
    for group in groups:
        members = conn.execute('''SELECT p.tid,p.chain_id FROM proposal_routes p JOIN tickets t ON t.id=p.tid
            WHERE t.group_id=? ORDER BY CASE t.status WHEN 'completed' THEN 0 WHEN 'running' THEN 1 ELSE 2 END,
            t.created_at,t.id''', (group['group_id'],)).fetchall()
        # Only singleton legacy chains are reconstructed. Dynamic chain decisions retain their order.
        if any(conn.execute('SELECT COUNT(*) FROM proposal_routes WHERE chain_id=?',
                            (row['chain_id'],)).fetchone()[0] != 1 for row in members):
            continue
        for position, member in enumerate(members):
            conn.execute('UPDATE proposal_routes SET chain_id=?,chain_position=?,group_id=? WHERE tid=?',
                         (members[0]['chain_id'], position, group['group_id'], member['tid']))


def claim_route(db):
    with db.transaction(immediate=True) as conn:
        row = db.one('''SELECT p.*,h.status AS handoff_status,i.payload_hash FROM proposal_routes p
            JOIN tagger_handoffs h ON h.message_id=p.mid
            JOIN pipeline_inbox i ON i.message_id=p.mid
            WHERE p.state='pending' AND h.status IN ('pending','running') AND i.status='running'
            ORDER BY h.sequence,p.position,p.id LIMIT 1''')
        if row is None:
            return None
        seq = row['seq']
        if seq is None:
            seq = db.one('SELECT COALESCE(MAX(seq),0)+1 FROM proposal_routes')[0]
        token = uuid4().hex
        conn.execute("UPDATE proposal_routes SET state='routing',seq=?,token=?,error=NULL,failure_kind=NULL WHERE tid=?",
                     (seq, token, row['tid']))
        if row['handoff_status'] == 'pending':
            from .ledger import set_stage
            conn.execute("UPDATE tagger_handoffs SET status='running' WHERE message_id=?", (row['mid'],))
            set_stage(db, row['mid'], 'route', 'running', input_fingerprint=row['payload_hash'], commit=False)
        return {'tid': row['tid'], 'mid': row['mid'], 'item': json.loads(row['item_json']), 'token': token}


def fail_route(db, tid, token, error, *, failure_kind='routing_request_error'):
    with db.transaction(immediate=True) as conn:
        conn.execute("UPDATE proposal_routes SET state='failed',error=?,failure_kind=?,token=NULL "
                     "WHERE tid=? AND token IS ? AND state='routing'", (str(error), failure_kind, tid, token))


def start_sync_route(db, mid, item):
    from .routing import InvalidAttach
    with db.transaction(immediate=True) as conn:
        register(conn, mid, [item])
        tid = route_id(mid, item)
        source = get_proposal(db, tid)
        if source['state'] == 'routed':
            return
        if source['token'] is not None:
            raise InvalidAttach('Proposal already belongs to an asynchronous Router claim')
        seq = source['seq']
        if seq is None:
            seq = db.one('SELECT COALESCE(MAX(seq),0)+1 FROM proposal_routes')[0]
        conn.execute("UPDATE proposal_routes SET state='routing',seq=?,error=NULL,failure_kind=NULL WHERE tid=?", (seq, tid))


def message_state(db, mid):
    states = {row['state'] for row in db.all('SELECT state FROM proposal_routes WHERE mid=?', (mid,))}
    if states & {'pending', 'routing'}:
        return 'pending'
    return 'failed' if 'failed' in states else 'completed'


def pool(db, mid, item):
    """The routing layer supplies kind/window business filtering."""
    result = [_entry(row) for row in db.all('SELECT * FROM proposal_routes ORDER BY id')]
    source_tid = route_id(mid, item) if item and 'quote' in item else None
    source = next((row for row in result if row['tid'] == source_tid), None)
    for entry in result:
        if source:
            entry['eligible'] = bool(entry['eligible'] and entry['chain_id'] != source['chain_id'] and
                (entry['seq'] is None or source['seq'] is None or entry['seq'] < source['seq']))
    return result


def record_inspection(db, mid, item, target_tid, *, detail=None):
    from .ledger import audit

    with db.transaction(immediate=True) as conn:
        if detail is not None:
            audit(db, mid, 'get_tag_review_ticket_detail', {'id': target_tid, 'proposal': item}, detail, commit=False)
        _record_inspection(conn, route_id(mid, item), target_tid)
        _resolve_inspections(conn)


def _record_inspection(conn, tid, target_tid):
    if tid != target_tid and conn.execute('''SELECT 1 FROM tickets WHERE id=?
            UNION ALL SELECT 1 FROM proposal_routes WHERE tid=?''', (target_tid, target_tid)).fetchone():
        conn.execute('INSERT OR IGNORE INTO proposal_inspections VALUES(?,?)', (tid, target_tid))


def commit_route(db, mid, item, token, action, ticket_id, days=None, inspected_ticket_ids=()):
    from .routing import InvalidAttach
    tid = route_id(mid, item)
    with db.transaction(immediate=True) as conn:
        register(conn, mid, [item])
        source = get_proposal(db, tid)
        if token is not None and (source['token'] != token or source['state'] != 'routing'):
            raise InvalidAttach('Router claim token is stale')
        if token is None and source['token'] is not None:
            raise InvalidAttach('Proposal belongs to an asynchronous Router claim')
        if source['state'] == 'routed':
            return
        if source['seq'] is None:
            conn.execute('UPDATE proposal_routes SET seq=(SELECT COALESCE(MAX(seq),0)+1 FROM proposal_routes) WHERE tid=?',
                         (tid,))
        source = get_proposal(db, tid)
        reused_from, round_number = None, 1
        if action not in ('new', 'attach', 'group'):
            raise InvalidAttach('Unknown routing action')
        if action != 'new':
            target, formal = _validate_target(db, source, item, action, ticket_id, days)
            group_id = _join_group(conn, source, target, formal)
            _append_segment(conn, source, target)
            if action == 'attach' and formal and formal['status'] == 'completed':
                reused_from, round_number = ticket_id, formal['round'] + 1
        else:
            group_id = source['group_id']
        _insert_ticket(conn, tid, mid, item, group_id, reused_from, round_number)
        conn.execute("UPDATE proposal_routes SET state='routed',token=NULL,action=?,target_tid=? WHERE tid=?",
                     (action, ticket_id, tid))
        for target in inspected_ticket_ids:
            _record_inspection(conn, tid, target)
        _resolve_inspections(conn)


def _validate_target(db, source, item, action, tid, days):
    from ..config import concluded_ticket_reuse_days
    from .routing import InvalidAttach, _relation_action
    target = get_proposal(db, tid)
    formal_row = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    formal = dict(formal_row) if formal_row else None
    if target is None and formal is not None:
        evidence = db.one('''SELECT e.ticket_id,e.message_id,e.quote,e.why,p.id AS pid,p.raw_json,
                p.proposed_name,p.kind,p.source,t.group_id FROM ticket_evidence e
            JOIN tag_proposals p ON p.id=e.proposal_id JOIN tickets t ON t.id=e.ticket_id
            WHERE e.ticket_id=? ORDER BY e.created_at LIMIT 1''', (tid,))
        if evidence:
            _register_legacy(db.conn, evidence)
            target = get_proposal(db, tid)
    if (target is None or target['state'] not in ('routing', 'routed') or target['tid'] == source['tid']
            or target['chain_id'] == source['chain_id']
            or (target['seq'] is not None and target['seq'] >= source['seq'])):
        raise InvalidAttach('Target must be an earlier routed or routing member of another chain')
    other = target['item']
    same_message = target['mid'] == source['mid'] or db.one(
        'SELECT 1 FROM ticket_evidence WHERE ticket_id=? AND message_id=?', (tid, source['mid']))
    if item['kind'] != other['kind'] or action != _relation_action(
            item, other['name'], other.get('scope_hint'), same_message, other.get('path')):
        raise InvalidAttach('Target does not satisfy route name, scope, kind or message rules')
    if formal:
        days = concluded_ticket_reuse_days() if days is None else days
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        if formal['status'] not in ('queued', 'running') and not (
                formal['status'] == 'completed' and days > 0 and formal['last_activity_at'] >= cutoff):
            raise InvalidAttach('Target is outside the available review/reuse window')
    reviewed = db.one('''SELECT 1 FROM proposal_routes p JOIN tickets t ON t.id=p.tid
        WHERE p.chain_id=? AND t.status!='queued' LIMIT 1''', (source['chain_id'],))
    if reviewed:
        raise InvalidAttach('Only an unreviewed source segment can move')
    return target, formal


def _join_group(conn, source, target, formal):
    from .routing import _ensure_group
    group_id = target['group_id'] or (formal or {}).get('group_id')
    if not group_id:
        if formal:
            group_id = _ensure_group(conn, formal)
        else:
            group_id = stable_id('group', target['tid'])
            conn.execute('INSERT OR IGNORE INTO ticket_groups VALUES(?,?,?,?,?,?)',
                         (group_id, target['item']['kind'], f'Review {target["item"]["name"]}', '', None, now()))
    conn.execute('''UPDATE tickets SET group_id=? WHERE id IN
        (SELECT tid FROM proposal_routes WHERE chain_id IN (?,?))''',
                 (group_id, source['chain_id'], target['chain_id']))
    conn.execute('UPDATE proposal_routes SET group_id=? WHERE chain_id IN (?,?)',
                 (group_id, source['chain_id'], target['chain_id']))
    return group_id


def _append_segment(conn, source, target):
    tail = conn.execute('SELECT MAX(chain_position) FROM proposal_routes WHERE chain_id=?',
                        (target['chain_id'],)).fetchone()[0]
    conn.execute('''UPDATE proposal_routes SET chain_id=?,chain_position=chain_position+?
        WHERE chain_id=?''', (target['chain_id'], tail + 1, source['chain_id']))


def review_eligible(db, tid, *, active_ids=()):
    """Apply persisted ordering and message/group ownership to every review entry."""
    from .tickets import ticket_review_state
    ticket = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    if ticket is None or ticket_review_state(ticket, db) == 'completed':
        return False
    own = get_proposal(db, tid)
    if own:
        if own['state'] != 'routed':
            return False
        prior = db.all('''SELECT p.tid,p.state,t.* FROM proposal_routes p LEFT JOIN tickets t ON t.id=p.tid
            WHERE p.chain_id=? AND p.chain_position<? ORDER BY p.chain_position''',
                       (own['chain_id'], own['chain_position']))
        if any(row['state'] != 'routed' or row['id'] is None or
               ticket_review_state(row, db) not in ('completed', 'failed') for row in prior):
            return False
    mids = [row['message_id'] for row in db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (tid,))]
    for mid in mids:
        if db.one("SELECT 1 FROM proposal_routes WHERE mid=? AND state!='routed' LIMIT 1", (mid,)):
            return False
        if not db.one('SELECT 1 FROM proposal_routes WHERE mid=?', (mid,)):
            route = db.one("SELECT status FROM stage_ledger WHERE message_id=? AND stage='route'", (mid,))
            if route and route['status'] != 'completed':
                return False
        if db.one('''SELECT 1 FROM ticket_evidence e JOIN tickets t ON t.id=e.ticket_id
            JOIN review_claims c ON c.ticket_id=t.id
            WHERE e.message_id=? AND t.id!=? AND t.status='running' LIMIT 1''', (mid, tid)):
            return False
    if ticket['group_id']:
        group = db.all('SELECT * FROM tickets WHERE group_id=? ORDER BY created_at,id', (ticket['group_id'],))
        claimed = {row['ticket_id'] for row in db.all('SELECT ticket_id FROM review_claims')}
        for other in group:
            if other['id'] == tid:
                continue
            if (other['status'] == 'running' and other['id'] in claimed) or other['id'] in active_ids:
                return False
            if not own and (other['created_at'], other['id']) < (ticket['created_at'], tid) and ticket_review_state(other, db) != 'completed':
                return False
    return True


def _insert_ticket(conn, tid, mid, item, group_id, reused_from=None, round_number=1):
    current = now()
    pid = _proposal_id(mid, item)
    conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at,
        group_id,reused_from,round) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',
                 (tid, 'tag_review', 'queued', f'Review {item["name"]}',
                  f'Should {item["name"]} be approved, renamed, merged, or rejected?',
                  item['name'], item['kind'], current, current, group_id, reused_from, round_number))
    conn.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                 (pid, item['name'], item['kind'], item.get('why', ''), item['quote'],
                  item.get('source', 'model'), 'pending', json.dumps(item, ensure_ascii=False), current))
    conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                 (tid, mid, pid, item['quote'], item.get('why', ''), current))
