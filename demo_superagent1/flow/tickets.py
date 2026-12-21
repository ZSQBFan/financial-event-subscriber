"""Read review tickets, routed evidence and the existing tag index."""
from __future__ import annotations

import json
from typing import Any

from ..db import Database
from .ledger import stage_row


def load_index(db: Database) -> list[dict[str, Any]]:
    return [{**dict(r), 'aliases': json.loads(r['aliases_json'])} for r in db.all(
        "SELECT * FROM tags WHERE status='active' AND kind!='object' ORDER BY name")]


def _research_sources(db, tid):
    return [dict(row) for row in db.all(
        "SELECT source_url,quote,source_type,verified FROM external_citations WHERE ticket_id=? ORDER BY created_at,id", (tid,))]


def _group_research(db, ticket):
    group_id = ticket.get('group_id')
    if not group_id:
        return {}
    group = dict(db.one('SELECT * FROM ticket_groups WHERE id=?', (group_id,)))
    research_ticket = db.one('SELECT ticket_id FROM worker_decisions WHERE id=?', (group['research_decision_id'],))
    group['sources'] = _research_sources(db, research_ticket['ticket_id']) if research_ticket else []
    rounds = []
    for row in db.all("""SELECT id,round,proposed_name,kind,research_body,decision_json,completed_at
                         FROM tickets WHERE group_id=? AND id!=? AND status='completed'
                         ORDER BY completed_at,round,id""", (group_id, ticket['id'])):
        prior = dict(row)
        prior['decision'] = json.loads(prior.pop('decision_json') or '{}')
        prior['sources'] = _research_sources(db, row['id'])
        prior['evidence'] = []
        for ev in db.all(
            """SELECT e.message_id,e.proposal_id,p.proposed_name,p.kind,e.quote,p.raw_json AS proposal_json
               FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id
               WHERE e.ticket_id=? ORDER BY e.created_at,e.message_id,e.proposal_id""", (row['id'],)):
            evidence = dict(ev)
            evidence['candidate'] = json.loads(evidence.pop('proposal_json') or '{}')
            prior['evidence'].append(evidence)
        rounds.append(prior)
    return {'group': group, 'prior_rounds': rounds}


def ticket_detail(db: Database, tid: str) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    if not ticket:
        return _proposal_detail(db, tid)
    evidence = []
    for ev in db.all('SELECT e.*,m.raw_json,p.proposed_name,p.kind,p.raw_json AS proposal_json FROM ticket_evidence e JOIN messages m ON m.id=e.message_id JOIN tag_proposals p ON p.id=e.proposal_id WHERE ticket_id=? ORDER BY e.created_at,e.message_id,e.proposal_id', (tid,)):
        row = dict(ev)
        row['message'] = json.loads(row.pop('raw_json'))
        candidate = json.loads(row.pop('proposal_json') or '{}')
        if row['kind'] == 'object':
            if not candidate:
                from .chains import _proposal_id

                stage = stage_row(db, row['message_id'], 'tagger') or {}
                candidates = json.loads(stage.get('result_json') or '{}').get('proposals', [])
                candidate = next((item for item in candidates
                                  if _proposal_id(row['message_id'], item) == row['proposal_id']), {})
            row['candidate'] = {field: value for field, value in candidate.items() if field != 'observations'}
        evidence.append(row)
    ticket = dict(ticket)
    return {**ticket, 'evidence': evidence, **_group_research(db, ticket)}

def ticket_outline(db: Database, tid: str) -> dict[str, Any]:
    ticket = db.one('SELECT * FROM tickets WHERE id=?', (tid,))
    if not ticket:
        proposal = _proposal_route(db, tid)
        if proposal is None:
            raise ValueError(f'unknown ticket: {tid}')
        item = proposal['item']
        return {
            'id': tid, 'status': proposal['state'], 'kind': item['kind'],
            'proposed_name': item['name'], 'title': f"Review {item['name']}",
            'question': 'Proposal has not yet become a formal review ticket.',
            'seq': proposal.get('seq'), 'chain_id': proposal.get('chain_id'),
            'chain_position': proposal.get('chain_position'), 'eligible': proposal['eligible'],
            'review_status': 'not_created',
            **({'path': item['path']} if item.get('path') else {}),
        }
    outline = {k: ticket[k] for k in ('id','status','kind','proposed_name','title','question','last_activity_at')}
    proposal = db.one('''SELECT p.raw_json FROM ticket_evidence e
        JOIN tag_proposals p ON p.id=e.proposal_id WHERE e.ticket_id=?
        ORDER BY e.created_at,e.proposal_id LIMIT 1''', (tid,))
    path = json.loads(proposal['raw_json'] or '{}').get('path') if proposal else None
    if path:
        outline['path'] = path
    return outline


def _proposal_route(db, tid):
    from .chains import get_proposal

    return get_proposal(db, tid)


def _proposal_detail(db, tid):
    proposal = _proposal_route(db, tid)
    if proposal is None:
        raise ValueError(f'unknown ticket: {tid}')
    item = proposal['item']
    message_row = db.one('SELECT raw_json FROM messages WHERE id=?', (proposal['mid'],))
    message = json.loads(message_row['raw_json']) if message_row else None
    evidence = [{
        'message_id': proposal['mid'], 'quote': item.get('quote', ''),
        'why': item.get('why', ''), 'proposed_name': item['name'], 'kind': item['kind'],
        'message': message, 'candidate': {key: value for key, value in item.items()
                                          if key != 'observations'},
    }]
    return {
        'id': tid, 'status': proposal['state'], 'kind': item['kind'],
        'proposed_name': item['name'], 'title': f"Review {item['name']}",
        'question': 'Proposal has not yet become a formal review ticket.',
        'mid': proposal['mid'], 'seq': proposal.get('seq'),
        'chain_id': proposal.get('chain_id'), 'chain_position': proposal.get('chain_position'),
        'eligible': proposal['eligible'], 'review_status': 'not_created',
        'item': item, 'evidence': evidence, 'research': [],
    }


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


def _proposal_key(proposal: dict[str, Any]) -> tuple[str, str, str, str | None]:
    path = proposal.get('path') or {}
    return proposal['name'], proposal['kind'], proposal['quote'], path.get('path_id') or proposal.get('path_id')


def _routed_evidence(db: Database, mid: str) -> list:
    result = []
    for row in db.all('''SELECT p.proposed_name AS name,p.kind,e.quote,e.proposal_id,
                     p.raw_json AS proposal_json,t.id AS ticket_id,t.status AS ticket_status
                     FROM ticket_evidence e
                     LEFT JOIN tag_proposals p ON p.id=e.proposal_id
                     LEFT JOIN tickets t ON t.id=e.ticket_id
                     WHERE e.message_id=? ORDER BY e.ticket_id,e.proposal_id''', (mid,)):
        item = dict(row)
        candidate = json.loads(item.pop('proposal_json') or '{}')
        item['path'] = candidate.get('path')
        item['path_id'] = (item['path'] or {}).get('path_id')
        item['scope_hint'] = candidate.get('scope_hint')
        result.append(item)
    return result


def list_tags(db: Database) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all('SELECT * FROM tags ORDER BY name')]

def search_tags(db: Database, query: str) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all('SELECT * FROM tags WHERE name LIKE ? OR aliases_json LIKE ? ORDER BY name',(f'%{query}%',f'%{query}%'))]

def list_pending_tickets(db: Database) -> list[dict[str, Any]]:
    return [dict(r) for r in db.all("SELECT * FROM tickets WHERE status IN ('queued','running') ORDER BY created_at,id")]
