"""Isolated, offline SA1 review fixtures with a shared multi-parent catalogue."""
from pathlib import Path
import json
import unittest

from demo_superagent1.db import Database, content_hash, now, stable_id
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.routing import _route_proposal
from demo_superagent1.objects import load_object_index
from scripts.sa1_replay import seed_catalogue


CATALOGUE = Path(__file__).resolve().parents[1] / 'testdata' / 'review_trees' / 'catalogue.json'


def _seed_message_proposal(db, message, proposal):
    mid = message['id']
    name = proposal['name']
    kind = proposal.get('kind', 'object')
    quote = proposal.get('quote', '')
    pid = stable_id('proposal', mid, name, kind, quote, proposal.get('scope_hint'))
    stamp = now()
    with db.transaction() as conn:
        conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                        VALUES(?,?,?,?,?,?,?,?)''',
                     (mid, message.get('origin', 'fixture'), message.get('etype', 'event'),
                      message.get('title', ''), message.get('body', ''),
                      json.dumps(message, ensure_ascii=False), content_hash(message), stamp))
        conn.execute('''INSERT INTO tag_proposals(id,proposed_name,kind,why,quote,source,status,raw_json,created_at)
                        VALUES(?,?,?,?,?,?,?,?,?)''',
                     (pid, name, kind, proposal.get('why', 'Fixture proposal evidence.'), quote,
                      proposal.get('source', 'fixture'), 'pending',
                      json.dumps(proposal, ensure_ascii=False), stamp))
    return pid


def seed_legacy_ticket(db, message, proposal):
    """Seed only the legacy review rows needed by coordinator/helper tests."""
    pid = _seed_message_proposal(db, message, proposal)
    mid = message['id']
    name = proposal['name']
    kind = proposal.get('kind', 'object')
    normalized = {**proposal, 'kind': kind}
    tid = stable_id('ticket', pid)
    stamp = now()
    with db.transaction() as conn:
        conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at)
                        VALUES(?,'tag_review','queued',?,?,?,?,?,?)''',
                     (tid, f'Review {name}', f'Should {name} be approved, renamed, merged, or rejected?',
                      name, kind, stamp, stamp))
        conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                     (tid, mid, pid, proposal.get('quote', ''),
                      proposal.get('why', 'Fixture proposal evidence.'), stamp))
    input_fp = content_hash(message)
    set_stage(db, mid, 'tagger', 'completed', input_fingerprint=input_fp,
              result={'tags': [], 'proposals': [normalized]})
    set_stage(db, mid, 'route', 'completed', input_fingerprint=input_fp, result={})
    return dict(db.one('SELECT * FROM tickets WHERE id=?', (tid,)))


class TreeCase(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        seed_catalogue(self.db, CATALOGUE.read_bytes())
        self.ids = {node['name']: node['id'] for node in load_object_index(self.db)}

    def propose(self, mid, name, parent='NVIDIA', *, body=None):
        message = {'id': mid, 'title': name, 'body': name if body is None else body}
        proposal = {'name': name, 'quote': name, 'scope_hint': name,
                    'kind': 'object', 'why': f'Fixture evidence for {name}.',
                    'suggested_parent_ids': [self.ids[parent]] if parent else []}
        return seed_legacy_ticket(self.db, message, proposal)

    def route_proposal(self, mid, name, parent, model, *, body=None):
        """Run the actual legacy Router over a message-only fixture."""
        message = {'id': mid, 'title': name, 'body': name if body is None else body}
        proposal = {'name': name, 'kind': 'object', 'quote': name, 'scope_hint': name,
                    'why': f'Fixture evidence for {name}.',
                    'suggested_parent_ids': [self.ids[parent]] if parent else []}
        stamp = now()
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (mid, 'fixture', 'event', name, message['body'],
                          json.dumps(message, ensure_ascii=False), content_hash(message), stamp))
        run_inline(_route_proposal(self.db, mid, message, proposal, model))
        ticket_id = stable_id('ticket', stable_id('proposal', mid, name, 'object', name, proposal['scope_hint']))
        return dict(self.db.one('SELECT * FROM tickets WHERE id=?', (ticket_id,)))
