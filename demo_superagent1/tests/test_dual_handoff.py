from __future__ import annotations

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database, content_hash
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.dual_worker import AW_CONTEXT_POLICY, validate_ticket_context
from demo_superagent1.flow.handoff import _handoff_blocker, create_handoff, refresh_worker_handoff
from demo_superagent1.flow.scheduler import _recover
from demo_superagent1.flow.ledger import set_stage


class DualHandoffTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Database(Path(self.temp.name) / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.message = {'id': 'm', 'origin': 'test', 'etype': 'article', 'title': 'subject',
                        'body': 'the subject evidence'}
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO messages VALUES(?,?,?,?,?,?,?,?,?,?)',
                         ('m', 'test', 'article', 'subject', 'the subject evidence',
                          json.dumps(self.message), content_hash(self.message), 'pending', 1, 'now'))
        set_stage(self.db, 'm', 'tagger', 'completed', result={'tags': [], 'paths': [], 'proposals': []})
        self.store = DualTicketStore(self.db)

    def enqueue_aw(self, state, *, ticket_id='aw-1', result=None):
        context = validate_ticket_context({
            'ticket_id': ticket_id, 'ticket_type': 'TAGGER_AW', 'origin': 'tagger',
            'parent_ticket_id': None, 'worker_role': 'AW', 'context_policy': AW_CONTEXT_POLICY,
            'message_id': 'm', 'path_id': 'path-1',
            'catalog_snapshot_id': 'snapshot-1', 'catalog_fingerprint': 'fingerprint-1',
        })
        self.store.enqueue(context)
        with self.db.transaction() as conn:
            conn.execute('UPDATE dual_tickets SET state=?,result_json=? WHERE ticket_id=?',
                         (state, json.dumps(result) if result is not None else None, context.ticket_id))
        set_stage(self.db, 'm', 'route', 'completed', result={
            'typed_paths': [{'path_id': context.path_id, 'ticket_id': context.ticket_id}],
            'legacy_proposal_keys': [],
        })

    def add_legacy_proposal(self):
        proposal = {'name': 'industry', 'kind': 'industry', 'quote': 'subject'}
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tag_proposals VALUES (?,?,?,?,?,?,?,?,?)',
                         ('proposal-1', 'industry', 'industry', 'article evidence', 'subject', 'tagger',
                          'approved', json.dumps(proposal), 'now'))
            conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,
                         last_activity_at,research_body,decision_json,completed_at)
                         VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                         ('legacy-1', 'tag_review', 'completed', 'Review industry', 'review', 'industry',
                          'industry', 'now', 'now', '', '{}', 'now'))
            conn.execute('INSERT INTO ticket_evidence VALUES (?,?,?,?,?,?)',
                         ('legacy-1', 'm', 'proposal-1', 'subject', 'article evidence', 'now'))
        set_stage(self.db, 'm', 'tagger', 'completed', result={
            'tags': [], 'paths': [], 'proposals': [proposal],
        })

    def test_handoff_waits_for_typed_aw_ticket(self):
        self.enqueue_aw('READY')
        self.assertEqual(_handoff_blocker(self.db, 'm'), 'waiting_review')

    def test_handoff_rejects_missing_typed_aw_ticket(self):
        set_stage(self.db, 'm', 'route', 'completed', result={
            'typed_paths': [{'path_id': 'path-1', 'ticket_id': 'missing'}], 'legacy_proposal_keys': [],
        })
        self.assertEqual(_handoff_blocker(self.db, 'm'), 'needs_review')

    def test_handoff_rejects_failed_typed_aw_ticket(self):
        self.enqueue_aw('FAILED')
        self.assertEqual(_handoff_blocker(self.db, 'm'), 'needs_review')

    def test_scheduler_recovery_reconciles_waiting_review_after_typed_aw_failure(self):
        self.enqueue_aw('COMMITTED', result={
            'ticket_id': 'aw-1', 'decision_id': 'decision-1',
            'decision': {'decision': 'approve'}, 'tag_name': None,
        })
        create_handoff(self.db, self.message)
        with self.db.transaction() as conn:
            conn.execute("UPDATE handoffs SET status='ready' WHERE message_id='m'")
            conn.execute("UPDATE messages SET status='waiting_review' WHERE id='m'")
            conn.execute("UPDATE dual_tickets SET state='FAILED' WHERE ticket_id='aw-1'")

        _recover(self.db, retry_failed=False)
        self.assertEqual(self.db.one(
            "SELECT count(*) FROM handoff_refresh_queue WHERE message_id='m'" )[0], 1)
        refresh_worker_handoff(self.db, 'm')
        self.assertEqual(self.db.one("SELECT status FROM messages WHERE id='m'")[0], 'needs_review')
        self.assertEqual(self.db.one("SELECT status FROM handoffs WHERE message_id='m'")[0], 'needs_review')

    def test_handoff_accepts_committed_typed_rejection(self):
        self.enqueue_aw('COMMITTED', result={
            'ticket_id': 'aw-1', 'decision_id': 'decision-1',
            'decision': {'decision': 'reject'}, 'tag_name': None,
        })
        self.assertIsNone(_handoff_blocker(self.db, 'm'))

    def test_handoff_includes_committed_typed_decision(self):
        self.enqueue_aw('COMMITTED', result={
            'ticket_id': 'aw-1', 'decision_id': 'decision-1',
            'decision': {'decision': 'reject'}, 'tag_name': None,
        })
        payload = create_handoff(self.db, self.message)
        self.assertEqual(payload['worker_decisions'], [{
            'id': 'decision-1', 'ticket_id': 'aw-1', 'decision': 'reject', 'tag_name': None,
        }])

    def test_handoff_checks_legacy_non_object_proposals_in_typed_route(self):
        self.enqueue_aw('COMMITTED', result={
            'ticket_id': 'aw-1', 'decision_id': 'decision-1',
            'decision': {'decision': 'reject'}, 'tag_name': None,
        })
        self.add_legacy_proposal()
        set_stage(self.db, 'm', 'route', 'completed', result={
            'typed_paths': [{'path_id': 'path-1', 'ticket_id': 'aw-1'}],
            'legacy_proposal_keys': [['industry', 'industry', 'subject', None]],
        })
        self.assertIsNone(_handoff_blocker(self.db, 'm'))


if __name__ == '__main__':
    unittest.main()
