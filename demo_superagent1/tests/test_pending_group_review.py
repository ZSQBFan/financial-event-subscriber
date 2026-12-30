import json
import unittest
from contextlib import closing
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.flow.group_research import eligible_group_review
from demo_superagent1.flow.intake import route_steps
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.routing import _persist_route, _ticket_candidates
from demo_superagent1.flow.tickets import ticket_detail
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import review_pending
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket


class GroupReviewTests(unittest.TestCase):
    @staticmethod
    def route_saved_proposal(db, model, message, proposal):
        """Resume the legacy Router after a historical Tagger checkpoint."""
        fingerprint = content_hash(message)
        with db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (message['id'], 'fixture', 'event', message['title'], '',
                          json.dumps(message), fingerprint, now()))
            set_stage(db, message['id'], 'tagger', 'completed', input_fingerprint=fingerprint,
                      result={'proposals': [proposal], 'tags': []}, commit=False)
        return run_inline(route_steps(db, message, model))

    def test_only_one_reviewer_at_a_time_before_group_has_research(self):
        early = {'id': 'early', 'group_id': 'treasuries'}
        late = {'id': 'late', 'group_id': 'treasuries'}
        different = {'id': 'energy-ticket', 'group_id': 'energy'}
        self.assertFalse(eligible_group_review(late, [early]))
        self.assertTrue(eligible_group_review(different, [early]))
        self.assertTrue(eligible_group_review({'id': 'ungrouped'}, [early]))

    def test_yields_and_auction_share_sources_but_commit_separate_decisions(self):
        for verdict in ('approve', 'rename', 'reject'):
            with self.subTest(verdict=verdict), closing(Database(':memory:')) as db:
                model = ModelAdapter('fake')
                items = [
                    ('real-market-12', 'Nominal Treasury Yields', 'Nominal Treasury yields changed', 'Secondary market yields'),
                    ('sim-a-02', '10-year Treasury note', 'Ten-year note auction received bids', 'Ten-year security issuance'),
                ]
                for mid, name, quote, scope in items:
                    message = {'id': mid, 'title': quote}
                    proposal = {'name': name, 'kind': 'object', 'quote': quote, 'scope_hint': scope}
                    if mid == 'real-market-12':
                        root = seed_legacy_ticket(db, message, proposal)['id']
                    else:
                        def plan(item, message, context):
                            self.assertEqual(context['attach_candidate_ids'], [])
                            self.assertEqual(context['group_candidate_ids'], [root])
                            return ModelResult({'action': 'group', 'ticket_id': root}, 'fake', 'fixture', '', 0)

                        with patch.object(model, 'plan_proposal', side_effect=plan) as planner:
                            self.route_saved_proposal(db, model, message, proposal)
                        planner.assert_called_once()
                default_review = model.review
                seen = []

                def review(ticket, evidence, index, feedback=None, history_lookup=None):
                    mid, = {row['message_id'] for row in evidence}
                    seen.append(mid)
                    result = default_review(ticket, evidence, index, feedback, history_lookup)
                    if mid == 'sim-a-02':
                        self.assertEqual(ticket['prior_rounds'][0]['id'], root)
                        self.assertEqual(ticket['prior_rounds'][0]['evidence'][0]['message_id'], 'real-market-12')
                        self.assertEqual(ticket['group']['sources'][0]['source_url'], 'https://fixture.example/concepts')
                        result.payload['citations'] = [{'message_id': mid, 'quote': evidence[0]['quote']}]
                        if verdict == 'rename':
                            result.payload.update(decision='approve_with_changes', change='rename', tag_name='10 年期美债拍卖')
                        if verdict == 'reject':
                            result.payload.update(decision='reject')
                    return result

                with patch.object(model, 'review', side_effect=review):
                    results = review_pending(db, model, concurrency=2)
                self.assertEqual(seen, [entry[0] for entry in items])
                self.assertEqual(len(results), 2)
                expected = [('real-market-12', items[0][1], items[0][2])]
                if verdict != 'reject':
                    expected.append(('sim-a-02', items[1][1] if verdict == 'approve' else '10 年期美债拍卖', items[1][2]))
                self.assertEqual([tuple(row) for row in db.all('SELECT message_id,tag_name,quote FROM message_tags ORDER BY message_id')], expected)
                self.assertEqual(len(db.all('SELECT * FROM worker_decisions')), 2)
                self.assertEqual(db.all('PRAGMA foreign_key_check'), [])

    def test_attach_to_completed_ticket_preserves_history_and_is_idempotent(self):
        with closing(Database(':memory:')) as db:
            model = ModelAdapter('fake')
            proposal = {'name': 'Copper', 'kind': 'object', 'quote': 'Copper rose', 'scope_hint': 'Copper prices'}

            def route(mid):
                return self.route_saved_proposal(db, model, {'id': mid, 'title': 'Copper rose'}, proposal)

            seed_legacy_ticket(db, {'id': 'first', 'title': 'Copper rose'}, proposal)
            review_pending(db, model)
            original = dict(db.one('SELECT * FROM tickets'))
            old = dict(db.one('SELECT * FROM worker_decisions'))
            old_handoff = dict(db.one('SELECT * FROM handoffs'))
            self.assertEqual(_ticket_candidates(db, 'second', proposal, 0)[1]['attach'], [])
            route('second')
            fresh = db.one('SELECT * FROM tickets WHERE reused_from=?', (original['id'],))
            self.assertEqual(fresh['round'], 2)
            self.assertEqual(ticket_detail(db, fresh['id'])['prior_rounds'][0]['decision']['decision'], 'approve')
            _persist_route(db, 'second', proposal, 'attach', original['id'], 7)
            self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], 2)
            review_pending(db, model)
            self.assertEqual(dict(db.one('SELECT * FROM worker_decisions WHERE id=?', (old['id'],))), old)
            self.assertEqual(dict(db.one('SELECT * FROM handoffs WHERE message_id=?', ('first',))), old_handoff)
            self.assertEqual(db.one('SELECT decision_json FROM tickets WHERE id=?', (original['id'],))[0], original['decision_json'])
            with db.transaction() as conn:
                conn.execute("UPDATE tickets SET last_activity_at='2000-01-01T00:00:00+00:00'")
            self.assertEqual(_ticket_candidates(db, 'third', proposal, 7)[1]['attach'], [])
            route('third')
            newest = db.one("SELECT t.* FROM tickets t JOIN ticket_evidence e ON e.ticket_id=t.id WHERE e.message_id='third'")
            self.assertEqual((newest['reused_from'], newest['round']), (None, 1))

    def test_attach_uses_status_at_write_time(self):
        with closing(Database(':memory:')) as db:
            model = ModelAdapter('fake')
            proposal = {'name': 'Copper', 'kind': 'object', 'quote': 'Copper rose', 'scope_hint': 'Copper prices'}
            original_id = seed_legacy_ticket(db, {'id': 'first', 'title': 'Copper rose'}, proposal)['id']

            def plan(item, message, context):
                self.assertEqual(context['attach_candidate_ids'], [original_id])
                self.assertEqual(context['pending_query_results'][0]['status'], 'queued')
                self.assertNotIn('reopen', context['legal_actions'])
                self.assertNotIn('concluded_candidate_ids', context)
                review_pending(db, model)
                return ModelResult({'action': 'attach', 'ticket_id': original_id}, 'fake', 'fixture', '', 0)

            with patch.object(model, 'plan_proposal', side_effect=plan) as planner:
                self.route_saved_proposal(db, model, {'id': 'second', 'title': 'Copper rose'}, proposal)
            planner.assert_called_once()

            original = db.one('SELECT status,group_id FROM tickets WHERE id=?', (original_id,))
            fresh = db.one('SELECT status,group_id,round FROM tickets WHERE reused_from=?', (original_id,))
            self.assertEqual((original['status'], fresh['status'], fresh['round']), ('completed', 'queued', 2))
            self.assertEqual(fresh['group_id'], original['group_id'])
