from __future__ import annotations

from contextlib import closing
import json
import unittest
from unittest.mock import patch

from demo_superagent1.config import REPAIR_LIMIT
from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_message


class SharedRouteTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))
        self.model = ModelAdapter('live')
        self.proposal = {
            'name': 'Copper outlook',
            'kind': 'theme',
            'quote': 'Copper outlook changed',
            'scope_hint': 'Copper prices',
        }

    def seed_ticket(self):
        model = ModelAdapter('fake')
        with patch.object(model, 'tag', return_value=ModelResult(
                {'proposals': [self.proposal]}, 'fake', 'fixture', '', 0)):
            ingest_message(self.db, {'id': 'seed', 'title': self.proposal['quote']}, model)
        return self.db.one('SELECT id FROM tickets')['id']

    def test_ticket_inspection_does_not_consume_repair_attempt(self):
        ticket_id = self.seed_ticket()
        responses = iter([
            {'action': 'inspect_detail', 'ticket_id': ticket_id},
            {'action': 'attach', 'ticket_id': 'stale-ticket'},
            {'action': 'attach', 'ticket_id': ticket_id},
        ])
        contexts = []
        previous_results = []
        model_results = []

        def plan_proposal(proposal, message, context, *, previous_result=None):
            contexts.append(context)
            previous_results.append(previous_result)
            result = ModelResult(next(responses), 'live', 'fixture', '', 0)
            model_results.append(result)
            return result

        with patch.object(self.model, 'tag', return_value=ModelResult(
                {'proposals': [self.proposal]}, 'live', 'fixture', '', 0)), \
             patch.object(self.model, 'plan_proposal', side_effect=plan_proposal):
            ingest_message(self.db, {'id': 'inspection', 'title': self.proposal['quote']}, self.model)

        self.assertEqual(3, len(contexts))
        self.assertEqual(1, contexts[2]['attempt'])
        self.assertEqual('fields', contexts[2]['repair_mode'])
        self.assertEqual([ticket_id], contexts[2]['attach_candidate_ids'])
        self.assertNotIn('inspect_detail', contexts[2]['legal_actions'])
        self.assertIs(previous_results[1], model_results[0])
        self.assertIs(previous_results[2], model_results[1])
        repair_run = self.db.one(
            "SELECT response_json FROM model_runs WHERE role LIKE 'proposal-plan:inspection:%' "
            'ORDER BY created_at DESC LIMIT 1')
        repair_metadata = json.loads(repair_run['response_json'])['repair']
        self.assertEqual(1, repair_metadata['attempt'])
        self.assertEqual('fields', repair_metadata['mode'])

    def test_continuous_malformed_route_replies_exhaust_budget_semantically(self):
        malformed = ModelResult(None, 'live', 'fixture', '', 0,
                                error='invalid model JSON: fixture parse error')
        calls = []

        def plan_proposal(proposal, message, context, *, previous_result=None):
            calls.append((context, previous_result))
            return malformed

        with patch.object(self.model, 'tag', return_value=ModelResult(
                {'proposals': [self.proposal]}, 'live', 'fixture', '', 0)), \
             patch.object(self.model, 'plan_proposal', side_effect=plan_proposal):
            outcome = ingest_message(self.db, {'id': 'malformed-route', 'title': self.proposal['quote']}, self.model)

        self.assertEqual(1 + REPAIR_LIMIT, len(calls))
        self.assertEqual('route_failed', outcome['status'])
        self.assertEqual('routing_semantic', outcome['failure_kind'])
        self.assertFalse(self.db.all('SELECT * FROM tickets'))
        for context, previous_result in calls[1:]:
            self.assertEqual('regenerate', context['repair_mode'])
            self.assertIn(malformed.error, context['validation_feedback'])
            self.assertIs(previous_result, malformed)

    def test_candidate_change_between_validation_and_persistence_is_revalidated(self):
        ticket_id = self.seed_ticket()
        contexts = []
        responses = iter([
            {'action': 'attach', 'ticket_id': ticket_id, 'reason': 'preserve this reason'},
            {'action': 'new', 'ticket_id': None, 'reason': 'preserve this reason'},
        ])

        def plan_proposal(proposal, message, context, *, previous_result=None):
            contexts.append(context)
            result = next(responses)
            if len(contexts) == 1:
                with self.db.transaction() as conn:
                    conn.execute("UPDATE tickets SET status='completed',last_activity_at=? WHERE id=?",
                                 ('2000-01-01T00:00:00+00:00', ticket_id))
            return ModelResult(result, 'live', 'fixture', '', 0)

        with patch.object(self.model, 'tag', return_value=ModelResult(
                {'proposals': [self.proposal]}, 'live', 'fixture', '', 0)), \
             patch.object(self.model, 'plan_proposal', side_effect=plan_proposal):
            outcome = ingest_message(self.db, {'id': 'stale-candidate', 'title': self.proposal['quote']}, self.model)

        self.assertEqual('waiting_review', outcome['status'])
        self.assertEqual(2, len(contexts))
        self.assertEqual([], contexts[1]['attach_candidate_ids'])
        self.assertEqual(['/action', '/ticket_id'], contexts[1]['allowed_paths'])
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM tickets')[0])
        attached = self.db.one(
            'SELECT ticket_id FROM ticket_evidence WHERE message_id=?', ('stale-candidate',))['ticket_id']
        self.assertNotEqual(ticket_id, attached)


if __name__ == '__main__':
    unittest.main()
