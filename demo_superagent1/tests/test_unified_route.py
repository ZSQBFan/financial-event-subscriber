"""Rehearse Router validation against real route state and an offline model wire."""
from contextlib import closing
import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.flow.cw_routing import route_cw_research, validate_cw_route_record
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket
from demo_superagent1.tests.test_cw_routing import chat_response, ticket
from demo_superagent1.tests.test_router_links import route_legacy_checkpoint


class UnifiedCWRouteTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))
        self.message = {'id': 'm', 'title': '冷板耐压测试', 'body': '冷板耐压测试原文'}
        self.request = {'operation': 'create', 'name': '耐压测试', 'quote': '耐压测试'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         ('m', 'fixture', 'event', self.message['title'], self.message['body'],
                          json.dumps(self.message), content_hash(self.message), now()))
        store = DualTicketStore(self.db)
        store.enqueue(ticket(ticket_id='earlier'))
        store.enqueue(ticket())
        self.candidates = store.cw_candidates('cw-new')
        self.model = ModelAdapter('live')
        self.model._prepared_routes['router'] = ({'api': 'openai-chat', 'model': 'fixture',
                                                   'reasoning_effort': 'none'}, 'https://fixture.invalid', 'fixture')

    def route(self, model):
        return run_inline(route_cw_research(self.db, ticket(), self.request, self.message, model,
                                            candidates=self.candidates))

    def replay(self, *drafts):
        wire = [(chat_response(json.dumps(draft)), None, None) for draft in drafts]
        return patch.object(self.model, '_request_once', side_effect=wire)

    def test_cw_repairs_independent_target_and_field_errors_in_one_continuation(self):
        original = {'action': 'attach', 'ticket_id': 'outside', 'reason': [], 'extra/key': True}
        fixed = {'action': 'attach', 'ticket_id': 'earlier', 'reason': '范围相同'}
        with self.replay(original, fixed) as transport:
            route = self.route(self.model)

        self.assertEqual(2, transport.call_count)
        body = transport.call_args.args[2]
        turns = body['messages']
        self.assertEqual(original, json.loads(turns[-2]['content']))
        feedback = json.loads(turns[-1]['content'].split('\n', 1)[1])
        expected_fields = {'/ticket_id', '/reason', '/extra~1key'}
        self.assertEqual(expected_fields, set(feedback['validation_feedback']))
        self.assertNotIn('JSON 解析', feedback['revision_instructions'])
        self.assertEqual(['earlier'], [row['ticket_id'] for row in feedback['pending_query_results']])
        self.assertEqual(('attach', 'earlier'), (route['action'], route['ticket_id']))
        validate_cw_route_record(self.db, ticket(), route)

        runs = self.db.all('SELECT id,response_json FROM model_runs ORDER BY rowid')
        self.assertEqual([row['id'] for row in runs], route['model_run_ids'])
        metadata = json.loads(runs[-1]['response_json'])['repair']
        self.assertEqual(runs[0]['id'], metadata['original_model_run_id'])
        self.assertEqual(expected_fields, set(metadata['validation_feedback']))
        audit = self.db.one("SELECT output_json FROM query_audit WHERE operation='cw_research_route' ORDER BY rowid")
        self.assertEqual(expected_fields, set(json.loads(audit['output_json'])['validation_feedback']))

    def test_cw_does_not_guess_target_eligibility_until_action_is_known(self):
        original = {'action': 'unsupported', 'ticket_id': 'outside', 'reason': False}
        with self.replay(original, {'action': 'new', 'reason': '须独立研究'}) as transport:
            self.route(self.model)
        self.assertEqual(2, transport.call_count)
        body = transport.call_args.args[2]
        feedback = json.loads(body['messages'][-1]['content'].split('\n', 1)[1])['validation_feedback']
        self.assertEqual({'/action', '/reason'}, set(feedback))

    def test_cw_reports_malformed_target_shape_even_without_a_legal_action(self):
        original = {'ticket_id': ['earlier'], 'reason': False}
        with self.replay(original, {'action': 'new', 'reason': '须独立研究'}) as transport:
            self.route(self.model)
        body = transport.call_args.args[2]
        feedback = json.loads(body['messages'][-1]['content'].split('\n', 1)[1])['validation_feedback']
        self.assertEqual({'/action', '/reason', '/ticket_id'}, set(feedback))
        self.assertIn('non-empty text', feedback['/ticket_id'])


class UnifiedProposalRouteTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))
        self.proposal = {'name': '铜价', 'kind': 'theme', 'quote': '铜价上涨', 'scope_hint': '铜价'}
        self.target = seed_legacy_ticket(self.db, {'id': 'seed', 'title': self.proposal['quote']}, self.proposal)['id']

    def route(self, plan):
        model = ModelAdapter('fake')
        with patch.object(model, 'plan_proposal', side_effect=plan) as call:
            outcome = route_legacy_checkpoint(self.db, 'route', self.proposal['quote'], [self.proposal], model)
        self.assertEqual('waiting_review', outcome['status'])
        self.assertEqual(2, call.call_count)

    def test_router_repairs_independent_target_and_field_errors_in_one_patch(self):
        original = ModelResult({'action': 'attach', 'ticket_id': 'outside', 'reason': [], 'extra/key': True},
                               'fake', 'fixture', '', 0)
        patched = {'patches': [{'path': '/ticket_id', 'value': self.target},
                               {'path': '/reason', 'value': '范围相同'},
                               {'path': '/extra~1key', 'op': 'remove'}]}

        def plan(proposal, message, context, *, previous_result=None):
            if previous_result is None:
                return original
            self.assertEqual({'/ticket_id', '/reason', '/extra~1key'}, set(context['field_feedback']))
            self.assertNotIn('/action', context['allowed_paths'])
            self.assertEqual(['/extra~1key'], context['allowed_remove_paths'])
            return ModelResult(patched, 'fake', 'fixture', '', 0)

        self.route(plan)
        saved = self.db.one("SELECT target_tid FROM proposal_routes WHERE mid='route'")
        self.assertEqual(self.target, saved['target_tid'])

    def test_router_does_not_guess_target_eligibility_until_action_is_known(self):
        original = ModelResult({'action': 'unsupported', 'ticket_id': self.target}, 'fake', 'fixture', '', 0)

        def plan(proposal, message, context, *, previous_result=None):
            if previous_result is None:
                return original
            self.assertEqual({'/action'}, set(context['field_feedback']))
            return ModelResult({'patches': [{'path': '/action', 'value': 'attach'}]}, 'fake', 'fixture', '', 0)

        self.route(plan)
