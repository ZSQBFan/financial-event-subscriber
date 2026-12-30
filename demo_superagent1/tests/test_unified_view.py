"""AW wire isolation without changing frozen intake or calling a model."""
from copy import deepcopy
import json
import unittest
from unittest.mock import patch

from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.test_dual_model_roles import AW_TICKET
from demo_superagent1.prompts import aw_prompt, load_prompt
from fes_shared.llm.conversation import REVISION_CONTRACT


MESSAGE = {'id': 'm1', 'title': 'Nvidia invests in Coherent and Lumentum',
           'body': 'The Lumentum agreement includes a purchase commitment.'}
ARTICLE = {
    'path': {'path_id': 'p1', 'nodes': [
        {'name': 'Nvidia', 'object_id': 'obj-nvda', 'quote': 'Nvidia'},
        {'name': 'Coherent', 'object_ref': 'new:current-ref', 'quote': 'Coherent'},
    ]},
    'sibling_paths': [{
        'path_id': 'path-lumentum', 'ticket_id': 'ticket-lumentum',
        'nodes': [{'name': 'Nvidia', 'object_id': 'obj-nvda', 'quote': 'Nvidia'},
                  {'name': 'Lumentum', 'object_ref': 'new:sibling-ref', 'quote': 'Lumentum',
                   'scope_hint': {'object_id': 'obj-hidden'}},
                  {'name': 'Lumentum purchase commitment', 'object_id': 'obj-sibling',
                   'quote': 'purchase commitment'}],
    }],
    'provisional_catalog_snapshot': {'dependencies': [
        {'path_id': 'p1', 'ticket_type': 'AW_CHILD_CW', 'parent_ticket_id': 'aw-1',
         'message_id': 'm1', 'request': {'object_ref': 'new:current-ref'},
         'cw_output': {'decision': 'create', 'object_ref': 'new:current-ref'}},
    ]},
    'article_objects': [{'id': 'obj-nvda', 'name': 'Nvidia'}],
}
SIBLING_IDS = ('path-lumentum', 'ticket-lumentum', 'new:sibling-ref', 'obj-sibling', 'obj-hidden')


class UnifiedAWViewTests(unittest.TestCase):
    def test_first_review_sends_siblings_as_evidence_only_and_keeps_frozen_context(self):
        article = deepcopy(ARTICLE)
        adapter = ModelAdapter('live', model='fixture', api='openai-chat')
        with patch.object(adapter, 'request') as request:
            adapter.review_aw(AW_TICKET, MESSAGE, article)

        projected = request.call_args.args[1]['article_context']
        self.assertEqual(projected['sibling_paths'], [{'nodes': [
            {'name': 'Nvidia', 'quote': 'Nvidia'},
            {'name': 'Lumentum', 'quote': 'Lumentum'},
            {'name': 'Lumentum purchase commitment', 'quote': 'purchase commitment'},
        ]}])
        for field in ('path', 'provisional_catalog_snapshot', 'article_objects'):
            self.assertEqual(projected[field], ARTICLE[field])
        self.assertEqual(article, ARTICLE)
        wire = json.dumps(projected)
        for value in SIBLING_IDS:
            self.assertNotIn(value, wire)

    def test_revision_and_catalog_resume_do_not_replay_sibling_ids_from_old_history(self):
        draft = {
            'article_assessment': {'applicability': 'applies', 'reason': 'keep this assessment'},
            'path_adjustments': [{'extra_nodes': [{'object_id': 'new:sibling-ref', 'quote': 'Lumentum'}],
                                  'paths': [[0, 1], [0, 2]]}],
        }
        response = {'choices': [{'message': {'content': json.dumps(draft)}}]}
        stored_context = {'ticket': AW_TICKET, 'message': MESSAGE, 'article_context': ARTICLE}
        stored_turn = load_prompt('user-input-prefix') + '\n' + json.dumps(stored_context)
        system = aw_prompt() + REVISION_CONTRACT
        initial_messages = [{'role': 'user', 'content': stored_turn}]
        saved_input = {'api': 'openai-chat', 'system': system, 'messages': initial_messages}
        saved_output = {**saved_input, 'messages': [*initial_messages,
                        {'role': 'assistant', 'content': json.dumps(draft)}]}
        prior_prompt = json.dumps({'system': system, 'user': stored_turn, 'context': stored_context,
                                  'conversation': saved_input})
        params = {'audit_request_id': 'prior-aw-request'}
        prior = ModelResult(draft, 'live', 'fixture', prior_prompt, 0, params=params, raw=response,
                            conversation=saved_output)
        original = deepcopy(prior)
        events = []
        adapter = ModelAdapter('live', model='fixture', api='openai-chat', base_url='https://fixture.invalid')
        adapter._audit = events.append
        validation_feedback = {'/path_adjustments/0/extra_nodes/0/object_id': 'new:sibling-ref: belongs to another path.'}

        for label, supplied, change in [
            ('fields', prior, {'repair_kind': 'fields', 'validation_feedback': validation_feedback, 'draft': draft,
                              'allowed_paths': ['/path_adjustments/0/extra_nodes/0/object_id']}),
            ('rewrite', prior, {'repair_kind': 'rewrite', 'validation_feedback': validation_feedback}),
            ('resume_from_prompt', ModelResult(draft, 'live', 'fixture', prior_prompt, 0, params=params,
                                               raw=response), {}),
        ]:
            with self.subTest(label=label), patch.dict('os.environ', {'LLM_API_KEY': 'fixture'}, clear=True), \
                    patch.object(adapter, '_request_once', return_value=(response, None, None)) as send:
                current = {**ARTICLE, **change}
                frozen = deepcopy(current)
                result = adapter.review_aw(AW_TICKET, MESSAGE, current, previous_result=supplied)
                self.assertIsNone(result.error)
                body = send.call_args.args[2]
                self.assertEqual([row['role'] for row in body['messages']], ['system', 'user', 'assistant', 'user'])
                sent = json.dumps(body)
                for identity in SIBLING_IDS:
                    self.assertNotIn(identity, sent)
                for evidence in ('keep this assessment', 'Lumentum', 'purchase commitment', 'new:current-ref',
                                 'obj-nvda'):
                    self.assertIn(evidence, sent)
                self.assertNotIn('tools', body)
                self.assertEqual(prior, original)
                self.assertEqual(current, frozen)
        self.assertEqual([event['previous_request_id'] for event in events if event['kind'] == 'request_started'],
                         ['prior-aw-request'] * 3)
