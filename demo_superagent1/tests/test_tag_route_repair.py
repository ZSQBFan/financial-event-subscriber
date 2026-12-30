from __future__ import annotations

import unittest
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.conversation import begin_conversation
from demo_superagent1.flow.intake import _validate_tagger_attempts
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.routing import _route_proposal
from demo_superagent1.model import ModelAdapter, ModelResult


def result(payload, *, error=None):
    return ModelResult(payload, 'live', 'fixture', '', 0, error=error)


class TagRouteRepairTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(directory / 'source.sqlite')
        self.addCleanup(self.db.close)

    def route(self, mid, responses):
        model = ModelAdapter('live')
        proposal = {'name': 'Copper outlook', 'kind': 'object', 'quote': 'Copper outlook', 'scope_hint': 'Outlook'}
        calls = []
        replies = iter(responses)
        def plan(proposal, message, context, *, previous_result=None):
            calls.append((context, previous_result))
            return next(replies)
        message = {'id': mid, 'title': 'Copper outlook'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (mid, 'fixture', 'event', message['title'], message['title'],
                          json.dumps(message, ensure_ascii=False), content_hash(message), now()))
        with patch.object(model, 'plan_proposal', side_effect=plan):
            run_inline(_route_proposal(self.db, mid, message, proposal, model))
        ticket = self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (mid,))
        return {'status': 'waiting_review', 'ticket_id': ticket['ticket_id']}, calls

    def test_tagger_accepts_full_draft_with_only_authorized_changes(self):
        index = [{'id': 'copper', 'name': 'Copper', 'parents': [], 'assignable': True}]
        draft = {'tags': [{'object_id': 'copper', 'quote': 'wrong', 'why': 'keep'}], 'proposals': []}
        fixed = deepcopy(draft)
        fixed['tags'][0]['quote'] = 'Copper rose'

        class Model:
            mode = 'live'
            taxonomy = 'hierarchical'
            def repair_tag(self, message, index, original, feedback, *, draft, previous_result=None):
                self.previous = previous_result
                return result(fixed)

        model = Model()
        initial = result(draft)
        attempts = list(_validate_tagger_attempts(model, {'title': 'Copper rose'}, index, initial, 3))
        self.assertEqual(attempts[-1][1]['tags'][0]['quote'], 'Copper rose')
        self.assertIs(model.previous, initial)
        self.assertEqual(draft['tags'][0]['quote'], 'wrong')

    def test_router_repairs_missing_action_with_patch_in_same_conversation(self):
        original = result({'final_choice': 'new', 'reason': 'keep this explanation'})
        patched = result({'patches': [{'path': '/action', 'value': 'new'}]})
        outcome, calls = self.route('router-patch', [original, patched])
        self.assertEqual(outcome['status'], 'waiting_review')
        repair, previous = calls[1]
        self.assertEqual(repair['repair_mode'], 'fields')
        self.assertIn('/action', repair['allowed_paths'])
        self.assertEqual(repair['allowed_remove_paths'], ['/final_choice'])
        self.assertIn('"op":"remove"', repair['revision_instructions'])
        self.assertIn('"path":"/path","value":...', repair['revision_instructions'])
        self.assertEqual(repair['draft'], original.payload)
        self.assertIs(previous, original)
        self.assertEqual(self.db.one('SELECT COUNT(*) FROM tickets')[0], 1)

    def test_router_regenerates_malformed_response_with_full_route_json_instruction(self):
        malformed = ModelResult(None, 'live', 'fixture', '', 0,
                                error='invalid model JSON: fixture parse error',
                                raw={'choices': [{'message': {'role': 'assistant',
                                                              'content': '{bad-json'}}]})
        malformed.prompt = json.dumps({'system': 'router-system', 'user': 'initial route request'})
        valid = result({'action': 'new'})
        outcome, calls = self.route('router-regenerate', [malformed, valid])
        self.assertEqual(outcome['status'], 'waiting_review')
        repair, previous = calls[1]
        self.assertEqual(repair['repair_mode'], 'regenerate')
        self.assertIsNone(repair['draft'])
        self.assertEqual(repair['allowed_paths'], [])
        self.assertIn('完整 JSON 对象', repair['revision_instructions'])
        self.assertIn('action', repair['revision_instructions'])
        self.assertNotIn('{"patches"', repair['revision_instructions'])
        self.assertIs(previous, malformed)
        self.assertIn(malformed.error, repair['validation_feedback'])
        continuation_user = 'Return only JSON. Input data:\n' + json.dumps(repair, ensure_ascii=False)
        transcript = begin_conversation('openai-chat', 'router-system', continuation_user, repair, previous)
        self.assertEqual(['user', 'assistant', 'user'],
                         [turn['role'] for turn in transcript['messages']])
        self.assertEqual('initial route request', transcript['messages'][0]['content'])
        self.assertEqual('{bad-json', transcript['messages'][1]['content'])
        self.assertIn(malformed.error, transcript['messages'][2]['content'])


if __name__ == '__main__':
    unittest.main()
