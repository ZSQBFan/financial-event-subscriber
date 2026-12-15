from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.ledger import _stored_worker_result, record_model
from demo_superagent1.flow.review_replacement import resolve_rejection
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelResult


class WorkerConversationTests(unittest.TestCase):
    def test_ledger_persists_sorted_conversation_and_restores_it(self):
        db = Database(':memory:')
        self.addCleanup(db.close)
        conversation = {
            'api': 'openai-chat',
            'system': 'stable system',
            'messages': [
                {'role': 'user', 'content': 'original request'},
                {'role': 'assistant', 'content': '{"broken":'},
            ],
        }
        result = ModelResult({'ok': True}, 'live', 'fixture', '{"system":"stable"}', 0,
                             conversation=conversation)
        run_id = record_model(db, 'worker:fixture', result)
        raw = db.one('SELECT response_json FROM model_runs WHERE id=?', (run_id,))[0]
        self.assertEqual(raw, json.dumps(json.loads(raw), ensure_ascii=False, sort_keys=True))
        saved = _stored_worker_result(db, 'worker:fixture')
        self.assertIsNotNone(saved)
        self.assertEqual(saved[1].conversation, conversation)

    def test_replacement_repair_passes_previous_result(self):
        db = Database(':memory:')
        self.addCleanup(db.close)
        evidence = [{'message_id': 'm1', 'message': {'title': 'Title', 'body': 'A quote'},
                     'candidate': {}, 'quote': 'A quote'}]
        ticket = {'id': 't1', 'proposed_name': 'Candidate', 'kind': 'object'}
        valid = {'action': 'none', 'reason': 'No replacement.',
                 'message_assessments': [{'message_id': 'm1', 'quote': 'A quote',
                                          'reason': 'Out of scope.', 'applicability': 'does_not_apply'}]}
        first = ModelResult({'action': 'none'}, 'live', 'fixture', '', 0)
        second = ModelResult(valid, 'live', 'fixture', '', 0)
        seen = []

        class ReplacementModel:
            def resolve_rejected_tag(self, phase, context, *, previous_result=None):
                seen.append(previous_result)
                return first if len(seen) == 1 else second

        result = run_inline(resolve_rejection(db, ReplacementModel(), ticket, evidence, [],
                                              {'research_body': 'reject', 'message_assessments': [], 'citations': []},
                                              'original', guard=lambda: None, resume=False))
        self.assertEqual(result['action'], 'none')
        self.assertEqual(seen, [None, first])


if __name__ == '__main__':
    unittest.main()
