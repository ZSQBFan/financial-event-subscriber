"""Worker integration contracts for the shared repair state machine."""
import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.review import review_batch
from demo_superagent1.flow.review import ReviewCoordinator, WorkerFormatError, WorkerRewriteRequired
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result


class SharedReviewTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.message = {'id': 'shared-review', 'title': 'Copper spread widened'}
        proposal = {'name': 'Copper spread', 'quote': self.message['title'], 'scope_hint': 'Copper spreads'}
        tagger = ModelAdapter('fake')
        tagged = ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)
        with patch.object(tagger, 'tag', return_value=tagged):
            ingest_message(self.db, self.message, tagger)
        self.model = ModelAdapter('live')
        self.approval = {
            'decision': 'approve', 'kind': 'object', 'aliases': [],
            'one_liner': 'Copper price spreads', 'scope_hint': 'Copper spreads',
            'research_body': 'A defined price relationship.',
            'external_citations': [fixture_citation('spread', 'Copper spread')],
        }

    def review(self, responses):
        responses = iter(responses)
        with patch.object(self.model, 'request', side_effect=lambda *args, **kwargs: next(responses)):
            return review_batch(self.db, self.model, concurrency=1)[0]

    @staticmethod
    def result(payload, **kwargs):
        return live_review_result(payload, 'live', 'fixture', '', 0, **kwargs)

    def test_regular_review_uses_shared_session_and_preserves_audit(self):
        from fes_shared.llm.repair import RepairSession
        draft = {key: value for key, value in self.approval.items() if key != 'kind'}
        with patch('demo_superagent1.flow.review.RepairSession', wraps=RepairSession) as session:
            outcome = self.review([self.result(draft), self.result({'patches': [{'path': '/kind', 'value': 'object'}]})])
        session.assert_called_once()
        self.assertEqual(outcome['action'], 'new')
        self.assertEqual(outcome['repair_mode'], 'fields')
        row = self.db.one("SELECT response_json FROM model_runs WHERE role LIKE '%:format-repair'")
        audit = json.loads(row[0])['repair']
        self.assertEqual(audit['attempt'], 1)
        self.assertEqual(audit['fields'], ['/kind'])
        self.assertTrue(audit['original_model_run_id'])

    def test_restart_replays_saved_repair_and_continues_previous_response(self):
        original = self.result({**self.approval, 'kind': None})
        first = self.result({'patches': [{'path': '/kind', 'value': None}]}, conversation={
            'api': 'openai-chat', 'system': 'stable',
            'messages': [{'role': 'assistant', 'content': 'saved first repair'}],
        })
        calls = []

        def interrupted(*args, **kwargs):
            calls.append(kwargs.get('previous_result'))
            if len(calls) == 3:
                raise KeyboardInterrupt
            return original if len(calls) == 1 else first

        with patch.object(self.model, 'request', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            review_batch(self.db, self.model, concurrency=1)
        fixed = self.result({'patches': [{'path': '/kind', 'value': 'object'}]})
        with patch.object(self.model, 'request', return_value=fixed) as request:
            outcome = review_batch(self.db, self.model, concurrency=1)[0]
        request.assert_called_once()
        self.assertEqual(request.call_args.kwargs['previous_result'].conversation, first.conversation)
        self.assertEqual(outcome['action'], 'new')
        audits = [json.loads(row[0])['repair'] for row in self.db.all(
            "SELECT response_json FROM model_runs WHERE role LIKE '%:format-repair' ORDER BY rowid")]
        self.assertEqual([row['attempt'] for row in audits], [1, 2])

    def test_rewrite_keeps_original_draft_after_malformed_repair(self):
        original = {**self.approval, 'extra_note': 'Excludes outright copper prices'}
        rewritten = {**self.approval, 'scope_hint': 'Copper spreads; excludes outright copper prices'}
        responses = iter([self.result(original), self.result(None, error='invalid model JSON: fixture'),
                          self.result(rewritten)])
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            return next(responses)

        with patch.object(self.model, 'request', side_effect=reply):
            outcome = review_batch(self.db, self.model, concurrency=1)[0]
        self.assertEqual(outcome['action'], 'new')
        self.assertEqual([row['repair_mode'] for row in contexts[1:]], ['rewrite', 'rewrite'])
        self.assertTrue(all(row['original_decision'] == original for row in contexts[1:]))
        self.assertIn('invalid model JSON', contexts[-1]['validation_feedback'][''])

    def test_replacement_uses_shared_session_and_preserves_phase_calls(self):
        from fes_shared.llm.repair import RepairSession
        rejection = self.result({'decision': 'reject', 'research_body': 'No independent object.'})
        invalid = self.result({'action': 'none'})
        valid = self.result({'action': 'none', 'reason': 'No justified replacement.', 'message_assessments': [{
            'message_id': self.message['id'], 'quote': self.message['title'],
            'reason': 'No separate object.', 'applicability': 'does_not_apply',
        }]})
        with patch('demo_superagent1.flow.review_replacement.RepairSession', wraps=RepairSession) as session:
            outcome = self.review([rejection, invalid, valid])
        session.assert_called_once()
        self.assertEqual(outcome['action'], 'reject')
        rows = self.db.all("SELECT response_json FROM model_runs WHERE role LIKE '%:replacement-lookup' ORDER BY rowid")
        audits = [json.loads(row[0])['repair'] for row in rows]
        self.assertEqual([row['attempt'] for row in audits], [1, 2])
        self.assertEqual(audits[0]['context_fingerprint'], audits[1]['context_fingerprint'])

    def test_replacement_resume_preserves_invalid_reply_conversation_and_budget(self):
        rejection = self.result({'decision': 'reject', 'research_body': 'No independent object.'})
        invalid = self.result({'action': 'none'}, conversation={
            'api': 'openai-chat', 'system': 'lookup',
            'messages': [{'role': 'assistant', 'content': 'invalid lookup reply'}],
        })
        responses = iter([rejection, invalid])

        def interrupted(*args, **kwargs):
            try:
                return next(responses)
            except StopIteration:
                raise KeyboardInterrupt

        with patch.object(self.model, 'request', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            review_batch(self.db, self.model, concurrency=1)
        valid = self.result({'action': 'none', 'reason': 'No justified replacement.', 'message_assessments': [{
            'message_id': self.message['id'], 'quote': self.message['title'],
            'reason': 'No separate object.', 'applicability': 'does_not_apply',
        }]})
        with patch.object(self.model, 'request', return_value=valid) as request:
            outcome = review_batch(self.db, self.model, concurrency=1)[0]
        request.assert_called_once()
        previous = request.call_args.kwargs.get('previous_result')
        self.assertIsNotNone(previous)
        self.assertEqual(previous.conversation, invalid.conversation)
        self.assertEqual(outcome['action'], 'reject')
        audits = [json.loads(row[0])['repair'] for row in self.db.all(
            "SELECT response_json FROM model_runs WHERE role LIKE '%:replacement-lookup' ORDER BY rowid")]
        self.assertEqual([row['attempt'] for row in audits], [1, 2])

    def test_continuation_returns_to_field_repairs_after_parseable_rewrite(self):
        original = self.result({'action': 'keep', 'reason': '', 'extra_note': 'Keep the object'})
        rewritten = self.result({'action': 'keep', 'reason': ''})
        fixed = self.result({'patches': [{'path': '/reason', 'value': 'Keep the object'}]})
        responses = iter([rewritten, fixed])
        calls = []

        def repair(*args, **kwargs):
            calls.append(kwargs)
            return next(responses)

        from types import SimpleNamespace
        evidence = [{'message_id': 'sample', 'message': self.message}]
        snapshot = SimpleNamespace(detail={'evidence': evidence, 'kind': 'object'})
        reviewer = ReviewCoordinator(self.db, self.model)
        with patch.object(self.model, 'repair_continuation', side_effect=repair):
            draft, repairs, failure = reviewer._repair_continuation(None, snapshot, {}, {}, original)
        self.assertIsNone(failure)
        self.assertEqual(draft, {'action': 'keep', 'reason': 'Keep the object'})
        self.assertEqual([call['mode'] for call in calls], ['rewrite', 'fields'])
        self.assertEqual(calls[1]['draft'], rewritten.payload)
        self.assertEqual(repairs[1][1]['fields'], ['/reason'])


if __name__ == '__main__':
    unittest.main()
