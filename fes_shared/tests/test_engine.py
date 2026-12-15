"""Offline contracts for the caller-driven repair state machine."""
from types import SimpleNamespace
import json
import unittest

from fes_shared.llm.repair import RepairSession


def response(payload=None, error=None):
    return SimpleNamespace(payload=payload, error=error)


class RepairEngineTests(unittest.TestCase):
    def test_caller_validates_and_executes_between_responses(self):
        original = response({'decision': 'bad', 'keep': 7})
        session = RepairSession(limit=2)
        step = session.advance(response=original)
        self.assertEqual(step.status, 'validate')
        self.assertEqual(step.draft, original.payload)
        step = session.advance(feedback={'/decision': 'use accept'})
        self.assertEqual(step.status, 'repair')
        request = step.request
        self.assertEqual(request.mode, 'fields')
        self.assertEqual(request.allowed_paths, ['/decision'])
        self.assertIs(request.original_result, original)
        self.assertIs(request.previous_result, original)
        repaired = response({'patches': [{'path': '/decision', 'value': 'accept'}]})
        step = session.advance(response=repaired)
        self.assertEqual(step.draft, {'decision': 'accept', 'keep': 7})
        self.assertEqual(step.status, 'validate')
        self.assertEqual(session.advance(feedback={}).status, 'complete')
        self.assertEqual(session.attempt, 1)
        self.assertEqual(request.metadata()['attempt'], 1)

    def test_full_response_only_replaces_the_draft(self):
        session = RepairSession(full_response_only=True)
        session.advance(response=response({'decision': 'new', 'research': ''}))
        request = session.advance(feedback={'/research': 'missing'}).request
        self.assertEqual(request.mode, 'rewrite')
        step = session.advance(response=response({'decision': 'none'}))
        self.assertEqual(step.draft, {'decision': 'none'})
        self.assertEqual(session.advance(feedback={}).status, 'complete')

    def test_pending_request_resumes_with_history_and_original_rewrite_source(self):
        session = RepairSession(limit=3)
        original = response({'decision': 'bad', 'keep': 7})
        session.advance(response=original)
        session.advance(feedback={'/decision': 'rewrite all'}, rewrite=True)
        session.advance(response=response({'decision': 'still bad', 'keep': 8}))
        session.advance(feedback={'/decision': 'try again'})
        saved = json.loads(json.dumps(session.to_dict(encode_result=vars)))
        restored = RepairSession.from_dict(saved, decode_result=lambda item: SimpleNamespace(**item))
        self.assertEqual(restored.attempt, 2)
        self.assertEqual(restored.request.mode, 'rewrite')
        self.assertEqual(restored.request.draft, original.payload)
        self.assertEqual(restored.draft, {'decision': 'still bad', 'keep': 8})
        self.assertEqual(restored.request.previous_result.payload['keep'], 8)
        self.assertEqual(restored.request.original_result.payload, original.payload)
        self.assertEqual(restored.request.allowed_paths, [])
        self.assertEqual(len(restored.history), 2)
        restored.advance(response=response({'decision': 'accept'}))
        self.assertEqual(restored.advance(feedback={}).status, 'complete')

    def test_out_of_bounds_response_preserves_draft_and_classifies_error(self):
        session = RepairSession()
        session.advance(response=response({'decision': 'bad', 'keep': 7}))
        session.advance(feedback={'/decision': 'accept', '/keep': 'original'},
                        allowed_paths=['/decision'])
        step = session.advance(response=response({'decision': 'accept', 'keep': 8}))
        self.assertEqual(step.draft, {'decision': 'bad', 'keep': 7})
        self.assertEqual(step.previous_error_kind, 'bounds')
        step = session.advance(feedback={})
        self.assertEqual(step.status, 'repair')
        self.assertTrue(step.request.previous_error)
        self.assertEqual(step.request.previous_error_kind, 'bounds')

    def test_restore_requires_the_original_custom_merge_policy(self):
        calls = []

        def merge(draft, payload, paths, **kwargs):
            calls.append((draft, payload, paths, kwargs))
            return payload

        session = RepairSession(apply_response=merge)
        session.advance(response=response({'decision': 'bad'}))
        session.advance(feedback={'/decision': 'accept'})
        saved = session.to_dict(encode_result=vars)
        with self.assertRaisesRegex(ValueError, 'apply_response'):
            RepairSession.from_dict(saved)
        restored = RepairSession.from_dict(saved, apply_response=merge,
                                          decode_result=lambda item: SimpleNamespace(**item))
        restored.advance(response=response({'decision': 'accept'}))
        self.assertEqual(len(calls), 1)

    def test_structured_feedback_keeps_the_callers_issue_schema(self):
        issues = [{'path': '/decision', 'category': 'schema', 'actual': 'bad', 'instruction': 'accept'}]
        session = RepairSession()
        session.advance(response=response({'decision': 'bad'}))
        session.advance(feedback=issues)
        session.advance(response=response(None, 'invalid model JSON: comma'))
        request = session.advance(feedback=issues).request
        self.assertEqual(request.feedback, issues)
        self.assertEqual(request.previous_error_kind, 'format')

    def test_nonsticky_rewrite_returns_to_fields_after_parseable_response(self):
        session = RepairSession(sticky_rewrite=False)
        session.advance(response=response({'decision': 'bad', 'keep': 7}))
        session.advance(feedback={'/decision': 'rewrite'}, rewrite=True)
        session.advance(response=response({'decision': 'accept', 'keep': ''}))
        request = session.advance(feedback={'/keep': 'nonempty'}).request
        self.assertEqual(request.mode, 'fields')
        self.assertEqual(request.draft, {'decision': 'accept', 'keep': ''})
        self.assertEqual(request.allowed_paths, ['/keep'])

    def test_format_error_regenerates_and_transport_error_stops(self):
        session = RepairSession(limit=1)
        original = response(None, 'invalid model JSON: comma')
        request = session.advance(response=original).request
        self.assertEqual(request.mode, 'regenerate')
        self.assertEqual(request.attempt, 1)
        failed = response(None, 'HTTP 503: retry exhausted')
        step = session.advance(response=failed)
        self.assertEqual(step.status, 'failed')
        self.assertEqual(step.failure_kind, 'transport')
        self.assertEqual(step.error, failed.error)
        self.assertIs(session.previous_result, failed)
        self.assertEqual(session.attempt, 1)

    def test_zero_budget_accepts_valid_initial_result(self):
        session = RepairSession(limit=0)
        session.advance(response=response({'decision': 'accept'}))
        self.assertEqual(session.advance(feedback={}).status, 'complete')
        self.assertEqual(session.attempt, 0)

    def test_budget_exhaustion_preserves_feedback_and_draft(self):
        session = RepairSession(limit=0)
        session.advance(response=response({'decision': 'bad'}))
        step = session.advance(feedback={'/decision': 'accept'})
        self.assertEqual(step.status, 'failed')
        self.assertEqual(step.failure_kind, 'budget')
        self.assertEqual(step.draft, {'decision': 'bad'})
        self.assertEqual(session.feedback, {'/decision': 'accept'})
        with self.assertRaises(ValueError):
            session.advance(response=response({'decision': 'accept'}))

    def test_tagger_complete_response_can_use_either_root_key(self):
        session = RepairSession(result_key=('tags', 'proposals'))
        session.advance(response=response({'proposals': ['bad'], 'keep': 7}))
        session.advance(feedback={'/proposals': 'fix'})
        step = session.advance(response=response({'proposals': ['fixed'], 'keep': 7}))
        self.assertEqual(step.draft, {'proposals': ['fixed'], 'keep': 7})
        self.assertIsNone(step.previous_error)

    def test_full_response_only_rejects_patch_envelopes(self):
        session = RepairSession(full_response_only=True)
        session.advance(response=response({'decision': 'bad'}))
        session.advance(feedback={'/decision': 'accept'})
        step = session.advance(response=response({'patches': [{'path': '/decision', 'value': 'accept'}]}))
        self.assertTrue(step.previous_error)
        self.assertEqual(step.draft, {'decision': 'bad'})


if __name__ == '__main__':
    unittest.main()
