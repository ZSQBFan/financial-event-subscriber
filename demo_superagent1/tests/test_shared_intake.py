from __future__ import annotations

import unittest

from demo_superagent1.flow.intake import _validate_tagger_attempts
from demo_superagent1.model import ModelResult


def result(payload=None, *, error=None):
    return ModelResult(payload, 'live', 'fixture', '', 0, error=error)


class SharedIntakeTests(unittest.TestCase):
    def test_failed_transport_is_not_reconsidered_as_a_valid_empty_path(self):
        from unittest.mock import patch
        from demo_superagent1.model import ModelAdapter
        from demo_superagent1.flow.intake import prepare_tagger

        model = ModelAdapter('live')
        with patch.object(model, 'tag', return_value=result(error='transport unavailable')), \
                patch.object(model, 'reconsider_empty_tag') as reconsider:
            work = prepare_tagger(model, {'id': 'failed', 'title': 'Copper'}, [])
        self.assertEqual(len(work.attempts), 1)
        self.assertEqual(work.attempts[0][2], ['transport unavailable'])
        reconsider.assert_not_called()

    def test_malformed_response_enters_shared_regenerate_request_with_original_error(self):
        malformed = result(None, error='invalid model JSON: fixture parse error')
        repaired = result({'tags': [], 'proposals': []})
        calls = []

        class Model:
            mode = 'live'
            taxonomy = 'hierarchical'

            def repair_tag(self, message, index, original, feedback, *, draft, previous_result=None):
                calls.append({
                    'feedback': feedback,
                    'draft': draft,
                    'previous_result': previous_result,
                })
                return repaired

        attempts = list(_validate_tagger_attempts(Model(), {'title': 'Copper'}, [], malformed, 2))

        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[-1][1], {'tags': [], 'proposals': []})
        self.assertEqual(calls[0]['feedback'][''], malformed.error)
        self.assertIsNone(calls[0]['draft'])
        self.assertIs(calls[0]['previous_result'], malformed)
        self.assertEqual(attempts[0][2], [malformed.error])

    def test_invalid_patch_preserves_draft_and_carries_patch_error_forward(self):
        initial = result({'tags': [{'object_id': 'copper', 'quote': 'Wrong'}], 'proposals': []})
        calls = []

        class Model:
            mode = 'live'
            taxonomy = 'hierarchical'

            def repair_tag(self, message, index, original, feedback, *, draft, previous_result=None):
                calls.append({'feedback': feedback, 'draft': draft, 'previous_result': previous_result})
                if len(calls) == 1:
                    return result({'patches': [{'path': '/tags/1/quote', 'value': 'bad'}]})
                return result({'patches': [{'path': '/tags/0/quote', 'value': 'Copper'}]})

        attempts = list(_validate_tagger_attempts(Model(), {'title': 'Copper'}, [
            {'id': 'copper', 'name': 'Copper', 'aliases': [], 'parents': [],
             'assignable': True, 'has_children': False},
        ], initial, 2))

        self.assertEqual(len(attempts), 3)
        self.assertEqual(calls[0]['draft']['tags'][0]['quote'], 'Wrong')
        self.assertIs(calls[1]['previous_result'], attempts[1][0])
        self.assertIn('', calls[1]['feedback'])
        self.assertEqual(attempts[-1][1]['tags'][0]['quote'], 'Copper')


if __name__ == '__main__':
    unittest.main()
