import unittest
from unittest.mock import patch

from demo_superagent1.flow.intake import prepare_tagger
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.object_tagging import gate_objects

EMPTY = {'tags': [], 'proposals': []}


class PendingTaggerTests(unittest.TestCase):
    def test_valid_empty_paths_do_not_request_the_same_decision_twice(self):
        model = ModelAdapter('live', taxonomy='hierarchical')
        message = {'id': 'm1', 'title': 'Chip availability', 'body': ''}
        with patch.object(model, 'request', return_value=ModelResult({'paths': []}, 'live', 'fixture', '', 0)) as request:
            attempts = prepare_tagger(model, message, []).attempts
        self.assertEqual(1, request.call_count)
        self.assertTrue(request.call_args.kwargs['tools'])
        self.assertIsNone(attempts[-1][3])
        self.assertEqual([], attempts[-1][1]['paths'])

    def test_broken_json_regenerates_then_repairs_recovered_candidate(self):
        model = ModelAdapter('live', taxonomy='hierarchical')
        message = {'id': 'm1', 'title': 'Trial', 'body': 'An unnamed sponsor expanded the trial.'}
        responses = [None, {'proposals': [{'name': 'Clinical trials', 'scope_hint': 'Clinical trials',
                                           'quote': 'sponsor the trial'}]},
                     {'patches': [{'path': '/proposals/0/quote', 'value': 'An unnamed sponsor'}]}]
        with patch.object(model, 'request', side_effect=[ModelResult(payload, 'live', 'fixture', '', 0,
                                                        error=None if payload else 'invalid model JSON: truncated')
                                                        for payload in responses]) as request:
            attempts = prepare_tagger(model, message, []).attempts
        self.assertEqual(3, request.call_count)
        self.assertEqual('fields', request.call_args.args[1]['repair_mode'])
        self.assertEqual('An unnamed sponsor', attempts[-1][1]['proposals'][0]['quote'])

    def test_quote_fallback_restores_original_case_and_apostrophe(self):
        body = 'An unnamed sponsor expanded Talen’s trial.'
        candidate = {'name': 'Trials', 'scope_hint': 'Trial', 'quote': "an unnamed sponsor expanded Talen's trial."}
        gated, errors = gate_objects({'title': '', 'body': body}, {'proposals': [candidate]}, [])
        self.assertFalse(errors)
        self.assertEqual(body, gated['proposals'][0]['quote'])
        self.assertTrue(candidate['quote'].startswith('an '))

    def test_fallback_rejects_multi_hits_partial_words_and_numeric_edits(self):
        for body, quote in [('An anvil.', 'an an'), ('An example. An example.', 'an example'),
                            ('The rate was 1.5%.', 'The rate was 15%.'),
                            ('The rate was −0.5%.', 'The rate was 0.5%.'),
                            ('The rate was −0.5%.', '0.5%'), ('The rate was 1.5%.', '5%'),
                            ('The sponsor expanded its trial.', 'the sponsor its trial.')]:
            with self.subTest(body=body, quote=quote):
                candidate = {'name': 'Trials', 'scope_hint': 'Trial', 'quote': quote}
                gated, errors = gate_objects({'title': '', 'body': body}, {'proposals': [candidate]}, [])
                self.assertTrue(errors)
                self.assertEqual(EMPTY, gated)
