"""Field-only evidence corrections through the durable production pipeline."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_worker import DualWorkerContractError, validate_aw_output
from demo_superagent1.model import ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, approve_article, article, existing, path, seed_object,
)


class DualFieldRepairTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(Database(directory / 'source.sqlite')))
        self.prefix = seed_object(self.db, 'Publisher')
        self.terminal = seed_object(self.db, 'Device')
        self.message = article('field-repair', 'Publisher', 'Device')
        self.source_path = path(existing(self.prefix, 'Publisher'), existing(self.terminal, 'Device'))
        enqueue(self.db, self.message)

    def test_aw_empty_evidence_fields_accept_only_patches_and_preserve_the_draft(self):
        calls = []
        original = {}
        message = self.message

        class Model(TypedPathsAcceptanceModel):
            def review_aw(self, ticket, incoming, context, previous_result=None):
                calls.append(deepcopy(context))
                if previous_result is None:
                    payload = approve_article(incoming)
                    payload['path_review'] = [dict(path_id=ticket.path_id, position=0,
                                                   action='reject', source='', quote='', reason='')]
                    original.update(deepcopy(payload))
                else:
                    payload = {'patches': [
                        {'path': '/path_review/0/source', 'value': message['id']},
                        {'path': '/path_review/0/quote', 'value': 'Publisher'},
                        {'path': '/path_review/0/reason', 'value': 'Publisher is the publication credit.'},
                    ]}
                return ModelResult(payload, 'fake', 'fixture', 'field repair fixture', 0)

        model = Model({message['id']: [self.source_path]})
        report = run_pipeline(self.db, model, lambda row: {'event_id': row['event_id']},
                              poll_interval=.001)

        self.assertEqual((report['delivered'], report['dual_ticket_failed_rows']), (1, 0), report)
        self.assertEqual(len(calls), 2)
        repair = calls[1]
        expected = {f'/path_review/0/{field}' for field in ('source', 'quote', 'reason')}
        self.assertEqual(set(repair['validation_feedback']), expected)
        self.assertEqual(set(repair['allowed_paths']), expected)
        self.assertEqual(repair['repair_kind'], 'fields')
        self.assertEqual(repair['draft'], original)
        self.assertTrue(all('空字符串' in error for error in repair['validation_feedback'].values()))
        saved, = load_paths(self.db, message['id'])
        self.assertEqual([row['name'] for row in saved['nodes']], ['Device'])
        committed = json.loads(self.db.one(
            "SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertEqual(committed['aw_output']['message_assessments'], original['message_assessments'])
        runs = self.db.all("SELECT response_json FROM model_runs WHERE role LIKE 'dual-aw:%' ORDER BY rowid")
        self.assertIn('patches', json.loads(runs[1][0])['payload'])

    def test_repeated_empty_reason_stops_on_second_attempt_and_stays_stopped(self):
        calls = []

        class Model(TypedPathsAcceptanceModel):
            def review_aw(self, ticket, incoming, context, previous_result=None):
                calls.append(context)
                payload = approve_article(incoming)
                payload['message_assessments'][0]['reason'] = ''
                return ModelResult(payload, 'fake', 'fixture', 'field repair fixture', 0)

        model = Model({self.message['id']: [self.source_path]})
        for retry in (False, True):
            report = run_pipeline(self.db, model, lambda row: {'event_id': row['event_id']},
                                  poll_interval=.001, retry_failed=retry)
            self.assertEqual((report['delivered'], report['dual_ticket_failed_rows']), (0, 1), report)
            self.assertEqual(len(calls), 2)

    def test_out_of_bounds_patch_does_not_replace_valid_evidence(self):
        calls = []

        class Model(TypedPathsAcceptanceModel):
            def review_aw(self, ticket, incoming, context, previous_result=None):
                calls.append(deepcopy(context))
                if previous_result is None:
                    payload = approve_article(incoming)
                    payload['message_assessments'][0]['reason'] = ''
                elif len(calls) == 2:
                    payload = {'patches': [{'path': '/decision', 'value': 'reject'}]}
                else:
                    payload = {'patches': [{'path': '/message_assessments/0/reason',
                                           'value': 'The source explicitly discusses this path.'}]}
                return ModelResult(payload, 'fake', 'fixture', 'field repair fixture', 0)

        model = Model({self.message['id']: [self.source_path]})
        report = run_pipeline(self.db, model, lambda row: {'event_id': row['event_id']}, poll_interval=.001)
        self.assertEqual((report['delivered'], report['dual_ticket_failed_rows']), (1, 0), report)
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[2]['draft']['decision'], 'approve')
        self.assertEqual(calls[2]['allowed_paths'], ['/message_assessments/0/reason'])
        self.assertIn('/patches/0/path', calls[2]['validation_feedback'][''])

    def test_required_evidence_diagnostics_distinguish_missing_null_and_blank(self):
        article_context = {'path': {'path_id': 'p', 'nodes': [
            {'object_id': self.prefix}, {'object_id': self.terminal}]}}
        for value, label in ((None, 'null'), (' ', '空字符串'), ([], '空数组')):
            with self.subTest(value=value):
                row = dict(path_id='p', position=0, action='reject', source=value, quote=value, reason=value)
                with self.assertRaises(DualWorkerContractError) as raised:
                    validate_aw_output({'decision': 'approve', 'path_review': [row]},
                                       message=self.message, article_context=article_context)
                self.assertEqual(set(raised.exception.feedback), {
                    '/path_review/0/source', '/path_review/0/quote', '/path_review/0/reason'})
                self.assertTrue(all(label in text for text in raised.exception.feedback.values()))
        row = dict(path_id='p', position=0, action='reject')
        with self.assertRaises(DualWorkerContractError) as raised:
            validate_aw_output({'decision': 'approve', 'path_review': [row]},
                               message=self.message, article_context=article_context)
        self.assertTrue(all('缺失' in text for text in raised.exception.feedback.values()))

    def test_same_id_reuse_keeps_optional_evidence_contract(self):
        payload = {'decision': 'approve', 'path_review': [
            dict(path_id='p', position=0, action='reuse', object_id=self.prefix)]}
        article_context = {'path': {'path_id': 'p', 'nodes': [
            {'object_id': self.prefix}, {'object_id': self.terminal}]}}
        self.assertIs(validate_aw_output(payload, message=self.message, article_context=article_context), payload)


if __name__ == '__main__':
    unittest.main()
