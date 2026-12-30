"""Offline regressions for repeat requests across separate AW claims."""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.tests.paths_acceptance_fixture import article, existing, path, seed_object
from demo_superagent1.tests.test_chain_acceptance import ConfirmingModel, result


class RepeatingAW(ConfirmingModel):
    def __init__(self, identity):
        super().__init__({'m': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True)
        self.calls = 0

    def review_aw(self, ticket, message, context, previous_result=None):
        self.calls += 1
        if self.calls > 8:
            raise AssertionError('fixture fuse: scheduler did not stop')
        payload = self.confirm(ticket, message, {'path': context['path']})
        payload['catalog_requests'][0]['reason'] = f'Same intent with different wording {self.calls}'
        return result(payload)


class AWLimitsTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(Database(directory / 'test.sqlite')))
        self.identity = seed_object(self.db, 'Novel')
        enqueue(self.db, article('m', 'Novel'))

    def run_failed(self, model, **options):
        report = run_pipeline(self.db, model, self.fail, poll_interval=.001, **options)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivery_attempts']), (1, 0))
        self.assertFalse(self.db.all('SELECT * FROM message_tags'))
        row = self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW' AND state='FAILED'")
        return json.loads(row[0])['error']

    def test_completed_request_with_reworded_reason_never_parks_again(self):
        model = RepeatingAW(self.identity)
        error = self.run_failed(model)
        self.assertEqual(model.calls, 3, error)
        self.assertIn('already resolved', error)
        self.run_failed(model, retry_failed=True)
        self.assertEqual(model.calls, 3)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW'")[0], 1)

    def test_resolved_request_repair_continues_article_without_another_cw(self):
        contexts = []

        class Corrected(RepeatingAW):
            def review_aw(self, ticket, message, context, previous_result=None):
                contexts.append(context)
                if '/catalog_requests' in context.get('validation_feedback', {}):
                    return result(self.confirm(ticket, message, context))
                return super().review_aw(ticket, message, context, previous_result)

        report = run_pipeline(self.db, Corrected(self.identity), lambda p: {'event_id': p['event_id']},
                              poll_interval=.001)
        self.assertEqual((report['delivered'], len(contexts)), (1, 3))
        repair = contexts[-1]
        self.assertEqual(repair['repair_kind'], 'rewrite')
        self.assertIn('new:confirm-', repair['validation_feedback']['/catalog_requests'])
        self.assertIn('reuse', repair['validation_feedback']['/catalog_requests'])
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 3)
        self.assertEqual(self.db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'dual-cw-worker:%'")[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_dependencies')[0], 1)

    def test_resolved_correction_is_one_attempt_even_for_different_error(self):
        class BrokenCorrection(RepeatingAW):
            def review_aw(self, *args, **kwargs):
                reply = super().review_aw(*args, **kwargs)
                return result({'decision': 'broken'}) if self.calls == 3 else reply

        model = BrokenCorrection(self.identity)
        self.assertIn('/decision', self.run_failed(model))
        self.run_failed(model, retry_failed=True)
        self.assertEqual(model.calls, 3)
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_dependencies')[0], 1)

    def test_mixed_duplicate_and_new_request_only_dispatches_new_work(self):
        class Mixed(RepeatingAW):
            def review_aw(self, ticket, message, context, previous_result=None):
                if self.calls == 2:
                    self.calls += 1
                    return result(self.confirm(ticket, message, context))
                reply = super().review_aw(ticket, message, context, previous_result)
                if self.calls == 2:
                    requests = reply.payload['catalog_requests']
                    requests.append(dict(requests[0], object_ref='new:second'))
                return reply

        model = Mixed(self.identity)
        report = run_pipeline(self.db, model, lambda p: {'event_id': p['event_id']}, poll_interval=.001)
        self.assertEqual((report['delivered'], model.calls), (1, 3))
        self.assertEqual(self.db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'dual-cw-worker:%'")[0], 2)

    def test_repeated_validation_failure_stays_terminal_on_recovery(self):
        class MalformedAW(ConfirmingModel):
            calls = 0

            def review_aw(self, ticket, message, context, previous_result=None):
                self.calls += 1
                payload = self.confirm(ticket, message, context)
                payload['decision'] = f'invalid decision {self.calls}'
                return result(payload)

        model = MalformedAW({'m': [path(existing(self.identity, 'Novel'))]}, needs_child=lambda *_: False)
        error = self.run_failed(model)
        self.assertEqual(model.calls, 2, error)
        runs = self.db.all("SELECT error,response_json FROM model_runs WHERE role LIKE 'dual-aw:%' ORDER BY rowid")
        self.assertEqual(len(runs), 2)
        failures = [json.loads(row['response_json'])['validation_failure'] for row in runs]
        self.assertEqual(failures[0]['fingerprint'], failures[1]['fingerprint'])
        self.assertEqual([row['repeated'] for row in failures], [False, True])
        self.assertTrue(all('/decision' in row['error'] for row in runs))
        self.assertIn('repeated AW validation failure', error)
        self.assertIn('repeated AW validation failure', self.run_failed(model, retry_failed=True))
        self.assertEqual(model.calls, 2)
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 2)

    def test_interrupted_duplicate_correction_is_not_dispatched_twice(self):
        class Interrupted(BaseException):
            pass

        class Crash(RepeatingAW):
            def review_aw(self, *args, **kwargs):
                reply = super().review_aw(*args, **kwargs)
                if self.calls == 3:
                    raise Interrupted()
                return reply

        model = Crash(self.identity)
        with self.assertRaises(Interrupted):
            run_pipeline(self.db, model, self.fail, poll_interval=.001)
        self.run_failed(model, retry_failed=True)
        self.assertEqual(model.calls, 3)
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 3)

    def test_unspent_correction_restores_feedback_across_restart(self):
        class Interrupted(BaseException):
            pass

        class Correct(RepeatingAW):
            def review_aw(self, ticket, message, context, previous_result=None):
                self.last_context = context
                if context.get('repair_kind') == 'rewrite':
                    self.calls += 1
                    return result(self.confirm(ticket, message, context))
                return super().review_aw(ticket, message, context, previous_result)

        record = DualTicketStore.record_aw_validation_failure
        def interrupt(store, *args):
            record(store, *args)
            raise Interrupted()

        model = Correct(self.identity)
        with patch.object(DualTicketStore, 'record_aw_validation_failure', interrupt), self.assertRaises(Interrupted):
            run_pipeline(self.db, model, self.fail, poll_interval=.001)
        report = run_pipeline(self.db, model, lambda p: {'event_id': p['event_id']}, poll_interval=.001)
        self.assertEqual(report['delivered'], 1)
        self.assertIn('/catalog_requests', model.last_context['validation_feedback'])
        self.assertEqual(model.calls, 3)

    def test_changing_refs_cannot_extend_discovery_past_two_rounds(self):
        class Changing(RepeatingAW):
            def review_aw(self, *args, **kwargs):
                reply = super().review_aw(*args, **kwargs)
                reply.payload['catalog_requests'][0]['object_ref'] = f'new:turn-{self.calls}'
                return reply

        model = Changing(self.identity)
        error = self.run_failed(model)
        self.assertEqual(model.calls, 3, error)
        self.assertIn('catalog discovery limit', error)
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_dependencies')[0], 2)
        self.assertIn('catalog discovery limit', self.run_failed(model, retry_failed=True))
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_dependencies')[0], 2)

    def test_crash_after_repeated_failure_record_never_dispatches_again(self):
        class Crash(BaseException):
            pass

        class MalformedAW(ConfirmingModel):
            calls = 0

            def review_aw(self, ticket, message, context, previous_result=None):
                self.calls += 1
                return result({'decision': 'invalid'})

        record = DualTicketStore.record_aw_validation_failure

        def interrupted(store, *args):
            repeated = record(store, *args)
            if repeated:
                raise Crash()
            return repeated

        model = MalformedAW({'m': [path(existing(self.identity, 'Novel'))]}, needs_child=lambda *_: False)
        with patch.object(DualTicketStore, 'record_aw_validation_failure', interrupted):
            with self.assertRaises(Crash):
                run_pipeline(self.db, model, self.fail, poll_interval=.001)
        self.assertEqual(model.calls, 2)
        self.assertIn('repeated AW validation failure', self.run_failed(model))
        self.assertEqual(model.calls, 2)
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 2)

    def test_different_validation_errors_can_still_use_both_repairs(self):
        class ImprovingAW(ConfirmingModel):
            calls = 0

            def review_aw(self, ticket, message, context, previous_result=None):
                self.calls += 1
                payload = self.confirm(ticket, message, context)
                if self.calls == 1:
                    payload['decision'] = 'invalid'
                elif self.calls == 2:
                    payload['catalog_requests'] = 'invalid'
                return result(payload)

        model = ImprovingAW({'m': [path(existing(self.identity, 'Novel'))]}, needs_child=lambda *_: False)
        report = run_pipeline(self.db, model, lambda p: {'event_id': p['event_id']}, poll_interval=.001)
        self.assertEqual((report['delivered'], report['dual_ticket_failed_rows']), (1, 0))
        self.assertEqual(model.calls, 3)
        runs = self.db.all("SELECT error,response_json FROM model_runs WHERE role LIKE 'dual-aw:%' ORDER BY rowid")
        failures = [json.loads(row['response_json']).get('validation_failure') for row in runs]
        self.assertNotEqual(failures[0]['fingerprint'], failures[1]['fingerprint'])
        self.assertEqual([row['repeated'] for row in failures[:2]], [False, False])
        self.assertIsNone(failures[2])
        self.assertIsNone(runs[2]['error'])
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 3)

    def test_different_invalid_objects_share_the_nine_call_lifetime_budget(self):
        class ChangingInvalidAW(ConfirmingModel):
            calls = 0

            def review_aw(self, ticket, message, context, previous_result=None):
                self.calls += 1
                payload = self.confirm(ticket, message, context)
                payload['extra_nodes'] = [{'object_id': f'new:invalid-{self.calls}', 'quote': 'Novel'}]
                return result(payload)

        model = ChangingInvalidAW({'m': [path(existing(self.identity, 'Novel'))]}, needs_child=lambda *_: False)
        for index in range(3):
            self.run_failed(model, retry_failed=bool(index))
            self.assertEqual(model.calls, (index + 1) * 3)
        self.assertIn('AW model call limit', self.run_failed(model, retry_failed=True))
        self.assertEqual(model.calls, 9)
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 9)
        self.assertEqual(self.db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'dual-aw:%'")[0], 9)

    def test_restarts_cannot_reset_pre_dispatch_budget(self):
        class Crash(BaseException):
            pass

        class InterruptedAW(RepeatingAW):
            def review_aw(self, *args, **kwargs):
                self.calls += 1
                raise Crash()

        model = InterruptedAW(self.identity)
        for _ in range(9):
            with self.assertRaises(Crash):
                run_pipeline(self.db, model, self.fail, poll_interval=.001)
        self.assertIn('AW model call limit', self.run_failed(model))
        self.assertIn('AW model call limit', self.run_failed(model, retry_failed=True))
        self.assertEqual(model.calls, 9)

    def test_resume_projects_only_relevant_formal_details_and_prefix_positions(self):
        seed_object(self.db, 'Unrelated object')
        contexts = []

        class Capture(ConfirmingModel):
            def confirm(self, ticket, message, context):
                contexts.append(context)
                return super().confirm(ticket, message, context)

        model = Capture({'m': [path(existing(self.identity, 'Novel'))]}, needs_child=lambda *_: True)
        report = run_pipeline(self.db, model, lambda p: {'event_id': p['event_id']}, poll_interval=.001)
        self.assertEqual(report['delivered'], 1)
        initial, resumed = contexts
        for ctx in (initial, resumed):
            self.assertNotIn('Unrelated object', json.dumps(ctx))
            self.assertEqual(ctx['reviewable_prefix_positions'], [])
            self.assertEqual([row['id'] for row in ctx['article_objects']], [self.identity])
        dep, = resumed['provisional_catalog_snapshot']['dependencies']
        self.assertEqual(dep['ticket_type'], 'AW_CHILD_CW')
        self.assertIsNotNone(dep['parent_ticket_id'])
        self.assertNotIn('snapshot', dep)
