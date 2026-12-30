"""Typed AW work runs through the persistent production Pipeline."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest
import os
import threading
import time
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.ledger import set_stage, stage_row
from demo_superagent1.model import ModelAdapter, ModelResult, model_attempt_slot
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import load_paths


class TypedPipelineModel(ModelAdapter):
    def __init__(self, db, object_id):
        super().__init__('fake')
        self.db = db
        self.object_id = object_id
        self.aw_calls = []
        self.path = {
            'path_id': 'typed-path',
            'why': 'The source explicitly discusses the known object.',
            'nodes': [{'object_id': object_id, 'name': 'Known object', 'quote': 'Known object'}],
        }

    def tag(self, message, index, feedback=None):
        return ModelResult({'tags': [], 'proposals': [], 'paths': [self.path]},
                           'fake', 'fixture', 'tag prompt', 0)

    def review_aw(self, ticket_context, message, article_context, previous_result=None):
        # The article path must remain provisional until AW/Final Gate approves it.
        self.assert_no_saved_path(message['id'])
        self.aw_calls.append(ticket_context.ticket_id)
        return ModelResult({'decision': 'approve', 'message_assessments': [
            {'message_id': message['id'], 'applicability': 'applies', 'reason': 'The source discusses the path.'}]},
                           'fake', 'fixture', 'aw prompt', 0)

    def assert_no_saved_path(self, message_id):
        with Database.review_reader(self.db.path) as reader:
            if load_paths(reader, message_id):
                raise AssertionError('typed path was saved before AW/Final Gate')


class TypedPipelineIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(self.directory / 'source.sqlite')
        self.addCleanup(self.db.close)
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES(?,'object','[]',?,'scope','active','fixture','now',NULL)",
                         ('Known object', 'Known object'))
            self.object_id = ensure_object(conn, 'Known object')

    def prime_tagger_stage(self, message, gated):
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (message['id'], message.get('origin', 'fixture'), message.get('etype', 'event'),
                          message.get('title', ''), message.get('body', ''), json.dumps(message),
                          content_hash(message), now()))
        set_stage(self.db, message['id'], 'tagger', 'completed', input_fingerprint=content_hash(message),
                  result=gated)

    def test_typed_path_is_gated_before_path_persistence_and_never_old_reviewed(self):
        model = TypedPipelineModel(self.db, self.object_id)
        message = {'id': 'typed-message', 'title': 'Known object', 'body': 'Known object is discussed.'}
        enqueue(self.db, message)
        delivered = []

        report = run_pipeline(self.db, model,
                              lambda payload: delivered.append(payload) or {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        failed = [dict(row) for row in self.db.all("SELECT ticket_id,state,result_json FROM dual_tickets")]
        self.assertEqual(report['delivered'], 1, (report, failed))
        self.assertEqual(len(model.aw_calls), 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        self.assertEqual(self.db.one('SELECT state FROM dual_tickets WHERE ticket_type=?',
                                     ('TAGGER_AW',))[0], 'COMMITTED')
        saved, = load_paths(self.db, message['id'])
        route = stage_row(self.db, message['id'], 'route')
        self.assertEqual(route['status'], 'completed')
        self.assertEqual(json.loads(route['result_json'])['typed_paths'][0]['path_id'], saved['path_id'])
        self.assertEqual(len(delivered), 1)

    def test_empty_tagger_output_completes_intake_without_typed_ticket(self):
        class EmptyModel(ModelAdapter):
            def __init__(self):
                super().__init__('fake')

            def tag(self, message, index, feedback=None):
                return ModelResult({'tags': [], 'proposals': [], 'paths': []},
                                   'fake', 'fixture', 'tag prompt', 0)

        message = {'id': 'empty-message', 'title': 'No object evidence', 'body': 'Nothing to classify.'}
        enqueue(self.db, message)
        report = run_pipeline(self.db, EmptyModel(), lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        self.assertEqual(report['intake_completed'], 1, report)
        self.assertEqual(report['intake_failed'], 0, report)
        self.assertEqual(self.db.one('SELECT status FROM pipeline_inbox WHERE message_id=?',
                                     (message['id'],))[0], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_tickets WHERE message_id=?',
                                     (message['id'],))[0], 0)
        self.assertEqual(stage_row(self.db, message['id'], 'worker')['status'], 'completed')

    def test_restart_recovers_running_typed_aw_without_retagging(self):
        class Crash(BaseException):
            pass

        class RestartModel(TypedPipelineModel):
            def __init__(self, db, object_id):
                super().__init__(db, object_id)
                self.tag_calls = 0
                self.aw_attempts = 0

            def tag(self, message, index, feedback=None):
                self.tag_calls += 1
                return super().tag(message, index, feedback)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                self.aw_attempts += 1
                if self.aw_attempts == 1:
                    raise Crash('simulated process exit after durable AW claim')
                self.assert_no_saved_path(message['id'])
                self.aw_calls.append(ticket_context.ticket_id)
                return ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': message['id'], 'applicability': 'applies', 'reason': 'Source evidence.'}]},
                    'fake', 'fixture', 'aw prompt', 0)

        model = RestartModel(self.db, self.object_id)
        message = {'id': 'restart-message', 'title': 'Known object', 'body': 'Known object is discussed.'}
        enqueue(self.db, message)
        with self.assertRaises(Crash):
            run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                         taggers=1, reviewers=1, poll_interval=0.001)
        row = self.db.one("SELECT state,claim_token FROM dual_tickets WHERE ticket_type='TAGGER_AW'")
        self.assertEqual(row['state'], 'RUNNING_AW')
        self.assertTrue(row['claim_token'])

        report = run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        self.assertEqual(report['delivered'], 1, report)
        self.assertEqual(model.tag_calls, 1)
        self.assertEqual(model.aw_attempts, 2)
        self.assertEqual(self.db.one("SELECT state FROM dual_tickets WHERE ticket_type='TAGGER_AW'")[0], 'COMMITTED')

    def test_catalog_first_path_runs_router_then_cw_worker_then_aw_and_gate(self):
        class CatalogModel(TypedPipelineModel):
            def __init__(self, db, object_id):
                super().__init__(db, object_id)
                self.calls = []

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                self.calls.append('aw')
                return ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': message['id'], 'applicability': 'applies', 'reason': 'Source evidence.'}]},
                    'fake', 'fixture', 'aw prompt', 0)

            def plan_cw_research(self, request, message, routing, *, local_tool):
                self.calls.append('cw_router')
                return ModelResult({'action': 'new', 'reason': 'Independent catalog review.'},
                                   'fake', 'fixture', 'cw router prompt', 0)

            def review_cw(self, ticket_context, request, message, catalog_context, previous_result=None):
                self.calls.append('cw_worker')
                if not catalog_context.context()['object_index']:
                    raise AssertionError('CW Worker did not receive frozen catalog context')
                return ModelResult({'decision': 'create', 'reason': 'Source supports this component.',
                                    'object_ref': request['object_ref'], 'name': request['name'],
                                    'one_liner': 'A source-described component.',
                                    'scope_hint': 'Component identified in the source.', 'aliases': []},
                                   'fake', 'fixture', 'cw prompt', 0)

        model = CatalogModel(self.db, self.object_id)
        message = {'id': 'catalog-first', 'revision': 1, 'title': 'New component',
                   'body': 'New component is described.'}
        enqueue(self.db, message)
        self.prime_tagger_stage(message, {'tags': [], 'paths': [], 'proposals': [
            {'name': 'New component', 'kind': 'object', 'scope_hint': 'Component in the source.',
             'quote': 'New component', 'why': 'The source describes a distinct component.'}]})

        report = run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        self.assertEqual(report['delivered'], 1, report)
        self.assertEqual(report['intake_completed'], 1, report)
        self.assertEqual(report['reviews'], 0, report)
        self.assertEqual(model.calls, ['cw_router', 'cw_worker', 'aw'])
        states = [(row['ticket_type'], row['state']) for row in self.db.all(
            'SELECT ticket_type,state FROM dual_tickets ORDER BY rowid')]
        self.assertCountEqual(states, [('TAGGER_AW', 'COMMITTED'), ('TAGGER_CW', 'PROVISIONAL_SNAPSHOT')])
        committed = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW'")[0])
        self.assertTrue(committed['model_run_ids']['aw'])
        self.assertEqual(committed['model_run_ids']['cw'][0]['route_model_run_id'],
                         self.db.one("SELECT json_extract(route_json,'$.model_run_id') FROM dual_tickets "
                                     "WHERE ticket_type='TAGGER_CW'")[0])
        self.assertEqual(committed['model_run_ids']['cw'][0]['worker_model_run_id'],
                         self.db.one("SELECT json_extract(result_json,'$.model_run_id') FROM dual_tickets "
                                     "WHERE ticket_type='TAGGER_CW'")[0])

    def test_mixed_typed_path_and_legacy_proposal_keep_separate_review_routes(self):
        model = TypedPipelineModel(self.db, self.object_id)
        message = {'id': 'mixed-message', 'revision': 1, 'title': 'Known object',
                   'body': 'Known object is discussed; industry figures follow.'}
        enqueue(self.db, message)
        self.prime_tagger_stage(message, {'tags': [], 'paths': [model.path], 'proposals': [
            {'name': 'industry', 'kind': 'theme', 'scope_hint': 'business sector', 'quote': 'industry'}]})
        report = run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        self.assertEqual(report['delivered'], 1, report)
        self.assertEqual(report['intake_completed'], 1, report)
        self.assertEqual(report['reviews'], 1, report)
        self.assertEqual(report['review_failed'], 0, report)
        self.assertEqual(len(model.aw_calls), 1)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE ticket_type='TAGGER_AW' AND state='COMMITTED'")[0], 1)
        ticket_rows = [dict(row) for row in self.db.all('SELECT id,kind,status,proposed_name FROM tickets')]
        self.assertEqual(self.db.one("SELECT count(*) FROM tickets WHERE kind='theme' AND status='completed'")[0],
                         1, ticket_rows)
        self.assertEqual(self.db.one("SELECT count(*) FROM tickets WHERE kind='object'")[0], 0)
        route = json.loads(stage_row(self.db, message['id'], 'route')['result_json'])
        self.assertEqual(route['legacy_proposal_keys'][0][1], 'theme')
        self.assertEqual(len(route['typed_paths']), 1)

    def test_router_and_aw_share_one_global_transport_attempt_limit(self):
        class ConcurrentModel(TypedPipelineModel):
            def __init__(self, db, object_id):
                super().__init__(db, object_id)
                self.router_waiting = threading.Event()
                self.aw_waiting = threading.Event()
                self.lock = threading.Lock()
                self.active = 0
                self.peak = 0
                self.entered = set()

            def _attempt(self, role, other_waiting):
                slot = model_attempt_slot.get()
                if slot is None:
                    raise AssertionError('Pipeline did not bind a transport slot')
                waiting = self.router_waiting if role == 'router' else self.aw_waiting
                waiting.set()
                with slot:
                    with self.lock:
                        self.active += 1
                        self.peak = max(self.peak, self.active)
                        self.entered.add(role)
                    try:
                        if not other_waiting.wait(2):
                            raise AssertionError(f'{role} did not overlap its peer pool')
                        time.sleep(0.01)
                    finally:
                        with self.lock:
                            self.active -= 1

            def tag(self, message, index, feedback=None):
                return ModelResult({'tags': [], 'paths': [self.path], 'proposals': [
                    {'name': 'industry', 'kind': 'theme', 'scope_hint': 'business sector',
                     'quote': 'industry'}]}, 'fake', 'fixture', 'tag prompt', 0)

            def plan_proposal(self, proposal, message, context, *, previous_result=None):
                self._attempt('router', self.aw_waiting)
                return super().plan_proposal(proposal, message, context, previous_result=previous_result)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                self.aw_calls.append(ticket_context.ticket_id)
                self._attempt('aw', self.router_waiting)
                return ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': message['id'], 'applicability': 'applies', 'reason': 'Source evidence.'}]},
                    'fake', 'fixture', 'aw prompt', 0)

        model = ConcurrentModel(self.db, self.object_id)
        message = {'id': 'concurrent-message', 'revision': 1, 'title': 'Known object',
                   'body': 'Known object is discussed; industry figures follow.'}
        enqueue(self.db, message)
        self.prime_tagger_stage(message, {'tags': [], 'paths': [model.path], 'proposals': [
            {'name': 'industry', 'kind': 'theme', 'scope_hint': 'business sector', 'quote': 'industry'}]})
        with patch.dict(os.environ, {'LLM_DUAL_MODEL_CONCURRENCY': '1', 'LLM_ROUTER_CONCURRENCY': '4'}):
            report = run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                                  taggers=2, reviewers=2, router_concurrency=4, poll_interval=0.001)

        tickets = [dict(row) for row in self.db.all(
            'SELECT ticket_id,ticket_type,message_id,path_id,request_json,state,result_json FROM dual_tickets')]
        inbox = [dict(row) for row in self.db.all('SELECT message_id,status,error FROM pipeline_inbox')]
        self.assertEqual(report['intake_completed'], 1, (report, tickets, inbox, model.entered, model.peak))
        self.assertEqual(report['reviews'], 1, report)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE state='COMMITTED'")[0], 1)
        self.assertEqual(model.entered, {'router', 'aw'})
        self.assertEqual(model.peak, 1)


if __name__ == '__main__':
    unittest.main()
