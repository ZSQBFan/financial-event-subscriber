from __future__ import annotations

import io
import json
import sqlite3
import threading
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1 import pipeline
from demo_superagent1.flow import intake, scheduler
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import coordinator_lock, enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.citation_fixture import fixture_citation
from demo_superagent1.tests.paths_acceptance_fixture import approve_article, existing, path
from demo_superagent1.tests.test_chain_acceptance import ConfirmingModel, result
from demo_superagent1.objects import apply_placement, ensure_object


class Interrupted(BaseException):
    pass


class ObjectFixtureModel(ModelAdapter):
    def __init__(self):
        super().__init__(taxonomy='hierarchical')

    def tag(self, message, index, feedback=None):
        result = super().tag(message, index, feedback)
        if not result.payload['tags']:
            name = message['title']
            result.payload['proposals'] = [{'name': name, 'quote': name, 'scope_hint': name}]
        return result

    def review_aw(self, ticket, message, context, previous_result=None):
        return self.reply(approve_article(message))

    def review_cw(self, ticket, request, message, context, previous_result=None):
        name = request['name']
        return self.reply(dict(decision='create', object_ref=request['object_ref'], name=name,
                               one_liner=name, scope_hint=name,
                               reason='The source identifies a distinct object.'))

    def plan_proposal(self, *args, **kwargs):
        raise AssertionError('object work must not enter the legacy Router')

    def review(self, *args, **kwargs):
        raise AssertionError('object work must not enter the legacy Worker')

    def reply(self, payload):
        return ModelResult(payload, 'fake', self.model, 'durable fixture', 0)


class DurablePipelineTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.path = folder / 'source.sqlite'
        self.sink = folder / 'sink.sqlite'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.first = {'id': 'first', 'title': 'Novel', 'body': 'Novel'}
        self.second = {'id': 'second', 'title': 'Novel', 'body': 'Novel'}

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            return ensure_object(conn, name)

    def queue_ready(self, *messages):
        """Produce real AW/FinalGate handoffs; stop only the outbox sender."""
        for message in messages:
            enqueue(self.db, message)
        with patch.object(scheduler.Pipeline, '_schedule_delivery', return_value=False):
            report = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivery_attempts']), (0, 0), report)
        for message in messages:
            self.assertEqual(tuple(self.db.one('''SELECT h.status,d.status FROM handoffs h
                JOIN handoff_delivery d ON d.event_id=h.event_id WHERE h.message_id=?''', (message['id'],))),
                             ('ready', 'queued'))

    def seed_ready_pair(self):
        self.seed('Seed')
        self.queue_ready(*({'id': mid, 'title': 'Seed'} for mid in ('ready-first', 'ready-second')))

    def test_running_router_does_not_hold_up_ready_delivery(self):
        self.seed_ready_pair()
        enqueue(self.db, self.first)
        routing = threading.Event()
        delivered = threading.Event()

        class Router(ObjectFixtureModel):
            def plan_cw_research(self, request, message, context, *, local_tool):
                routing.set()
                if not delivered.wait(2):
                    raise AssertionError('second ready delivery waited for the Router response')
                return super().plan_cw_research(request, message, context, local_tool=local_tool)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                if not routing.wait(2):
                    raise AssertionError('Router did not start')
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        stats = run_pipeline(self.db, Router(), deliver, poll_interval=0.01)
        self.assertEqual((stats['delivered'], stats['dual_ticket_failed_rows']), (3, 0), stats)
        self.assertEqual(self.db.one("SELECT state FROM dual_tickets WHERE worker_role='CW'")[0],
                         'PROVISIONAL_SNAPSHOT')

    def test_batch_drains_router_before_review_and_keeps_tagger_running(self):
        target = self.seed('Canonical scope')
        for message in (self.first, {**self.second, 'title': 'Other', 'body': 'Other'}):
            enqueue(self.db, message)
        router_started = threading.Event()
        later_tagging = threading.Event()
        path = self.path
        outer = self

        class Model(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second':
                    if not router_started.wait(5):
                        raise AssertionError('first Router did not start')
                    later_tagging.set()
                return super().tag(message, index, feedback)

            def plan_cw_research(self, request, message, context, *, local_tool):
                if message['id'] == 'first':
                    router_started.set()
                    if not later_tagging.wait(5):
                        raise AssertionError('Tagger was idle while Router waited')
                    return self.reply({'action': 'new'})
                candidate, = context['group_candidate_ids']
                return self.reply({'action': 'group', 'ticket_id': candidate})

            def review_cw(self, ticket, request, message, context, previous_result=None):
                with Database.review_reader(path) as reader:
                    outer.assertEqual(reader.one("SELECT count(*) FROM pipeline_inbox WHERE status='completed'")[0], 2)
                    outer.assertEqual(reader.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW' "
                                                 "AND route_json IS NOT NULL")[0], 2)
                return self.reply(dict(decision='merge', object_ref=request['object_ref'], target_id=target,
                                       reason='The source refers to the canonical object.'))

        result = run_pipeline(self.db, Model(), partial(sqlite_delivery, self.sink),
                              taggers=1, reviewers=2, batch_ordered=True, poll_interval=0.01)
        rows = self.db.all("SELECT ticket_id,route_json,result_json FROM dual_tickets WHERE worker_role='CW' ORDER BY rowid")
        self.assertEqual(result['delivered'], 2, [dict(row) for row in rows])
        self.assertTrue(router_started.is_set() and later_tagging.is_set())
        self.assertEqual(result['dual_ticket_failed_rows'], 0)
        head, member = rows
        route = json.loads(member['route_json'])
        self.assertEqual((route['action'], route['ticket_id']), ('group', head['ticket_id']))

    def test_watch_waits_for_all_proposals_before_reviewing_message(self):
        message = {**self.first, 'body': 'Novel and Other'}
        self.seed_ready_pair()
        identities = {name: self.seed(f'Canonical {name}') for name in ('Novel', 'Other')}
        enqueue(self.db, message)
        second_route = threading.Event()
        delivered = threading.Event()
        outer = self
        path = self.path

        class Model(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'].append({'name': 'Other', 'quote': 'Other', 'scope_hint': 'Other'})
                return result

            def plan_cw_research(self, request, message, context, *, local_tool):
                if request['name'] == 'Other':
                    second_route.set()
                    if not delivered.wait(5):
                        raise AssertionError('coordinator did not advance delivery')
                return super().plan_cw_research(request, message, context, local_tool=local_tool)

            def review_cw(self, ticket, request, message, context, previous_result=None):
                return self.reply(dict(decision='merge', object_ref=request['object_ref'],
                                       target_id=identities[request['name']], reason='Resolve to its scoped object.'))

            def review_aw(self, ticket, message, context, previous_result=None):
                with Database.review_reader(path) as reader:
                    outer.assertEqual(reader.one("SELECT status FROM pipeline_inbox WHERE message_id='first'")[0],
                                      'completed')
                dependency, = context['provisional_catalog_snapshot']['dependencies']
                outer.assertEqual(dependency['request']['path_id'], ticket.path_id)
                outer.assertEqual(dependency['request']['name'], context['path']['nodes'][0]['name'])
                return super().review_aw(ticket, message, context, previous_result)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                outer.assertTrue(second_route.wait(5))
            if payload['message_id'] == 'ready-second':
                with Database.review_reader(path) as reader:
                    outer.assertIsNone(reader.one("SELECT 1 FROM handoffs WHERE message_id='first' AND status='ready'"))
                delivered.set()
            return receipt

        result = run_pipeline(self.db, Model(), deliver, taggers=1, reviewers=1, poll_interval=0.01)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE message_id='first' "
                                     "AND worker_role='AW' AND state='COMMITTED'")[0], 2, result)
        self.assertEqual(result['delivered'], 3)
        self.assertCountEqual([row['nodes'][0]['quote'] for row in load_paths(self.db, 'first')], ['Novel', 'Other'])

    def test_retag_allows_coordinator_to_start_another_delivery(self):
        self.seed_ready_pair()
        enqueue(self.db, self.first)
        retagging = threading.Event()
        delivered = threading.Event()
        path = self.path

        class Retagger(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if not any(node['name'] == 'Novel' for node in index):
                    with closing(Database(path)) as db, db.transaction(immediate=True) as conn:
                        conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                     ('Novel', 'object', '[]', 'Novel', 'Novel', 'active', 'fixture', 'now', None))
                        ensure_object(conn, 'Novel')
                else:
                    retagging.set()
                    if not delivered.wait(2):
                        raise AssertionError('retag blocked the next delivery')
                return super().tag(message, index, feedback)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                retagging.wait(2)
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        stats = run_pipeline(self.db, Retagger(), deliver, taggers=1, poll_interval=0.01)
        self.assertEqual(stats['delivered'], 3)
        self.assertTrue(retagging.is_set())
        self.assertEqual(tuple(self.db.one("SELECT ticket_type,state FROM dual_tickets WHERE message_id='first'")),
                         ('TAGGER_AW', 'COMMITTED'))
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)

    def test_worker_re_review_allows_coordinator_to_start_another_delivery(self):
        self.seed_ready_pair()
        target = self.seed('Canonical')
        review_calls = []
        rereviewing, delivered = threading.Event(), threading.Event()
        source = self.path

        class Reviewer(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                review_calls.append(context.context())
                if len(review_calls) == 1:
                    # Invalidate a dependency while the model is in flight,
                    # without replacing the coordinator's real commit logic.
                    with DatabaseConnection(source) as external, external.transaction(immediate=True) as conn:
                        conn.execute("UPDATE tags SET scope_hint='Changed canonical scope' WHERE name='Canonical'")
                else:
                    rereviewing.set()
                    if not delivered.wait(2):
                        raise AssertionError('CW re-review blocked the next delivery')
                return self.reply(dict(decision='merge', object_ref=request['object_ref'], target_id=target,
                                       reason='Current evidence identifies the canonical definition.'))

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                rereviewing.wait(2)
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        enqueue(self.db, self.first)
        stats = run_pipeline(self.db, Reviewer(), deliver, reviewers=2, poll_interval=.001)
        self.assertEqual(len(review_calls), 2, (stats, [dict(row) for row in self.db.all(
            "SELECT state,result_json FROM dual_tickets WHERE message_id='first'")]))
        self.assertTrue(rereviewing.is_set())
        self.assertNotEqual(review_calls[0]['catalog_fingerprint'], review_calls[1]['catalog_fingerprint'])
        self.assertEqual(stats['delivered'], 3)

    def test_unrelated_catalog_change_keeps_previous_worker_decision(self):
        self.seed('Unchanged object')
        outer = self
        decisions = []

        class Model(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                review = super().review_cw(ticket, request, message, context, previous_result)
                decisions.append(review.payload)
                if len(decisions) == 1:
                    outer.add_catalog_object_while_running('Unrelated addition')
                return review

        enqueue(self.db, self.first)
        report = run_pipeline(self.db, Model(), partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual(len(decisions), 1, report)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        saved = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertEqual(saved['cw_outputs'], decisions)
        self.assertEqual(tuple(self.db.one('SELECT tag_name,quote FROM message_tags')), ('Novel', 'Novel'))

    def add_catalog_object_while_running(self, name, parents=()):
        with DatabaseConnection(self.path) as external, external.transaction(immediate=True) as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            identity = ensure_object(conn, name)
            if parents:
                apply_placement(conn, identity, {'parent_ids': list(parents)}, 'fixture')
            return identity

    def test_catalog_addition_checks_every_parent_path_and_existing_target(self):
        root = self.seed('Shared root')
        other = self.seed('Separate root')
        left = self.seed('Left branch')
        right = self.seed('Right branch')
        target = self.seed('Existing target')
        with self.db.transaction() as conn:
            for child, parents in ((left, [root]), (right, [other, root]), (target, [left])):
                apply_placement(conn, child, {'parent_ids': parents}, 'fixture')

        contexts = []
        outer = self

        class Model(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                contexts.append(context.context())
                if len(contexts) == 1:
                    outer.add_catalog_object_while_running('New descendant', [right])
                return self.reply(dict(decision='merge', object_ref=request['object_ref'], target_id=target,
                                       reason='Confirm equivalent scope against every affected root.'))

        enqueue(self.db, self.first)
        report = run_pipeline(self.db, Model(), partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual(len(contexts), 2, report)
        self.assertNotIn('New descendant', {row['name'] for row in contexts[0]['object_index']})
        self.assertIn('New descendant', {row['name'] for row in contexts[1]['object_index']})
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(load_paths(self.db, 'first')[0]['nodes'][0]['object_id'], target)

    def test_tagger_http_slot_released_for_tool_wait_while_window_stays_full(self):
        tool_started = threading.Event()
        second_http_finished = threading.Event()
        served = []
        self.seed('Seed')
        for mid in ('first', 'second', 'third'):
            enqueue(self.db, {'id': mid, 'title': 'Seed'})

        class Tagger(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second' and not tool_started.wait(3):
                    raise AssertionError('first Tagger did not enter the tool')
                result = live.request('Tag', {'id': message['id']}, [tool], local_tool=local_tool, stage='tagger')
                if result.error:
                    raise AssertionError(result.error)
                return super().tag(message, index, feedback)

        tool = {'type': 'function', 'function': {'name': 'directory', 'description': 'test tool',
                                                 'parameters': {'type': 'object'}}}
        live = ModelAdapter('live', model='fixture', api='openai-responses', base_url='https://model.example.test')

        def local_tool(name, args):
            tool_started.set()
            if not second_http_finished.wait(3):
                raise AssertionError('the second Tagger could not acquire the HTTP slot during the tool wait')
            return {}

        def send(url, key, body, **options):
            mid = json.loads(body['input'][0]['content'].split('\n', 1)[1])['id']
            served.append(mid)
            if mid == 'first' and len(body['input']) == 1:
                return ({'output': [{'type': 'function_call', 'name': 'directory', 'call_id': 'call-1',
                                     'arguments': '{}'}]}, None, None)
            if mid == 'second':
                second_http_finished.set()
            return ({'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': '{}'}]}]}, None, None)

        with patch.dict('os.environ', {'LLM_API_KEY': 'fixture-key'}), patch.object(live, '_request_once', side_effect=send):
            stats = run_pipeline(self.db, Tagger(), partial(sqlite_delivery, self.sink), taggers=1)
        self.assertTrue(tool_started.is_set())
        self.assertEqual(stats['intake_window'], 2)
        self.assertEqual(stats['peak_intake_jobs'], 2)
        self.assertEqual(stats['delivered'], 3)
        self.assertLess(served.index('second'), len(served) - 1 - served[::-1].index('first'))

    def test_continuation_uses_original_aw_and_cw_result_after_restart(self):
        identity = self.seed('Novel')
        paths = {'first': [path(existing(identity, 'Novel'))]}
        continuations = []

        class Model(ConfirmingModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                if previous_result is not None:
                    continuations.append((ticket.ticket_id, previous_result.payload, context))
                    if len(continuations) == 1:
                        raise Interrupted
                return super().review_aw(ticket, message, context, previous_result)

        model = Model(paths, needs_child=lambda *_: True)
        deliver = partial(sqlite_delivery, self.sink)
        enqueue(self.db, self.first)
        with self.assertRaises(Interrupted):
            run_pipeline(self.db, model, deliver, poll_interval=.001)
        before = self.db.one("SELECT ticket_id,state,continuation_json FROM dual_tickets WHERE worker_role='AW'")
        self.assertEqual(before['state'], 'RUNNING_AW')
        self.assertEqual(load_paths(self.db, 'first'), [])
        checkpoint = json.loads(before['continuation_json'])
        self.assertTrue(checkpoint['previous_aw_model_run_id'])
        self.reopen_source()
        with patch.object(model, 'tag', wraps=model.tag) as tagger, \
                patch.object(model, 'review_cw', wraps=model.review_cw) as cw:
            report = run_pipeline(self.db, model, deliver, poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        tagger.assert_not_called()
        cw.assert_not_called()
        self.assertEqual(len(continuations), 2)
        self.assertEqual(continuations[0], continuations[1])
        aw = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertEqual(aw['model_run_ids']['aw'][0], checkpoint['previous_aw_model_run_id'])
        self.assertEqual(len(aw['model_run_ids']['aw']), 2)
        self.assertEqual(len(aw['model_run_ids']['cw']), 1)

    def test_continuation_malformed_json_and_nested_fields_fail_closed(self):
        for name, invalid, expected, expected_aw_runs in (
            ('json', result(error='invalid model JSON: missing comma'), 'missing comma', 4),
            ('field', result({'decision': 'approve', 'message_assessments': [
                {'message_id': 'first', 'applicability': 'applies', 'reason': None}]}),
             '/message_assessments/0/reason', 3),
        ):
            with self.subTest(name=name), closing(Database(self.path.with_name(f'{name}.sqlite'))) as db:
                with db.transaction() as conn:
                    conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                 ('Novel', 'object', '[]', 'Novel', 'Novel', 'active', 'fixture', 'now', None))
                    identity = ensure_object(conn, 'Novel')

                class Model(ConfirmingModel):
                    def review_aw(self, ticket, message, context, previous_result=None):
                        if previous_result is not None:
                            return invalid
                        return super().review_aw(ticket, message, context, previous_result)

                model = Model({'first': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True)
                enqueue(db, self.first)
                report = run_pipeline(db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)
                self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (1, 0), report)
                aw = db.one("SELECT state,result_json FROM dual_tickets WHERE worker_role='AW'")
                self.assertEqual(aw['state'], 'FAILED')
                self.assertIn(expected, json.loads(aw['result_json'])['error'])
                self.assertEqual(db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'dual-aw:%'")[0],
                                 expected_aw_runs)
                self.assertEqual(db.one("SELECT state FROM dual_tickets WHERE worker_role='CW'")[0],
                                 'PROVISIONAL_SNAPSHOT')
                self.assertEqual(load_paths(db, 'first'), [])

    def test_continuation_transport_budget_does_not_fall_back_to_unscoped_aw(self):
        identity = self.seed('Novel')
        calls = []
        live = ModelAdapter('live', model='fixture', api='openai-responses', base_url='https://model.example.test/v1')

        class Model(ConfirmingModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                calls.append((ticket.ticket_id, previous_result is not None))
                if previous_result is not None:
                    return live.request('Resume AW', {'message': message, 'context': context}, stage='worker')
                return super().review_aw(ticket, message, context, previous_result)

        class InterruptedResponse(io.BytesIO):
            headers = {'Content-Type': 'text/event-stream'}

        event = {'type': 'response.failed', 'response': {'status': 'failed', 'error': {
            'code': 'upstream_stream_incomplete', 'message': 'continuation transport interrupted'}}}
        stream = f'data: {json.dumps(event)}\n\n'.encode()
        enqueue(self.db, self.first)
        model = Model({'first': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True)
        with patch.dict('os.environ', {'LLM_API_KEY': 'fixture-key'}), \
                patch('urllib.request.urlopen', side_effect=lambda *a, **k: InterruptedResponse(stream)) as http:
            report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual(http.call_count, 4)
        self.assertEqual([continued for _, continued in calls], [False, True])
        self.assertEqual(len({tid for tid, _ in calls}), 1)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (1, 0), report)
        self.assertEqual(load_paths(self.db, 'first'), [])

    def test_continuation_rejects_catalog_writes_and_retains_original_draft_in_audit(self):
        identity = self.seed('Novel')
        illegal = {'decision': 'approve', 'placement': {'parent_ids': [identity]}}
        continuations = []

        class Model(ConfirmingModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                if previous_result is not None:
                    continuations.append((previous_result.payload, context))
                    return result(illegal)
                return super().review_aw(ticket, message, context, previous_result)

        enqueue(self.db, self.first)
        model = Model({'first': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True)
        report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (1, 0), report)
        self.assertEqual(len(continuations), 2)
        (original, scoped), = continuations[:1]
        self.assertNotIn('placement', original)
        self.assertNotIn('full_tag_index', scoped)
        request, = original['catalog_requests']
        self.assertEqual(request['quote'], 'Novel')
        for _, repair_context in continuations[1:]:
            self.assertEqual(repair_context['repair_mode'], 'aw_validation')
            self.assertIn('/placement', repair_context['validation_feedback'])
        failed = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertIn('/placement', failed['error'])
        runs = [json.loads(row['response_json'])['payload'] for row in self.db.all(
            "SELECT response_json FROM model_runs WHERE role LIKE 'dual-aw:%' ORDER BY rowid")]
        self.assertEqual(runs, [original, illegal, illegal])
        latest = self.db.one("SELECT response_json,error FROM model_runs WHERE role LIKE 'dual-aw:%' "
                             "ORDER BY rowid DESC LIMIT 1")
        self.assertTrue(json.loads(latest['response_json'])['validation_failure']['repeated'])
        self.assertIn('/placement', latest['error'])
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 0)
        self.assertEqual(load_paths(self.db, 'first'), [])

    def test_same_name_creation_requires_explicit_merge(self):
        identity = self.seed('Canonical')

        class Model(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                if message['id'] == 'first':
                    draft = super().review_cw(ticket, request, message, context, previous_result)
                    draft.payload['name'] = 'Canonical'
                    return draft
                return self.reply(dict(decision='merge', object_ref=request['object_ref'], target_id=identity,
                                       reason='Explicitly resolve the source name to the canonical object.'))

        model = Model()
        deliver = partial(sqlite_delivery, self.sink)
        enqueue(self.db, self.first)
        before = run_pipeline(self.db, model, deliver, poll_interval=.001)
        self.assertEqual((before['dual_ticket_failed_rows'], before['delivered']), (1, 0), before)
        failed = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertIn('created object name or alias conflicts with', failed['error'])
        self.assertIn('Canonical', failed['error'])
        self.assertEqual(load_paths(self.db, 'first'), [])
        enqueue(self.db, self.second)
        after = run_pipeline(self.db, model, deliver, poll_interval=.001)
        self.assertEqual(after['delivered'], 1, after)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 1)
        saved = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE state='COMMITTED'")[0])
        self.assertEqual(saved['decision']['change'], 'merge_to_existing')
        self.assertEqual(load_paths(self.db, 'second')[0]['nodes'][0]['object_id'], identity)

    def test_cw_external_citations_are_rejected_without_publishing(self):
        citation = fixture_citation('novel', 'Novel')
        for case, supplied in (('valid-quote', citation), ('invalid-quote', {**citation, 'quote': None})):
            with self.subTest(case=case), closing(Database(self.path.with_name(f'{case}.sqlite'))) as db:
                class Model(ObjectFixtureModel):
                    def review_cw(self, ticket, request, message, context, previous_result=None, *, validation_feedback=None):
                        if previous_result is not None and '/external_citations' not in validation_feedback:
                            raise AssertionError('missing CW repair feedback')
                        draft = super().review_cw(ticket, request, message, context, previous_result)
                        draft.payload['external_citations'] = [supplied]
                        return draft

                enqueue(db, self.first)
                sink = self.sink.with_name(f'{case}-sink.sqlite')
                with patch.object(scheduler, 'sqlite_delivery', wraps=sqlite_delivery) as deliver:
                    report = run_pipeline(db, Model(), partial(deliver, sink), poll_interval=.001)
                deliver.assert_not_called()
                self.assertEqual((report['dual_ticket_failed_rows'], report['delivery_attempts'], report['delivered']),
                                 (2, 0, 0), report)
                aw, = db.all("SELECT state,result_json FROM dual_tickets WHERE worker_role='AW'")
                self.assertEqual(aw['state'], 'FAILED')
                error = json.loads(aw['result_json'])['error']
                self.assertIn('DualWorkerContractError: /external_citations: Field is not allowed here.', error)
                cw, = db.all("SELECT ticket_id,state FROM dual_tickets WHERE worker_role='CW'")
                self.assertEqual(cw['state'], 'FAILED')
                self.assertFalse(db.all("SELECT id FROM model_runs WHERE role LIKE 'dual-aw:%'"))
                audits = db.all('SELECT response_json FROM model_runs WHERE role=?',
                                (f"dual-cw-worker:{cw['ticket_id']}",))
                self.assertEqual(len(audits), 2)
                for audit in audits:
                    self.assertEqual(json.loads(audit['response_json'])['payload']['external_citations'], [supplied])
                self.assertIsNone(db.one("SELECT 1 FROM dual_tickets WHERE state='COMMITTED'"))
                for table in ('object_nodes', 'message_tag_paths', 'message_tags', 'external_citations',
                              'handoffs', 'handoff_delivery'):
                    self.assertIsNone(db.one(f'SELECT 1 FROM {table}'), table)
                self.assertFalse(sink.exists())

    def test_resumed_aw_reuses_prior_cw_research_when_adding_a_second_request(self):
        identity = self.seed('Novel')
        alternate = self.seed('Alternative canonical')
        traces = []
        aw_contexts = []

        class Model(ConfirmingModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                aw_contexts.append((context, previous_result))
                resumed = context.get('provisional_catalog_snapshot')
                if resumed is not None and len(resumed['dependencies']) == 1:
                    prior = resumed['dependencies'][0]['request']
                    return result({**approve_article(message), 'catalog_requests': [
                        {**prior, 'object_ref': 'new:second-research', 'target_ref': alternate}]})
                return super().review_aw(ticket, message, context, previous_result)

        def router(request, message, context, tool):
            candidates = context['attach_candidate_ids']
            return result({'action': 'attach', 'ticket_id': candidates[0]} if candidates else {'action': 'new'})

        def cw(ticket, request, message, context):
            trace = context.invoke('get_cw_related_message_chain', {'ticket_id': ticket.ticket_id})
            traces.append(trace)
            return ConfirmingModel.reuse(ticket, request, message, context)

        enqueue(self.db, self.first)
        model = Model({'first': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True, router=router, cw=cw)
        report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(len(aw_contexts), 3)
        self.assertIsNone(aw_contexts[0][1])
        first, = aw_contexts[1][0]['provisional_catalog_snapshot']['dependencies']
        both = aw_contexts[2][0]['provisional_catalog_snapshot']['dependencies']
        self.assertEqual(both[0], first)
        self.assertEqual(len(both), 2)
        self.assertEqual(len(traces[0]['tickets']), 1)
        self.assertEqual({row['ticket_id'] for row in traces[1]['tickets']}, {row['ticket_id'] for row in both})
        self.assertEqual([row['quote'] for row in traces[1]['tickets']], ['Novel', 'Novel'])
        self.assertEqual(self.db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'dual-cw-worker:%'")[0], 2)
        self.assertEqual(load_paths(self.db, 'first')[0]['nodes'][0]['object_id'], identity)

    def test_related_cw_evidence_is_read_only_after_persisted_route_is_bound(self):
        identity = self.seed('Novel')
        target = None
        observed = []
        source = self.path

        def router(request, message, context, tool):
            if message['id'] == 'first':
                return result({'action': 'new'})
            preview, = tool('search_cw_tickets', {'queries': [target]})['matches'][target]
            self.assertEqual(preview['ticket_id'], target)
            self.assertNotIn('message', preview)
            return result({'action': 'group', 'ticket_id': target})

        def cw(ticket, request, message, context):
            if message['id'] == 'second':
                with Database.review_reader(source) as reader:
                    row = reader.one('SELECT route_json FROM dual_tickets WHERE ticket_id=?', (ticket.ticket_id,))
                    route = json.loads(row['route_json'])
                    self.assertEqual((route['action'], route['ticket_id']), ('group', target))
                    self.assertIsNotNone(reader.one('SELECT id FROM model_runs WHERE id=?', (route['model_run_id'],)))
                prior = context.invoke('get_cw_ticket_evidence', {'ticket_id': target})
                observed.append(prior)
                self.assertEqual((prior['message']['id'], prior['quote']), ('first', 'Novel'))
                unrelated = context.invoke('get_cw_ticket_evidence', {'ticket_id': ticket.parent_ticket_id})
                self.assertIn('error', unrelated)
            return ConfirmingModel.reuse(ticket, request, message, context)

        paths = {row['id']: [path(existing(identity, 'Novel'))] for row in (self.first, self.second)}
        model = ConfirmingModel(paths, needs_child=lambda *_: True, router=router, cw=cw)
        deliver = partial(sqlite_delivery, self.sink)
        enqueue(self.db, self.first)
        self.assertEqual(run_pipeline(self.db, model, deliver, poll_interval=.001)['delivered'], 1)
        target = self.db.one("SELECT ticket_id FROM dual_tickets WHERE worker_role='CW'")[0]
        enqueue(self.db, self.second)
        report = run_pipeline(self.db, model, deliver, poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(len(observed), 1)
        self.assertNotEqual(load_paths(self.db, 'first')[0]['path_id'], load_paths(self.db, 'second')[0]['path_id'])

    def test_catalog_continuation_reports_parent_edges_without_rewriting_tag_history(self):
        identity = self.seed('Novel')
        parent = self.seed('Parent')
        snapshots = []
        deliver = partial(sqlite_delivery, self.sink)
        enqueue(self.db, self.first)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver, poll_interval=.001)['delivered'], 1)
        before = load_paths(self.db, 'first')
        initial_event = self.db.one("SELECT payload_json FROM handoffs WHERE message_id='first'")[0]

        class Model(ConfirmingModel):
            def confirm(self, ticket, message, context):
                if 'provisional_catalog_snapshot' in context:
                    return approve_article(message)
                return {**approve_article(message), 'catalog_requests': [dict(
                    operation='add_parent', object_ref=identity, parent_ref=parent, message_id=message['id'],
                    path_id=ticket.path_id, source=message['id'], quote='Novel', reason='Review the parent edge.')]}

        def cw(ticket, request, message, context):
            snapshots.append(context.context())
            return dict(decision='reuse', object_ref=identity, object_id=identity, reason='Place the existing object.',
                        placement={'parent_ids': [parent]}, edge_reviews=[dict(
                            child_id='target', parent_id=parent, reason='The parent scope covers the child taxonomy.',
                            relation_type='composition', fully_covered=True, exclusion_conflict=False)])

        model = Model({'second': [path(existing(identity, 'Novel'))]}, needs_child=lambda *_: True, cw=cw)
        enqueue(self.db, self.second)
        report = run_pipeline(self.db, model, deliver, poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1),
                         (report, [row[0] for row in self.db.all("SELECT result_json FROM dual_tickets WHERE state='FAILED'")]))
        snapshot, = snapshots
        self.assertEqual(snapshot['edges'], [])
        self.assertEqual(tuple(self.db.one('SELECT parent_id,child_id FROM object_edges')), (parent, identity))
        self.assertEqual(load_paths(self.db, 'first'), before)
        self.assertEqual(self.db.one("SELECT payload_json FROM handoffs WHERE message_id='first'")[0], initial_event)
        self.assertEqual([row['message_id'] for row in self.db.all('SELECT message_id FROM message_tags ORDER BY rowid')],
                         ['first', 'second'])

    def test_restart_uses_only_a_matching_continuation_checkpoint(self):
        for changed in (False, True):
            with self.subTest(changed=changed), closing(Database(self.path.with_name(f'checkpoint-{changed}.sqlite'))) as db:
                with db.transaction() as conn:
                    conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                 ('Canonical', 'object', '[]', 'Canonical', 'Canonical', 'active', 'fixture', 'now', None))
                    identity = ensure_object(conn, 'Canonical')

                class Model(ObjectFixtureModel):
                    def review_cw(self, ticket, request, message, context, previous_result=None):
                        return self.reply(dict(decision='merge', object_ref=request['object_ref'], target_id=identity,
                                               reason='Resolve to the canonical object.'))

                model = Model()
                deliver = partial(sqlite_delivery, self.sink.with_name(f'checkpoint-{changed}-sink.sqlite'))
                enqueue(db, self.first)
                with patch.object(ReviewCoordinator, 'commit_dual_review', side_effect=Interrupted):
                    with self.assertRaises(Interrupted):
                        run_pipeline(db, model, deliver, poll_interval=.001)
                self.assertEqual(db.one("SELECT state FROM dual_tickets WHERE worker_role='AW'")[0], 'RUNNING_FINAL_GATE')
                self.assertEqual(load_paths(db, 'first'), [])
                if changed:
                    with db.transaction() as conn:
                        conn.execute("UPDATE tags SET scope_hint='Changed while stopped' WHERE name='Canonical'")
                with closing(Database(Path(db.path))) as reopened, \
                        patch.object(model, 'review_cw', wraps=model.review_cw) as cw:
                    report = run_pipeline(reopened, model, deliver, poll_interval=.001)
                    self.assertEqual(cw.call_count, int(changed), report)
                    self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
                    self.assertEqual(len(load_paths(reopened, 'first')), 1)

    def test_new_group_member_during_review_keeps_separate_evidence(self):
        started = threading.Event()
        delivery_started = threading.Event()
        second_tagging = threading.Event()
        second_routing = threading.Event()
        second_route_committed = threading.Event()
        received = []
        failure = []
        outer = self

        identity = self.seed('Novel')
        paths = {row['id']: [path(existing(identity, row['title']))] for row in (self.first, self.second)}

        class Reviewer(ConfirmingModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second':
                    outer.assertTrue(started.is_set())
                    outer.assertTrue(delivery_started.wait(5))
                    second_tagging.set()
                return super().tag(message, index, feedback)

            def plan_cw_research(self, request, message, routing, *, local_tool):
                if message['id'] == 'second':
                    outer.assertTrue(second_tagging.is_set())
                    second_routing.set()
                    target, = routing['group_candidate_ids']
                    return result({'action': 'group', 'ticket_id': target})
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

            def review_aw(self, ticket, message, context, previous_result=None):
                if 'provisional_catalog_snapshot' in context:
                    deps = context['provisional_catalog_snapshot']['dependencies']
                    ids = tuple(row['request']['message_id'] for row in deps)
                    received.append(ids)
                    outer.assertEqual(ids, (message['id'],))
                    outer.assertTrue(all(row['request']['path_id'] == ticket.path_id for row in deps))
                    if message['id'] == 'first':
                        started.set()
                        outer.assertTrue(second_route_committed.wait(5))
                return super().review_aw(ticket, message, context, previous_result)

        persist_route = DualTicketStore.finish_route

        def mark_route_committed(store, tid, *args, **kwargs):
            recorded = persist_route(store, tid, *args, **kwargs)
            if recorded and store.get(tid)['message_id'] == 'second':
                second_route_committed.set()
            return recorded

        def producer():
            try:
                outer.assertTrue(started.wait(5))
                with DatabaseConnection(self.path) as producer_db:
                    enqueue(producer_db, self.second)
            except Exception as exc:
                failure.append(exc)

        self.seed('Seed')
        self.queue_ready({'id': 'ready', 'title': 'Seed', 'body': 'Seed'})

        def deliver(payload):
            if payload['message_id'] == 'ready':
                self.assertTrue(started.wait(5))
                delivery_started.set()
                self.assertTrue(second_routing.wait(5))
            return sqlite_delivery(self.sink, payload)

        enqueue(self.db, self.first)
        worker = threading.Thread(target=producer)
        worker.start()
        try:
            with patch.object(DualTicketStore, 'finish_route', mark_route_committed):
                outcome = run_pipeline(self.db, Reviewer(paths, needs_child=lambda *_: True), deliver, poll_interval=.01)
        finally:
            worker.join(6)
        self.assertEqual(failure, [])
        # Appending a successor and its empty research group does not change
        # the running head's evidence or research. Keep both verdicts separate.
        self.assertEqual(received, [('first',), ('second',)])
        self.assertEqual(outcome['dual_ticket_failed_rows'], 0)
        head, member = self.db.all("SELECT ticket_id,parent_ticket_id,route_json FROM dual_tickets "
                                   "WHERE worker_role='CW' ORDER BY rowid")
        self.assertNotEqual(head['parent_ticket_id'], member['parent_ticket_id'])
        route = json.loads(member['route_json'])
        self.assertEqual((route['action'], route['ticket_id']), ('group', head['ticket_id']))
        self.assertEqual((outcome['delivery_attempts'], outcome['delivered']), (3, 3))
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 3)

    def test_batch_ordered_preserves_evidence_and_leaves_later_arrivals_queued(self):
        identity = self.seed('Novel')
        paths = {row['id']: [path(existing(identity, row['title']))] for row in (self.first, self.second)}

        def router(request, message, routing, tool):
            candidates = routing['group_candidate_ids']
            return (result({'action': 'group', 'ticket_id': candidates[0]}) if candidates
                    else result({'action': 'new'}))

        model = ConfirmingModel(paths, needs_child=lambda *_: True, router=router)
        with DatabaseConnection(self.path.with_name('batch.sqlite')) as batch:
            with batch.transaction() as conn:
                conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                             tuple(self.db.one("SELECT * FROM tags WHERE name='Novel'")))
                self.assertEqual(ensure_object(conn, 'Novel'), identity)
            for message in (self.first, self.second):
                enqueue(batch, message)
            report = run_pipeline(batch, model, partial(sqlite_delivery, self.sink.with_name('batch-sink.sqlite')),
                                  taggers=1, reviewers=1, batch_ordered=True)
            self.assertEqual(report['delivered'], 2, report)
            expected = [tuple(row) for row in batch.all(
                'SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]

        later = {'id': 'later', 'title': 'Other', 'body': 'Other'}
        source = self.path

        class LateArrival(ConfirmingModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    with DatabaseConnection(source) as producer:
                        enqueue(producer, later)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        deliver = partial(sqlite_delivery, self.sink)
        report = run_pipeline(self.db, LateArrival(paths, needs_child=lambda *_: True, router=router), deliver,
                              taggers=1, reviewers=1, batch_ordered=True)
        actual = [tuple(row) for row in self.db.all('SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]
        self.assertEqual(actual, expected)
        self.assertEqual((report['intake_completed'], report['dual_ticket_failed_rows'], report['delivered']), (2, 0, 2))
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' AND state='COMMITTED'")[0], 2)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW' "
                                     "AND json_extract(route_json,'$.action')='group'")[0], 1)
        self.assertEqual(self.db.one("SELECT status FROM pipeline_inbox WHERE message_id='later'")[0], 'queued')
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver, batch_ordered=True)['delivered'], 1)

    def test_lost_receipt_replays_send_but_consumes_once(self):
        self.assertTrue(enqueue(self.db, self.first)['inserted'])
        self.assertFalse(enqueue(self.db, self.first)['inserted'])
        delivery = partial(sqlite_delivery, self.sink)
        attempts = []

        def lose_receipt(payload):
            receipt = delivery(payload)
            attempts.append(receipt)
            if len(attempts) == 1:
                raise TimeoutError('simulated lost receipt')
            return receipt

        result = run_pipeline(self.db, ObjectFixtureModel(), lose_receipt)
        self.assertEqual([receipt['duplicate'] for receipt in attempts], [False, True])
        self.assertEqual(result['delivery_attempts'], 2)
        self.assertEqual(result['duplicate_receipts'], 1)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), delivery)['delivery_attempts'], 0)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' AND state='COMMITTED'")[0], 1)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 1)

    def test_restart_from_running_intake_keeps_tagger_checkpoint(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        model = ObjectFixtureModel()
        with patch.object(scheduler.Pipeline, '_finish_intake', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, model, deliver)
        self.assertEqual(self.db.one('SELECT status FROM pipeline_inbox')[0], 'running')
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'tagger')['status'], 'completed')
        self.reopen_source()
        with patch.object(model, 'tag', side_effect=AssertionError('already checkpointed')):
            self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 1)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('completed', 2))
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE ticket_type='TAGGER_CW'")[0], 1)
        self.assertEqual([row['nodes'][0]['quote'] for row in load_paths(self.db, 'first')], ['Novel'])

    def test_restart_finishes_route_checkpoint_for_existing_tags(self):
        self.seed('Novel')
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = intake.set_stage

        def stop_after_route(db, mid, stage, status, **kwargs):
            original(db, mid, stage, status, **kwargs)
            if stage == 'route' and status == 'completed':
                raise Interrupted

        with patch.object(intake, 'set_stage', side_effect=stop_after_route):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.reopen_source()
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'worker')['status'], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM session_archives')[0], 1)

    def test_outbox_rechecks_ready_projection_before_sending(self):
        self.seed('Novel')
        self.queue_ready(self.first)
        pipeline.set_stage(self.db, 'first', 'route', 'failed')
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery') as deliver:
            result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            deliver.assert_not_called()
        self.assertEqual(result['delivery_attempts'], 0)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'revoked')

    def test_invalid_tagger_response_does_not_block_next_message(self):
        class BadFirst(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    return ModelResult({'tags': [], 'proposals': [
                        {'name': '', 'quote': 'not in source', 'scope_hint': 'Novel'},
                    ]}, 'fake', 'fixture', 'tag', 0)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        outcome = run_pipeline(self.db, BadFirst(), partial(sqlite_delivery, self.sink))
        self.assertEqual((outcome['intake_failed'], outcome['intake_completed'], outcome['delivered']), (1, 1, 1))
        self.assertEqual(self.db.one("SELECT status FROM messages WHERE id='first'")[0], 'needs_review')

    def test_restart_reclaims_running_review(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with patch.object(ObjectFixtureModel, 'review_aw', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        before = self.db.one("SELECT ticket_id,state,claim_token FROM dual_tickets WHERE worker_role='AW'")
        self.assertEqual(before['state'], 'RUNNING_AW')
        self.assertTrue(before['claim_token'])
        self.reopen_source()
        model = ObjectFixtureModel()
        with patch.object(model, 'plan_cw_research', side_effect=AssertionError('duplicate Router attempt')) as router, \
                patch.object(model, 'review_aw', wraps=model.review_aw) as aw:
            report = run_pipeline(self.db, model, deliver)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1))
        router.assert_not_called()
        aw.assert_called_once()
        after = self.db.one("SELECT ticket_id,state,claim_token FROM dual_tickets WHERE worker_role='AW'")
        self.assertEqual(tuple(after), (before['ticket_id'], 'COMMITTED', None))

    def test_exhausted_review_preserves_other_approved_path_but_blocks_partial_delivery(self):
        class MixedReview(ObjectFixtureModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                if context['path']['nodes'][0]['name'] == 'Rival':
                    return ModelAdapter('live').request('Review', {}, stage='worker')
                return super().review_aw(ticket, message, context, previous_result)

        model = MixedReview()
        for name in ('Novel', 'Rival', 'Independent'):
            self.seed(name)
        message = {'id': 'mixed', 'title': 'Novel Rival', 'body': 'Novel Rival'}
        enqueue(self.db, message)
        enqueue(self.db, {'id': 'independent', 'title': 'Independent'})
        seen = []

        def deliver(payload):
            seen.append(payload)
            return sqlite_delivery(self.sink, payload)

        class InterruptedResponse(io.BytesIO):
            headers = {'Content-Type': 'text/event-stream'}

        event = {'type': 'response.failed', 'response': {'status': 'failed', 'error': {
            'code': 'upstream_stream_incomplete', 'message': 'link dropped',
        }}}
        stream = f'data: {json.dumps(event)}\n\n'.encode()
        with patch.dict('os.environ', {'LLM_API': 'openai-responses', 'LLM_MODEL': 'fixture',
                                       'LLM_BASE_URL': 'https://model.example.test/v1', 'LLM_API_KEY': 'fixture-key'}), \
                patch('urllib.request.urlopen', side_effect=lambda *args, **kwargs: InterruptedResponse(stream)) as http:
            result = run_pipeline(self.db, model, deliver, reviewers=1, multiplier=1)
        self.assertEqual(http.call_count, 4)
        self.assertEqual((result['dual_ticket_failed_rows'], result['delivered']), (1, 1), result)
        failed = self.db.one("SELECT state,result_json,request_json FROM dual_tickets WHERE state='FAILED'")
        self.assertIn('link dropped', json.loads(failed['result_json'])['error'])
        self.assertEqual(json.loads(failed['request_json'])['path']['nodes'][0]['name'], 'Rival')
        self.assertEqual(pipeline.stage_row(self.db, 'mixed', 'worker')['status'], 'failed')
        self.assertEqual([path['nodes'][0]['name'] for path in load_paths(self.db, 'mixed')], ['Novel'])
        self.assertEqual([payload['message_id'] for payload in seen], ['independent'])
        self.assertEqual([tag['tag_name'] for tag in seen[0]['tags']], ['Independent'])
        self.assertEqual(seen[0]['unresolved'], [])
        self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 0)

    def test_restart_refreshes_old_waiting_messages_without_retrying_failed_tickets(self):
        class CandidateReview(ObjectFixtureModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                if context['path']['nodes'][0]['name'] == 'Rival':
                    return result(error='upstream disconnected')
                return super().review_aw(ticket, message, context, previous_result)

        model = CandidateReview()
        self.seed('Novel')
        self.seed('Rival')
        enqueue(self.db, {'id': 'with-tag', 'title': 'Novel Rival', 'body': 'Novel Rival'})
        enqueue(self.db, {'id': 'no-tag', 'title': 'Rival', 'body': 'Rival'})
        with patch.object(scheduler.Pipeline, '_refresh_handoffs', return_value=False):
            report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (2, 0), report)
        self.assertEqual([row['nodes'][0]['name'] for row in load_paths(self.db, 'with-tag')], ['Novel'])
        with self.db.transaction() as conn:
            conn.execute("UPDATE messages SET status='waiting_review'")
            conn.execute('DELETE FROM handoff_refresh_queue')  # Old code already consumed these events.
        self.assertEqual([row[0] for row in self.db.all('SELECT status FROM messages')], ['waiting_review'] * 2)
        self.reopen_source()
        with patch.object(model, 'review_aw', side_effect=AssertionError('terminal ticket reopened')) as aw:
            report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink))
        aw.assert_not_called()
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (2, 0))
        statuses = dict(self.db.all('SELECT id,status FROM messages'))
        self.assertEqual(statuses, {'with-tag': 'needs_review', 'no-tag': 'needs_review'})
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 0)

    def test_delivery_retry_limit_and_explicit_resume(self):
        enqueue(self.db, self.first)
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery', side_effect=TimeoutError('offline')) as deliver:
            first = run_pipeline(self.db, ObjectFixtureModel(), deliver, delivery_limit=2)
            self.assertEqual((first['delivery_attempts'], first['delivery_failed']), (2, 1))
            replay = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            self.assertEqual(replay['delivery_attempts'], 0)
        recovered = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink), retry_failed=True)
        self.assertEqual((recovered['delivery_attempts'], recovered['delivered']), (1, 1))

    def test_restart_refreshes_handoff_after_review_commit(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = scheduler.refresh_worker_handoff

        def interrupt_after_commit(db, mid):
            if db.one("SELECT 1 FROM dual_tickets WHERE worker_role='AW' AND state='COMMITTED'"):
                raise Interrupted
            return original(db, mid)

        with patch.object(scheduler, 'refresh_worker_handoff', side_effect=interrupt_after_commit):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' AND state='COMMITTED'")[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0], 0)
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual((result['reviews'], result['delivered']), (0, 1))
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_refresh_queue')[0], 0)

    def test_restart_after_sink_commit_keeps_one_consumer_record(self):
        enqueue(self.db, self.first)

        def interrupt_after_send(payload):
            sqlite_delivery(self.sink, payload)
            raise Interrupted

        with self.assertRaises(Interrupted):
            run_pipeline(self.db, ObjectFixtureModel(), interrupt_after_send)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'running')
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink))
        self.assertEqual((result['delivered'], result['duplicate_receipts']), (1, 1))
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM handoff_delivery')), ('delivered', 2))
        with closing(sqlite3.connect(self.sink)) as sink:
            self.assertEqual(sink.execute('SELECT count(*) FROM consumed_handoffs').fetchone()[0], 1)

    def test_lock_and_transaction_rollback_preserve_inbox(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with coordinator_lock(self.path), self.assertRaisesRegex(ValueError, 'another scheduler'):
            run_pipeline(self.db, ObjectFixtureModel(), deliver)
        with self.assertRaisesRegex(ValueError, 'immutable message conflict'):
            enqueue(self.db, {**self.first, 'body': 'changed'})
        with self.assertRaisesRegex(ValueError, 'body must be a string'):
            enqueue(self.db, {**self.second, 'body': None})
        with self.assertRaises(Interrupted), self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='running'")
            raise Interrupted
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('queued', 0))
        self.assertFalse(self.db.conn.in_transaction)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)

    def test_watch_processes_more_batches_than_worker_window(self):
        stop = threading.Event()
        batches = 8
        self.seed('Novel')
        messages = [{**self.first, 'id': f'watch-{i}'} for i in range(batches)]
        for message in messages[:2]:
            enqueue(self.db, message)
        delivery = partial(sqlite_delivery, self.sink)
        delivered = []
        aw_claims = []
        source = self.path

        class WatchModel(ObjectFixtureModel):
            def review_aw(self, ticket, message, context, previous_result=None):
                with Database.review_reader(source) as reader:
                    aw_claims.append(reader.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' "
                                                "AND claim_token IS NOT NULL")[0])
                return super().review_aw(ticket, message, context, previous_result)

        def replenish(payload):
            receipt = delivery(payload)
            delivered.append(payload['message_id'])
            with DatabaseConnection(self.path) as feeder:
                if len(delivered) + 2 <= batches:
                    enqueue(feeder, messages[len(delivered) + 1])
            if len(delivered) == batches:
                stop.set()
            return receipt

        # Timer is a watchdog for liveness, not a synchronization or speed assertion.
        timer = threading.Timer(5, stop.set)
        timer.start()
        try:
            report = run_pipeline(self.db, WatchModel(), replenish, taggers=2, reviewers=2, watch=True, stop=stop)
        finally:
            timer.cancel()
        run_pipeline(self.db, ObjectFixtureModel(), delivery)
        self.assertEqual(len(delivered), batches)
        self.assertEqual(len(set(delivered)), batches)
        self.assertLessEqual(report['peak_intake_jobs'], 4)
        self.assertEqual(len(aw_claims), batches)
        self.assertLessEqual(max(aw_claims), 4)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='AW' AND state='COMMITTED'")[0], batches)
        self.assertEqual(self.db.one("SELECT count(*) FROM pipeline_inbox WHERE status='completed'")[0], batches)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], batches)

    def reopen_source(self):
        self.db.close()
        self.db = Database(self.path)
        self.addCleanup(self.db.close)


class DatabaseConnection:
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        self.db = Database(self.path)
        return self.db

    def __exit__(self, *exc):
        self.db.close()
