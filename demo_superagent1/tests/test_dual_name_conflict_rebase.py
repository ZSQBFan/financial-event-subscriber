"""Offline typed Pipeline regressions for concurrent catalog name conflicts."""
from __future__ import annotations

import json
import tempfile
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.objects import ensure_object, load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.flow import dual_scheduler as dual
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.model import ModelResult
from demo_superagent1.tests.test_durable_pipeline import ObjectFixtureModel
from demo_superagent1.tests.test_dual_scheduler import context
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, approve_article, path, proposed,
)


class NameConflictRebaseTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name, 'source.sqlite')
        self.sink = Path(folder.name, 'sink.sqlite')
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.store = dual.DualTicketStore(self.db)
        self.message = {'id': 'conflict-message', 'title': 'Novel', 'body': 'Novel'}

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            return ensure_object(conn, name)

    def test_self_alias_and_casefold_duplicates_commit_without_rereview(self):
        class RepeatedAliasModel(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                return self.reply({'decision': 'create', 'object_ref': request['object_ref'],
                                   'name': 'Novel', 'one_liner': 'Novel', 'scope_hint': 'Novel',
                                   'aliases': [' novel ', 'NOVEL', 'Növel alias', 'nÖVEL ALIAS',
                                               'Növel alias', 'Straße', 'STRASSE'],
                                   'reason': 'The source establishes a new object.'})

        enqueue(self.db, self.message)
        report = run_pipeline(self.db, RepeatedAliasModel(), partial(sqlite_delivery, self.sink),
                              poll_interval=.001)

        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(json.loads(self.db.one("SELECT aliases_json FROM tags WHERE name='Novel'")[0]),
                         ['Növel alias', 'Straße'])
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_rereviews')[0], 0)
        saved = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='CW'")[0])
        self.assertEqual(saved['cw_output']['aliases'], ['Növel alias', 'Straße'])

    def test_known_casefold_alias_conflict_rebases_for_explicit_revision(self):
        owner_id = self.seed('canonical')
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='canonical'", (json.dumps(['Straße']),))
        calls = []

        class KnownConflictModel(ObjectFixtureModel):
            def review_cw(self, ticket, request, message, context, previous_result=None):
                calls.append(request)
                aliases = ['STRASSE', 'strasse'] if len(calls) == 1 else []
                return self.reply({'decision': 'create', 'object_ref': request['object_ref'],
                                   'name': 'Novel', 'one_liner': 'Novel', 'scope_hint': 'Novel',
                                   'aliases': aliases, 'reason': 'Keep the independently defined object.'})

        enqueue(self.db, self.message)
        report = run_pipeline(self.db, KnownConflictModel(), partial(sqlite_delivery, self.sink),
                              poll_interval=.001)

        self.assertEqual(len(calls), 2, report)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(calls[1]['catalog_conflict_rebase']['previous_output']['aliases'], ['STRASSE'])
        self.assertEqual(self.db.one('SELECT attempts FROM dual_catalog_rereviews')[0], 1)
        objects = {row['name']: row for row in load_object_index(self.db)}
        self.assertEqual(objects['canonical']['id'], owner_id)
        self.assertEqual(objects['Novel']['aliases'], [])
        self.assertEqual(len(objects), 2)

    def _ready_final_gate(self):
        targets = [self.seed(name) for name in ('Affected', 'Unchanged')]
        objects = load_object_index(self.db)
        snapshot = {'snapshot_id': 'snapshot', 'catalog_fingerprint': 'fingerprint',
                    'object_index': objects,
                    'edges': [{'child_id': row['id'], 'parent_id': parent}
                              for row in objects for parent in row['parents']]}
        children = [(context('cw-a', kind='TAGGER_CW'),
                     {'object_ref': targets[0], 'name': 'Affected'}, 'request-a'),
                    (context('cw-b', kind='TAGGER_CW'),
                     {'object_ref': targets[1], 'name': 'Unchanged'}, 'request-b')]
        self.store.enqueue_catalog_batch(context('aw'), children)
        for ticket_id, target in zip(('cw-a', 'cw-b'), targets):
            route = self.store.claim(ticket_id, dual.CW_ROUTER_QUEUE)
            current = self.store.get(ticket_id)
            run_id = record_model(self.db, f"cw-research-route:{current['ticket_type']}:{ticket_id}",
                                  ModelResult({'action': 'new', 'ticket_id': None},
                                              'fake', 'fixture', 'route', 0))
            self.assertTrue(self.store.finish_route(ticket_id, route['claim_token'], {
                'source_ticket_id': ticket_id, 'parent_ticket_id': current['parent_ticket_id'],
                'ticket_type': current['ticket_type'], 'action': 'new', 'ticket_id': None,
                'candidate_ticket_ids': [], 'model_run_id': run_id,
            }))
            worker = self.store.claim(ticket_id, dual.CW_WORKER_QUEUE)
            output = {'decision': 'merge', 'object_ref': current['request']['object_ref'],
                      'target_id': target, 'reason': 'fixture'}
            envelope = {'cw_output': output, 'model_run_id': f'worker-{ticket_id}',
                        'route_model_run_id': run_id, 'catalog_context': snapshot}
            self.assertTrue(self.store.finish_cw(ticket_id, worker['claim_token'], envelope))
        aw = self.store.claim('aw', dual.AW_QUEUE)
        self.assertEqual(aw['claim_from'], 'RESUME_AW')
        self.assertTrue(self.store.finish_aw('aw', aw['claim_token'],
                                             {'decision': 'approve', 'catalog_requests': []}))
        gate = self.store.claim('aw', dual.AW_QUEUE)
        self.assertEqual(gate['claim_from'], 'READY_FOR_FINAL_GATE')
        return gate

    def test_name_conflict_rebases_cw_and_allows_explicit_reuse(self):
        canonical_id = None
        reviews = []
        source_path = self.path

        class ConcurrentCreator(ObjectFixtureModel):
            def plan_cw_research(self, request, message, context, *, local_tool):
                return self.reply({'action': 'new'})

            def review_cw(self, ticket, request, message, context, previous_result=None):
                nonlocal canonical_id
                snapshot = context.context()
                reviews.append(snapshot)
                if len(reviews) == 1:
                    with closing(Database(source_path)) as external, external.transaction(immediate=True) as conn:
                        conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                     ('Canonical', 'object', '[]', 'Canonical', 'Canonical',
                                      'active', 'concurrent-fixture', 'now', None))
                        canonical_id = ensure_object(conn, 'Canonical')
                    return self.reply({'decision': 'create', 'object_ref': request['object_ref'],
                                       'name': 'Canonical', 'one_liner': 'Canonical',
                                       'scope_hint': 'Canonical', 'reason': 'Create from the old snapshot.'})
                return self.reply({'decision': 'reuse', 'object_ref': request['object_ref'],
                                   'object_id': canonical_id,
                                   'reason': 'Rebase onto the newly visible canonical object.'})

        enqueue(self.db, self.message)
        report = run_pipeline(self.db, ConcurrentCreator(), partial(sqlite_delivery, self.sink),
                              poll_interval=0.001)

        self.assertEqual(len(reviews), 2, report)
        self.assertNotIn(canonical_id, {row['id'] for row in reviews[0]['object_index']})
        self.assertIn(canonical_id, {row['id'] for row in reviews[1]['object_index']})
        self.assertNotEqual(reviews[0]['catalog_fingerprint'], reviews[1]['catalog_fingerprint'])
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 1)
        saved = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0])
        self.assertEqual(saved['decision']['tag_name'], 'Canonical')
        self.assertEqual(load_paths(self.db, self.message['id'])[0]['nodes'][0]['object_id'], canonical_id)

    def test_external_alias_conflict_rebases_without_merging_distinct_scope(self):
        source_path = self.path
        reviews = []

        class DistinctScopeModel(ObjectFixtureModel):
            def plan_cw_research(self, request, message, context, *, local_tool):
                return self.reply({'action': 'new'})

            def review_cw(self, ticket, request, message, context, previous_result=None):
                reviews.append(context.context())
                if len(reviews) == 1:
                    with closing(Database(source_path)) as external, external.transaction(immediate=True) as conn:
                        conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                     ('Canonical', 'object', '[]', 'Canonical', 'Canonical',
                                      'active', 'concurrent-fixture', 'now', None))
                        ensure_object(conn, 'Canonical')
                    aliases = ['Canonical']
                else:
                    aliases = []
                return self.reply({'decision': 'create', 'object_ref': request['object_ref'],
                                   'name': 'Independent Scope', 'one_liner': 'Independent Scope',
                                   'scope_hint': 'Independent Scope', 'aliases': aliases,
                                   'reason': 'Keep this separate business scope and remove only the colliding alias.'})

        enqueue(self.db, self.message)
        report = run_pipeline(self.db, DistinctScopeModel(), partial(sqlite_delivery, self.sink),
                              poll_interval=.001)

        self.assertEqual(len(reviews), 2, report)
        self.assertNotEqual(reviews[0]['catalog_fingerprint'], reviews[1]['catalog_fingerprint'])
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        saved = json.loads(self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='CW'")[0])
        self.assertEqual(saved['cw_output']['decision'], 'create')
        self.assertEqual(saved['cw_output']['name'], 'Independent Scope')
        self.assertEqual(saved['cw_output']['aliases'], [])
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 2)

    def test_alias_conflict_exhaustion_rolls_back_final_gate_writes(self):
        reviews = []
        source_path = self.path

        class RepeatedAliasCreator(ObjectFixtureModel):
            def plan_cw_research(self, request, message, context, *, local_tool):
                return self.reply({'action': 'new'})

            def review_cw(self, ticket, request, message, context, previous_result=None):
                snapshot = context.context()
                reviews.append(snapshot)
                number = len(reviews)
                alias = f'Concurrent alias {number}'
                with closing(Database(source_path)) as external, external.transaction(immediate=True) as conn:
                    conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                 (alias, 'object', '[]', alias, alias, 'active', 'concurrent-fixture', 'now', None))
                    ensure_object(conn, alias)
                return self.reply({'decision': 'create', 'object_ref': request['object_ref'],
                                   'name': f'Proposal {number}', 'one_liner': f'Proposal {number}',
                                   'scope_hint': f'Proposal {number}', 'aliases': [alias],
                                   'reason': 'Retain the duplicate alias from the current round.'})

        enqueue(self.db, self.message)
        report = run_pipeline(self.db, RepeatedAliasCreator(), partial(sqlite_delivery, self.sink),
                              poll_interval=0.001)

        self.assertEqual(len(reviews), 3, report)
        self.assertNotEqual(reviews[0]['catalog_fingerprint'], reviews[1]['catalog_fingerprint'])
        self.assertNotEqual(reviews[1]['catalog_fingerprint'], reviews[2]['catalog_fingerprint'])
        attempts = self.db.one('SELECT attempts FROM dual_catalog_rereviews')[0]
        self.assertEqual(attempts, 2)
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (1, 0), report)
        self.assertEqual(load_paths(self.db, self.message['id']), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_delivery')[0], 0)
        names = {row['name'] for row in load_object_index(self.db)}
        self.assertEqual(names, {'Concurrent alias 1', 'Concurrent alias 2', 'Concurrent alias 3'})

    def test_sibling_alias_collision_requeues_only_later_cw(self):
        gate = self._ready_final_gate()
        first, second = self.store.catalog_dependencies(gate['ticket_id'])
        first_result = dict(first['result'])
        second_result = dict(second['result'])
        first_result['cw_output'] = {'decision': 'create', 'object_ref': 'new:first',
                                     'name': 'Sibling object', 'one_liner': 'Sibling object',
                                     'scope_hint': 'Sibling object', 'aliases': []}
        second_result['cw_output'] = {'decision': 'create', 'object_ref': 'new:second',
                                      'name': 'Independent object', 'one_liner': 'Independent object',
                                      'scope_hint': 'Independent object', 'aliases': ['Sibling object']}
        with self.db.transaction(immediate=True) as conn:
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                         (json.dumps(first_result), first['ticket_id']))
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                          (json.dumps(second_result), second['ticket_id']))

        immutable = (second['request'], second['request_fingerprint'])
        self.assertTrue(self.store.requeue_catalog_name_conflict(gate['ticket_id'], gate['claim_token']))
        self.assertEqual(self.store.get(first['ticket_id'])['state'], 'PROVISIONAL_SNAPSHOT')
        self.assertEqual(self.store.get(second['ticket_id'])['state'], 'READY')
        self.assertEqual(self.store.get(gate['ticket_id'])['state'], 'WAITING_CATALOG')
        self.assertEqual(self.db.one('SELECT attempts FROM dual_catalog_rereviews WHERE ticket_id=?',
                                      (gate['ticket_id'],))[0], 1)
        with closing(Database(self.path)) as reopened:
            recovered = dual.DualTicketStore(reopened).get(second['ticket_id'])
            self.assertEqual((recovered['request'], recovered['request_fingerprint']), immutable)
            self.assertEqual(recovered['continuation']['catalog_conflict_rebase']['previous_output'],
                             second_result['cw_output'])
            self.assertEqual(recovered['continuation']['catalog_conflict_rebase']['sibling_outputs'],
                             [{'ticket_id': first['ticket_id'], 'cw_output': first_result['cw_output']}])

    def test_sibling_reviewer_receives_conflict_outputs_and_can_revise_alias(self):
        calls = []
        source = {'id': 'siblings', 'title': 'First Second', 'body': 'First Second'}

        def review(ticket, request, message, tools):
            calls.append((ticket.ticket_id, request))
            output = {'decision': 'create', 'object_ref': request['object_ref'],
                      'name': request['name'], 'one_liner': request['name'],
                      'scope_hint': request['name'], 'reason': 'Distinct explicitly named objects.'}
            if request['name'] == 'Second':
                feedback = request.get('catalog_conflict_rebase')
                if feedback is None:
                    output['aliases'] = ['First']
                else:
                    self.assertEqual(feedback['reason'], 'created object name or alias conflicts')
                    self.assertEqual(feedback['previous_output']['aliases'], ['First'])
                    self.assertEqual(feedback['sibling_outputs'][0]['cw_output']['name'], 'First')
            return output

        def article_review(ticket, message, article_context):
            output = approve_article(message)
            dependency = article_context['provisional_catalog_snapshot']['dependencies'][0]
            output['path_review'] = [{'path_id': ticket.path_id, 'position': 0, 'action': 'new',
                                      'ref': dependency['request']['object_ref'],
                                      'source': message['id'], 'quote': 'First',
                                      'reason': 'The source explicitly identifies the First prefix.'}]
            return output

        class AttachingModel(TypedPathsAcceptanceModel):
            def plan_cw_research(self, request, message, routing, *, local_tool):
                self.catalog_routes.append((request, message, routing))
                candidates = routing['attach_candidate_ids']
                payload = ({'action': 'attach', 'ticket_id': candidates[0]}
                           if request['name'] == 'Second' else {'action': 'new'})
                return ModelResult(payload, 'fake', self.model, 'fixture route', 0)

        model = AttachingModel({'siblings': [path(proposed('First'), proposed('Second'))]},
                                cw=review, aw=article_review)
        enqueue(self.db, source)
        report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)

        failures = [dict(row) for row in self.db.all("SELECT result_json FROM dual_tickets WHERE state='FAILED'")]
        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), failures)
        self.assertCountEqual([request['name'] for _, request in calls[:2]], ['First', 'Second'])
        self.assertEqual(calls[2][1]['name'], 'Second')
        self.assertEqual([ticket_id for ticket_id, request in calls if request['name'] == 'Second'],
                         [calls[2][0], calls[2][0]])
        self.assertEqual(len(model.catalog_routes), 3)
        self.assertEqual(len(model.article_reviews), 2)
        self.assertEqual(self.db.one('SELECT attempts FROM dual_catalog_rereviews')[0], 1)
        self.assertEqual(json.loads(self.db.one("SELECT aliases_json FROM tags WHERE name='Second'")[0]), [])
        later = self.store.get(calls[2][0])
        self.assertEqual(later['route']['action'], 'attach')
        self.assertEqual(later['route']['ticket_id'],
                         next(ticket_id for ticket_id, request in calls if request['name'] == 'First'))
        self.assertNotIn('catalog_conflict_rebase', later['request'])
        self.assertEqual(later['request'], next(request for _, request in calls if request['name'] == 'Second'))
        route_role = self.db.one('SELECT role FROM model_runs WHERE id=?',
                                 (later['route']['model_run_id'],))['role']
        self.assertEqual(route_role, f"cw-research-route:{later['ticket_type']}:{later['ticket_id']}")

    def test_sibling_paths_attach_then_explicitly_reuse_committed_object(self):
        calls = []
        message = {'id': 'two-paths', 'title': 'First Second', 'body': 'First Second'}

        def review(ticket, request, source, tools):
            calls.append((ticket.ticket_id, request['name']))
            if request.get('catalog_conflict_rebase'):
                canonical = next(row for row in tools.context()['object_index'] if row['name'] == 'Canonical')
                return {'decision': 'reuse', 'object_ref': request['object_ref'],
                        'object_id': canonical['id'], 'reason': 'Explicitly reuse the matching formal object.'}
            return {'decision': 'create', 'object_ref': request['object_ref'], 'name': 'Canonical',
                    'one_liner': 'Canonical', 'scope_hint': 'Canonical', 'reason': 'Initial stale proposal.'}

        class AttachingModel(TypedPathsAcceptanceModel):
            def plan_cw_research(self, request, source, routing, *, local_tool):
                self.catalog_routes.append((request, source, routing))
                candidates = routing['attach_candidate_ids']
                output = ({'action': 'attach', 'ticket_id': candidates[0]}
                          if request['name'] == 'Second' else {'action': 'new'})
                return ModelResult(output, 'fake', self.model, 'fixture route', 0)

        model = AttachingModel({'two-paths': [path(proposed('First')), path(proposed('Second'))]}, cw=review)
        enqueue(self.db, message)
        report = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink), poll_interval=.001)

        self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
        self.assertCountEqual([name for _, name in calls], ['First', 'Second', 'Second'], calls)
        later_ids = [ticket_id for ticket_id, name in calls if name == 'Second']
        self.assertEqual(later_ids, [later_ids[0], later_ids[0]])
        later = self.store.get(later_ids[0])
        self.assertEqual(later['result']['cw_output']['decision'], 'reuse')
        self.assertEqual(later['route']['action'], 'attach')
        initial_second_request = next(request for _, request, _ in model.catalog_reviews
                                      if request['name'] == 'Second')
        self.assertEqual(later['request'], initial_second_request)
        role = self.db.one('SELECT role FROM model_runs WHERE id=?', (later['route']['model_run_id'],))['role']
        self.assertEqual(role, f"cw-research-route:{later['ticket_type']}:{later['ticket_id']}")
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 1)
        self.assertEqual(len(load_paths(self.db, message['id'])), 2)
        self.assertEqual(len(model.catalog_routes), 3)
        self.assertEqual(len(model.article_reviews), 3)

    def test_attached_path_waits_for_its_earlier_research_target_to_commit(self):
        for action in ('attach', 'group'):
            with self.subTest(action=action):
                first_aw = f'{action}-first-aw'
                first_cw = f'{action}-first-cw'
                second_aw = f'{action}-second-aw'
                second_cw = f'{action}-second-cw'
                message_id = f'{action}-message'
                for aw_id, cw_id, path_id in ((first_aw, first_cw, 'first'), (second_aw, second_cw, 'second')):
                    self.store.enqueue_catalog_first(
                        context(aw_id, message_id=message_id, path_id=path_id),
                        context(cw_id, kind='TAGGER_CW', message_id=message_id, path_id=path_id),
                        {'name': path_id}, cw_id)
                    # Explicit batch preflight routes all tickets before any
                    # Worker runs; article ownership still gates Worker claims.
                    claim = self.store.claim(cw_id, dual.CW_ROUTER_QUEUE, defer_cw_workers=True)
                    ticket = self.store.get(cw_id)
                    route_action = 'new' if cw_id == first_cw else action
                    target = None if route_action == 'new' else first_cw
                    run_id = record_model(self.db, f"cw-research-route:{ticket['ticket_type']}:{cw_id}",
                                          ModelResult({'action': route_action, 'ticket_id': target},
                                                      'fake', 'fixture', 'route', 0))
                    route = {'source_ticket_id': cw_id, 'parent_ticket_id': None,
                             'ticket_type': ticket['ticket_type'], 'action': route_action,
                             'ticket_id': target, 'candidate_ticket_ids': [first_cw] if target else [],
                             'model_run_id': run_id}
                    self.assertTrue(self.store.finish_route(cw_id, claim['claim_token'], route))

                self.assertIsNone(self.store.claim(second_cw, dual.CW_WORKER_QUEUE))
                self.assertNotIn(second_aw, [row['ticket_id'] for row in self.store.ready(dual.AW_QUEUE)])
                self.assertIsNone(self.store.claim(second_aw, dual.AW_QUEUE))

                first = self.store.claim(first_cw, dual.CW_WORKER_QUEUE)
                self.store.finish_cw(first_cw, first['claim_token'], {'cw_output': {'decision': 'create'}})
                claim = self.store.claim(first_aw, dual.AW_QUEUE)
                self.store.finish_aw(first_aw, claim['claim_token'], {'decision': 'approve'})
                gate = self.store.claim(first_aw, dual.AW_QUEUE)
                self.store.finish_final_gate(first_aw, gate['claim_token'], committed=True)
                second = self.store.claim(second_cw, dual.CW_WORKER_QUEUE)
                self.assertIsNotNone(second)
                self.store.finish_cw(second_cw, second['claim_token'], {'cw_output': {'decision': 'create'}})
                self.assertIsNotNone(self.store.claim(second_aw, dual.AW_QUEUE))


if __name__ == '__main__':
    unittest.main()
