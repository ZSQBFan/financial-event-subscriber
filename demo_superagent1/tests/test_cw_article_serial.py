import tempfile
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow import dual_scheduler as scheduler
from demo_superagent1.flow.dual_worker import AW_CONTEXT_POLICY, CW_CONTEXT_POLICY, TicketContext
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.model import ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import TypedPathsAcceptanceModel, path, proposed


class ArticleSerialBarrierTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.store = scheduler.DualTicketStore(self.db)

    def tearDown(self):
        self.db.close()

    def context(self, ticket_id, message_id='m', path_id='p'):
        return TicketContext(ticket_id, 'TAGGER_CW', None, message_id, path_id, 'snap', 'fingerprint',
                             CW_CONTEXT_POLICY, 'tagger', 'CW')

    def aw_context(self, ticket_id, message_id='m', path_id='p'):
        return TicketContext(ticket_id, 'TAGGER_AW', None, message_id, path_id, 'snap', 'fingerprint',
                             AW_CONTEXT_POLICY, 'tagger', 'AW')

    def route(self, ticket_id):
        run_id = record_model(self.db, f'cw-research-route:TAGGER_CW:{ticket_id}',
                              ModelResult({'action': 'new', 'ticket_id': None}, 'fake', 'fixture',
                                          'fixture', 0))
        return {'action': 'new', 'ticket_id': None, 'model_run_id': run_id,
                'source_ticket_id': ticket_id, 'parent_ticket_id': None,
                'ticket_type': 'TAGGER_CW', 'candidate_ticket_ids': []}

    def test_later_article_path_waits_until_previous_aw_commits(self):
        aw1, cw1 = self.store.enqueue_catalog_first(
            self.aw_context('aw1', path_id='p1'), self.context('cw1', path_id='p1'),
            {'name': 'first'}, 'first')
        aw2, cw2 = self.store.enqueue_catalog_first(
            self.aw_context('aw2', path_id='p2'), self.context('cw2', path_id='p2'),
            {'name': 'second'}, 'second')
        first_router = self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE)
        self.assertIsNotNone(first_router)
        self.assertTrue(self.store.finish_route('cw1', first_router['claim_token'], self.route('cw1')))
        self.assertIsNone(self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE))
        first_worker = self.store.claim('cw1', scheduler.CW_WORKER_QUEUE)
        self.assertTrue(self.store.finish_cw('cw1', first_worker['claim_token'], {'snapshot_id': 'p1'}))
        first_aw = self.store.claim('aw1', scheduler.AW_QUEUE)
        self.assertIsNotNone(first_aw)
        self.assertTrue(self.store.finish_aw('aw1', first_aw['claim_token'], {'decision': 'approve'}))
        gate = self.store.claim('aw1', scheduler.AW_QUEUE)
        self.assertEqual(gate['state'], 'RUNNING_FINAL_GATE')
        self.assertTrue(self.store.finish_final_gate('aw1', gate['claim_token'], committed=True,
                                                     result={'status': 'committed'}))
        self.assertEqual(self.store.get('aw1')['barrier_held'], 0)
        second_router = self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE)
        self.assertIsNotNone(second_router)

    def test_batch_router_preflight_keeps_all_routes_eligible(self):
        self.store.enqueue_catalog_batch(self.aw_context('aw1', path_id='p1'), [
            (self.context('cw1', path_id='p1'), {'name': 'first'}, 'first')])
        self.store.enqueue_catalog_batch(self.aw_context('aw2', path_id='p2'), [
            (self.context('cw2', path_id='p2'), {'name': 'second'}, 'second')])
        self.assertIsNotNone(self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE,
                                              defer_cw_workers=True))
        self.assertIsNotNone(self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE,
                                              defer_cw_workers=True))

    def test_different_articles_remain_parallel(self):
        for mid, path in [('m1', 'p1'), ('m2', 'p1')]:
            self.store.enqueue_catalog_first(self.aw_context('aw-' + mid, mid, path),
                                             self.context('cw-' + mid, mid, path),
                                             {'name': mid}, mid)
        self.assertIsNotNone(self.store.claim('cw-m1', scheduler.CW_ROUTER_QUEUE))
        self.assertIsNotNone(self.store.claim('cw-m2', scheduler.CW_ROUTER_QUEUE))

    def test_later_path_only_aw_cannot_take_the_article_barrier(self):
        self.store.enqueue_catalog_first(self.aw_context('aw1', path_id='p1'),
            self.context('cw1', path_id='p1'), {'name': 'first'}, 'first')
        self.store.enqueue(self.aw_context('aw2', path_id='p2'))
        self.assertNotIn('aw2', [row['ticket_id'] for row in self.store.ready(scheduler.AW_QUEUE)])
        self.assertIsNone(self.store.claim('aw2', scheduler.AW_QUEUE))
        self.assertIsNotNone(self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE))

    def test_existing_later_owner_can_finish_after_an_earlier_failure_is_reopened(self):
        self.store.enqueue_catalog_first(self.aw_context('earlier', path_id='p1'),
            self.context('cw1', path_id='p1'), {'name': 'first'}, 'first')
        self.store.enqueue_catalog_first(self.aw_context('owner', path_id='p2'),
            self.context('cw2', path_id='p2'), {'name': 'second'}, 'second')
        # Represent a persisted owner from before the article-order gate, or
        # an earlier failed path reopened while a later AW is parked.
        self.db.conn.execute("UPDATE dual_tickets SET barrier_held=1 WHERE ticket_id='owner'")
        self.db.conn.commit()
        self.store.recover()
        self.assertIsNone(self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE))
        self.assertIsNotNone(self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE))

    def test_retrying_failed_aw_does_not_displace_existing_later_owner(self):
        self.store.enqueue(self.aw_context('earlier', path_id='p1'))
        self.store.enqueue(self.aw_context('later', path_id='p2'))

        earlier = self.store.claim('earlier', scheduler.AW_QUEUE)
        self.assertIsNotNone(earlier)
        self.assertTrue(self.store.fail('earlier', earlier['claim_token'], 'fixture failure'))
        self.assertEqual(self.store.get('earlier')['barrier_held'], 0)

        later = self.store.claim('later', scheduler.AW_QUEUE)
        self.assertIsNotNone(later)
        self.assertEqual(later['state'], 'RUNNING_AW')
        self.assertEqual(self.store.get('later')['barrier_held'], 1)

        # Older databases may have left this flag set on a failed owner.
        with self.db.conn:
            self.db.conn.execute("UPDATE dual_tickets SET barrier_held=1 WHERE ticket_id='earlier'")
        self.assertEqual(self.store.recover(retry_failed=True), 2)

        ready = [row['ticket_id'] for row in self.store.ready(scheduler.AW_QUEUE)]
        self.assertEqual(ready, ['later'])
        self.assertIsNotNone(self.store.claim('later', scheduler.AW_QUEUE))
        self.assertIsNone(self.store.claim('earlier', scheduler.AW_QUEUE))

    def test_failed_final_gate_releases_article_owner(self):
        self.store.enqueue(self.aw_context('aw'))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertTrue(self.store.finish_aw('aw', aw['claim_token'], {'decision': 'approve'}))
        gate = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertTrue(self.store.finish_final_gate('aw', gate['claim_token'], committed=False))
        record = self.store.get('aw')
        self.assertEqual((record['state'], record['barrier_held']), ('FAILED', 0))

    def test_failed_aw_child_cw_releases_parked_article_owner(self):
        self.store.enqueue(self.aw_context('aw'))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        child = TicketContext('child', 'AW_CHILD_CW', 'aw', 'm', 'p', 'snap', 'fingerprint',
                              CW_CONTEXT_POLICY, 'aw', 'CW')
        self.store.park_aw('aw', aw['claim_token'], [(child, {'name': 'child'}, 'child')], {})
        parked = self.store.get('aw')
        self.assertEqual((parked['state'], parked['barrier_held']), ('WAITING_CATALOG', 1))
        router = self.store.claim('child', scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(self.store.fail('child', router['claim_token'], 'fixture failure'))
        record = self.store.get('aw')
        self.assertEqual((record['state'], record['barrier_held']), ('FAILED', 0))
        self.assertEqual(record['result']['failed_catalog_ticket_id'], 'child')

    def test_failed_predecessor_releases_the_next_path(self):
        self.store.enqueue_catalog_first(self.aw_context('aw1', path_id='p1'),
            self.context('cw1', path_id='p1'), {'name': 'first'}, 'first')
        self.store.enqueue_catalog_first(self.aw_context('aw2', path_id='p2'),
            self.context('cw2', path_id='p2'), {'name': 'second'}, 'second')
        claim = self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(self.store.fail('cw1', claim['claim_token'], 'fixture failure'))
        self.assertEqual(self.store.get('aw1')['state'], 'FAILED')
        self.assertIsNotNone(self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE))


class ArticleSerialPipelineTests(unittest.TestCase):
    def test_later_path_first_review_reads_committed_catalog_and_bound_source(self):
        self.assert_later_path_fresh(batch_ordered=False)

    def test_batch_preflight_later_worker_reads_committed_catalog_and_bound_source(self):
        self.assert_later_path_fresh(batch_ordered=True)

    def assert_later_path_fresh(self, *, batch_ordered):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder, 'source.sqlite')
            sink = Path(folder, 'sink.sqlite')
            with closing(Database(source)) as db:
                calls = []
                message = {'id': 'two-paths', 'title': 'First Second', 'body': 'First Second'}

                def review(ticket, request, incoming, tools):
                    calls.append(request['name'])
                    if request['name'] == 'First':
                        return {'decision': 'create', 'object_ref': request['object_ref'], 'name': 'Canonical',
                                'one_liner': 'Canonical', 'scope_hint': 'Canonical', 'reason': 'New object.'}
                    canonical, = tools.context()['object_index']
                    self.assertEqual(canonical['name'], 'Canonical')
                    with Database.review_reader(source) as reader:
                        previous_aw = reader.one("SELECT state FROM dual_tickets WHERE worker_role='AW' ORDER BY rowid")
                        self.assertEqual(previous_aw['state'], 'COMMITTED')
                        self.assertEqual(len(load_paths(reader, incoming['id'])), 1)
                    prior_id = model.catalog_reviews[0][0].ticket_id
                    evidence = tools.invoke('get_cw_ticket_evidence', {'ticket_id': prior_id})
                    self.assertNotIn('error', evidence, evidence)
                    self.assertEqual(evidence['quote'], 'First')
                    self.assertEqual(evidence['message']['body'], message['body'])
                    return {'decision': 'reuse', 'object_ref': request['object_ref'],
                            'object_id': canonical['id'], 'reason': 'Reuse the committed object.'}

                class AttachingModel(TypedPathsAcceptanceModel):
                    def plan_cw_research(self, request, incoming, routing, *, local_tool):
                        self.catalog_routes.append((request, incoming, routing))
                        if request['name'] == 'Second':
                            target, = routing['attach_candidate_ids']
                            output = {'action': 'attach', 'ticket_id': target}
                        else:
                            output = {'action': 'new'}
                        return ModelResult(output, 'fake', self.model, 'fixture route', 0)

                model = AttachingModel({'two-paths': [path(proposed('First')), path(proposed('Second'))]},
                                       cw=review)
                enqueue(db, message)
                report = run_pipeline(db, model, partial(sqlite_delivery, sink), poll_interval=.001,
                                      batch_ordered=batch_ordered)
                self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
                self.assertEqual(calls, ['First', 'Second'])
                self.assertEqual(len(model.catalog_routes), 2)
                self.assertEqual(db.one('SELECT count(*) FROM dual_catalog_rereviews')[0], 0)


if __name__ == '__main__':
    unittest.main()
