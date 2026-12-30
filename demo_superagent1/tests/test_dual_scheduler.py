"""Behavioral tests for the dual Worker coordinator's persistence and dispatch."""
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import BoundedSemaphore, Event, Lock

from demo_superagent1.db import Database
from demo_superagent1.flow import dual_scheduler as scheduler
from demo_superagent1.flow.dual_worker import AW_CONTEXT_POLICY, CW_CONTEXT_POLICY, TicketContext
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.flow.review_trees import DirectoryTrees
from demo_superagent1.model import ModelResult, model_attempt_slot


def context(ticket_id, *, kind='TAGGER_AW', message_id='msg', path_id='path', parent=None):
    is_aw = kind == 'TAGGER_AW'
    return TicketContext(ticket_id, kind, parent, message_id, path_id, 'snapshot', 'fingerprint',
                         AW_CONTEXT_POLICY if is_aw else CW_CONTEXT_POLICY,
                         'aw' if parent else 'tagger', 'AW' if is_aw else 'CW')


class PersistenceTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name, 'sa1.sqlite')
        self.db = self.open_db()
        self.store = scheduler.DualTicketStore(self.db)

    def open_db(self):
        db = Database(self.path)
        self.addCleanup(db.close)
        return db

    @staticmethod
    def route_record(store, ticket_id, action='new', target=None):
        source = store.get(ticket_id)
        candidates = [row['ticket_id'] for row in store.cw_candidates(ticket_id)]
        run_id = record_model(store.db, f"cw-research-route:{source['ticket_type']}:{ticket_id}",
                              ModelResult({'action': action, 'ticket_id': target}, 'fake', 'fixture',
                                          'fixture', 0))
        return {'source_ticket_id': ticket_id, 'parent_ticket_id': source['parent_ticket_id'],
                'ticket_type': source['ticket_type'], 'action': action, 'ticket_id': target,
                'model_run_id': run_id, 'candidate_ticket_ids': candidates}

    def test_recover_running_ticket_rejects_old_claim(self):
        self.store.enqueue(context('aw'))
        first = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(first['state'], 'RUNNING_AW')
        self.assertIsNone(self.store.claim('aw', scheduler.AW_QUEUE))

        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 1)
        self.assertEqual(reopened.get('aw')['state'], 'READY')
        second = reopened.claim('aw', scheduler.AW_QUEUE)
        self.assertNotEqual(first['claim_token'], second['claim_token'])
        self.assertFalse(reopened.finish_aw('aw', first['claim_token'], {'decision': 'approve'}))
        self.assertTrue(reopened.finish_aw('aw', second['claim_token'], {'decision': 'approve'}))
        self.assertEqual(self.store.get('aw')['state'], 'READY_FOR_FINAL_GATE')

    def test_parked_aw_resumes_only_after_all_children_complete(self):
        self.store.enqueue(context('aw'))
        self.store.enqueue(context('sibling', path_id='other'))
        claim = self.store.claim('aw', scheduler.AW_QUEUE)
        children = [(context(tid, kind='AW_CHILD_CW', parent='aw'), {'name': tid}, tid + '-request')
                    for tid in ('cw-a', 'cw-b')]
        self.assertEqual(self.store.park_aw('aw', claim['claim_token'], children, {'checkpoint': 1}),
                         ('cw-a', 'cw-b'))

        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 0)
        self.assertIsNone(reopened.get('aw')['claim_token'])
        self.assertEqual(reopened.get('aw')['state'], 'WAITING_CATALOG')
        self.assertIsNone(reopened.claim('sibling', scheduler.AW_QUEUE))
        for tid in ('cw-a', 'cw-b'):
            routed = reopened.claim(tid, scheduler.CW_ROUTER_QUEUE)
            self.assertTrue(reopened.finish_route(tid, routed['claim_token'],
                                                  self.route_record(reopened, tid)))
            worker = reopened.claim(tid, scheduler.CW_WORKER_QUEUE)
            self.assertTrue(reopened.finish_cw(tid, worker['claim_token'], {'snapshot_id': 'new-' + tid}))
            self.assertEqual(reopened.get(tid)['parent_ticket_id'], 'aw')
            self.assertEqual(reopened.get('aw')['state'], 'WAITING_CATALOG' if tid == 'cw-a' else 'RESUME_AW')

        resumed = reopened.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(resumed['claim_from'], 'RESUME_AW')
        self.assertEqual(resumed['continuation'], {'checkpoint': 1})
        self.assertEqual([row['result'] for row in reopened.catalog_dependencies('aw')],
                         [{'snapshot_id': 'new-cw-a'}, {'snapshot_id': 'new-cw-b'}])
        self.assertIsNone(reopened.claim('sibling', scheduler.AW_QUEUE))

    def test_catalog_first_restart_preserves_independent_root_identities(self):
        pairs = [(context('aw', path_id='p1'), context('cw', kind='TAGGER_CW', path_id='p1')),
                 (context('sibling-aw', path_id='p2'), context('sibling-cw', kind='TAGGER_CW', path_id='p2'))]
        for aw, cw in pairs:
            self.store.enqueue_catalog_first(aw, cw, {'name': cw.ticket_id}, cw.ticket_id + '-request')
        interrupted = self.store.claim('cw', scheduler.CW_ROUTER_QUEUE)
        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 1)
        self.assertIsNone(reopened.claim('aw', scheduler.AW_QUEUE))

        replay = reopened.claim('cw', scheduler.CW_ROUTER_QUEUE)
        route = self.route_record(reopened, 'cw')
        self.assertFalse(reopened.finish_route('cw', interrupted['claim_token'], route))
        self.assertTrue(reopened.finish_route('cw', replay['claim_token'], route))
        cw = reopened.claim('cw', scheduler.CW_WORKER_QUEUE)
        reopened.finish_cw('cw', cw['claim_token'], {'snapshot_id': 'provisional'})

        aw_context, cw_context = pairs[0]
        aw, cw = reopened.enqueue_catalog_first(aw_context, cw_context, {'name': 'cw'}, 'cw-request')
        self.assertEqual(reopened.get('sibling-aw')['state'], 'WAITING_CATALOG')
        self.assertEqual(aw['continuation'], {'catalog_ticket_id': 'cw', 'request_fingerprint': 'cw-request',
                                               'catalog_fingerprint': 'fingerprint', 'checkpoint': None})
        self.assertEqual(cw, reopened.catalog_dependencies('aw')[0])
        self.assertIsNone(reopened.get('cw')['parent_ticket_id'])
        self.assertIsNone(reopened.get('aw')['parent_ticket_id'])
        self.assertEqual(reopened.claim('aw', scheduler.AW_QUEUE)['claim_from'], 'RESUME_AW')
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_tickets')[0], 4)

    def test_catalog_batch_persists_distinct_cw_roots_in_order(self):
        children = [(context(tid, kind='TAGGER_CW'), {'name': tid}, tid + '-request')
                    for tid in ('cw-a', 'cw-b')]
        aw, roots = self.store.enqueue_catalog_batch(context('aw'), children, continuation={'step': 1})
        self.assertEqual(aw['state'], 'WAITING_CATALOG')
        self.assertIsNone(self.store.claim('aw', scheduler.AW_QUEUE))
        self.assertEqual([row['ticket_id'] for row in roots], ['cw-a', 'cw-b'])
        self.assertEqual(roots, tuple(self.store.catalog_dependencies('aw')))
        self.assertEqual([(row['state'], row['parent_ticket_id'], row['request_fingerprint']) for row in roots],
                         [('READY', None, 'cw-a-request'), ('READY', None, 'cw-b-request')])

    def test_catalog_path_serializes_router_through_provisional_across_recovery(self):
        first, second = 'cw-first', 'cw-second'
        self.store.enqueue_catalog_batch(context('aw'), [
            (context(tid, kind='TAGGER_CW'), {'name': tid}, tid) for tid in (first, second)
        ])
        for tid, mid, path in [('other-path', 'msg-other', 'p2'), ('other-article', 'm2', 'path')]:
            self.store.enqueue_catalog_first(context('aw-' + tid, message_id=mid, path_id=path),
                context(tid, kind='TAGGER_CW', message_id=mid, path_id=path), {'name': tid}, tid)

        self.assertIsNone(self.store.claim(second, scheduler.CW_ROUTER_QUEUE))
        route = self.store.claim(first, scheduler.CW_ROUTER_QUEUE)
        self.assertEqual([r['ticket_id'] for r in self.store.ready(scheduler.CW_ROUTER_QUEUE)],
                         ['other-path', 'other-article'])
        for tid in ('other-path', 'other-article'):
            self.assertIsNotNone(self.store.claim(tid, scheduler.CW_ROUTER_QUEUE))
        self.assertTrue(self.store.finish_route(first, route['claim_token'], self.route_record(self.store, first)))
        self.assertIsNone(self.store.claim(second, scheduler.CW_ROUTER_QUEUE))
        interrupted = self.store.claim(first, scheduler.CW_WORKER_QUEUE)

        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 3)
        self.assertIsNone(reopened.claim(second, scheduler.CW_ROUTER_QUEUE))
        worker = reopened.claim(first, scheduler.CW_WORKER_QUEUE)
        self.assertFalse(reopened.finish_cw(first, interrupted['claim_token'], {'stale': True}))
        self.assertTrue(reopened.finish_cw(first, worker['claim_token'], {'snapshot_id': first}))
        self.assertEqual(reopened.get('aw')['state'], 'WAITING_CATALOG')
        route = reopened.claim(second, scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(reopened.finish_route(second, route['claim_token'], self.route_record(reopened, second)))
        worker = reopened.claim(second, scheduler.CW_WORKER_QUEUE)
        self.assertTrue(reopened.finish_cw(second, worker['claim_token'], {'snapshot_id': second}))
        self.assertEqual(reopened.get('aw')['state'], 'RESUME_AW')

    def test_batch_router_barrier_routes_same_path_before_worker_drain(self):
        self.store.enqueue_catalog_batch(context('aw'), [
            (context(tid, kind='TAGGER_CW'), {'name': tid}, tid) for tid in ('first', 'second')
        ])
        runner = scheduler.DualReviewQueues(self.store, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 2, scheduler.CW_WORKER_QUEUE: 2})

        def steps(ticket):
            tid, token = ticket['ticket_id'], ticket['claim_token']
            if ticket['claim_from'] == 'READY':
                self.store.finish_route(tid, token, self.route_record(self.store, tid))
            else:
                self.store.finish_cw(tid, token, {'snapshot_id': tid})
            yield from ()

        with ThreadPoolExecutor(max_workers=1) as executor:
            for _ in range(2):
                self.assertEqual(runner.schedule(steps, allow_review=False), 1)
                runner.advance(executor)
            self.assertEqual([self.store.get(tid)['state'] for tid in ('first', 'second')],
                             ['ROUTED_CW', 'ROUTED_CW'])
            self.assertIsNone(self.store.claim('second', scheduler.CW_WORKER_QUEUE))
            for _ in range(2):
                self.assertEqual(runner.schedule(steps), 1)
                runner.advance(executor)
        self.assertEqual(self.store.get('aw')['state'], 'RESUME_AW')

    def test_catalog_batch_rolls_back_all_new_rows_on_member_conflict(self):
        conflicting = context('existing-cw', kind='TAGGER_CW')
        self.store.enqueue(conflicting, request={'name': 'original'}, request_fingerprint='existing')
        children = [(context('new-cw', kind='TAGGER_CW'), {'name': 'new'}, 'new-request'),
                    (conflicting, {'name': 'changed'}, 'existing')]

        with self.db.transaction(immediate=True) as conn:
            self.store.enqueue(context('unrelated'), conn=conn)
            with self.assertRaisesRegex(ValueError, 'conflicting dual ticket identity: existing-cw'):
                self.store.enqueue_catalog_batch(context('aw'), children, conn=conn)
        self.assertIsNotNone(self.store.get('unrelated'))
        self.assertIsNone(self.store.get('aw'))
        self.assertIsNone(self.store.get('new-cw'))
        self.assertEqual(self.store.get('existing-cw')['request'], {'name': 'original'})
        self.assertEqual(self.store.catalog_dependencies('aw'), [])

    def test_catalog_batch_exact_replay_is_idempotent(self):
        aw_context = context('aw')
        children = [(context(tid, kind='TAGGER_CW'), {'name': tid}, tid + '-request')
                    for tid in ('cw-a', 'cw-b')]
        first = self.store.enqueue_catalog_batch(aw_context, children, continuation={'step': 1})
        before = self.db.all('SELECT * FROM dual_tickets ORDER BY rowid')

        replay = self.store.enqueue_catalog_batch(aw_context, children, continuation={'step': 1})

        self.assertEqual(replay, first)
        self.assertEqual(self.db.all('SELECT * FROM dual_tickets ORDER BY rowid'), before)
        self.assertEqual([row['ticket_id'] for row in self.store.catalog_dependencies('aw')], ['cw-a', 'cw-b'])

    def test_catalog_batch_rejects_duplicate_child_identity_before_writing(self):
        first = (context('cw-a', kind='TAGGER_CW'), {'name': 'a'}, 'request-a')
        duplicate_id = (first[0], {'name': 'b'}, 'request-b')

        with self.assertRaisesRegex(ValueError, 'duplicate CW ticket identity'):
            self.store.enqueue_catalog_batch(context('aw'), [first, duplicate_id])
        self.assertIsNone(self.store.get('aw'))
        self.assertIsNone(self.store.get('cw-a'))

    def test_catalog_batch_cannot_share_a_root_with_another_aw(self):
        shared = (context('shared-cw', kind='TAGGER_CW'), {'name': 'shared'}, 'shared-request')
        self.store.enqueue_catalog_batch(context('first-aw'), [shared])
        children = [(context('new-cw', kind='TAGGER_CW'), {'name': 'new'}, 'new-request'), shared]

        with self.assertRaisesRegex(ValueError, 'existing CW root: shared-cw'):
            self.store.enqueue_catalog_batch(context('second-aw'), children)
        self.assertIsNone(self.store.get('second-aw'))
        self.assertIsNone(self.store.get('new-cw'))
        self.assertEqual(self.store.get('first-aw')['state'], 'WAITING_CATALOG')
        self.assertEqual([row['ticket_id'] for row in self.store.catalog_dependencies('first-aw')], ['shared-cw'])

    def test_existing_child_dedup_index_migrates_to_path_scope(self):
        self.db.conn.execute('DROP INDEX uq_dual_child_request_path')
        self.db.conn.execute('''CREATE UNIQUE INDEX uq_dual_child_request
            ON dual_tickets(message_id,request_fingerprint) WHERE ticket_type='AW_CHILD_CW' ''')
        self.db.conn.commit()

        scheduler.DualTicketStore(self.db)

        columns = [row['name'] for row in self.db.all("PRAGMA index_info('uq_dual_child_request_path')")]
        self.assertEqual(columns, ['message_id', 'path_id', 'request_fingerprint'])
        self.assertIsNone(self.db.one("SELECT name FROM sqlite_master WHERE type='index' AND name='uq_dual_child_request'"))

    def test_catalog_batch_restart_keeps_aw_waiting_until_every_root_is_provisional(self):
        children = [(context(tid, kind='TAGGER_CW'), {'name': tid}, tid + '-request')
                    for tid in ('cw-a', 'cw-b')]
        self.store.enqueue_catalog_batch(context('aw'), children, continuation={'checkpoint': 9})
        interrupted = self.store.claim('cw-a', scheduler.CW_ROUTER_QUEUE)

        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 1)
        self.assertEqual(reopened.get('aw')['state'], 'WAITING_CATALOG')
        self.assertEqual([row['ticket_id'] for row in reopened.catalog_dependencies('aw')], ['cw-a', 'cw-b'])
        self.assertFalse(reopened.finish_route('cw-a', interrupted['claim_token'],
                                               {'action': 'new', 'ticket_id': None, 'model_run_id': 'old'}))

        for tid in ('cw-a', 'cw-b'):
            router = reopened.claim(tid, scheduler.CW_ROUTER_QUEUE)
            self.assertTrue(reopened.finish_route(tid, router['claim_token'],
                                                  self.route_record(reopened, tid)))
            worker = reopened.claim(tid, scheduler.CW_WORKER_QUEUE)
            self.assertTrue(reopened.finish_cw(tid, worker['claim_token'], {'snapshot_id': tid}))
            self.assertEqual(reopened.get('aw')['state'], 'WAITING_CATALOG' if tid == 'cw-a' else 'RESUME_AW')

        aw = reopened.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(aw['continuation']['checkpoint'], {'checkpoint': 9})
        self.assertEqual([row['result'] for row in reopened.catalog_dependencies('aw')],
                         [{'snapshot_id': 'cw-a'}, {'snapshot_id': 'cw-b'}])

    def test_explicit_retry_failed_reuses_failed_cw_ticket_and_keeps_aw_waiting(self):
        self.store.enqueue_catalog_first(
            context('aw'), context('cw', kind='TAGGER_CW'),
            {'name': 'Rack'}, 'rack-request')
        router = self.store.claim('cw', scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(self.store.fail('cw', router['claim_token'], 'one-shot router error'))
        self.assertEqual(self.store.get('cw')['state'], 'FAILED')
        self.assertEqual(self.store.get('aw')['state'], 'FAILED')

        # Terminal failures remain terminal unless the caller explicitly opts in.
        self.assertEqual(self.store.recover(), 0)
        self.assertEqual(self.store.get('cw')['state'], 'FAILED')
        self.assertEqual(self.store.get('aw')['state'], 'FAILED')

        self.assertGreaterEqual(self.store.recover(retry_failed=True), 2)
        self.assertEqual(self.store.get('cw')['state'], 'READY')
        self.assertEqual(self.store.get('aw')['state'], 'WAITING_CATALOG')

        retried = self.store.claim('cw', scheduler.CW_ROUTER_QUEUE)
        self.assertEqual(retried['ticket_id'], 'cw')
        self.assertNotEqual(retried['claim_token'], router['claim_token'])
        self.assertTrue(self.store.finish_route('cw', retried['claim_token'],
                                                self.route_record(self.store, 'cw')))
        worker = self.store.claim('cw', scheduler.CW_WORKER_QUEUE)
        self.assertTrue(self.store.finish_cw(worker['ticket_id'], worker['claim_token'],
                                             {'snapshot_id': 'retried'}))
        self.assertEqual(self.store.get('aw')['state'], 'RESUME_AW')

    def test_final_gate_completion_rolls_back_with_business_transaction(self):
        self.store.enqueue(context('aw'))
        self.store.enqueue(context('sibling', path_id='other'))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        self.store.finish_aw('aw', aw['claim_token'], {'decision': 'approve'})
        gate = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(gate['state'], 'RUNNING_FINAL_GATE')
        with self.assertRaisesRegex(RuntimeError, 'simulated write failure'):
            with self.db.transaction(immediate=True) as conn:
                self.assertTrue(self.store.finish_final_gate('aw', gate['claim_token'], committed=True, conn=conn))
                raise RuntimeError('simulated write failure')
        self.assertEqual(self.store.get('aw')['state'], 'RUNNING_FINAL_GATE')
        reopened = scheduler.DualTicketStore(self.open_db())
        reopened.recover()
        gate = reopened.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(gate['claim_from'], 'READY_FOR_FINAL_GATE')
        self.assertTrue(reopened.finish_final_gate('aw', gate['claim_token'], committed=True))
        self.assertIsNotNone(reopened.claim('sibling', scheduler.AW_QUEUE))

    def test_cw_research_candidate_filter_rechecks_at_route_commit(self):
        for tid, kind in [('aw', 'TAGGER_AW'), ('cw-bad', 'TAGGER_CW'), ('cw-earlier', 'TAGGER_CW'),
                          ('cw-current', 'TAGGER_CW'), ('cw-later', 'TAGGER_CW')]:
            self.store.enqueue(context(tid, kind=kind))
        failed = self.store.claim('cw-bad', scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(self.store.fail('cw-bad', failed['claim_token'], 'model error'))
        self.assertEqual([r['ticket_id'] for r in self.store.cw_candidates('cw-current')], ['cw-earlier'])
        self.assertEqual(self.store.cw_candidates('cw-current', exclude=['cw-earlier']), [])
        current = self.store.claim('cw-current', scheduler.CW_ROUTER_QUEUE)
        for tid in ('aw', 'cw-later', 'cw-bad', 'cw-current'):
            invalid = self.route_record(self.store, 'cw-current', action='group', target=tid)
            with self.assertRaises(ValueError):
                self.store.finish_route('cw-current', current['claim_token'], invalid)
        self.assertTrue(self.store.finish_route('cw-current', current['claim_token'],
            self.route_record(self.store, 'cw-current', action='group', target='cw-earlier')))
        self.assertEqual(self.store.get('cw-current')['route']['ticket_id'], 'cw-earlier')
        self.assertIsNone(self.store.get('cw-current')['parent_ticket_id'])

    def test_finish_route_rejects_nonempty_but_unbacked_model_run_id(self):
        self.store.enqueue(context('cw', kind='TAGGER_CW'))
        claimed = self.store.claim('cw', scheduler.CW_ROUTER_QUEUE)
        route = {'source_ticket_id': 'cw', 'parent_ticket_id': None, 'ticket_type': 'TAGGER_CW',
                 'action': 'new', 'ticket_id': None, 'model_run_id': 'not-a-real-run',
                 'candidate_ticket_ids': []}

        with self.assertRaisesRegex(ValueError, 'successful model run'):
            self.store.finish_route('cw', claimed['claim_token'], route)

    def test_shared_model_limit_across_aw_cw_router_and_cw_worker(self):
        self.store.enqueue(context('aw'))
        self.store.enqueue(context('router', kind='TAGGER_CW', message_id='msg-router'),
                           request={'object_ref': 'obj-router'})
        self.store.enqueue(context('worker', kind='TAGGER_CW', message_id='msg-worker'),
                           request={'object_ref': 'obj-worker'})
        worker = self.store.claim('worker', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('worker', worker['claim_token'], self.route_record(self.store, 'worker'))

        slot = BoundedSemaphore(2)
        release, two_running, entered = Event(), Event(), []
        lock = Lock()

        def request(ticket_id):
            self.assertIs(model_attempt_slot.get(), slot)
            with model_attempt_slot.get():
                with lock:
                    entered.append(ticket_id)
                    if len(entered) == 2:
                        two_running.set()
                if not release.wait(5):
                    raise RuntimeError('test released no transport')

        def steps(ticket):
            yield lambda: request(ticket['ticket_id'])
            self.store.fail(ticket['ticket_id'], ticket['claim_token'], 'test terminal')

        runner = scheduler.DualReviewQueues(self.store, attempt_slot=slot)
        with ThreadPoolExecutor(max_workers=3) as executor:
            try:
                self.assertEqual(runner.schedule(steps), 3)
                runner.advance(executor)
                self.assertTrue(two_running.wait(5))
                self.assertEqual(len(entered), 2)
                self.assertEqual(len(runner.waiting()), 3)
            finally:
                release.set()
        runner.advance(executor)
        self.assertEqual(set(entered), {'aw', 'router', 'worker'})
        self.assertEqual(len(runner), 0)

    def test_hard_catalog_locks_skip_shared_endpoint_and_derive_all_roots(self):
        trees = DirectoryTrees([{'id': 'root-a'}, {'id': 'root-b'},
                                {'id': 'child', 'parents': ['root-a', 'root-b']}, {'id': 'other'}])
        keys = scheduler.catalog_lock_keys({'object_ref': 'child', 'old_parent_ref': 'old-parent',
                                            'parent_ref': 'next-parent', 'target_ref': 'merge-target'},
                                           trees=trees, request_fingerprint='fingerprint')
        for endpoint in ('child', 'root-a', 'root-b', 'old-parent', 'next-parent', 'merge-target'):
            self.assertTrue(keys & scheduler.catalog_lock_keys({'object_ref': endpoint}))
        self.assertTrue(keys & scheduler.catalog_lock_keys({}, request_fingerprint='fingerprint'))

        for tid, request in [('first', {'object_ref': 'child'}),
                             ('conflict', {'parent_ref': 'child'}),
                             ('independent', {'object_ref': 'other'})]:
            self.store.enqueue(context(tid, kind='TAGGER_CW'), request=request)
        active = self.store.claim('first', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('first', active['claim_token'], self.route_record(self.store, 'first'))
        runner = scheduler.DualReviewQueues(self.store, trees=trees, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 2, scheduler.CW_WORKER_QUEUE: 1})
        self.assertEqual(runner.schedule(lambda _: iter(())), 2)
        self.assertEqual(self.store.get('first')['state'], 'RUNNING_CW')
        self.assertEqual(self.store.get('conflict')['state'], 'READY')
        self.assertEqual(self.store.get('independent')['state'], 'RUNNING_CW_ROUTER')

    def test_common_ancestor_root_defers_but_does_not_exclude_independent_endpoint(self):
        trees = DirectoryTrees([{'id': 'affected-root'}, {'id': 'unrelated-root'},
            {'id': 'child-a', 'parents': ['affected-root']}, {'id': 'child-b', 'parents': ['affected-root']}])
        for tid, ref in [('working', 'child-a'), ('related', 'child-b'), ('unrelated', 'unrelated-root')]:
            self.store.enqueue(context(tid, kind='TAGGER_CW', message_id=tid), request={'object_ref': ref})
        claim = self.store.claim('working', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('working', claim['claim_token'], self.route_record(self.store, 'working'))
        runner = scheduler.DualReviewQueues(self.store, trees=trees, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 1, scheduler.CW_WORKER_QUEUE: 1})

        def steps(ticket):
            if ticket['ticket_id'] != 'unrelated':
                yield lambda: None
            self.store.fail(ticket['ticket_id'], ticket['claim_token'], 'fixture')

        with ThreadPoolExecutor(max_workers=1) as executor:
            self.assertEqual(runner.schedule(steps), 2)
            self.assertEqual(self.store.get('working')['state'], 'RUNNING_CW')
            self.assertEqual(self.store.get('related')['state'], 'READY')
            self.assertEqual(self.store.get('unrelated')['state'], 'RUNNING_CW_ROUTER')
            runner.advance(executor)
            self.assertEqual(runner.schedule(steps), 1)
            self.assertEqual(self.store.get('working')['state'], 'RUNNING_CW')
            self.assertEqual(self.store.get('related')['state'], 'RUNNING_CW_ROUTER')
            runner.advance(executor)
            for future in runner.waiting():
                future.result(timeout=5)
            runner.advance(executor)
            self.assertEqual(len(runner), 0)

    def test_persisted_research_link_is_soft_across_articles(self):
        for tid, action, target in [('anchor', 'new', None), ('linked', 'group', 'anchor'),
                                    ('independent', 'new', None)]:
            self.store.enqueue(context(tid, kind='TAGGER_CW', message_id=tid), request={'name': tid})
            claim = self.store.claim(tid, scheduler.CW_ROUTER_QUEUE)
            self.store.finish_route(tid, claim['claim_token'], self.route_record(self.store, tid, action, target))
        runner = scheduler.DualReviewQueues(self.store, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 1, scheduler.CW_WORKER_QUEUE: 2})

        def steps(ticket):
            if ticket['ticket_id'] != 'independent':
                yield lambda: None
            self.store.fail(ticket['ticket_id'], ticket['claim_token'], 'fixture')

        with ThreadPoolExecutor(max_workers=1) as executor:
            self.assertEqual(runner.schedule(steps), 2)
            self.assertEqual(self.store.get('anchor')['state'], 'RUNNING_CW')
            self.assertEqual(self.store.get('linked')['state'], 'ROUTED_CW')
            self.assertEqual(self.store.get('independent')['state'], 'RUNNING_CW')
            runner.advance(executor)
            self.assertEqual(runner.schedule(steps), 1)
            self.assertEqual(self.store.get('anchor')['state'], 'RUNNING_CW')
            self.assertEqual(self.store.get('linked')['state'], 'RUNNING_CW')
            runner.advance(executor)
            for future in runner.waiting():
                future.result(timeout=5)
            runner.advance(executor)
            self.assertEqual(len(runner), 0)

    def test_same_stable_new_endpoint_cannot_schedule_two_cw_routes(self):
        for tid, operation in [('create', 'create'), ('edge', 'add_parent')]:
            self.store.enqueue(context(tid, kind='TAGGER_CW', message_id=tid), request={
                'operation': operation, 'object_ref': 'new:stable-endpoint',
                **({'parent_ref': 'parent'} if operation == 'add_parent' else {}),
            })
        runner = scheduler.DualReviewQueues(self.store, fifo=True, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 2, scheduler.CW_WORKER_QUEUE: 1})

        scheduled = runner.schedule(lambda _: iter(()))

        self.assertEqual(scheduled, 1)
        states = {tid: self.store.get(tid)['state'] for tid in ('create', 'edge')}
        self.assertEqual(sum(state == 'RUNNING_CW_ROUTER' for state in states.values()), 1)
        self.assertEqual(sum(state == 'READY' for state in states.values()), 1)

    def test_disjoint_final_gate_roots_ignore_full_catalog_snapshot_in_lock_keys(self):
        trees = DirectoryTrees([{'id': 'root-a', 'name': 'A'},
                                {'id': 'root-b', 'name': 'B'},
                                {'id': 'root-c', 'name': 'C'}])
        catalog = [{'id': 'root-a', 'name': 'A', 'aliases': [], 'parents': []},
                   {'id': 'root-b', 'name': 'B', 'aliases': [], 'parents': []},
                   {'id': 'root-c', 'name': 'C', 'aliases': [], 'parents': []}]
        for suffix, name in (('a', 'A'), ('b', 'B')):
            aw = context('aw-' + suffix, message_id='m-' + suffix, path_id='p-' + suffix)
            cw = context('cw-' + suffix, kind='TAGGER_CW', message_id='m-' + suffix,
                         path_id='p-' + suffix)
            self.store.enqueue_catalog_first(aw, cw, {'object_ref': 'new:' + suffix, 'name': name},
                                             'request-' + suffix)
            route = self.store.claim(cw.ticket_id, scheduler.CW_ROUTER_QUEUE)
            self.store.finish_route(cw.ticket_id, route['claim_token'],
                                    self.route_record(self.store, cw.ticket_id))
            worker = self.store.claim(cw.ticket_id, scheduler.CW_WORKER_QUEUE)
            self.store.finish_cw(cw.ticket_id, worker['claim_token'], {
                'catalog_context': {'object_index': catalog, 'edges': []},
                'cw_output': {'decision': 'create', 'object_ref': 'new:' + suffix,
                              'name': name, 'aliases': []},
            })
            article = self.store.claim(aw.ticket_id, scheduler.AW_QUEUE)
            self.store.finish_aw(aw.ticket_id, article['claim_token'], {'decision': 'approve'})

        runner = scheduler.DualReviewQueues(self.store, trees=trees, fifo=True, windows={
            scheduler.AW_QUEUE: 2, scheduler.CW_ROUTER_QUEUE: 1, scheduler.CW_WORKER_QUEUE: 1})
        self.assertEqual(runner.schedule(lambda _: iter(())), 2)
        self.assertEqual(self.store.get('aw-a')['state'], 'RUNNING_FINAL_GATE')
        self.assertEqual(self.store.get('aw-b')['state'], 'RUNNING_FINAL_GATE')

    def test_parked_aw_vacates_its_window_and_single_attempt_budget(self):
        self.store.enqueue(context('aw'))
        self.store.enqueue(context('sibling', path_id='p2'))
        self.store.enqueue(context('independent', message_id='m2'))
        runner = scheduler.DualReviewQueues(self.store, model_concurrency=1, fifo=True, windows={
            scheduler.AW_QUEUE: 1, scheduler.CW_ROUTER_QUEUE: 1, scheduler.CW_WORKER_QUEUE: 1})
        calls = []

        def model(ticket_id):
            with model_attempt_slot.get():
                calls.append(ticket_id)

        def steps(ticket):
            tid, token = ticket['ticket_id'], ticket['claim_token']
            yield partial(model, tid)
            if tid == 'aw':
                self.store.park_aw(tid, token, [(context('cw', kind='AW_CHILD_CW', parent=tid),
                                                {'object_ref': 'one'}, 'same')], {'checkpoint': 'v1'})
            elif tid == 'cw':
                self.store.finish_route(tid, token, self.route_record(self.store, tid))
            else:
                self.store.finish_aw(tid, token, {'decision': 'approve'})

        with ThreadPoolExecutor(max_workers=3) as executor:
            self.assertEqual(runner.schedule(steps), 1)
            self.assertEqual(runner.advance(executor), (True, []))
            for future in runner.waiting():
                future.result(timeout=5)
            self.assertEqual(runner.advance(executor), (True, [('aw', None)]))
            self.assertEqual(self.store.get('aw')['state'], 'WAITING_CATALOG')
            self.assertEqual(runner.schedule(steps), 2)
            self.assertEqual(self.store.get('sibling')['state'], 'READY')
            runner.advance(executor)
            for future in runner.waiting():
                future.result(timeout=5)
            runner.advance(executor)
        self.assertEqual(calls[0], 'aw')
        self.assertCountEqual(calls[1:], ['cw', 'independent'])

    def test_failed_cw_prevents_orphan_sibling_work_and_aw_resume(self):
        self.store.enqueue(context('aw'))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        entries = [(context(tid, kind='AW_CHILD_CW', parent='aw'), {'object_ref': tid}, tid)
                   for tid in ('first', 'second', 'waiting')]
        self.store.park_aw('aw', aw['claim_token'], entries, {'checkpoint': 1})
        first = self.store.claim('first', scheduler.CW_ROUTER_QUEUE)
        self.assertIsNone(self.store.claim('second', scheduler.CW_ROUTER_QUEUE))
        self.store.fail('first', first['claim_token'], 'CW failure')

        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 0)
        self.assertFalse(reopened.finish_route('first', first['claim_token'],
                                               {'action': 'new', 'model_run_id': 'late'}))
        self.assertEqual(reopened.get('second')['state'], 'FAILED')
        self.assertEqual(reopened.ready(scheduler.CW_ROUTER_QUEUE), [])
        self.assertEqual(reopened.get('aw')['state'], 'FAILED')
        self.assertEqual(reopened.get('aw')['result']['failed_catalog_ticket_id'], 'first')

    def test_failed_catalog_first_root_cascades_through_dependency_rows(self):
        children = [(context(tid, kind='TAGGER_CW'), {'object_ref': tid}, tid + '-request')
                    for tid in ('root-a', 'root-b', 'root-c')]
        self.store.enqueue_catalog_batch(context('aw'), children, continuation={'step': 1})
        for tid in ('root-a', 'root-b'):
            route = self.store.claim(tid, scheduler.CW_ROUTER_QUEUE, defer_cw_workers=True)
            self.assertTrue(self.store.finish_route(tid, route['claim_token'], self.route_record(self.store, tid)))
        failed = self.store.claim('root-a', scheduler.CW_WORKER_QUEUE)

        self.assertTrue(self.store.fail('root-a', failed['claim_token'], 'catalog root failed'))

        self.assertEqual(self.store.get('aw')['state'], 'FAILED')
        for tid in ('root-b', 'root-c'):
            self.assertEqual(self.store.get(tid)['state'], 'FAILED')
            self.assertIsNone(self.store.get(tid)['claim_token'])
        self.assertFalse(self.store.finish_cw('root-a', failed['claim_token'], {'snapshot_id': 'late'}))
        reopened = scheduler.DualTicketStore(self.open_db())
        self.assertEqual(reopened.recover(), 0)
        self.assertEqual(reopened.ready(scheduler.CW_ROUTER_QUEUE), [])
        self.assertEqual(reopened.ready(scheduler.CW_WORKER_QUEUE), [])

    def test_failed_catalog_root_settles_pending_model_jobs(self):
        children = [(context(tid, kind='TAGGER_CW'), {'object_ref': tid}, tid + '-request')
                    for tid in ('root-a', 'root-b', 'root-c')]
        self.store.enqueue_catalog_batch(context('aw'), children, continuation={'step': 1})
        runner = scheduler.DualReviewQueues(self.store, fifo=True, windows={scheduler.AW_QUEUE: 1,
            scheduler.CW_ROUTER_QUEUE: 3, scheduler.CW_WORKER_QUEUE: 1})

        def model_call(ticket_id):
            if ticket_id == 'root-a':
                raise RuntimeError('fixture route failure')

        def steps(ticket):
            yield partial(model_call, ticket['ticket_id'])
            self.store.finish_route(ticket['ticket_id'], ticket['claim_token'],
                                    self.route_record(self.store, ticket['ticket_id']))

        with ThreadPoolExecutor(max_workers=3) as executor:
            self.assertEqual(runner.schedule(steps), 1)
            runner.advance(executor)
            for future in runner.waiting():
                try:
                    future.result(timeout=5)
                except RuntimeError:
                    pass
            runner.advance(executor)

        self.assertEqual(len(runner), 0)
        self.assertEqual(runner.waiting(), [])
        self.assertEqual(self.store.get('aw')['state'], 'FAILED')
        self.assertEqual([self.store.get(tid)['state'] for tid in ('root-a', 'root-b', 'root-c')],
                         ['FAILED', 'FAILED', 'FAILED'])
        self.assertEqual(self.store.ready(scheduler.CW_ROUTER_QUEUE), [])

    def test_child_request_dedupes_within_path_and_keeps_cross_path_dependencies_separate(self):
        for ticket_id, path_id in [('aw1', 'p1'), ('aw2', 'p2')]:
            self.store.enqueue(context(ticket_id, path_id=path_id))
        aw = self.store.claim('aw1', scheduler.AW_QUEUE)
        duplicate_ids = self.store.park_aw('aw1', aw['claim_token'], [
            (context('cw1', kind='AW_CHILD_CW', parent='aw1', path_id='p1'), {'object_ref': 'one'}, 'same'),
            (context('cw-duplicate', kind='AW_CHILD_CW', parent='aw1', path_id='p1'), {'object_ref': 'one'}, 'same'),
        ], {'checkpoint': 1})
        self.assertEqual(duplicate_ids, ('cw1',))
        route = self.store.claim('cw1', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('cw1', route['claim_token'], self.route_record(self.store, 'cw1'))
        cw = self.store.claim('cw1', scheduler.CW_WORKER_QUEUE)
        self.store.finish_cw('cw1', cw['claim_token'], {'snapshot_id': 'provisional'})
        aw = self.store.claim('aw1', scheduler.AW_QUEUE)
        self.store.finish_aw('aw1', aw['claim_token'], {'decision': 'approve'})
        gate = self.store.claim('aw1', scheduler.AW_QUEUE)
        self.store.finish_final_gate('aw1', gate['claim_token'], committed=True)

        aw = self.store.claim('aw2', scheduler.AW_QUEUE)
        self.assertEqual(self.store.park_aw('aw2', aw['claim_token'], [
            (context('cw2', kind='AW_CHILD_CW', parent='aw2', path_id='p2'), {'object_ref': 'one'}, 'same'),
        ], {'checkpoint': 2}), ('cw2',))
        self.assertEqual(self.store.get('aw2')['state'], 'WAITING_CATALOG')
        self.assertEqual(self.store.get('cw1')['parent_ticket_id'], 'aw1')
        self.assertEqual(self.store.get('cw2')['parent_ticket_id'], 'aw2')
        self.assertEqual([row['ticket_id'] for row in self.store.catalog_dependencies('aw1')], ['cw1'])
        self.assertEqual([row['ticket_id'] for row in self.store.catalog_dependencies('aw2')], ['cw2'])
        route = self.store.claim('cw2', scheduler.CW_ROUTER_QUEUE)
        self.assertTrue(self.store.finish_route('cw2', route['claim_token'],
            self.route_record(self.store, 'cw2', action='attach', target='cw1')))
        self.assertEqual(self.store.get('cw2')['parent_ticket_id'], 'aw2')
        self.assertEqual(self.store.get('aw2')['state'], 'WAITING_CATALOG')
        worker = self.store.claim('cw2', scheduler.CW_WORKER_QUEUE)
        self.store.finish_cw('cw2', worker['claim_token'], {'snapshot_id': 'second-provisional'})
        self.assertEqual(self.store.get('aw2')['state'], 'RESUME_AW')
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_tickets')[0], 4)

    def test_second_aw_round_preserves_first_provisional_catalog_dependency(self):
        self.store.enqueue_catalog_first(context('aw'), context('root-cw', kind='TAGGER_CW'),
                                         {'object_ref': 'one'}, 'root-request')
        first = self.store.claim('root-cw', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('root-cw', first['claim_token'], self.route_record(self.store, 'root-cw'))
        first = self.store.claim('root-cw', scheduler.CW_WORKER_QUEUE)
        self.store.finish_cw('root-cw', first['claim_token'], {'snapshot_id': 'provisional'})
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        self.store.park_aw('aw', aw['claim_token'], [(context('child-cw', kind='AW_CHILD_CW', parent='aw'),
                                                     {'object_ref': 'two'}, 'child-request')], {'checkpoint': 2})
        self.assertEqual([row['ticket_id'] for row in self.store.catalog_dependencies('aw')], ['root-cw', 'child-cw'])

    def test_completed_child_cannot_park_resumed_aw_again(self):
        self.store.enqueue(context('aw'))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        children = [(context('cw', kind='AW_CHILD_CW', parent='aw'), {'object_ref': 'one'}, 'request')]
        self.store.park_aw('aw', aw['claim_token'], children, {'checkpoint': 1})
        router = self.store.claim('cw', scheduler.CW_ROUTER_QUEUE)
        self.store.finish_route('cw', router['claim_token'], self.route_record(self.store, 'cw'))
        worker = self.store.claim('cw', scheduler.CW_WORKER_QUEUE)
        self.store.finish_cw('cw', worker['claim_token'], {'snapshot_id': 'provisional'})
        aw = self.store.claim('aw', scheduler.AW_QUEUE)

        with self.assertRaisesRegex(ValueError, 'already resolved'):
            self.store.park_aw('aw', aw['claim_token'], children, {'checkpoint': 'duplicate'})

        self.assertEqual(self.store.get('aw')['state'], 'RUNNING_AW')
        self.assertEqual(self.store.get('aw')['continuation'], {'checkpoint': 1})
        self.assertEqual(len(self.store.catalog_dependencies('aw')), 1)


if __name__ == '__main__':
    unittest.main()
