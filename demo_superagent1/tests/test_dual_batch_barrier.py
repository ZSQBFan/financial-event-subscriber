"""Batch-ordered typed routing must drain before any typed review begins."""
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_scheduler import AW_QUEUE, DualTicketStore
from demo_superagent1.flow.dual_worker import AW_CONTEXT_POLICY, CW_CONTEXT_POLICY, TicketContext
from demo_superagent1.flow.scheduler import Pipeline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object


class _BarrierModel(ModelAdapter):
    def __init__(self, db, target_id):
        super().__init__('fake')
        self.db = db
        self.target_id = target_id
        self.router_started = threading.Event()
        self.later_tagger_done = threading.Event()
        self.release_router = threading.Event()
        self.early_reviews = []

    def tag(self, message, index, feedback=None):
        if message['id'] == 'path-only':
            if not self.router_started.wait(3):
                raise AssertionError('CW Router did not start before the later Tagger')
            self.later_tagger_done.set()
            return ModelResult({'tags': [], 'proposals': [], 'paths': [{
                'path_id': 'known-path', 'why': 'The source supports the known object.',
                'nodes': [{'object_id': self.target_id, 'name': 'Known object', 'quote': 'Known object'}],
            }]}, 'fake', 'fixture', 'tag', 0)
        return ModelResult({'tags': [], 'paths': [], 'proposals': [{
            'name': 'Known object', 'kind': 'object', 'scope_hint': 'The known object.',
            'quote': 'Known object', 'why': 'The source discusses the known object.',
        }]}, 'fake', 'fixture', 'tag', 0)

    def plan_cw_research(self, request, message, context, *, local_tool):
        self.router_started.set()
        if not self.later_tagger_done.wait(3):
            raise AssertionError('later Tagger did not continue while the Router was in flight')
        timer = threading.Timer(0.2, self.release_router.set)
        timer.daemon = True
        timer.start()
        if not self.release_router.wait(3):
            raise AssertionError('test did not release the CW Router')
        return ModelResult({'action': 'new', 'reason': 'Review independently.'},
                           'fake', 'fixture', 'cw-router', 0)

    def _routes_pending(self):
        with Database.review_reader(self.db.path) as reader:
            return reader.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW' "
                              "AND route_json IS NULL AND state!='FAILED'")[0]

    def review_cw(self, ticket, request, message, context, previous_result=None):
        if self._routes_pending():
            self.early_reviews.append(('CW', message['id']))
        return ModelResult({'decision': 'merge', 'object_ref': request['object_ref'],
                            'target_id': self.target_id,
                            'reason': 'The source refers to the known object.'},
                           'fake', 'fixture', 'cw-worker', 0)

    def review_aw(self, ticket, message, context, previous_result=None):
        if self._routes_pending():
            self.early_reviews.append(('AW', message['id']))
        return ModelResult({'decision': 'approve', 'message_assessments': [{
            'message_id': message['id'], 'applicability': 'applies', 'reason': 'Source supports this path.'
        }]}, 'fake', 'fixture', 'aw', 0)


class DualBatchBarrierTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(self.directory / 'source.sqlite')
        self.addCleanup(self.db.close)
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES(?,'object','[]',?,'scope','active','fixture','now',NULL)",
                         ('Known object', 'Known object'))
            self.target_id = ensure_object(conn, 'Known object')

    def _run(self, batch_ordered):
        enqueue(self.db, {'id': 'catalog-first', 'title': 'Known object',
                          'body': 'Known object is discussed.'})
        enqueue(self.db, {'id': 'path-only', 'title': 'Known object',
                          'body': 'Known object is discussed.'})
        model = _BarrierModel(self.db, self.target_id)
        report = run_pipeline(self.db, model,
                              lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=2, batch_ordered=batch_ordered, poll_interval=0.001)
        return report, model

    def test_batch_ordered_waits_for_all_typed_routes_before_aw_or_cw_review(self):
        report, model = self._run(batch_ordered=True)
        self.assertEqual(report['delivered'], 2, (report, model.early_reviews))
        self.assertEqual(report['dual_ticket_failed_rows'], 0, report)
        self.assertTrue(model.router_started.is_set() and model.later_tagger_done.is_set())
        self.assertEqual(model.early_reviews, [], 'batch review started before the typed Router drain')

    def test_ready_mode_keeps_per_ticket_review_while_another_router_is_pending(self):
        report, model = self._run(batch_ordered=False)
        self.assertEqual(report['delivered'], 2, (report, model.early_reviews))
        self.assertTrue(model.early_reviews, 'ready mode unexpectedly acquired a batch-wide route barrier')

    def test_review_created_child_does_not_reclose_initial_batch_barrier(self):
        enqueue(self.db, {'id': 'child-message', 'title': 'Known object',
                          'body': 'Known object has a catalog continuation.'})
        with self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='completed' WHERE message_id='child-message'")
        batch_end = self.db.one('SELECT MAX(sequence) FROM pipeline_inbox')[0]
        pipeline = object.__new__(Pipeline)
        pipeline.db = self.db
        pipeline.inbox_end = batch_end
        store = DualTicketStore(self.db)
        root = TicketContext('cw-root', 'TAGGER_CW', None, 'child-message', 'root-path',
                             'snapshot', 'fingerprint', CW_CONTEXT_POLICY, 'tagger', 'CW')
        store.enqueue(root, request={'name': 'Root catalog request'}, request_fingerprint='root-request')
        with self.db.transaction() as conn:
            conn.execute("UPDATE dual_tickets SET state='ROUTED_CW',route_json='{}' WHERE ticket_id=?",
                         (root.ticket_id,))
        self.assertTrue(pipeline._batch_routes_complete())

        parent = TicketContext('aw-parent', 'TAGGER_AW', None, 'child-message', 'aw-path',
                               'snapshot', 'fingerprint', AW_CONTEXT_POLICY, 'tagger', 'AW')
        store.enqueue(parent)
        parent_claim = store.claim(parent.ticket_id, AW_QUEUE)
        child = TicketContext('aw-child', 'AW_CHILD_CW', parent.ticket_id, 'child-message', 'aw-path',
                              'snapshot', 'fingerprint', CW_CONTEXT_POLICY, 'aw', 'CW')
        store.park_aw(parent.ticket_id, parent_claim['claim_token'],
                      [(child, {'name': 'Child catalog request'}, 'child-request')],
                      {'evidence': {}, 'article_context': {}})

        self.assertTrue(pipeline._batch_routes_complete(), 'AW_CHILD_CW must not become a new initial-batch route')


if __name__ == '__main__':
    unittest.main()
