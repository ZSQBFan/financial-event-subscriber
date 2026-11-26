from __future__ import annotations

import threading
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from demo_superagent1.db import Database, now
from demo_superagent1.model import ModelAdapter
from demo_superagent1.pipeline import ingest_batch, review_pending


class ParallelTaggerTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.db = Database(Path(folder) / 'tag.sqlite')
        self.addCleanup(self.db.close)
        self.messages = [{'id': name, 'title': 'Novel', 'body': 'Novel'} for name in ('first', 'second')]

    def test_out_of_order_model_completion_keeps_route_and_commit_order(self):
        barrier = threading.Barrier(2)
        second_returned = threading.Event()
        routes = []
        coordinator = threading.get_ident()
        outer = self

        class Tagger(ModelAdapter):
            def tag(self, message, index, feedback=None):
                outer.assertNotEqual(threading.get_ident(), coordinator)
                outer.assertEqual(index, [])
                barrier.wait(5)
                if message['id'] == 'first':
                    outer.assertTrue(second_returned.wait(5))
                result = super().tag(message, index, feedback)
                if message['id'] == 'second':
                    second_returned.set()
                return result

            def plan_proposal(self, proposal, message, routing):
                outer.assertEqual(threading.get_ident(), coordinator)
                routes.append(message['id'])
                return super().plan_proposal(proposal, message, routing)

        model = Tagger()
        rows = list(ingest_batch(self.db, self.messages, model, concurrency=2))
        self.assertEqual([row['message_id'] for row in rows], ['first', 'second'])
        self.assertEqual(routes, ['first', 'second'])
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 2)
        self.assertEqual([row['status'] for row in ingest_batch(self.db, self.messages, model, concurrency=2)],
                         ['already_processed', 'already_processed'])
        review_pending(self.db, model)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 2)

    def test_index_change_before_second_commit_forces_fresh_tagger_call(self):
        calls = []
        db = self.db

        class Tagger(ModelAdapter):
            def tag(self, message, index, feedback=None):
                calls.append((message['id'], [entry['name'] for entry in index]))
                return super().tag(message, index, feedback)

            def plan_proposal(self, proposal, message, routing):
                if message['id'] == 'first':
                    with db.transaction() as conn:
                        conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                                     ('Existing', 'entity', '["Known"]', '', '', 'active', 'fixture', now(), None))
                return super().plan_proposal(proposal, message, routing)

        self.messages[1].update(title='Known', body='Known')
        rows = list(ingest_batch(db, self.messages, Tagger(), concurrency=2))
        self.assertCountEqual(calls, [('first', []), ('second', []), ('second', ['Existing'])])
        self.assertEqual(rows[1]['tags'], ['Existing'])
        self.assertEqual(db.one("SELECT count(*) FROM query_audit WHERE operation='tagger_snapshot_conflict'")[0], 1)
