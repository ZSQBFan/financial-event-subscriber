from __future__ import annotations

import threading
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter
from demo_superagent1.pipeline import ingest_message, list_pending_tickets, review_pending


class ParallelReviewTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.db = Database(Path(folder) / 'batch.sqlite')
        self.addCleanup(self.db.close)
        for name in ('Alpha', 'Beta'):
            ingest_message(self.db, {'id': name, 'title': name, 'body': name}, ModelAdapter())
        self.tickets = list_pending_tickets(self.db)
        self.assertEqual([ticket['proposed_name'] for ticket in self.tickets], ['Alpha', 'Beta'])

    def test_ordered_commit_rechecks_a_stale_tag_index(self):
        barrier = threading.Barrier(2)
        beta_finished = threading.Event()
        observed = []
        coordinator = threading.get_ident()
        outer = self

        class Reviewer(ModelAdapter):
            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                name = ticket['proposed_name']
                names = [tag['name'] for tag in index]
                observed.append((name, names))
                if not names:
                    outer.assertNotEqual(threading.get_ident(), coordinator)
                    barrier.wait(5)
                    if name == 'Alpha':
                        outer.assertTrue(beta_finished.wait(5))
                    else:
                        beta_finished.set()
                return super().review(ticket, evidence, index, feedback, history_lookup)

        outputs = review_pending(self.db, Reviewer(), concurrency=2)
        self.assertEqual([row['ticket_id'] for row in outputs], [ticket['id'] for ticket in self.tickets])
        self.assertEqual([(name, tags) for name, tags in observed if tags], [('Beta', ['Alpha'])])
        self.assertEqual([row['conflicts'] for row in outputs], [0, 1])
        self.assertEqual([row['re_reviews'] for row in outputs], [0, 1])
        self.assertEqual([row['tag_name'] for row in self.db.all('SELECT tag_name FROM worker_decisions ORDER BY rowid')],
                         ['Alpha', 'Beta'])
        self.assertEqual(self.db.one("SELECT count(*) AS n FROM handoffs WHERE status='ready'")['n'], 2)
        self.assertEqual(review_pending(self.db, Reviewer(), concurrency=2), [])

    def test_running_claim_can_be_recovered_and_old_result_cannot_commit(self):
        from demo_superagent1.review_batch import ReviewCoordinator

        coordinator = ReviewCoordinator(self.db, ModelAdapter())
        claim = coordinator.claim(self.tickets[0])
        prepared = coordinator.prepare_serial(claim)
        resumed = review_pending(self.db, ModelAdapter(), concurrency=1)
        self.assertEqual([row['action'] for row in resumed], ['new', 'new'])
        self.assertEqual(coordinator.commit(claim, prepared)['status'], 'superseded')
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 2)

    def test_shared_message_and_aliases_match_serial_results(self):
        class SharedReviewer(ModelAdapter):
            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                result = super().review(ticket, evidence, index, feedback, history_lookup)
                if ticket['proposed_name'] == 'Delta' and any(tag['name'] == 'Gamma' for tag in index):
                    result.payload.update(decision='approve_with_changes', change='merge_to_existing',
                                          merge_to_existing='Gamma', aliases=['Delta'])
                return result

        def run(db, concurrency):
            ingest_message(db, {'id': 'shared', 'title': 'Gamma Delta', 'body': 'Gamma Delta'}, ModelAdapter())
            rows = review_pending(db, SharedReviewer(), concurrency=concurrency)
            return ([row['action'] for row in rows if row.get('tag_name') in ('Gamma', 'Delta')],
                    tuple(db.one("SELECT name,aliases_json FROM tags WHERE name='Gamma'")),
                    [tuple(row) for row in db.all("SELECT message_id, tag_name FROM message_tags WHERE message_id='shared'")],
                    db.one("SELECT count(*) FROM handoffs WHERE message_id='shared' AND status='ready'")[0])

        other = Database(Path(self.db.path).with_name('serial.sqlite'))
        self.addCleanup(other.close)
        for name in ('Alpha', 'Beta'):
            ingest_message(other, {'id': name, 'title': name, 'body': name}, ModelAdapter())
        serial = run(other, 1)
        self.assertEqual(serial, (['new', 'merge'], ('Gamma', '["Delta"]'), [('shared', 'Gamma')], 1))
        self.assertEqual(run(self.db, 2), serial)
