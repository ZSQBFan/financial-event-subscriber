"""Independent article-path acceptance through production business entrypoints."""
from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.review import review_batch
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.tests.paths_acceptance_fixture import (
    PathsAcceptanceModel, approve_existing_path, article, existing, path, seed_object,
)


class ArticlePathsAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(self.directory / 'source.sqlite')
        self.addCleanup(lambda: self.db.close())
        self.sink = self.directory / 'sink.sqlite'
        self.ids = {}
        parent = []
        for name in ('Semiconductors', 'NVIDIA', 'NVIDIA architecture', 'Hopper'):
            identity = seed_object(self.db, name, parent)
            self.ids[name] = identity
            parent = [identity]

    def known_path(self, *names):
        return path(*(existing(self.ids[name], name) for name in names))

    def direct_names(self, mid):
        return {row['tag_name'] for row in self.db.all(
            'SELECT tag_name FROM message_tags WHERE message_id=?', (mid,))}

    def test_complete_known_root_path_attaches_every_explicit_level(self):
        names = ('Semiconductors', 'NVIDIA', 'NVIDIA architecture', 'Hopper')
        model = PathsAcceptanceModel({'full': [self.known_path(*names)]})
        enqueue(self.db, article('full', *names))
        report = run_pipeline(self.db, model, lambda payload: sqlite_delivery(self.sink, payload),
                              poll_interval=.01)
        self.assertEqual(report['delivered'], 1, report)
        self.assertEqual(self.direct_names('full'), set(names), report)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        from demo_superagent1.paths import load_paths
        saved, = load_paths(self.db, 'full')
        self.assertEqual([node['object_id'] for node in saved['nodes']],
                         [self.ids[name] for name in names])
        self.assertEqual([node['quote'] for node in saved['nodes']], list(names))

    def test_cross_level_article_path_goes_through_worker_without_adding_catalog_middle_node(self):
        names = ('Semiconductors', 'Hopper')
        model = PathsAcceptanceModel(
            {'cross-level': [self.known_path(*names)]},
            review=lambda ticket, evidence, index: approve_existing_path(ticket, evidence, index),
        )
        outcome = ingest_message(self.db, article('cross-level', *names), model)
        self.assertEqual(outcome['status'], 'waiting_review', outcome)
        self.assertEqual(self.direct_names('cross-level'), set())
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 3)

        reviewed, = review_batch(self.db, model, concurrency=1)

        self.assertEqual(reviewed['action'], 'merge')
        self.assertEqual(self.direct_names('cross-level'), set(names))
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 3)
        from demo_superagent1.paths import load_paths
        saved, = load_paths(self.db, 'cross-level')
        self.assertEqual([node['name'] for node in saved['nodes']], list(names))

    def test_non_root_singleton_path_goes_through_worker(self):
        model = PathsAcceptanceModel(
            {'singleton': [self.known_path('Hopper')]},
            review=lambda ticket, evidence, index: approve_existing_path(ticket, evidence, index),
        )

        outcome = ingest_message(self.db, article('singleton', 'Hopper'), model)

        self.assertEqual(outcome['status'], 'waiting_review', outcome)
        reviewed, = review_batch(self.db, model, concurrency=1)
        self.assertEqual(reviewed['action'], 'merge')
        self.assertEqual(self.direct_names('singleton'), {'Hopper'})
        self.assertEqual(len(model.reviews), 1)
        from demo_superagent1.paths import load_paths
        saved, = load_paths(self.db, 'singleton')
        self.assertEqual([node['name'] for node in saved['nodes']], ['Hopper'])

    def test_worker_rejects_one_path_level_and_keeps_other_approved_levels(self):
        names = ('Semiconductors', 'NVIDIA', 'Hopper')
        quote = 'NVIDIA appears only in the source credit.'

        def review(ticket, evidence, index):
            decision = approve_existing_path(ticket, evidence, index, actions={1: 'reject'})
            decision['path_review'][1].update(source=evidence[0]['message_id'], quote=quote,
                                              reason='NVIDIA is credited as source, not discussed as a subject.')
            return decision

        model = PathsAcceptanceModel({'partial-rejection': [self.known_path(*names)]}, review=review)
        message = article('partial-rejection', *names)
        message['body'] += ' ' + quote
        outcome = ingest_message(self.db, message, model)
        self.assertEqual(outcome['status'], 'waiting_review', outcome)

        review_batch(self.db, model, concurrency=1)

        self.assertEqual(self.direct_names('partial-rejection'), {'Semiconductors', 'Hopper'})
        from demo_superagent1.paths import load_paths
        saved, = load_paths(self.db, 'partial-rejection')
        self.assertEqual([node['name'] for node in saved['nodes']], ['Semiconductors', 'Hopper'])
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 3)

    def test_one_message_can_match_multiple_paths_without_composing_them(self):
        from demo_superagent1.objects import apply_placement
        from demo_superagent1.paths import query_path_messages

        cooling = seed_object(self.db, 'Cooling')
        parents = [row['parent_id'] for row in self.db.all(
            'SELECT parent_id FROM object_edges WHERE child_id=?', (self.ids['Hopper'],))]
        with self.db.transaction() as conn:
            apply_placement(conn, self.ids['Hopper'], {'parent_ids': [*parents, cooling]}, 'fixture')
        first = self.known_path('Semiconductors', 'NVIDIA', 'NVIDIA architecture', 'Hopper')
        second = path(existing(cooling, 'Cooling'), existing(self.ids['Hopper'], 'Hopper'))
        model = PathsAcceptanceModel({'multi': [first, second]})

        outcome = ingest_message(self.db, article('multi', 'Semiconductors', 'NVIDIA',
                                                   'NVIDIA architecture', 'Cooling', 'Hopper'), model)

        self.assertEqual(outcome['status'], 'tagged', outcome)
        self.assertEqual([row['id'] for row in query_path_messages(
            self.db, [self.ids['Semiconductors'], self.ids['NVIDIA']])], ['multi'])
        self.assertEqual([row['id'] for row in query_path_messages(
            self.db, [cooling, self.ids['Hopper']])], ['multi'])
        self.assertEqual(query_path_messages(self.db, [self.ids['NVIDIA'], cooling]), [])
        self.assertEqual(query_path_messages(self.db, [self.ids['NVIDIA'], self.ids['Semiconductors']]), [])
        self.assertEqual([row['id'] for row in query_path_messages(
            self.db, [self.ids['Hopper']])], ['multi'])


if __name__ == '__main__':
    unittest.main()
