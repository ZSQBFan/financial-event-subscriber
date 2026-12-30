"""Exhausted local Tagger failures preserve independent, whole article paths."""
import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.config import REPAIR_LIMIT
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.path_isolation import isolate_tagger_paths
from demo_superagent1.model import ModelResult
from demo_superagent1.object_tagging import gate_objects
from demo_superagent1.objects import load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import (
    PathsAcceptanceModel, TypedPathsAcceptanceModel, article, existing, path, seed_object,
)


class TaggerPathIsolationTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.sink = self.directory / 'sink.sqlite'
        self.db = Database(self.directory / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.root = seed_object(self.db, 'Root')
        self.child = seed_object(self.db, 'Child', [self.root])
        self.other = seed_object(self.db, 'Other')
        self.message = article('isolate', 'Root', 'Child', 'Other')
        self.good = path(existing(self.root, 'Root'), existing(self.child, 'Child'))
        self.bad = path(existing(self.other, 'Other'), existing(self.child, 'fabricated quote'))

    def dispatch(self, model, deliver=None):
        return run_pipeline(self.db, model, deliver or (lambda payload: sqlite_delivery(self.sink, payload)),
                            taggers=1, reviewers=1, poll_interval=.001)

    def test_exhausted_local_path_keeps_independent_complete_chain_with_audit(self):
        original = [self.bad, self.good]
        model = TypedPathsAcceptanceModel({'isolate': deepcopy(original)})
        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 0):
            enqueue(self.db, self.message)
            outcome = self.dispatch(model)

        self.assertEqual(outcome['delivered'], 1, outcome)
        self.assertEqual([tuple(row) for row in self.db.all('SELECT ticket_type,state FROM dual_tickets')],
                         [('TAGGER_AW', 'COMMITTED')])
        saved, = load_paths(self.db, 'isolate')
        self.assertEqual([node['object_id'] for node in saved['nodes']], [self.root, self.child])
        self.assertEqual([node['quote'] for node in saved['nodes']], ['Root', 'Child'])
        self.assertEqual({row['tag_name'] for row in self.db.all('SELECT tag_name FROM message_tags')},
                         {'Root', 'Child'})
        isolated, = self.db.all("SELECT * FROM query_audit WHERE operation='tagger_path_isolation'")
        details = json.loads(isolated['output_json'])
        self.assertEqual(details['retained_path_indices'], [1])
        self.assertEqual(details['rejected_paths'][0]['index'], 0)
        self.assertIn('/paths/0/nodes/1/quote', details['rejected_paths'][0]['feedback'])
        self.assertEqual(details['rejected_paths'][0]['path'], self.bad)
        self.assertEqual(original, [self.bad, self.good])

    def test_all_bad_paths_remain_failed_without_leaking_valid_prefix_nodes(self):
        model = PathsAcceptanceModel({'isolate': [self.bad]})
        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 0):
            outcome = ingest_message(self.db, self.message, model)

        self.assertEqual(outcome['status'], 'needs_review', outcome)
        self.assertEqual(load_paths(self.db, 'isolate'), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        row, = self.db.all("SELECT output_json FROM query_audit WHERE operation='tagger_path_isolation'")
        self.assertEqual(json.loads(row['output_json'])['retained_path_indices'], [])

    def test_normal_repair_budget_routes_independent_path_even_when_aw_rejects(self):
        incoming = {**self.message, 'body': self.message['body'] + ' Novel'}
        pending = path(existing(self.root, 'Root'),
                       {'name': 'Novel', 'scope_hint': 'Novel tracking object', 'quote': 'Novel'})
        def provisional_create(ticket, request, message, context):
            return {'decision': 'create', 'reason': 'Independently scoped fixture concept.',
                    'object_ref': request['object_ref'], 'name': request['name'],
                    'one_liner': 'Novel tracking object', 'scope_hint': 'Novel tracking object'}

        def reject_article(ticket, message, context):
            self.assertEqual(context['path']['nodes'][1]['quote'], 'Novel')
            self.assertEqual(context['provisional_catalog_snapshot']['dependencies'][0]['request']['name'], 'Novel')
            with Database.review_reader(self.db.path) as reader:
                self.assertEqual(reader.one('SELECT count(*) FROM message_tags')[0], 0)
                self.assertEqual(reader.one('SELECT count(*) FROM object_nodes')[0], 3)
                self.assertEqual(reader.one('SELECT count(*) FROM object_edges')[0], 1)
            return {'decision': 'reject'}

        model = TypedPathsAcceptanceModel({'isolate': [self.bad, pending]}, aw=reject_article, cw=provisional_create)
        repairs = [ModelResult({'patches': [{'path': '/paths/0/nodes/1/quote',
                                           'value': f'fabricated-{number}'}]},
                               'fake', 'fixture', '', 0)
                   for number in range(1, REPAIR_LIMIT + 1)]
        with patch.object(model, 'repair_tag', side_effect=repairs) as repair:
            enqueue(self.db, incoming)
            outcome = self.dispatch(model)

        self.assertEqual(REPAIR_LIMIT, 3)
        self.assertEqual(repair.call_count, 3)
        # The independent path reaches CW and AW after the unrelated bad path
        # exhausts its repair budget, but an AW rejection must not publish it.
        self.assertEqual(outcome['delivered'], 0, outcome)
        self.assertEqual([item[0]['name'] for item in model.catalog_routes], ['Novel'])
        self.assertEqual(len(model.catalog_reviews), 1)
        self.assertEqual(len(model.article_reviews), 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        typed = dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW'"))
        self.assertEqual(typed['state'], 'COMMITTED', typed)
        self.assertEqual(json.loads(typed['result_json'])['decision']['decision'], 'reject')
        self.assertEqual(self.db.one("SELECT count(*) FROM model_runs WHERE role LIKE 'superagent-1:%'")[0], 4)
        isolated, = self.db.all("SELECT output_json FROM query_audit WHERE operation='tagger_path_isolation'")
        details = json.loads(isolated['output_json'])
        self.assertEqual(details['retained_path_indices'], [1])
        self.assertEqual(details['rejected_paths'][0]['index'], 0)
        self.assertEqual(details['rejected_paths'][0]['path']['nodes'][1]['quote'], 'fabricated-3')
        self.assertEqual(model.catalog_routes[0][0]['quote'], 'Novel')
        self.assertEqual(self.db.all('SELECT tag_name FROM message_tags'), [])
        self.assertEqual(load_paths(self.db, 'isolate'), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 3)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 1)

    def test_reingest_and_delivery_are_idempotent_after_path_isolation(self):
        model = TypedPathsAcceptanceModel({'isolate': [self.bad, self.good]})
        deliveries = []

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            deliveries.append((payload, receipt))
            return receipt

        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 0), \
                patch.object(model, 'tag', wraps=model.tag) as tag:
            enqueue(self.db, self.message)
            first = self.dispatch(model, deliver)
            enqueue(self.db, self.message)
            second = self.dispatch(model, deliver)

        self.assertEqual(first['delivered'], 1, first)
        self.assertEqual(second['delivered'], 0, second)
        self.assertEqual(tag.call_count, 1)
        self.assertEqual(len(model.article_reviews), 1)
        self.assertEqual(len(load_paths(self.db, 'isolate')), 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0], 1)
        self.assertEqual(self.db.one("SELECT count(*) FROM query_audit WHERE operation='tagger_path_isolation'")[0], 1)
        (payload, receipt), = deliveries
        duplicate = sqlite_delivery(self.sink, payload)
        self.assertEqual(receipt['event_id'], duplicate['event_id'])
        self.assertFalse(receipt['duplicate'])
        self.assertTrue(duplicate['duplicate'])

    def test_mixed_global_failure_does_not_preserve_even_a_complete_path(self):
        model = PathsAcceptanceModel({'isolate': []})
        invalid = ModelResult({'paths': [self.bad, self.good], 'tags': 'not-an-array'},
                              'fake', 'fixture', '', 0)
        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 0), \
                patch.object(model, 'tag', return_value=invalid):
            outcome = ingest_message(self.db, self.message, model)

        self.assertEqual(outcome['status'], 'needs_review', outcome)
        self.assertEqual(load_paths(self.db, 'isolate'), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)

    def test_bad_patch_of_good_sibling_cannot_trigger_isolation(self):
        model = PathsAcceptanceModel({'isolate': [self.bad, self.good]})
        malicious_patch = ModelResult({'patches': [
            {'path': '/paths/1/nodes/0/quote', 'value': 'Other'},
        ]}, 'fake', 'fixture', '', 0)
        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 1), \
                patch.object(model, 'repair_tag', return_value=malicious_patch) as repair:
            outcome = ingest_message(self.db, self.message, model)

        self.assertEqual(outcome['status'], 'needs_review', outcome)
        self.assertEqual(repair.call_count, 1)
        self.assertEqual(load_paths(self.db, 'isolate'), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(self.db.one("SELECT count(*) FROM query_audit WHERE operation='tagger_path_isolation'")[0], 0)

    def test_transport_failure_during_repair_remains_a_failure(self):
        model = PathsAcceptanceModel({'isolate': [self.bad, self.good]})
        failed = ModelResult(None, 'fake', 'fixture', '', 0, error='transport unavailable')
        with patch('demo_superagent1.flow.intake.REPAIR_LIMIT', 1), \
                patch.object(model, 'repair_tag', return_value=failed):
            outcome = ingest_message(self.db, self.message, model)

        self.assertEqual(outcome['status'], 'model_failed', outcome)
        self.assertEqual(load_paths(self.db, 'isolate'), [])

    def test_isolation_keeps_original_indexes_when_middle_chain_is_bad(self):
        other = path(existing(self.other, 'Other'))
        payload = {'paths': [self.good, self.bad, other]}
        pristine = deepcopy(payload)
        index = load_object_index(self.db)
        feedback = {}
        gate_objects(self.message, payload, index, feedback=feedback)

        gated, details = isolate_tagger_paths(self.message, payload, index, feedback)

        self.assertEqual(details['retained_path_indices'], [0, 2])
        self.assertEqual(details['rejected_paths'][0]['index'], 1)
        self.assertIn('/paths/1/nodes/1/quote', details['rejected_paths'][0]['feedback'])
        self.assertEqual([[node['object_id'] for node in row['nodes']] for row in gated['paths']],
                         [[self.root, self.child], [self.other]])
        self.assertEqual(payload, pristine)

    def test_unknown_or_unseen_object_rejects_whole_path_without_changing_index(self):
        for identity, visible in [('unknown-object', None), (self.child, {self.root, self.other})]:
            with self.subTest(identity=identity):
                bad = path(existing(self.other, 'Other'), existing(identity, 'Child'))
                payload = {'paths': [bad, path(existing(self.root, 'Root'))]}
                index = load_object_index(self.db)
                before = deepcopy(index)
                feedback = {}
                gate_objects(self.message, payload, index, feedback=feedback, visible_ids=visible)

                gated, details = isolate_tagger_paths(self.message, payload, index, feedback, visible_ids=visible)

                self.assertEqual(details['retained_path_indices'], [1])
                self.assertEqual(len(gated['paths']), 1)
                self.assertEqual([node['object_id'] for node in gated['paths'][0]['nodes']], [self.root])
                self.assertEqual(index, before)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 3)

    def test_duplicate_path_global_failure_is_not_silently_deduplicated(self):
        payload = {'paths': [self.good, deepcopy(self.good)]}
        index = load_object_index(self.db)
        feedback = {}
        gate_objects(self.message, payload, index, feedback=feedback)

        gated, details = isolate_tagger_paths(self.message, payload, index, feedback)

        self.assertIsNone(gated)
        self.assertEqual(details, {})

    def test_stale_feedback_cannot_select_or_renumber_other_paths(self):
        index = load_object_index(self.db)
        payload = {'paths': [self.bad, self.good]}

        for feedback in ({'/paths/1/nodes/1/quote': 'stale index'},
                         {'/paths/999/nodes': 'outside array'},
                         {'': 'global patch error'}):
            with self.subTest(feedback=feedback):
                gated, details = isolate_tagger_paths(self.message, payload, index, feedback)
                self.assertIsNone(gated)
                self.assertEqual(details, {})


if __name__ == '__main__':
    unittest.main()
