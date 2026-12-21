"""Worker semantic contract exercised at the commit boundary."""
import unittest

from ..flow.worker import apply_worker_decision, WorkerFormatError
from ..flow.review_scope import ScopedReviewIndex
from ..flow.tickets import ticket_detail
from ..objects import load_object_index
from ..paths import load_paths, query_path_messages
from . import test_paths_worker as fixture


class SemanticReviewTests(unittest.TestCase):
    seed = fixture.PathsWorkerTests.seed
    setUp = fixture.PathsWorkerTests.setUp
    decision = fixture.PathsWorkerTests.decision

    def split(self):
        return {**self.decision(), 'path_adjustments': [
            {'path_id': 'path_article', 'source': self.mid, 'quote': 'NVIDIA architecture Hopper',
             'reason': 'Two independent topics sharing the company', 'paths': [[0, 1], [0, 2]]}]}

    def test_split_saved_atomically_and_retry_does_not_splice(self):
        d = self.split()
        apply_worker_decision(self.db, 'ticket', d)
        self.assertTrue(apply_worker_decision(self.db, 'ticket', d)['idempotent'])
        saved = load_paths(self.db, self.mid)
        self.assertCountEqual([[n['quote'] for n in p['nodes']] for p in saved],
                              [['NVIDIA', 'NVIDIA architecture'], ['NVIDIA', 'Hopper']])
        mid = self.db.one('select id from object_nodes where tag_name=?', ('NVIDIA architecture',))[0]
        self.assertFalse(query_path_messages(self.db, [mid, self.leaf]))
        self.assertEqual(len(self.db.all('select * from message_tags')), 3)
        self.assertFalse(self.db.all('select * from object_edges'))

    def test_adjustment_requires_local_evidence_and_exact_coverage(self):
        for change in [dict(reason=' '), dict(source='other'), dict(quote='absent'), dict(paths=[[0, 1]]),
                       dict(paths=[[0, 2], [0, 2], [1]]), dict(paths=[[0, 0, 1, 2]]),
                       dict(paths=[[0, 1, 2, True]]), dict(paths=[[0, 1, 2, 3]])]:
            d = self.split()
            d['path_adjustments'][0].update(change)
            with self.subTest(change=change), self.assertRaises(WorkerFormatError):
                apply_worker_decision(self.db, 'ticket', d)
            self.assertFalse(self.db.all('select * from worker_decisions'))
            self.assertFalse(self.db.all('select * from message_tags'))

    def edge(self):
        return dict(child_id='target', parent_id='new:architecture', relation_type='scope_inclusion',
                    fully_covered=True, exclusion_conflict=False, reason='Architecture contains Hopper')

    def test_every_written_edge_needs_full_scope_approval(self):
        d = {**self.decision(), 'placement': {'parent_ids': ['new:architecture']}}
        for invalid in [[], [{**self.edge(), 'relation_type': 'causal'}],
                        [{**self.edge(), 'exclusion_conflict': True}], [{**self.edge(), 'fully_covered': False}],
                        [{**self.edge(), 'parent_id': self.parent}], [self.edge(), self.edge()]]:
            with self.subTest(invalid=invalid), self.assertRaises(WorkerFormatError):
                apply_worker_decision(self.db, 'ticket', {**d, 'edge_reviews': invalid})
            self.assertFalse(self.db.all('select * from object_edges'))
        apply_worker_decision(self.db, 'ticket', {**d, 'edge_reviews': [self.edge()]})
        self.assertEqual(len(self.db.all('select * from object_edges')), 1)

    def test_existing_child_moves_need_both_endpoint_details_under_new_contract(self):
        idx = ScopedReviewIndex(self.db, ticket_detail(self.db, 'ticket'), load_object_index(self.db))
        move = {'child_id': self.leaf, 'add_parent_ids': [self.parent]}
        draft = {'placement': {'reparent': [move]}}
        with self.assertRaises(WorkerFormatError) as caught:
            idx.validate_new_parent_scope(draft, 'Hopper', all_edges=True)
        self.assertIn('/placement/reparent/0/child_id', caught.exception.feedback)
        self.assertIn('/placement/reparent/0/add_parent_ids', caught.exception.feedback)
        idx.include_placement(draft)
        ctx = idx.parent_context()
        self.assertTrue({self.leaf, self.parent} <= {row['id'] for row in ctx['placement_objects']})
        idx.validate_new_parent_scope(draft, 'Hopper', all_edges=True)

    def test_merge_preserves_existing_parent_until_explicit_move(self):
        with self.db.transaction() as conn:
            conn.execute('insert into object_edges values (?,?,?)', (self.leaf, self.parent, 'seed'))
        idx = ScopedReviewIndex(self.db, ticket_detail(self.db, 'ticket'), load_object_index(self.db))
        idx.context()
        decision = dict(decision='approve_with_changes', change='merge_to_existing',
                        merge_to_existing='Hopper', edge_reviews=[])
        for placement in ({}, {'parent_ids': [self.parent]},
                          {'reparent': [dict(child_id=self.leaf, remove_parent_ids=[self.parent])]}):
            idx.validate_new_parent_scope(dict(decision, placement=placement), 'Alias', all_edges=True)
        with self.assertRaises(WorkerFormatError) as caught:
            idx.validate_new_parent_scope(dict(decision, placement={'parent_ids': []}), 'Alias', all_edges=True)
        self.assertIn('remove_parent_ids', caught.exception.feedback['/placement/parent_ids'])

    def test_explicit_single_component_exclusion_with_english_child(self):
        from ..flow.review_scope import _explicit_exclusion
        parent = dict(scope_hint='总指数及各分项对其变动的贡献汇总;排除单一分项指数。')
        child = dict(name='Housing component', one_liner='住房分项指数', scope_hint='住房分项的指数水平及其变动')
        self.assertTrue(_explicit_exclusion(parent, child))
        self.assertFalse(_explicit_exclusion(parent, dict(name='住房贡献', one_liner='仅跟踪分项贡献')))

    def test_context_provides_existing_prefix_and_direct_children(self):
        with self.db.transaction() as conn:
            conn.execute('insert into object_edges values (?,?,?)', (self.leaf, self.parent, 'seed'))
        idx = ScopedReviewIndex(self.db, ticket_detail(self.db, 'ticket'), load_object_index(self.db))
        ctx = idx.context()
        self.assertIn(self.parent, [row['id'] for row in ctx['placement_objects']])
        self.assertIn(self.leaf, [row['id'] for row in ctx['placement_objects']])
        self.assertIn(self.leaf, idx.full_detail_reads)

    def test_rewrite_must_transfer_or_explicitly_withdraw_prefix_parent(self):
        from ..flow.edge_review import intent_errors, placement_intents
        d = self.decision()
        prefix = d['path_review'][1]
        old = {**d, 'placement': {'new_nodes': [{**prefix, 'parent_ids': [self.parent]}]}}
        previous = placement_intents(old)
        self.assertTrue(intent_errors(previous, d))
        fixed = {**d, 'placement': {'reparent': [{'child_id': prefix['ref'], 'add_parent_ids': [self.parent]}]}}
        self.assertFalse(intent_errors(previous, fixed))
        d['withdrawn_edges'] = [dict(child_id=prefix['ref'], parent_id=self.parent, reason='Scope excludes architectures')]
        self.assertFalse(intent_errors(previous, d))

    def test_contradictory_merge_cannot_commit_a_second_object(self):
        d = dict(self.decision(), tag_name='Hopper alternate', change='merge_to_existing',
                 merge_to_existing='Hopper', one_liner='Alternate spelling', scope_hint='Same architecture')
        with self.assertRaises(WorkerFormatError) as error:
            apply_worker_decision(self.db, 'ticket', d)
        self.assertIn('/change', error.exception.feedback)
        self.assertFalse(self.db.all('SELECT * FROM worker_decisions'))
        self.assertFalse(self.db.all("SELECT * FROM tags WHERE name='Hopper alternate'"))
        d['decision'] = 'approve_with_changes'
        d.pop('tag_name')
        apply_worker_decision(self.db, 'ticket', d)
        self.assertEqual(load_paths(self.db, self.mid)[0]['nodes'][-1]['object_id'], self.leaf)
        self.assertEqual(self.db.one('SELECT action FROM worker_decisions')[0], 'merge')

    def test_claimed_literal_reuse_must_match_canonical_or_alias(self):
        import json
        other = self.seed('GPU procurement')
        d = self.decision()
        d['path_review'][1] = dict(path_id='path_article', position=1, action='reuse',
                                   object_id=other, reason='逐字命中该对象')
        with self.assertRaises(WorkerFormatError) as error:
            apply_worker_decision(self.db, 'ticket', d)
        self.assertIn('/path_review/1/object_id', error.exception.feedback)
        self.assertFalse(self.db.all('SELECT * FROM worker_decisions'))
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?',
                         (json.dumps(['NVIDIA architecture']), 'GPU procurement'))
        apply_worker_decision(self.db, 'ticket', d)
        self.assertEqual(load_paths(self.db, self.mid)[0]['nodes'][1]['object_id'], other)
