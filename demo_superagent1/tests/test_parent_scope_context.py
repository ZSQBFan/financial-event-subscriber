"""Offline regressions for the Worker catalogue parent-scope contract."""
from unittest.mock import patch

from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.flow.worker import WorkerFormatError
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.review_tree_fixture import TreeCase


class ParentScopeContextTests(TreeCase):
    def prepare(self, name='Blackwell', suggested='NVIDIA', tool=None, placement=None):
        ticket = self.propose('news', name, suggested)
        self.model = ModelAdapter('live')
        self.coordinator = ReviewCoordinator(self.db, self.model)
        self.claim = self.coordinator.claim(ticket)
        # A real-shaped URL and a mocked fetch trace; no network call is made.
        url = 'https://www.nvidia.com/en-us/data-center/'
        self.decision = {'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
                         'one_liner': name, 'scope_hint': name, 'research_body': 'Verified fixture object',
                         'placement': placement or {},
                         'external_citations': [{'source_url': url, 'quote': name}]}

        def reply(prompt, context, **kwargs):
            self.context = context
            if tool:
                tool(kwargs['local_tool'])
            return ModelResult(self.decision, 'live', 'fixture', prompt, 0, tool_calls=[
                {'name': 'web_fetch', 'arguments': {'url': url}, 'result': {'content': name}}])

        with patch.object(self.model, 'request', side_effect=reply):
            self.review = self.coordinator.prepare_serial(self.claim)
        return self.review.snapshot.index

    def test_injected_exact_suggested_parent_is_full_detail_and_counts_as_read(self):
        parent = self.ids['NVIDIA']
        placement = {'parent_ids': [parent]}
        index = self.prepare(placement=placement)
        self.assertEqual(self.context['suggested_parent_objects'], [index.trees.nodes[parent]])
        index.validate_new_parent_scope(self.decision, 'Blackwell')
        result = self.coordinator.commit(self.claim, self.review)
        self.assertEqual(result.get('action'), 'new', result)

    def test_complete_root_and_related_detail_rows_already_shown_need_no_lookup(self):
        index = self.prepare()
        for field, name in (('root_objects', 'Energy'), ('full_tag_index', 'Hopper')):
            with self.subTest(field=field):
                parent = self.ids[name]
                self.assertIn(index.trees.nodes[parent], self.context[field])
                self.decision['placement'] = {'parent_ids': [parent]}
                index.validate_new_parent_scope(self.decision, 'Blackwell')

    def test_unshown_light_id_only_and_stale_context_rows_do_not_count(self):
        from demo_superagent1.flow.review_scope import ScopedReviewIndex

        prior = self.prepare()
        parent = self.ids['Energy']
        row = prior.trees.nodes[parent]
        cases = ({}, {'root_objects': [parent]}, {'root_objects': [{'id': parent}]},
                 {'root_objects': [{key: row[key] for key in ('id', 'name', 'has_children')}]},
                 {'full_tag_index': [{**row, 'scope_hint': 'Outdated scope'}]},
                 {'other_root_children': {parent: [row]}})
        self.decision['placement'] = {'parent_ids': [parent]}
        for context in cases:
            with self.subTest(context=context):
                index = ScopedReviewIndex(self.db, self.review.snapshot.detail, prior.catalog)
                index.record_context_reads(context)
                with self.assertRaises(WorkerFormatError) as error:
                    index.validate_new_parent_scope(self.decision, 'Blackwell')
                feedback = error.exception.feedback['/placement/parent_ids']
                for expected in ('/placement/parent_ids', parent, '收到', '期望', 'object_details'):
                    self.assertIn(expected, feedback)

    def test_context_detail_checkpoint_restores_roots_without_locking_their_trees(self):
        from demo_superagent1.flow.review_scope import ScopedReviewIndex
        from demo_superagent1.objects import load_object_index

        parent = self.ids['Energy']
        index = self.prepare(placement={'parent_ids': [parent]})
        metadata = index.metadata()
        self.assertNotIn(parent, metadata['node_ids'])
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Unrelated leaf update' WHERE name='Nuclear'")
        restored = ScopedReviewIndex(self.db, self.review.snapshot.detail, load_object_index(self.db))
        self.assertTrue(restored.restore(metadata))
        restored.validate_new_parent_scope(self.decision, 'Blackwell')
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed root definition' WHERE name='Energy'")
        self.assertFalse(ScopedReviewIndex(self.db, self.review.snapshot.detail, load_object_index(self.db)).restore(metadata))

    def test_changed_context_parent_requires_reshowing_after_inherit(self):
        from demo_superagent1.flow.review_scope import ScopedReviewIndex
        from demo_superagent1.objects import load_object_index

        parent = self.ids['Energy']
        index = self.prepare(placement={'parent_ids': [parent]})
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed root definition' WHERE name='Energy'")
        rebased = ScopedReviewIndex(self.db, self.review.snapshot.detail, load_object_index(self.db))
        rebased.inherit(index)
        rebased.parent_context()  # A compact continuation only re-shows suggested NVIDIA.
        with self.assertRaises(WorkerFormatError):
            rebased.validate_new_parent_scope(self.decision, 'Blackwell')
        rebased.context()
        rebased.validate_new_parent_scope(self.decision, 'Blackwell')

    def test_current_root_explicit_exclusion_still_blocks_after_complete_context(self):
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Power supply; excludes Blackwell.' WHERE name='Energy'")
        parent = self.ids['Energy']
        index = self.prepare(placement={'parent_ids': [parent]})
        with self.assertRaises(WorkerFormatError) as error:
            index.validate_new_parent_scope(self.decision, 'Blackwell')
        message = error.exception.feedback['/placement/parent_ids']
        for expected in ('/placement/parent_ids', parent, 'excludes Blackwell', '期望', '调整'):
            self.assertIn(expected, message)

    def test_replayed_detail_reads_need_matching_snapshot(self):
        from demo_superagent1.flow.review_scope import ScopedReviewIndex
        from demo_superagent1.objects import load_object_index

        parent = self.ids['NVIDIA']
        index = self.prepare(placement={'parent_ids': [parent]})
        detail = self.review.snapshot.detail
        restored = ScopedReviewIndex(self.db, detail, index.catalog)
        self.assertTrue(restored.restore(index.metadata()))
        restored.validate_new_parent_scope(self.decision, 'Blackwell')
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed parent scope' WHERE name='NVIDIA'")
        self.assertFalse(ScopedReviewIndex(self.db, detail, load_object_index(self.db)).restore(index.metadata()))

    def test_reading_children_does_not_read_the_parent_row(self):
        parent = self.ids['Power']
        index = self.prepare(tool=lambda call: call('object_children', {'parent_ids': [parent]}),
                             placement={'parent_ids': [parent]})
        self.assertIn(parent, index.node_reads)
        with self.assertRaises(WorkerFormatError) as error:
            index.validate_new_parent_scope(self.decision, 'Blackwell')
        self.assertIn('/placement/parent_ids', error.exception.feedback)
        index.invoke('object_details', {'object_ids': [parent]})
        index.validate_new_parent_scope(self.decision, 'Blackwell')

    def test_inherit_replays_dependency_without_claiming_a_changed_row_was_read(self):
        from demo_superagent1.flow.review_scope import ScopedReviewIndex
        from demo_superagent1.objects import load_object_index

        parent = self.ids['Power']
        index = self.prepare(tool=lambda call: call('object_details', {'object_ids': [parent]}),
                             placement={'parent_ids': [parent]})
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed parent scope' WHERE name='Power'")
        rebased = ScopedReviewIndex(self.db, self.review.snapshot.detail, load_object_index(self.db))
        rebased.inherit(index)
        self.assertEqual(rebased.queries[0]['result']['objects'][parent]['scope_hint'], 'Changed parent scope')
        with self.assertRaises(WorkerFormatError):
            rebased.validate_new_parent_scope(self.decision, 'Blackwell')
        rebased.invoke('object_details', {'object_ids': [parent]})
        rebased.validate_new_parent_scope(self.decision, 'Blackwell')

    def test_known_exclusion_cannot_be_a_parent_even_after_reading_it(self):
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='整机系统及交期；不包含 CDU泵或冷板。' WHERE name='Liquid Cooling'")
        parent = self.ids['Liquid Cooling']
        index = self.prepare(name='CDU 泵', suggested='Liquid Cooling', placement={'parent_ids': [parent]})
        with self.assertRaises(WorkerFormatError) as error:
            index.validate_new_parent_scope(self.decision, 'CDU 泵')
        self.assertIn('CDU 泵', str(error.exception))
        self.assertIn('排除', str(error.exception))
        self.decision['placement'] = {'parent_ids': [self.ids['Cooling']]}
        index.invoke('object_details', {'object_ids': [self.ids['Cooling']]})
        index.validate_new_parent_scope(self.decision, 'CDU 泵')

    def test_only_new_child_edges_require_read_and_local_refs_use_declared_scope(self):
        power, nuclear = self.ids['Power'], self.ids['Nuclear']
        index = self.prepare(placement={'parent_ids': ['new:group'], 'new_nodes': [
            {'ref': 'new:group', 'name': 'GPU Group', 'one_liner': 'Group', 'scope_hint': 'GPU Products'}],
            'reparent': [{'child_id': nuclear, 'add_parent_ids': [power]}]})
        index.validate_new_parent_scope(self.decision, 'Blackwell')
        self.decision['placement']['reparent'].append({'child_id': 'new:group', 'add_parent_ids': [power]})
        with self.assertRaises(WorkerFormatError) as error:
            index.validate_new_parent_scope(self.decision, 'Blackwell')
        self.assertIn('/placement/reparent/1/add_parent_ids', error.exception.feedback)
        self.decision['placement']['reparent'].pop()
        self.decision['placement']['new_nodes'][0]['parent_ids'] = [power]
        with self.assertRaises(WorkerFormatError) as error:
            index.validate_new_parent_scope(self.decision, 'Blackwell')
        self.assertIn('/placement/new_nodes/0/parent_ids', error.exception.feedback)

    def test_unread_actual_parent_never_writes_edge_or_child(self):
        parent = self.ids['Power']
        self.prepare(placement={'parent_ids': [parent]})

        def keeps_unread_parent(ticket, evidence, index, original, feedback, *, draft, rewrite, **kwargs):
            self.assertIn('object_details', feedback['/placement/parent_ids'])
            payload = self.decision if rewrite else {'patches': [{'path': '/placement/parent_ids', 'value': [parent]}]}
            return ModelResult(payload, 'live', 'fixture', '', 0)

        with patch.object(self.model, 'repair_review', side_effect=keeps_unread_parent):
            outcome = self.coordinator.commit(self.claim, self.review)
        self.assertEqual(outcome.get('status'), 'failed', outcome)
        self.assertIn('object_details', outcome['error'])
        self.assertIsNone(self.db.one("SELECT 1 FROM tags WHERE name='Blackwell'"))

    def test_existing_repair_can_read_and_keep_a_valid_new_parent(self):
        parent = self.ids['Power']
        self.prepare(placement={'parent_ids': [parent]})

        def reply(prompt, context, **kwargs):
            self.assertIn('/placement/parent_ids', context['validation_feedback'])
            row = kwargs['local_tool']('object_details', {'object_ids': [parent]})['objects'][parent]
            self.assertEqual(row['name'], 'Power')
            payload = (self.decision if context['repair_mode'] == 'rewrite' else
                       {'patches': [{'path': '/placement/parent_ids', 'value': [parent]}]})
            return ModelResult(payload, 'live', 'fixture', prompt, 0)

        with patch.object(self.model, 'request', side_effect=reply) as requests:
            outcome = self.coordinator.commit(self.claim, self.review)
        requests.assert_called_once()
        self.assertEqual(outcome.get('action'), 'new', outcome)
