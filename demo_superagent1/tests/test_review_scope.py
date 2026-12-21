"""Worker view and dependency checks through real coordinator/tool entrypoints."""
import json
from unittest.mock import patch

from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result
from demo_superagent1.tests.review_tree_fixture import TreeCase
from demo_superagent1.flow.worker import WorkerFormatError, validate_worker_decision


class ReviewScopeTests(TreeCase):
    def prepare(self, tool=None, decision=None):
        ticket = self.propose('news', 'Blackwell')
        self.model = ModelAdapter('live')
        self.coordinator = ReviewCoordinator(self.db, self.model)
        self.claim = self.coordinator.claim(ticket)
        self.decision = decision or {
            'decision': 'approve', 'kind': 'object', 'tag_name': 'Blackwell', 'aliases': [],
            'one_liner': 'GPU', 'scope_hint': 'GPU', 'research_body': 'New GPU',
            'placement': {'parent_ids': [self.ids['NVIDIA']]},
            'external_citations': [fixture_citation('gpu', 'GPU')],
        }

        def reply(prompt, context, **kwargs):
            self.context = context
            if tool:
                self.assertIn('local_tool', kwargs)
                tool(kwargs['local_tool'])
            return live_review_result(self.decision, 'live', 'fixture', prompt, 0)

        with patch.object(self.model, 'request', side_effect=reply):
            self.review = self.coordinator.prepare_serial(self.claim)
        return self.review

    def commit(self, expected):
        reply = ModelResult({'action': 'keep', 'reason': 'Review changes'}, 'live', 'fixture', '', 0)
        with patch.object(self.model, 'request', return_value=reply) as followup:
            result = self.coordinator.commit(self.claim, self.review)
        self.assertEqual(result['conflicts'], expected, result)
        self.assertEqual(followup.call_count, expected)
        return result

    def test_initial_view_has_roots_and_only_related_tree_details(self):
        self.prepare()
        names = {row['name'] for row in self.context['full_tag_index']}
        self.assertIn('Hopper', names)
        self.assertNotIn('Energy', names)
        self.assertNotIn('Nuclear', names)
        root = next(row for row in self.context['root_objects'] if row['name'] == 'Energy')
        self.assertIn('scope_hint', root)
        self.assertIn('aliases', root)
        index = self.context['other_root_children']
        power = next(row for row in index[self.ids['Energy']] if row['name'] == 'Power')
        self.assertEqual(set(power), {'id', 'name', 'has_children'})

    def test_empty_cross_tree_query_is_rechecked(self):
        def lookup(tool):
            self.assertEqual(tool('review_catalog', {'queries': ['atomic fixture']})['matches'],
                             {'atomic fixture': []})
        self.prepare(lookup)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", ('["atomic fixture"]',))
        self.commit(1)

    def test_used_root_records_top_level_comparison(self):
        self.prepare()
        self.review.result.payload['used_root_ids'] = [self.ids['Energy']]
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Compared energy scope changed' WHERE name='Energy'")
        self.commit(1)

    def test_unknown_or_nonroot_used_root_is_format_error(self):
        self.prepare()
        for ids in (['missing-root'], [self.ids['NVIDIA']]):
            with self.subTest(ids=ids), self.assertRaises(WorkerFormatError):
                validate_worker_decision(self.db, self.review.snapshot.detail,
                                         {**self.decision, 'used_root_ids': ids}, live=True,
                                         research=self.review.result.tool_calls)

    def test_malformed_placement_reaches_validation_without_guard_crash(self):
        self.prepare()
        for placement in ({'parent_ids': None}, {'new_nodes': None}, {'reparent': None},
                          {'reparent': [{'add_parent_ids': None}]}, {'new_nodes': [{'parent_ids': None}]}):
            with self.subTest(placement=placement):
                self.review.snapshot.index.candidate_nodes({**self.decision, 'placement': placement}, 'Blackwell')

    def test_resume_reuses_checkpoint_after_unrelated_change(self):
        self.prepare(lambda tool: tool('review_catalog', {'queries': ['Atomic fixture']}))
        with patch('demo_superagent1.flow.review.apply_worker_decision', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.coordinator.commit(self.claim, self.review)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Unrelated update' WHERE name='Nuclear'")
        ticket = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (self.claim.ticket_id,)))
        resumed = self.coordinator.claim(ticket)
        with patch.object(self.model, 'request', side_effect=AssertionError('Checkpoint should be reused')):
            saved = self.coordinator.prepare_serial(resumed)
        self.assertIsNotNone(saved.checkpoint_id)
        self.assertTrue(saved.snapshot.index.queries)

    def test_resume_rechecks_new_cross_tree_candidate_alias(self):
        self.prepare()
        with patch('demo_superagent1.flow.review.apply_worker_decision', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.coordinator.commit(self.claim, self.review)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", ('["Blackwell"]',))
        ticket = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (self.claim.ticket_id,)))
        resumed = self.coordinator.claim(ticket)
        response = live_review_result(self.decision, 'live', 'fixture', '', 0)
        with patch.object(self.model, 'request', return_value=response) as requests:
            saved = self.coordinator.prepare_serial(resumed)
        self.assertIsNone(saved.checkpoint_id)
        requests.assert_called_once()

    def test_cross_tree_details_dependency_survives_checkpoint(self):
        def lookup(tool):
            target, = tool('review_catalog', {'queries': ['Nuclear']})['matches']['Nuclear']
            self.assertEqual(target['parents'], [self.ids['Power']])
        self.prepare(lookup)
        self.commit(0)
        saved = self.db.one("SELECT response_json FROM model_runs WHERE role=?", (f'worker:{self.claim.ticket_id}',))
        reads = json.loads(saved[0])['repair']['catalog_reads']
        self.assertTrue(reads['queries'])
        self.assertIn(self.ids['Energy'], reads['roots'])

    def test_unrelated_leaf_deletion_does_not_reconsider(self):
        self.prepare()
        with self.db.transaction() as conn:
            conn.execute("DELETE FROM object_edges WHERE child_id=?", (self.ids['Nuclear'],))
            conn.execute("DELETE FROM object_nodes WHERE id=?", (self.ids['Nuclear'],))
            conn.execute("DELETE FROM tags WHERE name='Nuclear'")
        self.commit(0)

    def test_opened_cross_tree_business_change_reconsiders(self):
        self.prepare(lambda tool: tool('object_children', {'parent_ids': [self.ids['Power']]}))
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed output' WHERE name='Nuclear'")
        self.commit(1)

    def test_replacement_query_miss_becomes_alias_before_commit(self):
        ticket = self.propose('replacement', 'Blackwell', body='Blackwell considers an Atomic fixture.')
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        claim = coordinator.claim(ticket)
        stages = []

        def reply(prompt, context, **kwargs):
            if 'previous_decision' in context:
                stages.append('continue')
                changes = context['changes']['catalog_queries']
                self.assertEqual(changes[0]['before']['matches']['Atomic fixture'], [])
                self.assertEqual(changes[0]['after']['matches']['Atomic fixture'][0]['name'], 'Nuclear')
                payload = {'action': 'keep', 'reason': 'Recheck existing alternatives.'}
            elif 'rejection' in context:
                stages.append('lookup')
                found = kwargs['local_tool']('review_catalog', {'queries': ['Atomic fixture']})['matches']['Atomic fixture']
                payload = {'action': 'existing' if found else 'none', 'reason': 'Resolve known alternative.',
                           'message_assessments': [{'message_id': 'replacement', 'quote': 'Atomic fixture',
                                                   'applicability': 'applies' if found else 'does_not_apply',
                                                   'reason': 'Explicit alias mention.'}]}
                if found:
                    payload['tag_name'] = found[0]['name']
                else:
                    with self.db.transaction() as conn:
                        conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", ('["Atomic fixture"]',))
            else:
                stages.append('initial')
                payload = {'decision': 'reject', 'research_body': 'Proposal lacks an independent scope.'}
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            outcome = coordinator.commit(claim, coordinator.prepare_serial(claim))
        self.assertEqual(outcome['conflicts'], 1)
        self.assertEqual(stages, ['initial', 'lookup', 'continue', 'lookup'])
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags')[0], 'Nuclear')

    def test_unrelated_modification_reuse_is_not_counted_as_addition(self):
        self.prepare()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Unrelated' WHERE name='Nuclear'")
        result = self.commit(0)
        self.assertFalse(result['catalog_addition_reused'])
        self.assertTrue(result['catalog_change_reused'])

    def test_continuation_does_not_send_unrelated_new_canonical_names(self):
        self.prepare()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed relevant sibling' WHERE name='Hopper'")
            conn.execute("INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
                         "VALUES ('Wind','object','Wind','Wind','fixture','now')")
            from demo_superagent1.objects import ensure_object, apply_placement
            identity = ensure_object(conn, 'Wind')
            apply_placement(conn, identity, {'parent_ids': [self.ids['Power']]}, 'fixture')

        def reply(prompt, context, **kwargs):
            self.assertNotIn('Wind', context['new_canonical_names'])
            self.assertNotIn('Wind', {row['after']['name'] for row in context['changes']['catalog'] if row['after']})
            return ModelResult({'action': 'keep', 'reason': 'Sibling scope checked.'}, 'live', 'fixture', prompt, 0)

        with patch.object(self.model, 'request', side_effect=reply):
            result = self.coordinator.commit(self.claim, self.review)
        self.assertEqual(result['conflicts'], 1)
