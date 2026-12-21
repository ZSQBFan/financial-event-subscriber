import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.review import ReviewCoordinator, review_batch
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, fixture_fetches, live_review_result


class PathRepairTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.message = {'id': 'path-repair-one', 'title': 'Copper spread widened'}
        proposal = {'name': 'Copper spread', 'quote': self.message['title'], 'scope_hint': 'Copper spreads'}
        tagger = ModelAdapter('fake')
        tagged = ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)
        with patch.object(tagger, 'tag', return_value=tagged):
            ingest_message(self.db, self.message, tagger)
        self.model = ModelAdapter('live')

    def test_worker_receives_exact_prefix_positions_excluding_each_terminal(self):
        evidence = [{'candidate': {'path': {'path_id': pid, 'nodes': [{'name': n} for n in names]}}}
                    for pid, names in [('single', ['A']), ('triple', ['B', 'C', 'D'])]]
        ctx = self.model._review_context({}, evidence, [], None)
        self.assertEqual(ctx['required_path_review'], [
            {'path_id': 'triple', 'position': 0, 'candidate_name': 'B'},
            {'path_id': 'triple', 'position': 1, 'candidate_name': 'C'}])
        self.assertEqual(self.model._review_context({}, evidence[:1], [], None)['required_path_review'], [])

    def test_terminal_in_prefix_review_requires_structural_rewrite(self):
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        evidence = [{'message_id': 'm', 'candidate': {'path': {'path_id': 'p', 'nodes': [{'name':'X'}]}}}]
        bad = {'path_review': [{'path_id': 'p', 'position': 0, 'action': 'reject', 'reason': 'unrelated'}]}
        self.assertTrue(_requires_structural_worker_rewrite(bad, evidence, {'/path_review/0/position': 'extra'}))
        self.assertFalse(_requires_structural_worker_rewrite(bad, evidence, {'/scope_hint': 'missing'}))

    def test_equal_length_path_review_conflict_requires_structural_rewrite(self):
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        evidence = [{'message_id': 'm', 'candidate': {'path': {'path_id': 'p', 'nodes': [
            {'name': 'A'}, {'name': 'B'}]}}}]
        conflicting = {'path_review': [{
            'path_id': 'p', 'position': 0, 'action': 'reuse', 'reason': 'Same object.',
            'object_id': 'node-a', 'name': 'conflicting field',
        }]}
        feedback = {'/path_review/0/name': 'reuse 判决不使用该字段，请移除冲突字段。'}
        self.assertTrue(_requires_structural_worker_rewrite(conflicting, evidence, feedback))

    def test_repeated_prefix_or_local_reuse_is_repairable_before_write(self):
        from demo_superagent1.flow.path_review import validate_path_review
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        evidence = [{'message_id': self.message['id'], 'message': self.message, 'candidate': {'path': {
            'path_id': 'p', 'nodes': [{'quote': 'Copper'}, {'quote': 'Copper spread'}]}}}]
        node = dict(name='Copper', scope_hint='Market', one_liner='Commodity', ref='new:metal')
        row = dict(path_id='p', position=0, reason='Explicit')
        for prefix in [dict(row, action='new', **node), dict(row, action='reuse', object_id='new:metal')]:
            decision = dict(path_review=[prefix], placement={'new_nodes': [dict(node, ref='new:other')]})
            errors = validate_path_review(self.db, evidence, decision)
            self.assertTrue(errors, prefix)
            self.assertTrue(_requires_structural_worker_rewrite(decision, evidence, errors), errors)
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0], 0)

    def test_merge_id_gets_canonical_name_feedback_during_validation(self):
        from demo_superagent1.flow.worker import validate_worker_decision, WorkerFormatError
        from demo_superagent1.tests.paths_acceptance_fixture import seed_object
        identity = seed_object(self.db, 'Official copper spread')
        decision = dict(self.decision([self.assessments()[0]]), decision='approve_with_changes',
                        change='merge_to_existing', merge_to_existing=identity)
        with self.assertRaises(WorkerFormatError) as context:
            validate_worker_decision(self.db, self.db.one('SELECT * FROM tickets'), decision, live=True,
                                     research=fixture_fetches(decision))
        self.assertIn('Official copper spread', context.exception.feedback['/merge_to_existing'])

    def test_existing_target_cannot_be_its_own_parent_even_when_merging(self):
        from demo_superagent1.flow.worker import validate_worker_decision, WorkerFormatError
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        from demo_superagent1.tests.paths_acceptance_fixture import seed_object
        oid = seed_object(self.db, 'Official copper spread')
        ticket = self.db.one('SELECT * FROM tickets')
        for mode in ('approve', 'approve_with_changes'):
            d = dict(self.decision([self.assessments()[0]]), decision=mode,
                     tag_name='Official copper spread', placement={'parent_ids': [oid]})
            if mode == 'approve_with_changes':
                d.update(change='merge_to_existing', merge_to_existing='Official copper spread')
            research = fixture_fetches(d)
            with self.assertRaises(WorkerFormatError) as context:
                validate_worker_decision(self.db, ticket, d, live=True, research=research)
            self.assertIn('/placement/parent_ids', context.exception.feedback)
            self.assertTrue(_requires_structural_worker_rewrite(d, [], context.exception.feedback))
            del d['placement']
            validate_worker_decision(self.db, ticket, d, live=True, research=research)

    def test_placement_cannot_set_and_move_same_new_node(self):
        from demo_superagent1.flow.path_review import validate_placement
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        node = dict(name='Vendor', one_liner='Vendor', scope_hint='Vendor', ref='new:v', parent_ids=[])
        placement = dict(new_nodes=[node], reparent=[dict(child_id='new:v', add_parent_ids=['new:sector'])])
        errors = validate_placement(self.db, placement, {'new:sector'})
        self.assertIn('/placement/reparent/0/child_id', errors)
        self.assertTrue(_requires_structural_worker_rewrite({'placement': placement}, [], errors))
        del node['parent_ids']
        self.assertEqual(validate_placement(self.db, placement, {'new:sector'}), {})

    def test_missing_reparent_child_id_describes_exact_shape_and_repair(self):
        from demo_superagent1.flow.path_review import validate_placement

        errors = validate_placement(self.db, {'reparent': [{'add_parent_ids': []}]}, set())

        message = errors['/placement/reparent/0/child_id']
        self.assertIn('/placement/reparent/0/child_id', message)
        self.assertIn('正式对象 ID 或 new: 局部引用', message)
        self.assertIn('删除该 placement 项', message)

    def test_duplicate_path_review_rows_identify_second_row_and_keep_one_declaration(self):
        from demo_superagent1.flow.path_review import validate_path_review

        evidence = [{'message_id': self.message['id'], 'message': self.message, 'candidate': {'path': {
            'path_id': 'p', 'nodes': [{'object_id': 'obj-a', 'quote': 'Copper'},
                                       {'quote': 'Copper spread'}]}}}]
        row = {'path_id': 'p', 'position': 0, 'action': 'reuse', 'object_id': 'obj-a',
               'reason': 'Existing object.'}

        errors = validate_path_review(self.db, evidence, {'path_review': [row, dict(row)]})

        message = errors['/path_review/1/position']
        self.assertIn('/path_review/1/position', message)
        self.assertIn('删除这一行', message)
        self.assertIn('保留第一行', message)

    def test_duplicate_new_node_declaration_points_to_placement_entry(self):
        from demo_superagent1.flow.path_review import validate_path_review

        evidence = [{'message_id': self.message['id'], 'message': self.message, 'candidate': {'path': {
            'path_id': 'p', 'nodes': [{'quote': 'Copper'}, {'quote': 'Copper spread'}]}}}]
        path_row = {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': 'new:copper',
                    'name': 'Copper', 'one_liner': 'Commodity', 'scope_hint': 'Copper',
                    'reason': 'The source names copper.'}
        placement_row = {'ref': 'new:duplicate', 'name': 'Copper', 'one_liner': 'Commodity',
                         'scope_hint': 'Copper'}

        errors = validate_path_review(self.db, evidence,
                                      {'path_review': [path_row], 'placement': {'new_nodes': [placement_row]}})

        message = errors['/placement/new_nodes/0']
        self.assertIn('/placement/new_nodes/0', message)
        self.assertIn('删除该 placement/new_nodes 项', message)
        self.assertIn('path_review 的 ref', message)

    def test_duplicate_parent_commands_name_one_surviving_command(self):
        from demo_superagent1.flow.path_review import validate_placement

        placement = {'reparent': [
            {'child_id': 'new:v', 'add_parent_ids': ['new:p']},
            {'child_id': 'new:v', 'remove_parent_ids': ['new:q']},
        ]}
        errors = validate_placement(self.db, placement, {'new:v', 'new:p', 'new:q'})

        message = errors['/placement/reparent/1/child_id']
        self.assertIn('/placement/reparent/1/child_id', message)
        self.assertIn('保留 /placement/reparent/0', message)
        self.assertIn('合并到同一行', message)

    def test_existing_target_cannot_receive_two_placement_commands(self):
        from demo_superagent1.flow.worker import validate_worker_decision, WorkerFormatError
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite
        from demo_superagent1.tests.paths_acceptance_fixture import seed_object
        oid = seed_object(self.db, 'Official copper spread')
        parent = seed_object(self.db, 'Metals')
        other = seed_object(self.db, 'Price spreads')
        ticket = self.db.one('SELECT * FROM tickets')
        for addition in (parent, other):
            placement = dict(parent_ids=[parent], reparent=[dict(child_id=oid, add_parent_ids=[addition])])
            d = dict(self.decision([self.assessments()[0]]), tag_name='Official copper spread', placement=placement)
            research = fixture_fetches(d)
            with self.assertRaises(WorkerFormatError) as error:
                validate_worker_decision(self.db, ticket, d, live=True, research=research)
            self.assertIn('/placement/reparent/0/child_id', error.exception.feedback)
            self.assertTrue(_requires_structural_worker_rewrite(d, [], error.exception.feedback))
            del placement['parent_ids']
            validate_worker_decision(self.db, ticket, d, live=True, research=research)

    def decision(self, assessments):
        return {
            'decision': 'approve', 'research_body': 'Copper spreads widened.',
            'one_liner': 'Copper price spreads', 'scope_hint': 'Copper spreads',
            'aliases': [], 'kind': 'object',
            'external_citations': [fixture_citation('copper', 'Copper spread')],
            'message_assessments': assessments,
        }

    def assessments(self):
        valid = {
            'message_id': self.message['id'], 'quote': self.message['title'],
            'reason': 'The source supports this object.', 'applicability': 'applies',
        }
        unrelated = {
            'message_id': 'another-message', 'quote': 'Unrelated source',
            'reason': 'This source does not support this object.', 'applicability': 'does_not_apply',
        }
        return valid, unrelated

    def test_overlong_message_assessments_use_full_rewrite_then_revalidate(self):
        valid_assessment, unrelated_assessment = self.assessments()
        original = self.decision([valid_assessment, unrelated_assessment])
        corrected = self.decision([valid_assessment])
        contexts = []
        first_response = True

        def request(_prompt, context, **_options):
            nonlocal first_response
            contexts.append(context)
            if first_response:
                first_response = False
                return live_review_result(original, 'live', 'fixture', '', 0)
            return ModelResult(corrected, 'live', 'fixture', '', 0)

        with patch.object(self.model, 'request', side_effect=request):
            outcome = review_batch(self.db, self.model, concurrency=1)[0]

        self.assertEqual(outcome.get('action'), 'new')
        self.assertEqual(len(contexts), 2)
        self.assertEqual(contexts[1]['repair_mode'], 'rewrite')
        self.assertEqual(contexts[1]['original_decision'], original)
        self.assertNotIn('allowed_paths', contexts[1])
        self.assertEqual(outcome['repair_mode'], 'rewrite')
        ticket = self.db.one('SELECT status, decision_json FROM tickets WHERE id=?', (outcome['ticket_id'],))
        self.assertEqual(ticket['status'], 'completed')
        stored_decision = json.loads(ticket['decision_json'])
        self.assertEqual(stored_decision['message_assessments'], [valid_assessment])
        tag = self.db.one('SELECT status FROM tags WHERE name=?', ('Copper spread',))
        self.assertEqual(tag['status'], 'active')

    def test_continuation_overlong_message_assessments_use_full_rewrite(self):
        valid_assessment, unrelated_assessment = self.assessments()
        original_decision = self.decision([valid_assessment, unrelated_assessment])
        corrected_decision = self.decision([valid_assessment])
        original = live_review_result({'action': 'revise', 'reason': 'Update the evidence review.',
                                       'decision': original_decision}, 'live', 'fixture', '', 0)
        corrected = ModelResult({'action': 'revise', 'reason': 'Update the evidence review.',
                                 'decision': corrected_decision}, 'live', 'fixture', '', 0)
        snapshot = SimpleNamespace(detail={
            'id': 'path-repair-ticket', 'kind': 'object', 'proposed_name': 'Copper spread',
            'evidence': [{'message_id': self.message['id'], 'message': self.message}],
        })
        calls = []

        def repair(*_args, **kwargs):
            calls.append(kwargs)
            return corrected

        reviewer = ReviewCoordinator(self.db, self.model)
        with patch.object(self.model, 'repair_continuation', side_effect=repair):
            draft, repairs, failure = reviewer._repair_continuation(self.db, snapshot, {}, {}, original)

        self.assertIsNone(failure)
        self.assertEqual(draft['decision']['message_assessments'], [valid_assessment])
        self.assertEqual([call['mode'] for call in calls], ['rewrite'])
        self.assertEqual(repairs[0][1]['fields'], [])

    def test_worker_requests_only_unresolved_prefix_rows_and_allows_explicit_conflicts(self):
        evidence = [{'candidate': {'path': {'path_id': 'p', 'nodes': [
            {'name': 'Known', 'object_id': 'obj-known', 'quote': 'Known'},
            {'name': 'Proposed', 'quote': 'Proposed'},
            {'name': 'Terminal', 'quote': 'Terminal'},
        ]}}}]

        context = self.model._review_context({}, evidence, [], None)

        self.assertEqual([{'path_id': 'p', 'position': 1, 'candidate_name': 'Proposed'}],
                         context['required_path_review'])
        self.assertIn('明确冲突', context['path_review_instruction'])

    def test_followup_field_repair_and_rewrite_keep_suggested_parent_details(self):
        parent = {'id': 'obj-parent', 'name': 'Metals', 'scope_hint': 'Physical metal only'}
        index = SimpleNamespace(context=lambda: {'suggested_parent_objects': [parent], 'other_root_children': []})
        original = ModelResult({}, 'live', 'fixture', '', 0)
        ticket = {'kind': 'object'}

        for rewrite in (False, True):
            with self.subTest(rewrite=rewrite), patch.object(self.model, 'request') as request:
                self.model.repair_review(ticket, [], index, original, {'/placement/parent_ids': 'Invalid scope'},
                                         draft={'placement': {}}, rewrite=rewrite, previous_result=original)

                context = request.call_args.args[1]
                self.assertEqual(context['suggested_parent_objects'], [parent])
                self.assertNotIn('other_root_children', context)


if __name__ == '__main__':
    unittest.main()
