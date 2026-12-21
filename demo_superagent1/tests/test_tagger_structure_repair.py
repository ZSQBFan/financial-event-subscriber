from copy import deepcopy
import unittest

from demo_superagent1.flow.intake import _validate_tagger_attempts
from demo_superagent1.model import ModelResult


def result(payload, **kwargs):
    return ModelResult(payload, 'live', 'fixture', '', 0, requests=[], **kwargs)


class TaggerStructureRepairTests(unittest.TestCase):
    def setUp(self):
        self.message = {'id': 'structure', 'title': 'NVIDIA Hopper Copper'}
        self.index = [
            dict(id='nvidia', name='NVIDIA', scope_hint='Vendor', parents=[], aliases=[], assignable=True, has_children=True),
            dict(id='hopper', name='Hopper', scope_hint='Architecture', parents=['nvidia'], aliases=[], assignable=True, has_children=False),
            dict(id='copper', name='Copper', scope_hint='Metal', parents=[], aliases=[], assignable=True, has_children=False),
        ]
        self.good = dict(why='Independent metal', nodes=[dict(object_id='copper', quote='Copper')])

    def run_repairs(self, draft, responses, budget=3):
        calls = []

        class Model:
            mode = 'live'
            taxonomy = 'hierarchical'

            def repair_tag(self, message, index, original, feedback, *, draft, previous_result=None, **options):
                calls.append(dict(feedback=feedback, draft=deepcopy(draft), **options))
                return responses[min(len(calls) - 1, len(responses) - 1)]

        attempts = list(_validate_tagger_attempts(Model(), self.message, self.index, result(draft), budget))
        return attempts, calls

    def test_duplicate_id_can_query_and_replace_identity_without_other_path_changes(self):
        draft = {'paths': [dict(why='Architecture', nodes=[dict(object_id='nvidia', quote='NVIDIA'),
                                                        dict(object_id='nvidia', quote='Hopper')]), self.good]}
        repaired = result({'patches': [{'path': '/paths/0/nodes/1/object_id', 'value': 'hopper'}]}, tool_calls=[
            {'name': 'object_children', 'result': {'children': {'nvidia': [self.index[1]]}, 'unknown_ids': []}}])
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['repair_kind'], 'structure')
        self.assertIn('/paths/0/nodes/1/object_id', calls[0]['allowed_paths'])
        self.assertNotIn('/paths/1', calls[0]['allowed_paths'])
        self.assertEqual([['nvidia', 'hopper'], ['copper']],
                         [[node['object_id'] for node in path['nodes']] for path in attempts[-1][1]['paths']])
        feedback = calls[0]['feedback']['/paths/0/nodes/1/object_id']
        for expected in ('nvidia', '/paths/0/nodes/0', 'object_children', 'object_id'):
            self.assertIn(expected, feedback)

    def test_unknown_identity_can_become_new_node_but_preserves_quote(self):
        draft = {'paths': [dict(why='New architecture', nodes=[dict(object_id='unknown', quote='Hopper')]), self.good]}
        repaired = result({'patches': [
            {'path': '/paths/0/nodes/0/object_id', 'op': 'remove'},
            {'path': '/paths/0/nodes/0/name', 'value': 'Hopper'},
            {'path': '/paths/0/nodes/0/scope_hint', 'value': 'Architecture'},
        ]})
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(calls[0]['repair_kind'], 'identity')
        self.assertEqual(calls[0]['allowed_remove_paths'], ['/paths/0/nodes/0/object_id'])
        node = attempts[-1][1]['proposals'][0]['path']['nodes'][0]
        self.assertNotIn('object_id', node)
        self.assertEqual(node['quote'], 'Hopper')

    def test_duplicate_new_node_can_become_existing_and_remove_obsolete_fields(self):
        new = dict(name='Hopper', scope_hint='Architecture', quote='Hopper')
        draft = {'paths': [dict(why='Architecture', nodes=[new, dict(new)])]}
        repaired = result({'patches': [
            {'path': '/paths/0/nodes/1/object_id', 'value': 'hopper'},
            {'path': '/paths/0/nodes/1/name', 'op': 'remove'},
            {'path': '/paths/0/nodes/1/scope_hint', 'op': 'remove'},
        ]}, tool_calls=[{'name': 'object_lookup', 'result': {'matches': {'Hopper': [self.index[1]]}}}])
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(len(calls), 1)
        self.assertEqual(attempts[-1][1]['proposals'][0]['path']['nodes'][1]['object_id'], 'hopper')

    def test_non_object_node_gets_structural_not_field_repair(self):
        draft = {'paths': [dict(why='Architecture', nodes=['Hopper']), self.good]}
        repaired = result({'patches': [{'path': '/paths/0/nodes/0',
                                      'value': dict(name='Hopper', scope_hint='Architecture', quote='Hopper')}]})
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(calls[0]['repair_kind'], 'structure')
        self.assertEqual(calls[0]['allowed_paths'], ['/paths/0/nodes/0'])
        self.assertEqual(attempts[-1][1]['proposals'][0]['name'], 'Hopper')

    def test_duplicate_path_only_allows_removing_later_duplicate(self):
        draft = {'paths': [self.good, deepcopy(self.good)]}
        repaired = result({'patches': [{'path': '/paths/1', 'op': 'remove'}]})
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['repair_kind'], 'structure')
        self.assertEqual(calls[0]['allowed_paths'], [])
        self.assertEqual(calls[0]['allowed_remove_paths'], ['/paths/1'])
        self.assertEqual(len(attempts[-1][1]['paths']), 1)

    def test_duplicate_whole_path_replacement_is_rejected_before_explicit_remove(self):
        draft = {'paths': [self.good, deepcopy(self.good)]}
        wrong = result({'patches': [{'path': '/paths/1', 'value': dict(self.good, why='Changed chain')}]})
        correct = result({'patches': [{'path': '/paths/1', 'op': 'remove'}]})
        attempts, calls = self.run_repairs(draft, [wrong, correct])
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]['allowed_paths'], [])
        self.assertEqual(calls[1]['draft'], draft)
        self.assertIn('allowed_paths', attempts[1][2][0])
        self.assertEqual(len(attempts[-1][1]['paths']), 1)

    def duplicate(self):
        return {'paths': [dict(why='Architecture', nodes=[dict(object_id='nvidia', quote='NVIDIA'),
                                                        dict(object_id='nvidia', quote='Hopper')]), self.good]}

    def test_redundant_duplicate_node_can_be_removed_without_dropping_valid_chain(self):
        repaired = result({'patches': [{'path': '/paths/0/nodes/1', 'op': 'remove'}]})
        attempts, calls = self.run_repairs(self.duplicate(), [repaired])
        self.assertEqual(len(calls), 1)
        self.assertEqual([['nvidia'], ['copper']],
                         [[node['object_id'] for node in path['nodes']] for path in attempts[-1][1]['paths']])

    def test_duplicate_existing_node_can_become_proposed_node(self):
        repaired = result({'patches': [
            {'path': '/paths/0/nodes/1/object_id', 'op': 'remove'},
            {'path': '/paths/0/nodes/1/name', 'value': 'Hopper'},
            {'path': '/paths/0/nodes/1/scope_hint', 'value': 'Architecture'},
        ]})
        attempts, calls = self.run_repairs(self.duplicate(), [repaired])
        self.assertEqual(len(calls), 1)
        self.assertEqual(attempts[-1][1]['proposals'][0]['name'], 'Hopper')
        self.assertEqual(attempts[-1][1]['paths'][0]['nodes'][0]['object_id'], 'copper')

    def test_cross_path_mutation_is_rejected_then_repaired_with_same_remaining_draft(self):
        wrong = result({'patches': [
            {'path': '/paths/0/nodes/1', 'op': 'remove'},
            {'path': '/paths/1/nodes/0/object_id', 'value': 'nvidia'},
        ]})
        correct = result({'patches': [{'path': '/paths/0/nodes/1', 'op': 'remove'}]})
        attempts, calls = self.run_repairs(self.duplicate(), [wrong, correct])
        self.assertEqual(len(calls), 2)
        self.assertIn('allowed_paths', attempts[1][2][0])
        self.assertEqual(calls[1]['draft'], self.duplicate())
        self.assertEqual(attempts[-1][1]['paths'][1]['nodes'][0]['object_id'], 'copper')

    def test_quote_error_stays_fields_only_and_preserves_identity(self):
        draft = {'paths': [dict(why='Metal', nodes=[dict(object_id='copper', quote='wrong')])]}
        repaired = result({'patches': [{'path': '/paths/0/nodes/0/quote', 'value': 'Copper'}]})
        attempts, calls = self.run_repairs(draft, [repaired])
        self.assertEqual(calls[0]['repair_kind'], 'fields')
        self.assertEqual(calls[0]['allowed_paths'], ['/paths/0/nodes/0/quote'])
        self.assertEqual(calls[0]['allowed_remove_paths'], [])
        self.assertEqual(attempts[-1][1]['paths'][0]['nodes'][0]['object_id'], 'copper')

    def test_failed_directory_result_does_not_grant_identity_visibility(self):
        repaired = result({'patches': [{'path': '/paths/0/nodes/1/object_id', 'value': 'hopper'}]}, tool_calls=[
            {'name': 'object_children', 'result': {'error': 'lookup failed', 'children': {'nvidia': [self.index[1]]}}}])
        attempts, calls = self.run_repairs(self.duplicate(), [repaired], budget=1)
        self.assertEqual(len(calls), 1)
        self.assertIn('未在本轮目录结果中展示', ' '.join(attempts[-1][2]))
        self.assertEqual([path['nodes'][0]['object_id'] for path in attempts[-1][1]['paths']], ['copper'])

    def test_unfixed_duplicate_uses_exactly_three_repairs_and_revalidates_each(self):
        response = result({'patches': [{'path': '/paths/0/nodes/1/object_id', 'value': 'nvidia'}]})
        attempts, calls = self.run_repairs(self.duplicate(), [response])
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(attempts), 4)
        self.assertTrue(all('重复' in ' '.join(attempt[2]) for attempt in attempts))
        self.assertEqual([path['nodes'][0]['object_id'] for path in attempts[-1][1]['paths']], ['copper'])


if __name__ == '__main__':
    unittest.main()
