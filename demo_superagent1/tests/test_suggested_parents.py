import unittest
from copy import deepcopy
from types import SimpleNamespace

from demo_superagent1.flow.intake import _validate_tagger_attempts, prepare_tagger
from demo_superagent1.model import ModelResult
from demo_superagent1.object_tagging import DirectoryView, gate_objects


class SuggestedParentTests(unittest.TestCase):
    def setUp(self):
        self.message = {'title': 'Hopper 架构更新', 'body': ''}
        self.proposal = {'name': 'Hopper', 'scope_hint': 'Hopper 加速卡架构',
                         'quote': 'Hopper 架构更新'}
        self.index = [
            {'id': 'nvidia', 'name': 'NVIDIA', 'parents': [], 'assignable': True},
            {'id': 'architectures', 'name': 'NVIDIA 加速卡架构',
             'parents': ['nvidia'], 'assignable': False},
            {'id': 'datacenter', 'name': '数据中心加速卡架构', 'parents': [], 'assignable': False},
            {'id': 'hidden', 'name': '未展开分组', 'parents': ['nvidia'], 'assignable': False},
        ]
        for obj in self.index:
            obj.update(scope_hint=obj['name'], aliases=[], has_children=obj['id'] == 'nvidia')

    def test_filters_existing_but_unseen_parent_without_dropping_proposal(self):
        candidate = {**self.proposal, 'suggested_parent_ids': ['hidden', 'architectures']}
        gated, errors = gate_objects(self.message, {'proposals': [candidate]}, self.index,
                                     visible_ids={'nvidia', 'architectures'})
        self.assertEqual([], errors)
        self.assertEqual(1, len(gated['proposals']))
        self.assertEqual(['architectures'], gated['proposals'][0]['suggested_parent_ids'])

    def test_multiple_visible_parents_include_navigation_group_in_first_seen_order(self):
        parents = ['architectures', 'datacenter', 'architectures', 'datacenter']
        candidate = {**self.proposal, 'suggested_parent_ids': parents}
        gated, errors = gate_objects(self.message, {'proposals': [candidate]}, self.index,
                                     visible_ids={'architectures', 'datacenter'})
        self.assertEqual([], errors)
        self.assertEqual(['architectures', 'datacenter'], gated['proposals'][0]['suggested_parent_ids'])
        self.assertEqual(parents, candidate['suggested_parent_ids'])

    def test_invalid_parent_items_are_filtered_without_repairing_valid_proposal(self):
        parents = ['missing', None, 1, {}, [], 'nvidia', 'nvidia']
        gated, errors = gate_objects(self.message,
                                     {'proposals': [{**self.proposal, 'suggested_parent_ids': parents}]},
                                     self.index, visible_ids={'nvidia'})
        self.assertEqual([], errors)
        self.assertEqual(['nvidia'], gated['proposals'][0]['suggested_parent_ids'])

    def test_all_invalid_or_unseen_parents_leave_proposal_at_top_level(self):
        gated, errors = gate_objects(self.message,
                                     {'proposals': [{**self.proposal,
                                                     'suggested_parent_ids': ['missing', 'nvidia']}]},
                                     self.index, visible_ids=set())
        self.assertEqual([], errors)
        self.assertEqual('Hopper', gated['proposals'][0]['name'])
        self.assertEqual([], gated['proposals'][0]['suggested_parent_ids'])

    def test_missing_or_empty_parents_allow_creation_even_in_empty_directory(self):
        for index in ([], self.index):
            for extra in ({}, {'suggested_parent_ids': []}):
                with self.subTest(index_size=len(index), extra=extra):
                    gated, errors = gate_objects(self.message,
                                                 {'proposals': [{**self.proposal, **extra}]},
                                                 index, visible_ids=set())
                    self.assertEqual([], errors)
                    self.assertEqual([], gated['proposals'][0]['suggested_parent_ids'])

    def test_nonarray_parent_field_preserves_legacy_proposal_behavior(self):
        for value in (None, 'nvidia', {'parent': 'nvidia'}, 1):
            with self.subTest(value=value):
                gated, errors = gate_objects(self.message,
                                             {'proposals': [{**self.proposal, 'suggested_parent_ids': value}]},
                                             self.index, visible_ids={'nvidia'})
                self.assertEqual([], errors)
                self.assertEqual('Hopper', gated['proposals'][0]['name'])
                self.assertNotIn('suggested_parent_ids', gated['proposals'][0])

    def test_legacy_call_without_visibility_still_filters_nonexistent_parents(self):
        gated, errors = gate_objects(self.message,
                                     {'proposals': [{**self.proposal,
                                                     'suggested_parent_ids': ['hidden', 'missing', 'hidden']}]},
                                     self.index)
        self.assertEqual([], errors)
        self.assertEqual(['hidden'], gated['proposals'][0]['suggested_parent_ids'])

    def test_parent_suggestion_does_not_attach_parent_as_tag(self):
        gated, errors = gate_objects(self.message,
                                     {'proposals': [{**self.proposal, 'suggested_parent_ids': ['nvidia']}]},
                                     self.index, visible_ids={'nvidia'})
        self.assertEqual([], errors)
        self.assertEqual([], gated['tags'])
        self.assertEqual('Hopper', gated['proposals'][0]['name'])

    def test_navigation_group_remains_invalid_as_direct_tag(self):
        gated, errors = gate_objects(self.message,
                                     {'tags': [{'object_id': 'architectures', 'quote': self.message['title']}],
                                      'proposals': [{**self.proposal, 'suggested_parent_ids': ['architectures']}]},
                                     self.index, visible_ids={'architectures'})
        self.assertTrue(errors)
        self.assertEqual([], gated['tags'])
        self.assertEqual(['architectures'], gated['proposals'][0]['suggested_parent_ids'])

    def test_live_directory_tool_reads_make_suggested_parent_visible(self):
        directory = DirectoryView(self.index)
        cases = [
            ('hierarchical', [], []),
            ('hierarchical', [{'name': 'object_children',
                               'result': directory.invoke('object_children', {'parent_ids': ['nvidia']})}],
             ['architectures']),
            ('hierarchical', [{'name': 'object_lookup',
                               'result': directory.invoke('object_lookup', {'queries': ['NVIDIA 加速卡架构']})}],
             ['architectures']),
            ('hierarchical-full', [], ['architectures']),
        ]
        for taxonomy, calls, expected in cases:
            with self.subTest(taxonomy=taxonomy, calls=calls):
                model = SimpleNamespace(mode='live', taxonomy=taxonomy)
                payload = {'proposals': [{**self.proposal, 'suggested_parent_ids': ['architectures']}]}
                original = ModelResult(payload, 'live', 'fixture', '', 0, tool_calls=calls, requests=[])
                attempts = list(_validate_tagger_attempts(model, self.message, self.index, original, 0))
                self.assertEqual(1, len(attempts))
                self.assertEqual([], attempts[0][2])
                self.assertEqual(expected, attempts[0][1]['proposals'][0]['suggested_parent_ids'])

    def test_tagger_snapshot_still_changes_for_unseen_directory_node(self):
        payload = {'proposals': [self.proposal]}
        original = ModelResult(payload, 'live', 'fixture', '', 0, requests=[])
        model = SimpleNamespace(mode='live', taxonomy='hierarchical', tag=lambda message, index: original)
        first = prepare_tagger(model, self.message, self.index)
        changed = deepcopy(self.index)
        changed[-1]['scope_hint'] = '更新未展开分组的范围'
        second = prepare_tagger(model, self.message, changed)
        self.assertNotEqual(first.index_version, second.index_version)


if __name__ == '__main__':
    unittest.main()
