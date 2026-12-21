import unittest
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch

from demo_superagent1.flow.tagger_scope import build_scope, can_reuse
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.object_tagging import DirectoryView


class TaggerRepairLookupTests(unittest.TestCase):
    def setUp(self):
        self.adapter = ModelAdapter('live')
        self.index = [
            {'id': 'vendor', 'name': 'Vendor', 'parents': [], 'aliases': [],
             'scope_hint': 'Vendor company', 'assignable': True, 'has_children': True},
            {'id': 'product', 'name': 'Product', 'parents': ['vendor'], 'aliases': [],
             'scope_hint': 'Vendor product', 'assignable': True, 'has_children': False},
        ]
        self.draft = {'paths': [{'why': 'Explicit product launch', 'nodes': [
            {'object_id': 'vendor', 'quote': 'Vendor'},
            {'object_id': 'vendor', 'quote': 'Product'},
        ]}]}
        self.original = ModelResult(self.draft, 'live', 'fixture', '', 0,
                                    requests=[], tool_calls=[])

    def test_identity_repair_reopens_only_local_directory_tools_with_explicit_permissions(self):
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag(
                {'title': 'Vendor launched Product'}, self.index, self.original,
                {'/paths/0/nodes/1': 'Use the matching Product ID, not Vendor twice.'},
                draft=self.draft, previous_result=self.original, repair_kind='identity',
                allowed_paths=['/paths/0/nodes/1/object_id'], allowed_remove_paths=())

        prompt, context = request.call_args.args
        options = request.call_args.kwargs
        self.assertEqual(context['allowed_paths'], ['/paths/0/nodes/1/object_id'])
        self.assertEqual(context['repair_kind'], 'identity')
        self.assertEqual({tool['function']['name'] for tool in options['tools']},
                         {'object_lookup', 'object_children'})
        self.assertTrue(options['allow_continuation_tools'])
        self.assertEqual(options['local_tool']('object_children', {'parent_ids': ['vendor']})
                         ['children']['vendor'][0]['id'], 'product')
        self.assertNotIn('不重新搜索', prompt)
        self.assertNotIn('输出仍只有 paths', prompt)
        self.assertIn('allowed_paths', prompt)

    def test_structure_repair_exposes_only_the_supplied_remove_paths(self):
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag(
                {}, self.index, self.original, {'/paths/0/nodes/1': 'Repeated node'},
                draft=self.draft, repair_kind='structure', allowed_paths=[],
                allowed_remove_paths=['/paths/0/nodes/1'])

        prompt, context = request.call_args.args
        self.assertEqual(context['allowed_paths'], [])
        self.assertEqual(context['allowed_remove_paths'], ['/paths/0/nodes/1'])
        self.assertEqual(context['repair_mode'], 'fields')
        self.assertIn('"op":"remove"', prompt)
        self.assertNotIn('不要输出整份草稿、删除条目', prompt)
        self.assertIn('先对照该节点引文和目录', prompt)

    def test_field_repair_keeps_tools_closed_and_only_patches_authorized_fields(self):
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag(
                {}, self.index, self.original, {'/paths/0/nodes/1/quote': 'Copy exact quote'},
                draft=self.draft)

        prompt, context = request.call_args.args
        options = request.call_args.kwargs
        self.assertFalse(options.get('tools'))
        self.assertFalse(options.get('allow_continuation_tools'))
        self.assertEqual(context['allowed_paths'], ['/paths/0/nodes/1/quote'])
        self.assertIn('只输出 patches', prompt)
        self.assertIn('未获授权', prompt)
        self.assertNotIn('保留每条节点的顺序、逐字引文和已有 object_id', prompt)
        self.assertNotIn('输出仍只有 paths', prompt)

    def test_short_identity_repair_keeps_permissions_without_resending_task_facts(self):
        self.original.conversation = {'system': 'stable', 'messages': []}
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag(
                {'title': 'source only once'}, self.index, self.original,
                {'/paths/0/nodes/1/object_id': 'Unknown ID'}, draft=self.draft,
                previous_result=self.original, repair_kind='identity',
                allowed_paths=['/paths/0/nodes/1/object_id'],
                allowed_remove_paths=['/paths/0/nodes/1/object_id'])

        prompt, context = request.call_args.args
        self.assertNotIn('root_objects', context)
        self.assertNotIn('message', context)
        self.assertNotIn('previous_directory_results', context)
        self.assertEqual(context['allowed_remove_paths'], ['/paths/0/nodes/1/object_id'])
        self.assertEqual(context['repair_kind'], 'identity')
        self.assertNotIn('以下判例', prompt)
        self.assertTrue(request.call_args.kwargs['allow_continuation_tools'])

    def test_full_directory_identity_repair_uses_existing_directory_without_tools(self):
        self.adapter.taxonomy = 'hierarchical-full'
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag({}, self.index, self.original, {'/paths/0/nodes/1': 'Wrong ID'},
                                    draft=self.draft, repair_kind='identity')

        self.assertIn('full_object_index', request.call_args.args[1])
        self.assertFalse(request.call_args.kwargs.get('tools'))
        self.assertFalse(request.call_args.kwargs.get('allow_continuation_tools'))

    def test_unparseable_regeneration_does_not_gain_identity_tools(self):
        with patch.object(self.adapter, 'request', return_value=self.original) as request:
            self.adapter.repair_tag({}, self.index, self.original, {'': 'Invalid JSON'},
                                    draft=None, repair_kind='identity')

        self.assertEqual(request.call_args.args[1]['repair_mode'], 'regenerate')
        self.assertFalse(request.call_args.kwargs.get('tools'))
        self.assertFalse(request.call_args.kwargs.get('allow_continuation_tools'))

    def test_repair_output_contract_explicitly_overrides_normal_paths_top_level(self):
        for kind in ('fields', 'structure', 'identity'):
            with self.subTest(kind=kind), patch.object(self.adapter, 'request') as request:
                self.adapter.repair_tag({}, self.index, self.original, {}, draft=self.draft,
                                        repair_kind=kind)
            prompt = request.call_args.args[0]
            self.assertIn('本轮修订输出约定覆盖正常打标的 paths 顶层约定', prompt)
            self.assertIn('patches', prompt)

    def test_negative_lookup_executed_only_in_repair_invalidates_reuse_for_new_match(self):
        index = [*self.index,
                 {'id': 'other', 'name': 'Other root', 'parents': [], 'aliases': [],
                  'scope_hint': 'Other root', 'assignable': False, 'has_children': True},
                 {'id': 'other-child', 'name': 'Unrelated', 'parents': ['other'], 'aliases': [],
                  'scope_hint': 'Unrelated', 'assignable': True, 'has_children': False}]
        arguments = {'queries': ['missing product']}
        call = {'name': 'object_lookup', 'arguments': arguments,
                'result': DirectoryView(index).invoke('object_lookup', arguments)}
        repaired = ModelResult({'patches': [{'path': '/paths/0/nodes/1/object_id', 'value': 'product'}]},
                               'live', 'fixture', '', 0, requests=[], tool_calls=[call])
        gated = deepcopy(self.draft)
        gated['paths'][0]['nodes'][1]['object_id'] = 'product'
        attempts = [(self.original, None, ['duplicate'], None),
                    (repaired, gated, [], {'mode': 'fields'})]
        scope = build_scope(SimpleNamespace(mode='live', taxonomy='hierarchical'), index, attempts)

        self.assertIsNotNone(scope)
        self.assertEqual(len(scope.calls), 1)
        unchanged_result = deepcopy(index)
        unchanged_result[-1]['scope_hint'] = 'Unrelated scope update'
        self.assertTrue(can_reuse(scope, unchanged_result))
        newly_matching = deepcopy(index)
        newly_matching[-1]['aliases'] = ['missing product']
        self.assertFalse(can_reuse(scope, newly_matching))


if __name__ == '__main__':
    unittest.main()
