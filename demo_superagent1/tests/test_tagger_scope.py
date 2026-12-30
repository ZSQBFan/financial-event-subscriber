import unittest
from copy import deepcopy
from types import SimpleNamespace

from demo_superagent1.flow.intake import prepare_tagger, prepared_is_current
from demo_superagent1.flow.tagger_scope import build_scope, can_reuse
from demo_superagent1.object_tagging import DirectoryView
from demo_superagent1.model import ModelResult


class TaggerScopeTests(unittest.TestCase):
    def setUp(self):
        self.index = [
            self.node('semis', '半导体', [], assignable=True, has_children=True),
            self.node('gpu', 'GPU', ['semis'], assignable=False, has_children=True),
            self.node('hopper', 'Hopper', ['gpu'], aliases=['H100'], assignable=True),
            self.node('power', '电力', [], assignable=True, has_children=True),
            self.node('grid', '电网', ['power'], assignable=True),
        ]
        self.model = SimpleNamespace(mode='live', taxonomy='hierarchical')

    @staticmethod
    def node(identity, name, parents, *, aliases=None, assignable=False, has_children=False):
        return {'id': identity, 'name': name, 'parents': list(parents), 'aliases': aliases or [],
                'scope_hint': name, 'assignable': assignable, 'has_children': has_children,
                'one_liner': name}

    def attempt(self, *, calls=(), gated=None, payload=None):
        raw = payload or {'tags': [], 'proposals': []}
        result = ModelResult(raw, 'live', 'fixture', '', 0,
                             tool_calls=deepcopy(list(calls)), requests=[])
        return result, gated or {'tags': [], 'proposals': []}, [], None

    def call(self, name, arguments):
        view = DirectoryView(self.index)
        return {'name': name, 'arguments': arguments, 'result': view.invoke(name, arguments)}

    def scope(self, index=None, attempts=None):
        return build_scope(self.model, index or self.index,
                           attempts or [self.attempt()])

    def test_hierarchical_empty_transcript_reuses_when_only_unseen_descendant_changes(self):
        scope = self.scope()
        changed = deepcopy(self.index)
        changed.append(self.node('memory', '内存', ['semis'], assignable=True))
        self.assertTrue(can_reuse(scope, changed))

    def test_root_tag_makes_its_full_tree_relevant(self):
        gated = {'tags': [{'object_id': 'semis'}], 'proposals': []}
        scope = self.scope(attempts=[self.attempt(gated=gated)])
        changed = deepcopy(self.index)
        changed[-1]['scope_hint'] = 'updated grid scope'
        changed[1]['scope_hint'] = 'updated GPU scope'
        self.assertFalse(can_reuse(scope, changed))

    def test_displayed_root_projection_change_invalidates(self):
        scope = self.scope()
        changed = deepcopy(self.index)
        changed[0]['scope_hint'] = 'new root scope'
        self.assertFalse(can_reuse(scope, changed))

    def test_children_query_tracks_whole_touched_tree_only(self):
        call = self.call('object_children', {'parent_ids': ['semis']})
        scope = self.scope(attempts=[self.attempt(calls=[call])])
        changed_unrelated = deepcopy(self.index)
        changed_unrelated[-1]['scope_hint'] = 'changed elsewhere'
        self.assertTrue(can_reuse(scope, changed_unrelated))
        changed_touched = deepcopy(self.index)
        changed_touched[2]['scope_hint'] = 'changed deep descendant'
        self.assertFalse(can_reuse(scope, changed_touched))

    def test_lookup_result_is_replayed_for_new_alias_hit(self):
        call = self.call('object_lookup', {'queries': ['future alias']})
        scope = self.scope(attempts=[self.attempt(calls=[call])])
        changed = deepcopy(self.index)
        changed[-1]['aliases'] = ['future alias']
        self.assertFalse(can_reuse(scope, changed))

    def test_lookup_result_preserves_existing_order_and_truncation(self):
        index = [self.node('root', 'Root', [], assignable=False)]
        index.extend(self.node(f'n{i}', f'Name {i:02}', ['root'], aliases=['needle'], assignable=True)
                     for i in range(14))
        call = {'name': 'object_lookup', 'arguments': {'queries': ['needle']},
                'result': DirectoryView(index).invoke('object_lookup', {'queries': ['needle']})}
        scope = self.scope(index=index, attempts=[self.attempt(calls=[call])])
        changed = deepcopy(index)
        changed[1]['name'] = 'Zulu'
        self.assertFalse(can_reuse(scope, changed))

    def test_multi_parent_change_is_detected_for_touched_tree(self):
        call = self.call('object_lookup', {'queries': ['Hopper']})
        scope = self.scope(attempts=[self.attempt(calls=[call])])
        changed = deepcopy(self.index)
        changed[2]['parents'].append('power')
        self.assertFalse(can_reuse(scope, changed))

    def test_proposal_name_rechecks_global_canonical_and_alias_matches(self):
        proposal = {'name': 'New chip', 'scope_hint': 'accelerator', 'quote': 'New chip'}
        attempt = self.attempt(gated={'tags': [], 'proposals': [proposal]},
                               payload={'tags': [], 'proposals': [proposal]})
        scope = self.scope(attempts=[attempt])
        changed = deepcopy(self.index)
        changed[-1]['aliases'] = ['new CHIP']
        self.assertFalse(can_reuse(scope, changed))

    def test_new_path_prefix_name_rechecks_global_canonical_and_alias_matches(self):
        path = {'why': 'The article names a new prefix.',
                'nodes': [{'name': 'New product family', 'scope_hint': 'family',
                           'quote': 'New product family'}]}
        attempt = self.attempt(gated={'tags': [], 'proposals': [], 'paths': [path]},
                               payload={'tags': [], 'proposals': [], 'paths': [path]})
        scope = self.scope(attempts=[attempt])
        changed = deepcopy(self.index)
        changed[-1]['aliases'] = ['new PRODUCT FAMILY']
        self.assertFalse(can_reuse(scope, changed))

    def test_path_node_ids_make_each_ancestor_tree_a_snapshot_dependency(self):
        path = {'why': 'The article explicitly names Hopper.',
                'nodes': [{'object_id': 'semis', 'quote': '半导体'},
                          {'object_id': 'gpu', 'quote': 'GPU'},
                          {'object_id': 'hopper', 'quote': 'Hopper'}]}
        attempt = self.attempt(gated={'tags': [], 'proposals': [], 'paths': [path]},
                               payload={'tags': [], 'proposals': [], 'paths': [path]})
        scope = self.scope(attempts=[attempt])
        changed = deepcopy(self.index)
        changed[2]['scope_hint'] = 'updated Hopper scope'
        self.assertFalse(can_reuse(scope, changed))

    def test_all_formal_catalog_endpoint_fields_require_a_read(self):
        for field in ('object_ref', 'target_ref', 'parent_ref', 'old_parent_ref', 'child_ref'):
            with self.subTest(field=field):
                path = {'why': '正式目录引用没有展开', 'catalog_requests': [{field: 'grid'}],
                        'nodes': [{'object_id': 'semis', 'quote': '半导体'}]}
                self.assertIsNone(self.scope(attempts=[self.attempt(payload={'paths': [path]})]))

    def test_directory_query_argument_does_not_count_as_full_endpoint_read(self):
        payload = {'paths': [{'why': '端点需要完整详情', 'nodes': [{'object_id': 'semis', 'quote': '半导体'}],
                              'catalog_requests': [{'object_ref': 'semis', 'parent_ref': 'grid'}]}]}
        argument_only = self.call('object_children', {'parent_ids': ['grid']})
        self.assertEqual([], argument_only['result']['children']['grid'])
        self.assertIsNone(self.scope(attempts=[self.attempt(calls=[argument_only], payload=payload)]))

    def test_tools_expose_full_directory_detail_for_formal_endpoint(self):
        view = DirectoryView(self.index)
        root = next(row for row in view.roots() if row['id'] == 'power')
        children = view.invoke('object_children', {'parent_ids': ['power']})['children']['power']
        matches = view.invoke('object_lookup', {'queries': ['电网']})['matches']['电网']
        self.assertEqual(self.index[3], root)
        self.assertEqual([self.index[4]], children)
        self.assertEqual(children, matches)
        matches[0]['parents'].clear()
        self.assertEqual(['power'], self.index[4]['parents'])

    def test_path_and_node_catalog_intents_capture_only_formal_ids(self):
        for location in ('path', 'node', 'nested_proposal'):
            with self.subTest(location=location):
                refs = [{'operation': 'create', 'object_ref': 'new:local'},
                        {'operation': 'add_parent', 'object_ref': 'new:local', 'parent_ref': 'power'}]
                node = {'object_id': 'semis', 'quote': '半导体'}
                path = {'why': '原文有独立证据', 'nodes': [node]}
                (node if location == 'node' else path)['catalog_requests'] = refs
                payload = {'paths': [path]} if location != 'nested_proposal' else {
                    'proposals': [{'name': '半导体', 'path': path}]}
                scope = self.scope(attempts=[self.attempt(gated=payload)])
                self.assertEqual({'semis', 'power'}, scope.touched_ids)
                changed = deepcopy(self.index)
                changed[-1]['one_liner'] = '更新电网的正式定义'
                self.assertFalse(can_reuse(scope, changed))

    def test_read_catalog_endpoint_rechecks_definition_and_parent_but_not_unrelated_tree(self):
        disk = self.node('storage', '存储', [], has_children=True)
        memory = self.node('ram', '内存', ['storage'])
        index = [*self.index, disk, memory]
        raw = {'paths': [{'why': '目录实物端点', 'nodes': [{'object_id': 'semis', 'quote': '半导体'}],
                          'catalog_requests': [{'operation': 'add_parent', 'object_ref': 'semis',
                                                'parent_ref': 'grid'}]}]}
        tool = self.call('object_lookup', {'queries': ['电网']})
        scope = self.scope(index=index, attempts=[self.attempt(calls=[tool], payload=raw)])
        self.assertEqual({'semis', 'grid'}, scope.touched_ids)
        for key, value in [('aliases', ['电力网络']), ('one_liner', '新定义'), ('parents', ['storage'])]:
            with self.subTest(key=key):
                changed = deepcopy(index)
                changed[4][key] = value
                self.assertFalse(can_reuse(scope, changed))
        changed = deepcopy(index)
        changed[-1]['one_liner'] = '无关树内的修改'
        self.assertTrue(can_reuse(scope, changed))

    def test_node_suggested_parents_are_snapshot_dependencies_too(self):
        path = {'why': '原文支持目录变化', 'nodes': [{'object_id': 'semis', 'quote': '半导体',
                                             'suggested_parent_ids': ['power']}]}
        scope = self.scope(attempts=[self.attempt(payload={'paths': [path]})])
        self.assertEqual({'semis', 'power'}, scope.touched_ids)

    def test_prepared_tagger_rejects_stale_formal_endpoint_after_successful_gate(self):
        message = {'id': 'm1', 'title': '半导体归入电网目录', 'body': ''}
        request = {'operation': 'add_parent', 'object_ref': 'semis', 'parent_ref': 'grid',
                   'quote': message['title'], 'reason': '原文有明确归属变更'}
        payload = {'paths': [{'why': '主题与目录归属', 'nodes': [{'object_id': 'semis', 'quote': '半导体'}],
                              'catalog_requests': [request]}]}
        tool = self.call('object_lookup', {'queries': ['电网']})
        self.model.tag = lambda *_: self.attempt(calls=[tool], payload=payload)[0]
        prepared = prepare_tagger(self.model, message, self.index)
        _, gated, warnings, _ = prepared.attempts[-1]
        self.assertEqual([], warnings)
        self.assertEqual('grid', gated['paths'][0]['catalog_requests'][0]['parent_ref'])
        self.assertEqual({'semis', 'grid'}, prepared.scope.touched_ids)

        changed = deepcopy(self.index)
        changed[-1]['one_liner'] = '修改了电网的定义'
        self.assertFalse(prepared_is_current(prepared, changed))

    def test_all_attempts_including_reconsider_empty_are_checked(self):
        first = self.attempt()
        later = self.attempt(calls=[self.call('object_lookup', {'queries': ['Hopper']})])
        scope = self.scope(attempts=[first, later])
        changed = deepcopy(self.index)
        changed[2]['scope_hint'] = 'changed'
        self.assertFalse(can_reuse(scope, changed))

    def test_missing_or_full_mode_dependencies_fall_back(self):
        no_transcript = self.attempt()
        no_transcript[0].requests = None
        self.assertIsNone(self.scope(attempts=[no_transcript]))
        missing_trace = self.attempt()
        missing_trace[0].tool_calls = None
        self.assertIsNone(self.scope(attempts=[missing_trace]))
        self.assertFalse(can_reuse(None, self.index))
        self.assertIsNone(build_scope(SimpleNamespace(mode='live', taxonomy='hierarchical-full'),
                                      self.index, [self.attempt()]))
        self.assertIsNone(build_scope(SimpleNamespace(mode='fake', taxonomy='hierarchical'),
                                      self.index, [self.attempt()]))

    def test_malformed_or_inconsistent_tool_record_falls_back(self):
        malformed = {'name': 'object_children', 'arguments': {'parent_ids': ['semis']},
                     'result': {'children': {}}}
        self.assertIsNone(self.scope(attempts=[self.attempt(calls=[malformed])]))
        unknown = {'name': 'unknown', 'arguments': {}, 'result': {}}
        self.assertIsNone(self.scope(attempts=[self.attempt(calls=[unknown])]))
        malformed_query = {'name': 'object_lookup', 'arguments': {'queries': [1]}, 'result': {}}
        self.assertIsNone(self.scope(attempts=[self.attempt(calls=[malformed_query])]))
        cyclic = deepcopy(self.index)
        cyclic[0]['parents'] = ['hopper']
        self.assertIsNone(build_scope(self.model, cyclic, [self.attempt()]))


if __name__ == '__main__':
    unittest.main()
