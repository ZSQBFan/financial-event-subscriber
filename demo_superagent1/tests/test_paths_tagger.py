import unittest
from copy import deepcopy

from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.object_tagging import gate_objects


class TaggerPathGateTests(unittest.TestCase):
    def setUp(self):
        self.message = {
            'title': 'NVIDIA Hopper architecture',
            'body': 'NVIDIA Hopper architecture is discussed.'
        }
        self.index = [
            {'id': 'nvidia', 'name': 'NVIDIA', 'scope_hint': 'NVIDIA',
             'aliases': [], 'parents': [], 'assignable': True, 'has_children': True},
            {'id': 'architecture', 'name': 'NVIDIA architecture',
             'scope_hint': 'NVIDIA architectures', 'aliases': [],
             'parents': ['nvidia'], 'assignable': True, 'has_children': True},
            {'id': 'hopper', 'name': 'Hopper', 'scope_hint': 'NVIDIA Hopper architecture',
             'aliases': [], 'parents': ['architecture'], 'assignable': True, 'has_children': False},
        ]

    def test_known_root_path_becomes_direct_path_and_union_tags(self):
        payload = {'paths': [{
            'why': 'The article discusses NVIDIA Hopper architecture.',
            'nodes': [
                {'object_id': 'nvidia', 'quote': 'NVIDIA'},
                {'object_id': 'architecture', 'quote': 'NVIDIA Hopper architecture'},
                {'object_id': 'hopper', 'quote': 'Hopper'},
            ],
        }]}

        gated, errors = gate_objects(self.message, payload, self.index)

        self.assertEqual([], errors)
        self.assertEqual({'tags', 'proposals', 'paths'}, set(gated))
        self.assertEqual(['nvidia', 'architecture', 'hopper'],
                         [node['object_id'] for node in gated['paths'][0]['nodes']])
        self.assertEqual({'NVIDIA', 'NVIDIA architecture', 'Hopper'},
                         {tag['name'] for tag in gated['tags']})
        self.assertEqual([], gated['proposals'])

    def test_pending_path_creates_terminal_proposal_with_path_evidence(self):
        payload = {'paths': [{
            'path_id': 'article-path',
            'why': 'The article introduces a new architecture.',
            'nodes': [
                {'object_id': 'nvidia', 'quote': 'NVIDIA'},
                {'name': 'Blackwell architecture', 'scope_hint': 'NVIDIA Blackwell architecture',
                 'quote': 'NVIDIA Hopper architecture'},
            ],
        }]}

        gated, errors = gate_objects(self.message, payload, self.index)

        self.assertEqual([], errors)
        self.assertEqual([], gated['tags'])
        self.assertEqual('Blackwell architecture', gated['proposals'][0]['name'])
        self.assertNotEqual('article-path', gated['proposals'][0]['path']['path_id'])
        self.assertEqual('nvidia', gated['proposals'][0]['path']['nodes'][0]['object_id'])
        self.assertNotIn('object_id', gated['proposals'][0]['path']['nodes'][1])

    def test_path_id_is_stable_per_message_and_ignores_model_supplied_id(self):
        payload = {'paths': [{
            'path_id': 'path-1', 'why': 'The article introduces a new architecture.',
            'nodes': [{'object_id': 'nvidia', 'quote': 'NVIDIA'},
                      {'name': 'Blackwell architecture', 'scope_hint': 'NVIDIA Blackwell architecture',
                       'quote': 'NVIDIA Hopper architecture'}],
        }]}
        first, first_errors = gate_objects({**self.message, 'id': 'm1'}, payload, self.index)
        second, second_errors = gate_objects({**self.message, 'id': 'm2'}, payload, self.index)

        self.assertEqual([], first_errors)
        self.assertEqual([], second_errors)
        self.assertNotEqual(first['proposals'][0]['path']['path_id'],
                            second['proposals'][0]['path']['path_id'])

    def test_independent_direct_path_survives_shared_prefix_with_pending_path(self):
        payload = {'paths': [
            {'why': 'The article covers NVIDIA architecture.',
             'nodes': [{'object_id': 'nvidia', 'quote': 'NVIDIA'},
                       {'object_id': 'architecture', 'quote': 'NVIDIA Hopper architecture'}]},
            {'why': 'The article introduces a new architecture.',
             'nodes': [{'object_id': 'nvidia', 'quote': 'NVIDIA'},
                       {'name': 'Blackwell architecture', 'scope_hint': 'NVIDIA Blackwell architecture',
                        'quote': 'NVIDIA Hopper architecture'}]},
        ]}

        gated, errors = gate_objects({**self.message, 'id': 'shared-prefix'}, payload, self.index)

        self.assertEqual([], errors)
        self.assertEqual(1, len(gated['paths']))
        self.assertEqual(['nvidia', 'architecture'],
                         [node['object_id'] for node in gated['paths'][0]['nodes']])
        self.assertEqual('Blackwell architecture', gated['proposals'][0]['name'])

    def test_non_root_singleton_tag_is_routed_as_worker_proposal(self):
        payload = {'tags': [{'object_id': 'hopper', 'quote': 'Hopper'}]}

        gated, errors = gate_objects({**self.message, 'id': 'singleton'}, payload, self.index)

        self.assertEqual([], errors)
        self.assertEqual([], gated['tags'])
        self.assertEqual('Hopper', gated['proposals'][0]['name'])
        self.assertEqual(['hopper'],
                         [node['object_id'] for node in gated['proposals'][0]['path']['nodes']])

    def test_path_with_invalid_quote_is_rejected_without_partial_direct_tags(self):
        payload = {'paths': [{
            'why': 'Article path',
            'nodes': [
                {'object_id': 'nvidia', 'quote': 'not in article'},
                {'object_id': 'hopper', 'quote': 'Hopper'},
            ],
        }]}

        gated, errors = gate_objects(self.message, payload, self.index)

        self.assertTrue(errors)
        self.assertEqual([], gated['tags'])
        self.assertEqual([], gated['proposals'])
        self.assertEqual([], gated['paths'])


class CatalogIntentGateTests(unittest.TestCase):
    def setUp(self):
        self.message = {'id': 'm1', 'title': '液冷设备', 'body': '管路目录新增液冷设备。另有 CDU。'}
        self.index = [
            {'id': key, 'name': name, 'scope_hint': name, 'aliases': [], 'parents': [],
             'assignable': True, 'has_children': False}
            for key, name in [('cooling', '液冷设备'), ('piping', '管路目录'), ('cdu', 'CDU')]
        ]
        self.node = {'object_id': 'cooling', 'quote': '液冷设备'}
        self.path = {'why': '液冷设备的归属有明确原文', 'nodes': [self.node]}
        self.request = {'operation': 'add_parent', 'object_ref': 'cooling', 'parent_ref': 'piping',
                        'quote': '管路目录新增液冷设备', 'reason': '原文明确描述归属更新'}

    def build(self, gated):
        return build_typed_path_work(self.message, gated, self.index, 'snapshot', 'fp')['paths']

    def test_wire_request_survives_gate_and_maps_to_one_cw(self):
        payload = {'paths': [{**self.path, 'catalog_requests': [self.request]}],
                   'tags': [self.node]}
        original = deepcopy(payload)
        gated, errors = gate_objects(self.message, payload, self.index)

        self.assertEqual([], errors)
        self.assertEqual(original, payload)
        self.assertEqual(['cooling'], [tag['object_id'] for tag in gated['tags']])
        path, = gated['paths']
        request, = path['catalog_requests']
        self.assertEqual({**self.request, 'message_id': 'm1', 'source': 'm1', 'path_id': path['path_id']}, request)
        work, = self.build(gated)
        self.assertEqual('CATALOG_FIRST', work['route'])
        cw, = work['cw']
        self.assertEqual('TAGGER_CW', cw['context'].ticket_type)
        self.assertEqual(request, cw['request'])
        self.assertEqual(work['aw'].path_id, cw['context'].path_id)

    def test_wire_request_accepts_matching_explicit_provenance(self):
        gated, _ = gate_objects(self.message, {'paths': [self.path]}, self.index)
        pid = gated['paths'][0]['path_id']
        request = {**self.request, 'message_id': 'm1', 'source': 'm1', 'path_id': pid}
        path = {**self.path, 'nodes': [{**self.node, 'catalog_requests': [request]}]}
        gated, errors = gate_objects(self.message, {'paths': [path]}, self.index)
        self.assertEqual([], errors)
        self.assertEqual([request], gated['paths'][0]['nodes'][0]['catalog_requests'])
        self.assertEqual([request], [cw['request'] for cw in self.build(gated)[0]['cw']])

    def test_legacy_tag_intent_is_not_dropped_when_the_same_path_is_also_present(self):
        gated, errors = gate_objects(self.message, {'paths': [self.path],
                                      'tags': [{**self.node, 'catalog_requests': [self.request]}]}, self.index)
        self.assertEqual([], errors)
        work, = self.build(gated)
        cw, = work['cw']
        self.assertEqual('add_parent', cw['request']['operation'])
        self.assertEqual('piping', cw['request']['parent_ref'])

    def test_pending_path_normalization_keeps_wire_catalog_request(self):
        path = {**self.path, 'nodes': [{'object_id': 'piping', 'quote': '管路目录'}, self.node],
                'catalog_requests': [self.request]}
        gated, errors = gate_objects(self.message, {'paths': [path]}, self.index)
        self.assertEqual([], errors)
        self.assertEqual([], gated['paths'])
        proposal, = gated['proposals']
        request, = proposal['path']['catalog_requests']
        self.assertEqual([request], [cw['request'] for cw in self.build(gated)[0]['cw']])

    def test_invalid_or_cross_path_request_cannot_survive_normalization(self):
        other = {'why': '另一条已知路径', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}
        baseline, _ = gate_objects(self.message, {'paths': [other]}, self.index)
        foreign_pid = baseline['paths'][0]['path_id']
        invalid_fields = [('path_id', foreign_pid), ('message_id', 'another-message'), ('source', 'model'),
                          ('quote', '液冷设备另有 CDU'), ('quote', 'cDU'), ('placement', {}),
                          ('parent_ref', 'unseen')]
        for field, value in invalid_fields:
            with self.subTest(field=field, value=value):
                request = {**self.request, field: value}
                feedback, issues = {}, {}
                gated, errors = gate_objects(self.message, {'paths': [
                    {**self.path, 'catalog_requests': [request]}, other,
                ]}, self.index, feedback=feedback, repair_issues=issues)
                pointer = '/paths/0/catalog_requests/0/' + field
                self.assertTrue(errors)
                self.assertIn(pointer, feedback)
                self.assertEqual([pointer], issues[pointer]['paths'])
                self.assertEqual(baseline, gated)

    def test_path_suggestions_preserve_known_navigation_parent_and_map_once(self):
        self.index[1]['assignable'] = False
        path = {**self.path, 'nodes': [{**self.node, 'suggested_parent_ids': ['piping', 'piping']}]}
        gated, errors = gate_objects(self.message, {'paths': [path]}, self.index,
                                     visible_ids={'cooling', 'piping'})
        self.assertEqual([], errors)
        self.assertEqual(['piping'], gated['paths'][0]['nodes'][0]['suggested_parent_ids'])
        work, = self.build(gated)
        cw, = work['cw']
        self.assertEqual(('add_parent', 'cooling', 'piping', 'm1', '液冷设备'), tuple(
            cw['request'][key] for key in ('operation', 'object_ref', 'parent_ref', 'source', 'quote')))

    def test_malformed_or_unseen_path_suggestions_report_structured_errors(self):
        for value, pointer in [('piping', '/paths/0/suggested_parent_ids'),
                               (['piping'], '/paths/0/suggested_parent_ids/0'),
                               (['cooling'], '/paths/0/suggested_parent_ids/0')]:
            with self.subTest(value=value):
                feedback = {}
                path = {**self.path, 'suggested_parent_ids': value}
                gated, errors = gate_objects(self.message, {'paths': [path]}, self.index,
                                             visible_ids={'cooling'}, feedback=feedback)
                self.assertTrue(errors)
                self.assertIn(pointer, feedback)
                self.assertEqual([], gated['paths'])

    def test_catalog_placement_shortcut_is_rejected_and_adjacency_is_not_an_intent(self):
        path = {**self.path, 'nodes': [{'object_id': 'piping', 'quote': '管路目录'}, self.node]}
        gated, errors = gate_objects(self.message, {'paths': [path]}, self.index)
        self.assertEqual([], errors)
        work, = self.build(gated)
        self.assertEqual(('PATH_ONLY', []), (work['route'], work['cw']))

        feedback = {}
        gated, errors = gate_objects(self.message, {'paths': [{**path, 'placement': {'parent_ids': ['piping']}}]},
                                     self.index, feedback=feedback)
        self.assertTrue(errors)
        self.assertIn('/paths/0/placement', feedback)
        self.assertEqual([], gated['proposals'])


if __name__ == '__main__':
    unittest.main()
