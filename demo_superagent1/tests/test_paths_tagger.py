import unittest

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


if __name__ == '__main__':
    unittest.main()
