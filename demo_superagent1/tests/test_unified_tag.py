import unittest

from demo_superagent1.flow.intake import _validate_tagger_attempts
from demo_superagent1.model import ModelResult
from demo_superagent1.object_tagging import gate_objects


MESSAGE = {'id': 'tag-validation', 'title': 'Copper and silver prices'}
INDEX = [
    {'id': key, 'name': name, 'scope_hint': name, 'parents': [], 'assignable': True}
    for key, name in [('copper', 'Copper'), ('silver', 'Silver')]
]


def path(identity, quote, why='The article quotes this price.'):
    return {'why': why, 'nodes': [{'object_id': identity, 'quote': quote}]}


class UnifiedTagValidationTests(unittest.TestCase):
    def test_bad_envelope_field_does_not_hide_other_arrays_from_first_repair(self):
        draft = {'tags': 'not an array', 'paths': [path('copper', 'fabricated'), path('silver', 'silver')]}
        original = ModelResult(draft, 'live', 'fixture', '', 0)
        fixes = {'/tags': [], '/paths/0/nodes/0/quote': 'Copper'}
        calls = []

        class Model:
            taxonomy = 'hierarchical'

            def repair_tag(self, message, index, original, feedback, *, draft, allowed_paths,
                           allowed_remove_paths, repair_kind, previous_result):
                calls.append((set(feedback), set(allowed_paths), allowed_remove_paths,
                              repair_kind, previous_result))
                return ModelResult({'patches': [{'path': key, 'value': fixes[key]} for key in allowed_paths]},
                                   'live', 'fixture', '', 0)

        attempts = list(_validate_tagger_attempts(Model(), MESSAGE, INDEX, original, 1))

        self.assertEqual([(set(fixes), set(fixes), [], 'structure', original)], calls)
        self.assertEqual(2, len(attempts))
        self.assertIsNone(attempts[0][1])
        self.assertEqual([], attempts[1][2])
        self.assertEqual(['copper', 'silver'], [row['object_id'] for row in attempts[1][1]['tags']])
        self.assertEqual('fabricated', draft['paths'][0]['nodes'][0]['quote'])

    def test_path_errors_do_not_hide_independent_node_or_catalog_diagnostics(self):
        bad = path('copper', 'fabricated', why=' ')
        bad['nodes'][0]['suggested_parent_ids'] = ['copper']
        bad['nodes'].extend([{'quote': 'Copper'}, {'quote': 'silver'}])
        bad['catalog_requests'] = [{
            'operation': 'add_parent', 'object_ref': 'copper', 'parent_ref': 'silver',
            'quote': 'not in article', 'reason': '', 'source': 'other-message',
            # Until node identity is valid, the final path ID is unknown.
            'path_id': 'tentative-path-id',
        }]
        feedback = {}

        gated, _ = gate_objects(MESSAGE, {'paths': [bad, path('silver', 'silver')]}, INDEX, feedback=feedback)

        self.assertEqual({
            '/paths/0/why', '/paths/0/nodes/0/quote', '/paths/0/nodes/0/suggested_parent_ids/0',
            '/paths/0/nodes/1/name', '/paths/0/nodes/1/scope_hint',
            '/paths/0/nodes/2/name', '/paths/0/nodes/2/scope_hint',
            '/paths/0/catalog_requests/0/quote', '/paths/0/catalog_requests/0/reason',
            '/paths/0/catalog_requests/0/source',
        }, set(feedback))
        self.assertEqual(['silver'], [row['object_id'] for row in gated['tags']])

    def test_catalog_reason_does_not_hide_invalid_formal_reference(self):
        bad = path('copper', 'Copper')
        bad['catalog_requests'] = [{
            'operation': 'add_parent', 'object_ref': 'copper', 'parent_ref': 'unknown-formal-id',
            'quote': 'Copper', 'reason': '',
        }]
        feedback = {}

        gated, _ = gate_objects(MESSAGE, {'paths': [bad]}, INDEX, feedback=feedback)

        self.assertEqual({'/paths/0/catalog_requests/0/reason', '/paths/0/catalog_requests/0/parent_ref'},
                         set(feedback))
        self.assertEqual([], gated['paths'])

    def test_invalid_legacy_tag_and_proposal_still_check_explicit_catalog_intent(self):
        payload = {
            'tags': [{'object_id': 'unknown', 'quote': 'Copper', 'catalog_requests': {}}],
            'proposals': [{'name': 'New object', 'quote': 'silver', 'scope_hint': '', 'placement': {}}],
        }
        feedback = {}

        gated, _ = gate_objects(MESSAGE, payload, INDEX, feedback=feedback)

        self.assertEqual({
            '/tags/0/object_id', '/tags/0/catalog_requests', '/proposals/0/scope_hint', '/proposals/0/placement',
        }, set(feedback))
        self.assertEqual({'tags': [], 'proposals': []}, gated)

    def test_unknown_catalog_operation_keeps_basis_independent_feedback(self):
        bad = path('copper', 'Copper')
        bad['catalog_requests'] = [
            {'operation': 'add_parent', 'object_ref': 'copper', 'parent_ref': 'new:anchor',
             'quote': 'Copper', 'reason': 'Places the object under the new anchor.'},
            {'operation': 'typo', 'object_ref': 'new:anchor', 'quote': 'fabricated'},
        ]
        feedback = {}

        gated, _ = gate_objects(MESSAGE, {'paths': [bad]}, INDEX, feedback=feedback)

        self.assertEqual({
            '/paths/0/catalog_requests/1/operation', '/paths/0/catalog_requests/1/quote',
            '/paths/0/catalog_requests/1/reason',
        }, set(feedback))
        self.assertEqual([], gated['paths'])
