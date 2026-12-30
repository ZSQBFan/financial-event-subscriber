"""One compact verdict per CW edge, with write operations derived separately."""
import unittest

from demo_superagent1.flow.dual_worker import DualWorkerContractError, catalog_edge_candidates, validate_cw_output
from demo_superagent1.tests.test_dual_worker_contract import cw_output, request


def edge(action, child='obj-child', parent='obj-parent', **fields):
    relation = {'relation': 'scope_inclusion'} if action in ('add', 'keep') else {}
    return {'child_id': child, 'parent_id': parent, 'action': action,
            'reason': '已核对父级完整范围与排除项', **relation, **fields}


class CompactCWEdgeTests(unittest.TestCase):
    def test_keep_is_an_auditable_disposition_but_does_not_generate_a_write(self):
        output = cw_output(edge_decisions=[edge('keep')])
        result = validate_cw_output(output, existing_edges={('obj-child', 'obj-parent')})
        self.assertEqual(output, result)
        from demo_superagent1.flow.cw_edge_decisions import derive_cw_edge_operations
        operations = derive_cw_edge_operations(result)
        self.assertNotIn('placement', operations)
        self.assertNotIn('edge_checks', operations)
        self.assertNotIn('edge_reviews', operations)

    def test_add_and_remove_derive_only_the_explicit_delta(self):
        output = cw_output(edge_decisions=[edge('add'), edge('remove', parent='old-parent'),
                                          edge('reject', parent='unrelated')])
        result = validate_cw_output(output, existing_edges={('obj-child', 'old-parent'),
                                                            ('obj-child', 'unreviewed')})
        self.assertEqual(output, result)
        from demo_superagent1.flow.cw_edge_decisions import derive_cw_edge_operations
        operations = derive_cw_edge_operations(result)
        self.assertEqual({'reparent': [{'child_id': 'obj-child', 'add_parent_ids': ['obj-parent'],
                                       'remove_parent_ids': ['old-parent']}]}, operations['placement'])
        self.assertEqual([{'child_id': 'obj-child', 'parent_id': 'old-parent',
                           'reason': output['edge_decisions'][1]['reason']}], operations['withdrawn_edges'])
        review, = operations['edge_reviews']
        self.assertEqual('scope_inclusion', review['relation_type'])
        self.assertEqual(output['edge_decisions'][0]['reason'], review['reason'])
        self.assertNotIn('edge_checks', operations)

    def test_repair_must_cover_atomic_request_and_prior_candidates(self):
        req = request()
        initial = cw_output(edge_decisions=[edge('reject', parent='earlier')])
        history = catalog_edge_candidates(initial, req, canonical=False)
        self.assertEqual({('obj-child', 'earlier'), ('obj-child', 'obj-parent')}, history)

        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(cw_output(edge_decisions=[edge('reject')]), existing_edges=set(), request=req,
                               previous_edge_candidates=history)
        self.assertIn('earlier', failure.exception.feedback['/edge_decisions'])

        repaired = cw_output(edge_decisions=[edge('reject'), edge('reject', parent='earlier')])
        self.assertEqual(dict(repaired, object_ref=req['object_ref']),
                         validate_cw_output(repaired, existing_edges=set(), request=req,
                                            previous_edge_candidates=history))

    def test_two_aliases_cannot_decide_the_same_edge(self):
        output = cw_output(edge_decisions=[edge('reject'), edge('reject', child='target')])
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, existing_edges=set())
        self.assertIn('/edge_decisions/1', failure.exception.feedback)

    def test_mixed_wire_shapes_are_rejected_even_when_legacy_fields_are_empty(self):
        for field in ('placement', 'edge_candidates', 'edge_reviews', 'withdrawn_edges', 'edge_checks'):
            with self.subTest(field=field):
                with self.assertRaises(DualWorkerContractError) as failure:
                    validate_cw_output(cw_output(edge_decisions=[], **{field: {}}), existing_edges=set())
                self.assertIn('/' + field, failure.exception.feedback)

    def test_invalid_fields_and_misclassified_frozen_edges_are_rejected(self):
        for row, existing, field in (
            (edge('add'), {('obj-child', 'obj-parent')}, 'action'),
            (edge('reject'), {('obj-child', 'obj-parent')}, 'action'),
            (edge('keep'), set(), 'action'),
            (edge('remove'), set(), 'action'),
            (edge('add', relation='causal'), set(), 'relation'),
            (edge('reject', relation='composition'), set(), 'relation'),
            (edge('reject', reason=' '), set(), 'reason'),
            (edge('add', exclusion_conflict=True), set(), 'exclusion_conflict'),
            (edge('add', child='target', parent='obj-child'), set(), None),
        ):
            with self.subTest(row=row):
                with self.assertRaises(DualWorkerContractError) as failure:
                    validate_cw_output(cw_output(edge_decisions=[row]), existing_edges=existing)
                self.assertIn('/edge_decisions/0' + ('/' + field if field else ''), failure.exception.feedback)

    def test_intermediate_definitions_stay_separate_from_edge_decisions(self):
        middle = {'ref': 'new:middle', 'name': '液冷分配组件', 'one_liner': '分配液冷介质的组件',
                  'scope_hint': '组件本身及其组成范围'}
        output = cw_output(new_nodes=[middle], edge_decisions=[
            edge('add', parent='new:middle'), edge('add', child='new:middle')])
        validated = validate_cw_output(output, existing_edges=set(), allowed_object_ids={'obj-child', 'obj-parent'})
        self.assertEqual(output, validated)
        from demo_superagent1.flow.cw_edge_decisions import derive_cw_edge_operations
        self.assertEqual({'new_nodes': [dict(middle, parent_ids=['obj-parent'])],
                          'reparent': [{'child_id': 'obj-child', 'add_parent_ids': ['new:middle']}]},
                         derive_cw_edge_operations(validated)['placement'])
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(dict(output, new_nodes=[dict(middle, parent_ids=[])]), existing_edges=set())
        self.assertIn('/new_nodes/0/parent_ids', failure.exception.feedback)

    def test_add_references_must_exist_in_the_frozen_catalog_or_be_declared_locally(self):
        output = cw_output(edge_decisions=[edge('add', parent='invented')])
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, existing_edges=set(), allowed_object_ids={'obj-child'})
        self.assertIn('/edge_decisions/0/parent_id', failure.exception.feedback)

    def test_irrelevant_identity_fields_cannot_change_the_compact_edge_target(self):
        output = {'decision': 'create', 'object_ref': 'new:cold-plate', 'object_id': 'obj-child',
                  'name': '冷板', 'one_liner': '换热部件', 'scope_hint': '冷板本体',
                  'reason': '正文支持对象', 'edge_decisions': [edge('add', child='target')]}
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, existing_edges=set(), allowed_object_ids={'obj-child', 'obj-parent'})
        self.assertIn('/object_id', failure.exception.feedback)

    def test_intermediate_definition_cannot_rebind_the_source_of_a_formal_reuse(self):
        req = request(operation='create', object_ref='new:cold-plate')
        output = cw_output(new_nodes=[{'ref': 'new:cold-plate', 'name': '夹层', 'one_liner': '夹层组件',
                                       'scope_hint': '只含夹层本体'}], edge_decisions=[])
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, request=req, existing_edges=set(), allowed_object_ids={'obj-child'})
        self.assertIn('/new_nodes/0/ref', failure.exception.feedback)
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, request=dict(req, object_ref='new:pump'), existing_edges=set(),
                               allowed_object_ids={'obj-child'}, provisional_creates=[{'object_ref': 'new:cold-plate'}])
        self.assertIn('/new_nodes/0/ref', failure.exception.feedback)

    def test_new_edge_must_not_close_a_cycle_in_the_frozen_directory(self):
        output = cw_output(edge_decisions=[edge('add')])
        existing = {('obj-parent', 'middle'), ('middle', 'obj-child')}
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(output, existing_edges=existing)
        self.assertIn('/edge_decisions/0', failure.exception.feedback)

        output['edge_decisions'].append(edge('remove', child='middle', parent='obj-child'))
        self.assertEqual(output, validate_cw_output(output, existing_edges=existing))

    def test_repair_can_explicitly_reject_an_invalid_self_edge_from_the_prior_round(self):
        prior = cw_output(edge_decisions=[edge('add', child='target', parent='obj-child')])
        candidates = catalog_edge_candidates(prior, canonical=False)
        output = cw_output(edge_decisions=[edge('reject', child='obj-child', parent='obj-child', reason='自环')])
        self.assertEqual(output, validate_cw_output(output, existing_edges=set(), previous_edge_candidates=candidates))

    def test_provisional_reuse_binds_source_ref_and_requires_a_visible_earlier_create(self):
        req = request(operation='create', object_ref='new:same', name='歧管')
        provisional = {'ticket_id': 'cw-1', 'object_ref': 'new:first', 'name': '歧管',
                       'one_liner': '液冷分配部件', 'scope_hint': '歧管本体', 'source': 'm1', 'quote': '歧管'}
        output = {'decision': 'reuse_provisional', 'target_ref': 'new:first', 'reason': '两处均指同一对象',
                  'edge_decisions': []}
        expected = dict(output, object_ref='new:same')
        self.assertEqual(expected, validate_cw_output(output, request=req, provisional_creates=[provisional]))
        self.assertEqual(expected, validate_cw_output(expected, request=req, provisional_creates=[provisional]))
        for invalid in (dict(output, object_ref='new:wrong'), dict(output, target_ref='new:wrong'),
                        dict(output, aliases=['未核验别名']), dict(output, reason=''),
                        dict(output, edge_decisions=[edge('reject')]), dict(output, placement={})):
            with self.subTest(output=invalid), self.assertRaises(DualWorkerContractError):
                validate_cw_output(invalid, request=req, provisional_creates=[provisional])
        with self.assertRaises(DualWorkerContractError):
            validate_cw_output(output, request=req)

        auditable = dict(output, used_root_ids=['root-1'])
        self.assertEqual(dict(expected, used_root_ids=['root-1']), validate_cw_output(
            auditable, request=req, provisional_creates=[provisional], allowed_root_ids=['root-1']))
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(auditable, request=req, provisional_creates=[provisional], allowed_root_ids=[])
        self.assertIn('/used_root_ids', failure.exception.feedback)
