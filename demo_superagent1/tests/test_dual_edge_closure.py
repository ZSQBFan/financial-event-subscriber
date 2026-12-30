"""Catalog edge candidates must reach an explicit, auditable disposition."""
from copy import deepcopy
import json
import unittest

from demo_superagent1.flow.dual_worker import (DualWorkerContractError, catalog_edge_candidates,
                                               validate_cw_output)
from demo_superagent1.flow.path_review import validate_path_review
from demo_superagent1.flow.worker import WorkerFormatError
from demo_superagent1.tests.test_dual_worker_contract import cw_output, edge_check, edge_review, request
from demo_superagent1.tests import test_dual_final_gate as final_gate_tests
from demo_superagent1.prompts import cw_prompt


class EdgeCandidateContractTests(unittest.TestCase):
    def test_prompt_requires_candidate_discovery_and_a_disposition_for_each_pair(self):
        prompt = cw_prompt()
        self.assertIn('edge_decisions', prompt)
        self.assertIn('先建子级后建父级', prompt)
        self.assertIn('每个候选', prompt)

    def test_supported_candidate_is_closed_by_its_reviewed_placement(self):
        output = cw_output(
            edge_candidates=[{'child_id': 'target', 'parent_id': 'obj-parent',
                              'reason': '父级完整定义覆盖该子对象'}],
            placement={'parent_ids': ['obj-parent']}, edge_reviews=[edge_review()])

        self.assertEqual(output, validate_cw_output(output, existing_edges=set()))

    def test_candidate_cannot_disappear_without_an_edge_disposition(self):
        output = cw_output(edge_candidates=[{
            'child_id': 'target', 'parent_id': 'obj-parent', 'reason': '待核验完整范围包含'}])

        with self.assertRaises(DualWorkerContractError) as raised:
            validate_cw_output(output, existing_edges=set())

        self.assertIn('/edge_candidates', raised.exception.feedback)
        self.assertIn('obj-parent', raised.exception.feedback['/edge_candidates'])

    def test_atomic_edge_request_requires_a_disposition_even_without_candidate_rows(self):
        with self.assertRaises(DualWorkerContractError) as raised:
            validate_cw_output(cw_output(), request=request(), existing_edges=set())
        self.assertIn('/edge_candidates', raised.exception.feedback)

        output = cw_output(edge_checks=[edge_check()])
        self.assertEqual(output, validate_cw_output(output, request=request(), existing_edges=set()))

    def test_revision_must_resolve_an_earlier_placement_candidate(self):
        previous = catalog_edge_candidates(cw_output(placement={'parent_ids': ['obj-parent']}))
        with self.assertRaises(DualWorkerContractError):
            validate_cw_output(cw_output(), previous_edge_candidates=previous, existing_edges=set())

        output = cw_output(edge_checks=[edge_check()])
        self.assertEqual(output, validate_cw_output(
            output, previous_edge_candidates=previous, existing_edges=set()))

    def test_reuse_alias_cannot_describe_an_existing_edge_as_an_absent_candidate(self):
        output = cw_output(object_ref='new:reuse', edge_checks=[edge_check(child_id='new:reuse')])
        with self.assertRaises(DualWorkerContractError):
            validate_cw_output(output, existing_edges={('obj-child', 'obj-parent')})

    def test_candidate_collection_tolerates_malformed_wire_outputs(self):
        for payload in (None, [], 'invalid', {'placement': []},
                        {'object_id': [], 'edge_candidates': [None, {'child_id': [], 'parent_id': 'p'}]}):
            with self.subTest(payload=payload):
                self.assertEqual(set(), catalog_edge_candidates(payload))

    def test_request_migration_and_intermediate_candidates_include_both_endpoints(self):
        self.assertEqual({('obj-child', 'obj-parent'), ('obj-child', 'old-parent')}, catalog_edge_candidates(
            cw_output(), request(operation='reparent', old_parent_ref='old-parent')))
        self.assertEqual({('new:middle', 'obj-parent'), ('obj-child', 'new:middle')}, catalog_edge_candidates(
            {'decision': 'create', 'object_ref': 'new:middle'},
            request(operation='insert_intermediate', object_ref='new:middle', child_ref='obj-child')))

    def test_candidate_rows_require_unique_identities_and_nonempty_reasons(self):
        candidate = {'child_id': 'target', 'parent_id': 'obj-parent', 'reason': '待核验关系'}
        invalid = [None, [None], [dict(candidate, reason='')], [dict(candidate, arbitrary=True)],
                   [candidate, dict(candidate, child_id='obj-child')]]
        for rows in invalid:
            with self.subTest(rows=rows), self.assertRaises(DualWorkerContractError):
                validate_cw_output(cw_output(edge_candidates=rows, edge_checks=[edge_check()]), existing_edges=set())


class EdgeCandidateFinalGateTests(unittest.TestCase):
    def setUp(self):
        self.gate = final_gate_tests.FinalGateTests()
        self.gate.setUp()
        self.addCleanup(self.gate.doCleanups)

    def test_final_gate_rechecks_the_atomic_parent_request_before_writing(self):
        parent = self.gate.known('液冷设备')['object_id']
        child = self.gate.known('歧管')['object_id']
        node = {'object_id': child, 'name': '歧管', 'quote': '歧管', 'suggested_parent_ids': [parent]}
        self.gate.prepare([node], catalog=lambda req: {
            'decision': 'reuse', 'object_ref': req['object_ref'], 'object_id': child, 'reason': '复用对象'})
        before = list(self.gate.db.conn.iterdump())

        with self.assertRaisesRegex(DualWorkerContractError, 'edge candidates'):
            self.gate.commit()

        self.assertEqual(before, list(self.gate.db.conn.iterdump()))

    def test_final_gate_rechecks_the_persisted_revision_candidate_ledger(self):
        parent = self.gate.known('液冷设备')['object_id']
        self.gate.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=self.gate.create)
        dependency, = self.gate.store.catalog_dependencies(self.gate.tid)
        envelope = deepcopy(dependency['result'])
        envelope['edge_candidates'] = [{'child_id': dependency['request']['object_ref'], 'parent_id': parent}]
        with self.gate.db.transaction() as conn:
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                         (json.dumps(envelope), dependency['ticket_id']))
        self.gate.cw = [envelope]
        before = list(self.gate.db.conn.iterdump())

        with self.assertRaisesRegex(DualWorkerContractError, 'edge candidates'):
            self.gate.commit()

        self.assertEqual(before, list(self.gate.db.conn.iterdump()))

    def test_final_gate_preserves_covered_but_no_edge_candidate_evidence(self):
        parent = self.gate.known('液冷设备')['object_id']

        def covered_without_edge(req):
            return dict(self.gate.create(req), edge_candidates=[{
                'child_id': 'target', 'parent_id': parent, 'reason': '核验共同覆盖的目录关系'}],
                edge_checks=[edge_check(parent_id=parent)])

        self.gate.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=covered_without_edge)
        result = self.gate.commit()

        self.assertEqual([], self.gate.db.all('SELECT * FROM object_edges'))
        output, = result['cw_outputs']
        self.assertEqual(1, len(output['edge_candidates']))
        check, = output['edge_checks']
        self.assertTrue(check['coverage_acknowledged'])
        self.assertFalse(check['edge_built'])
        self.assertEqual('no_edge', check['contradiction_check']['result'])
        self.assertEqual(check, self.gate.store.get(self.gate.tid)['result']['cw_outputs'][0]['edge_checks'][0])

    def prepare_reparent(self, output_factory):
        old = self.gate.known('旧液冷设备', '包含歧管等部件')['object_id']
        new = self.gate.known('新液冷设备', '包含歧管等部件')['object_id']
        child = self.gate.known('歧管')['object_id']
        with self.gate.db.transaction() as conn:
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (child, old, 'fixture-edge'))
        req = request(operation='reparent', object_ref=child, parent_ref=new, old_parent_ref=old,
                      message_id='m', path_id='p', source='m', quote='歧管')
        self.gate.prepare_catalog([{'object_id': child, 'name': '歧管', 'quote': '歧管'}],
                                  {'decision': 'approve'}, lambda row: output_factory(row, old, new),
                                  catalog_requests=[req])
        return child, old, new

    def test_final_gate_rejects_unresolved_reparent_request(self):
        child, old, new = self.prepare_reparent(lambda req, old, new: {
            'decision': 'reuse', 'object_id': req['object_ref'], 'reason': '只复用对象'})
        before = list(self.gate.db.conn.iterdump())
        with self.assertRaises(DualWorkerContractError) as raised:
            self.gate.commit()

        self.assertIn(old, raised.exception.feedback['/edge_candidates'])
        self.assertIn(new, raised.exception.feedback['/edge_candidates'])
        self.assertEqual(before, list(self.gate.db.conn.iterdump()))

    def test_final_gate_accepts_reparent_with_explicit_old_and_new_edge_dispositions(self):
        def move(req, old, new):
            return {'decision': 'reuse', 'object_id': req['object_ref'], 'reason': '审核后迁移父级',
                    'placement': {'reparent': [{'child_id': 'target', 'add_parent_ids': [new],
                                                 'remove_parent_ids': [old]}]},
                    'edge_reviews': [edge_review(parent_id=new)],
                    'withdrawn_edges': [{'child_id': req['object_ref'], 'parent_id': old, 'reason': '目录归属迁移'}]}

        child, old, new = self.prepare_reparent(move)
        self.gate.commit()

        self.assertEqual([(child, new)], [tuple(row) for row in self.gate.db.all(
            'SELECT child_id,parent_id FROM object_edges')])

    def prepare_parent_with_child(self, scope_hint='包含歧管等液冷设备'):
        child = self.gate.known('歧管')['object_id']

        def parent_with_child(req):
            return dict(self.gate.create(req), scope_hint=scope_hint,
                        edge_candidates=[{'child_id': child, 'parent_id': req['object_ref'],
                                          'reason': '先建子级后新增范围完整的父级'}],
                        placement={'reparent': [{'child_id': child, 'add_parent_ids': [req['object_ref']]}]},
                        edge_reviews=[edge_review(child_id=child, parent_id=req['object_ref'])])

        self.gate.prepare([{'name': '液冷设备', 'quote': '液冷设备'}], catalog=parent_with_child)
        return child

    def test_new_parent_explicitly_backfills_an_existing_child(self):
        child = self.prepare_parent_with_child()
        self.gate.commit()

        parent = self.gate.db.one("SELECT id FROM object_nodes WHERE tag_name='液冷设备'")[0]
        self.assertEqual([(child, parent)], [tuple(row) for row in self.gate.db.all(
            'SELECT child_id,parent_id FROM object_edges')])

    def test_new_parent_backfill_checks_the_terminal_definition_exclusions(self):
        self.prepare_parent_with_child(scope_hint='液冷设备；不包含歧管。')
        before = list(self.gate.db.conn.iterdump())
        with self.assertRaises(WorkerFormatError) as raised:
            self.gate.commit()
        self.assertIn('/placement/reparent/0/add_parent_ids', raised.exception.feedback)
        self.assertEqual(before, list(self.gate.db.conn.iterdump()))

    def test_extra_catalog_refs_are_opt_in_and_only_allow_the_named_terminal_reference(self):
        child = self.gate.known('歧管')['object_id']
        decision = {'decision': 'approve', 'tag_name': '液冷设备',
                    'placement': {'reparent': [{'child_id': child, 'add_parent_ids': ['new:terminal']}]}}
        pointer = '/placement/reparent/0/add_parent_ids/0'
        self.assertIn(pointer, validate_path_review(self.gate.db, [], decision))
        self.assertEqual({}, validate_path_review(self.gate.db, [], decision, catalog_refs={'new:terminal'}))
        decision['placement']['reparent'][0]['add_parent_ids'] = ['new:unbound']
        self.assertIn(pointer, validate_path_review(self.gate.db, [], decision, catalog_refs={'new:terminal'}))


if __name__ == '__main__':
    unittest.main()
