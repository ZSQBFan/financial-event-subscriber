"""Frozen position references and rejected CW results through the real review seams."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from demo_superagent1.flow.dual_final_gate import build_dual_candidate
from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.flow.dual_worker import (CW_CONTEXT_POLICY, DualWorkerContractError, build_aw_article_context,
                                              catalog_request_fingerprint, validate_aw_output)
from demo_superagent1.tests import test_dual_cw_review as cw_fixture
from demo_superagent1.tests import test_dual_final_gate as gate_fixture


class ObjectReferenceBindingTests(unittest.TestCase):
    def gate(self):
        fixture = gate_fixture.FinalGateTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        return fixture

    def cw(self):
        fixture = cw_fixture.DualCwReviewStepsTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        return fixture

    def test_intake_freezes_one_reference_on_node_and_cw_request(self):
        message = {'id': 'm1', 'title': 'CDU', 'body': 'CDU'}
        path = {'path_id': 'p1', 'why': '原文描述 CDU',
                'nodes': [{'name': 'CDU', 'quote': 'CDU'}]}
        before = deepcopy(path)

        work, = build_typed_path_work(message, {'paths': [path]}, [], 'snapshot', 'fp')['paths']

        node_ref = work['path']['nodes'][0]['object_ref']
        self.assertEqual(node_ref, work['cw'][0]['request']['object_ref'])
        self.assertEqual('new:', node_ref[:4])
        self.assertEqual(before, path)

    def test_intake_conflicted_formal_node_freezes_the_reverification_reference(self):
        message = {'id': 'm1', 'title': 'CDU', 'body': 'CDU'}
        path = {'path_id': 'p1', 'why': '原文描述 CDU', 'nodes': [
            {'object_id': 'formal-cdu', 'name': 'CDU', 'scope_hint': '其他范围', 'quote': 'CDU'}]}
        index = [{'id': 'formal-cdu', 'name': 'CDU', 'scope_hint': '冷量分配装置',
                  'aliases': [], 'assignable': True, 'parents': []}]

        work, = build_typed_path_work(message, {'paths': [path]}, index, 'snapshot', 'fp')['paths']

        node_ref = work['path']['nodes'][0]['object_ref']
        self.assertEqual(node_ref, work['cw'][0]['request']['object_ref'])
        self.assertTrue(node_ref.startswith('new:'))
        self.assertEqual('formal-cdu', work['cw'][0]['request']['target_ref'])

    def test_cw_reject_missing_or_wrong_reference_exhausts_repair(self):
        for fields in ({}, {'object_ref': 'new:model-invented'}):
            with self.subTest(fields=fields):
                fixture = self.cw()
                payload = {'decision': 'reject', 'reason': '对象定义缺少证据', **fields}
                model = cw_fixture.SequenceModel(cw_fixture.result(payload), cw_fixture.result(payload))

                with self.assertRaises(DualWorkerContractError) as raised:
                    fixture.run_cw(model)

                self.assertIn('/object_ref', raised.exception.feedback)
                self.assertEqual(2, len(model.calls))
                fixture.assert_no_provisional_or_catalog_write()

    def test_cw_reject_missing_reference_repairs_to_the_frozen_request_reference(self):
        fixture = self.cw()
        missing = {'decision': 'reject', 'reason': '对象定义缺少证据'}
        correct = {**missing, 'object_ref': cw_fixture.REQUEST['object_ref']}
        model = cw_fixture.SequenceModel(cw_fixture.result(missing), cw_fixture.result(correct))

        envelope = fixture.run_cw(model)

        self.assertEqual(correct, envelope['cw_output'])
        self.assertEqual(2, len(model.calls))
        self.assertIn('/object_ref', model.calls[1][1]['validation_feedback'])

    def test_terminal_reject_binds_both_cw_origins_and_rejects_missing_or_wrong_reference(self):
        fixture = self.gate()
        aw = {'decision': 'approve', 'path_review': [{
            'path_id': 'p', 'position': 0, 'action': 'reject', 'source': 'm',
            'quote': '歧管', 'reason': 'CW 已驳回终末对象'}]}
        fixture.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], aw,
                                lambda request: {'decision': 'reject', 'object_ref': request['object_ref'],
                                                 'reason': '对象定义缺少证据'})
        ticket = fixture.store.get(fixture.tid)
        path = fixture.evidence[0]['candidate']['path']
        dependency, = fixture.store.catalog_dependencies(fixture.tid)
        ref = dependency['request']['object_ref']
        for origin, parent in (('TAGGER_CW', None), ('AW_CHILD_CW', fixture.tid)):
            for supplied_ref in (None, 'new:model-invented', ref):
                current = deepcopy(dependency)
                current.update(ticket_type=origin, parent_ticket_id=parent,
                               origin='tagger' if origin == 'TAGGER_CW' else 'aw')
                output = current['result']['cw_output']
                output.pop('object_ref', None)
                if supplied_ref is not None:
                    output['object_ref'] = supplied_ref
                context = build_aw_article_context(path, [current])
                with self.subTest(origin=origin, supplied_ref=supplied_ref):
                    if supplied_ref == ref:
                        self.assertEqual(aw, validate_aw_output(aw, ticket, message=fixture.message,
                                                               article_context=context))
                        decision = build_dual_candidate(fixture.db, ticket, aw_output=aw,
                                                        cw_outputs=[current], evidence=fixture.evidence)
                        self.assertEqual('reject', decision['decision'])
                    else:
                        with self.assertRaises(DualWorkerContractError):
                            validate_aw_output(aw, ticket, message=fixture.message, article_context=context)
                        with self.assertRaises(DualWorkerContractError):
                            build_dual_candidate(fixture.db, ticket, aw_output=aw,
                                                 cw_outputs=[current], evidence=fixture.evidence)
        self.assertEqual('reject', fixture.commit()['decision']['decision'])

    def test_final_gate_resolves_and_materializes_the_exact_frozen_terminal_reference(self):
        fixture = self.gate()
        nodes = [{'name': '歧管', 'quote': '歧管'}]
        fixture.prepare_catalog(nodes, {'decision': 'approve'}, fixture.create)

        result = fixture.commit()

        self.assertEqual('歧管', result['tag_name'])
        self.assertEqual('COMMITTED', fixture.store.get(fixture.tid)['state'])
        node_ref = fixture.store.catalog_dependencies(fixture.tid)[0]['request']['object_ref']
        self.assertTrue(node_ref.startswith('new:'))

    def test_final_gate_uses_custom_frozen_terminal_reference_without_recomputing(self):
        message = {'id': 'm1', 'title': '歧管', 'body': '歧管'}
        path = {'path_id': 'p1', 'nodes': [
            {'name': '歧管', 'quote': '歧管', 'object_ref': 'new:frozen-reference'}], 'why': '描述歧管'}
        ticket = {'ticket_id': 'aw-1', 'ticket_type': 'TAGGER_AW', 'parent_ticket_id': None,
                  'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 's',
                  'catalog_fingerprint': 'f', 'context_policy': 'aw_path_only',
                  'request': {'path': path}, 'origin': 'tagger', 'worker_role': 'AW'}
        request = {'operation': 'create', 'object_ref': 'new:frozen-reference', 'name': '歧管',
                   'message_id': 'm1', 'source': 'm1', 'path_id': 'p1', 'quote': '歧管', 'reason': '原文支持'}
        output = {'decision': 'create', 'object_ref': 'new:frozen-reference', 'name': '歧管',
                  'one_liner': '分配冷却液', 'scope_hint': '冷却液管路', 'reason': '原文支持'}
        dependency = {'ticket_id': 'cw-1', 'ticket_type': 'TAGGER_CW', 'parent_ticket_id': None,
                      'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 's',
                      'catalog_fingerprint': 'f', 'context_policy': CW_CONTEXT_POLICY,
                      'origin': 'tagger', 'worker_role': 'CW', 'request': request,
                      'request_fingerprint': catalog_request_fingerprint(request),
                      'result': {'cw_output': output, 'edge_candidates': []}}

        class SourceDB:
            def one(self, query, params):
                return {'id': 'm1', 'title': '歧管', 'body': '歧管'}

        evidence = [{'message_id': 'm1', 'message': message, 'quote': '歧管',
                     'candidate': {'path': path}}]
        with patch('demo_superagent1.flow.dual_final_gate.load_object_index', return_value=[]), \
                patch('demo_superagent1.flow.dual_final_gate._catalog_context_rows', return_value=([], set())), \
                patch('demo_superagent1.flow.dual_final_gate.validate_worker_decision'):
            result = build_dual_candidate(SourceDB(), ticket, aw_output={'decision': 'approve'},
                                          cw_outputs=[dependency], evidence=evidence)

        self.assertEqual('歧管', result['tag_name'])


if __name__ == '__main__':
    unittest.main()
