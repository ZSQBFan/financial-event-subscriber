import unittest
from copy import deepcopy

from demo_superagent1.flow import dual_worker as dw
from demo_superagent1.flow.dual_review import aw_review_steps
from demo_superagent1.tests import test_dual_aw_validation_repair as repair
from demo_superagent1.tests.test_dual_aw_binding import MESSAGE, TICKET, article_context


class UnifiedAWTests(unittest.TestCase):
    def test_rejected_producer_is_still_represented_by_verified_terminal_alias(self):
        from demo_superagent1.tests.test_dual_aw_binding import create_request, provisional_dependency
        path = deepcopy(article_context()['path'])
        path['nodes'][1] = dict(name='歧管', object_ref='new:manifold', quote='歧管')
        path['nodes'][2] = dict(name='分配器', object_ref='new:alias', quote='CDU')
        producer = create_request()
        consumer = create_request(object_ref='new:alias', name='分配器', quote='CDU')
        deps = [provisional_dependency(producer, state='PROVISIONAL_SNAPSHOT',
                                      request_fingerprint=dw.catalog_request_fingerprint(producer)),
                provisional_dependency(consumer, state='PROVISIONAL_SNAPSHOT', ticket_id='cw-other',
                    request_fingerprint=dw.catalog_request_fingerprint(consumer),
                    cw_output=dict(decision='reuse_provisional', target_ref='new:manifold', reason='同一部件'))]
        context = article_context(path, deps)
        edit = dict(paths=[[0, 2, 3]], quote='歧管', reason='拆分',
                    extra_nodes=[dict(object_id='new:manifold', quote='歧管')])
        payload = {'article_assessment': dict(applicability='applies', reason='支持'),
                   'path_review': [dict(position=1, action='reject', quote='歧管', reason='重复')],
                   'path_adjustments': [edit]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)
        self.assertIn('位置 2', failure.exception.feedback['/path_adjustments/0/extra_nodes/0/object_id'])
        del payload['path_adjustments']
        dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)

    def test_verified_terminal_identity_and_redundant_quote_reported_together(self):
        from demo_superagent1.tests.test_dual_aw_binding import create_request, provisional_dependency
        path = deepcopy(article_context()['path'])
        path['nodes'][-1] = dict(name='CDU', object_ref='new:end', quote='CDU')
        req = create_request(object_ref='new:end', name='CDU', quote='CDU')
        dep = provisional_dependency(req, state='PROVISIONAL_SNAPSHOT',
            request_fingerprint=dw.catalog_request_fingerprint(req),
            cw_output=dict(decision='reuse', object_ref='new:end', object_id='unit', reason='已验证'))
        context = dict(article_context(path, [dep]), article_objects=[{'id': 'unit'}])
        path['nodes'][0] = dict(name='厂家', object_ref='new:vendor', quote='液冷设备')
        payload = {'article_assessment': dict(applicability='applies', reason='支持'),
                   'path_review': [dict(position=0, action='reuse', object_id='unit', quote='CDU', reason='误选末端')]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)
        self.assertLessEqual({'/path_review/0/action', '/path_review/0/quote'}, failure.exception.feedback.keys())
        payload['path_review'][0].update(action='reject')
        del payload['path_review'][0]['object_id']
        dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)

    def test_duplicate_formal_prefix_only_fails_when_positions_share_a_chain(self):
        context = article_context()
        payload = {'article_assessment': dict(applicability='applies', reason='支持'),
                   'path_review': [dict(position=0, action='reuse', object_id='old-child', quote='歧管', reason='重定向')]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)
        self.assertIn('/path_review/0/action', failure.exception.feedback)
        payload['path_adjustments'] = [dict(paths=[[0, 2], [1]], quote='歧管', reason='各自独立')]
        dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)

    def test_rename_requires_formal_identity_before_dispatch(self):
        payload = {'article_assessment': dict(applicability='applies', reason='支持'),
                   'catalog_requests': [dict(operation='rename', object_ref='new:unit', new_name='设备',
                                             quote='液冷设备', reason='调整名称')]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=article_context())
        self.assertIn('/catalog_requests/0/object_ref', failure.exception.feedback)
        payload['catalog_requests'][0]['object_ref'] = 'old-parent'
        dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=article_context())

    def test_invalid_source_position_cannot_displace_a_valid_extra(self):
        context = dict(article_context(), article_objects=[{'id': 'part'}])
        payload = {'article_assessment': dict(applicability='applies', reason='支持'),
                   'path_review': [dict(position=99, action='reuse', object_id='part')],
                   'path_adjustments': [dict(paths=[[0, 1, 2], [3]], reason='拆分', quote='歧管',
                                             extra_nodes=[dict(object_id='part', quote='歧管')])]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)
        self.assertEqual(set(failure.exception.feedback), {'/path_review/0/position'})
        del payload['path_review']
        dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)

    def test_unrecognized_fields_never_enter_legacy_structure_guard(self):
        from functools import partial
        from demo_superagent1.flow.scheduler import _collect_article_checks
        payload = {'article_assessment': {'applicability': 'applies', 'reason': ''},
                   'tag_name': [], 'placement': {'parent_ids': [{}]}}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=article_context(),
                                  collect=partial(_collect_article_checks, None, []))
        self.assertEqual(set(failure.exception.feedback), {'/tag_name', '/placement', '/article_assessment/reason'})

    def test_unknown_identity_duplicate_decision_and_conflicting_split_reported_together(self):
        context = dict(deepcopy(article_context()), article_objects=[])
        context['path']['nodes'][0] = dict(name='液冷设备', object_ref='new:test', quote='液冷设备')
        payload = {'article_assessment': {'applicability': 'applies', 'reason': '终点有据'},
                   'path_review': [dict(position=0, action='reuse', object_id='液冷设备', quote='液冷设备'),
                                   dict(position=0, action='reject', quote='液冷设备', reason='排除')],
                   'path_adjustments': [dict(paths=[[0], [1, 2]], quote='液冷设备', reason='拆分')]}
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)
        feedback = failure.exception.feedback
        self.assertLessEqual({'/path_review/0/object_id', '/path_review/0/quote', '/path_review/0/reason',
                              '/path_review/1/position', '/path_adjustments/0/paths'}, feedback.keys())
        self.assertIn('new:test', feedback['/path_review/0/object_id'])
        self.assertIn('reject', feedback['/path_adjustments/0/paths'])
        self.assertIn('reuse', feedback['/path_adjustments/0/paths'])

    def test_sibling_object_is_not_an_identity_source(self):
        context = dict(article_context(), article_objects=[], sibling_paths=[{
            'path_id': 'p2', 'nodes': [{'object_id': 'other', 'object_ref': 'new:outside'}]}])
        for identity in ('other', 'new:outside'):
            with self.subTest(identity=identity):
                with self.assertRaises(dw.DualWorkerContractError) as failure:
                    dw.validate_aw_output({'article_assessment': dict(applicability='applies', reason='支持'),
                        'extra_nodes': [dict(quote='歧管', object_id=identity)]},
                        TICKET, message=MESSAGE, article_context=context)
                self.assertIn('旁路', failure.exception.feedback['/extra_nodes/0/object_id'])

    def test_cross_stage_conflict_and_evidence_use_one_rewrite_of_original_draft(self):
        initial = {'article_assessment': {'applicability': 'applies', 'reason': ''},
                   'catalog_requests': [{'operation': 'create', 'name': '重复', 'object_ref': 'new:item',
                                         'reason': '需审核', 'quote': '歧管'}]}
        good = {'article_assessment': {'applicability': 'applies', 'reason': '明确支持'}}
        model = repair._SequenceModel(repair._result(initial), repair._result(good))

        def collect(output, issues):
            if output.get('catalog_requests'):
                issues['/catalog_requests/0/object_ref'] = '引用冲突'

        repair._drive(aw_review_steps(model, TICKET, MESSAGE, article_context(), None,
                      record_result=lambda *a, **kw: 'run', reserve_call=lambda: None, collect=collect))
        self.assertEqual(len(model.calls), 2)
        context = model.calls[1][2]
        self.assertEqual(set(context['validation_feedback']),
                         {'/article_assessment/reason', '/catalog_requests/0/object_ref'})
        self.assertEqual(context['repair_kind'], 'rewrite')
        self.assertNotIn('allowed_paths', context)
    def test_batch_keeps_primary_diagnosis_and_distinguishes_sibling_indices(self):
        from demo_superagent1.flow.validation import ValidationIssues
        issues = ValidationIssues()
        issues['/rows/10/id'] = 'primary'
        issues.update({'/rows/10/id': 'secondary'})
        issues.merge({'/other': 'independent'})
        self.assertTrue(issues.under('/rows/10'))
        self.assertFalse(issues.under('/rows/1'))
        self.assertEqual(issues, {'/rows/10/id': 'primary', '/other': 'independent'})

    def test_assessment_evidence_does_not_hide_requests_or_bad_path_rows(self):
        payload = {'article_assessment': {'applicability': 'applies', 'quote': '无此原文'},
                   'catalog_requests': [{'operation': 'invent'}],
                   'path_review': [{'position': 1, 'action': 'new', 'ref': 'missing', 'quote': '歧管'}]}
        before = deepcopy(payload)
        with self.assertRaises(dw.DualWorkerContractError) as failure:
            dw.validate_aw_output(payload, TICKET, message=MESSAGE, article_context=article_context())
        self.assertEqual(payload, before)
        self.assertEqual(set(failure.exception.feedback), {
            '/article_assessment/reason', '/article_assessment/quote', '/catalog_requests/0/operation',
            '/path_review/0/ref', '/path_review/0/reason'})
