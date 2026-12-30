import unittest

from demo_superagent1.flow import dual_worker as dw


def ticket(**changes):
    return {
        'ticket_id': 'aw-1', 'ticket_type': 'TAGGER_AW', 'parent_ticket_id': None,
        'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 'snapshot-1',
        'catalog_fingerprint': 'fp1', 'context_policy': 'aw_path_only',
        'origin': 'tagger', 'worker_role': 'AW', **changes,
    }


class TicketContractTests(unittest.TestCase):
    def test_aw_context(self):
        context = dw.validate_ticket_context(ticket())
        self.assertEqual(context.ticket_type, 'TAGGER_AW')
        self.assertEqual(context.worker_role, 'AW')
        self.assertEqual(context.to_dict(), ticket())

    def test_cw_context(self):
        context = dw.validate_ticket_context(ticket(ticket_type='TAGGER_CW', worker_role='CW',
                                                    context_policy='cw_catalog_only'))
        self.assertIsNone(context.parent_ticket_id)
        context = dw.validate_ticket_context(ticket(ticket_type='AW_CHILD_CW', worker_role='CW',
                                                    origin='aw', parent_ticket_id='aw-parent',
                                                    context_policy='cw_catalog_only'))
        self.assertEqual(context.parent_ticket_id, 'aw-parent')

    def test_wrong_role_origin_parent_and_missing_fields_are_invalid(self):
        invalid = [ticket(worker_role='CW'), ticket(origin='aw'), ticket(parent_ticket_id='p'),
                   ticket(ticket_type='AW_CHILD_CW', worker_role='CW', origin='aw',
                          context_policy='cw_catalog_only'),
                   ticket(ticket_type='AW_CHILD_CW', worker_role='CW', origin='aw',
                          context_policy='cw_catalog_only', parent_ticket_id='aw-1'),
                   ticket(context_policy='cw_catalog_only'), ticket(path_id='')]
        for field in ticket():
            invalid.append({k: v for k, v in ticket().items() if k != field})
        for item in invalid:
            with self.subTest(item=item), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_ticket_context(item)


MESSAGE = {'id': 'm1', 'title': 'CDU与歧管', 'body': '冷板进行耐压试验。'}


def request(**changes):
    return {'operation': 'add_parent', 'object_ref': 'obj-child', 'parent_ref': 'obj-parent',
            'message_id': 'm1', 'path_id': 'p1', 'quote': 'CDU与歧管', 'source': 'm1',
            'reason': '待核验的目录关系', **changes}


class AWContractTests(unittest.TestCase):
    def test_message_assessments_are_exactly_one_for_the_current_message(self):
        output = {'decision': 'approve', 'message_assessments': [
            {'message_id': 'm1', 'applicability': 'applies', 'reason': '有直接证据'},
            {'message_id': 'm1', 'applicability': 'applies', 'reason': '重复判断'},
        ]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(output, ticket(), message=MESSAGE)

    def test_reuse_replacement_requires_source_quote_and_reason(self):
        context = {'path': {'path_id': 'p1', 'nodes': [
            {'object_id': 'obj-old', 'name': '旧对象', 'quote': 'CDU'},
            {'name': '末端', 'quote': '歧管'},
        ]}}
        output = {'decision': 'approve', 'path_review': [{
            'path_id': 'p1', 'position': 0, 'action': 'reuse', 'object_id': 'obj-new',
        }]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(output, ticket(), message=MESSAGE, article_context=context)

    def test_path_only_decision_needs_no_placement(self):
        output = {'decision': 'approve', 'path_adjustments': [
            {'path_id': 'p1', 'source': 'm1', 'quote': 'CDU与歧管', 'reason': '并列', 'paths': [[0], [1]]}]}
        self.assertEqual(dw.validate_aw_output(output, ticket(), message=MESSAGE), output)

    def test_atomic_catalog_request_is_allowed(self):
        output = {'decision': 'approve', 'catalog_requests': [request()]}
        self.assertEqual(dw.validate_aw_output(output, ticket(), message=MESSAGE), output)

    def test_catalog_intent_cannot_be_smuggled_in_article_output(self):
        for field in ('parent_ids', 'new_nodes', 'reparent', 'edge_reviews', 'withdrawn_edges', 'placement'):
            for output in ({'decision': 'approve', field: []},
                           {'decision': 'approve', 'path_review': [{'path_id': 'p1', 'position': 0,
                                                                   'action': 'reuse', 'object_id': 'obj',
                                                                   field: []}]}):
                with self.subTest(output=output), self.assertRaises(dw.DualWorkerContractError):
                    dw.validate_aw_output(output, ticket(), message=MESSAGE)
        invalid = {'decision': 'approve', 'path_review': [
            {'path_id': 'p1', 'position': 0, 'action': 'rename', 'name': 'new'}]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(invalid, ticket(), message=MESSAGE)

    def test_request_must_bind_current_message_path_and_continuous_quote(self):
        invalid = [request(message_id='m2'), request(path_id='p2'), request(source='m2'),
                   request(quote='CDU歧管'), request(reason=''), request(operation='write_sql'),
                   {k: v for k, v in request().items() if k != 'parent_ref'}]
        for row in invalid:
            with self.subTest(row=row), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_aw_output({'decision': 'approve', 'catalog_requests': [row]}, ticket(), message=MESSAGE)

    def test_article_cannot_use_another_path_or_message(self):
        outputs = [{'message_assessments': [{'message_id': 'other', 'applicability': 'applies', 'reason': 'x'}]},
                   {'path_review': [{'path_id': 'other', 'position': 0, 'action': 'reuse', 'object_id': 'obj'}]},
                   {'path_adjustments': [{'path_id': 'other', 'source': 'm1', 'quote': 'CDU',
                                          'reason': 'x', 'paths': [[0]]}]}]
        for output in outputs:
            with self.subTest(output=output), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_aw_output({'decision': 'approve', **output}, ticket(), message=MESSAGE)

    def test_new_article_node_needs_a_request_before_any_formal_object_exists(self):
        row = {'path_id': 'p1', 'position': 0, 'action': 'new', 'ref': 'new:cdu',
               'source': 'm1', 'quote': 'CDU', 'reason': '目录还无此对象'}
        output = {'decision': 'approve', 'path_review': [row]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(output, ticket(), message=MESSAGE)
        create = request(operation='create', object_ref='new:cdu', name='CDU')
        del create['parent_ref']
        output['catalog_requests'] = [create]
        self.assertEqual(dw.validate_aw_output(output, ticket(), message=MESSAGE), output)

    def test_extra_path_reference_cannot_silently_create_object(self):
        output = {'decision': 'approve', 'extra_nodes': [{'object_id': 'new:cdu', 'quote': 'CDU'}]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(output, ticket(), message=MESSAGE)

    def test_reuse_row_cannot_mix_another_action_reference(self):
        output = {'decision': 'approve', 'path_review': [{'path_id': 'p1', 'position': 0,
                   'action': 'reuse', 'object_id': 'obj', 'ref': 'new:other'}]}
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_aw_output(output, ticket(), message=MESSAGE)


def cw_output(**changes):
    return {'decision': 'reuse', 'object_id': 'obj-child', 'reason': '已有等价对象', **changes}


def edge_review(**changes):
    return {'child_id': 'target', 'parent_id': 'obj-parent', 'relation_type': 'scope_inclusion',
            'fully_covered': True, 'exclusion_conflict': False, 'reason': '父级范围包含整个子对象', **changes}


def edge_check(**changes):
    return {'child_id': 'target', 'parent_id': 'obj-parent', 'coverage_acknowledged': True,
            'edge_built': False, 'reason': '共同覆盖未证明永久目录关系',
            'contradiction_check': {'scope_supported': True, 'relation_supported': False,
                                   'exclusion_conflict': False, 'result': 'no_edge'}, **changes}


class CWContractTests(unittest.TestCase):
    def test_explicit_placement_requires_a_complete_edge_review(self):
        output = cw_output(placement={'parent_ids': ['obj-parent']}, edge_reviews=[edge_review()])
        self.assertEqual(dw.validate_cw_output(output), output)
        for reviews in ([], [edge_review(fully_covered=False)], [edge_review(exclusion_conflict=True)],
                        [edge_review(reason='')], [edge_review(parent_id='someone-else')]):
            with self.subTest(reviews=reviews), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_cw_output({**output, 'edge_reviews': reviews})

    def test_no_edge_checks_record_coverage_without_constructing_relationship(self):
        output = cw_output(edge_checks=[edge_check()])
        self.assertEqual(dw.validate_cw_output(output, existing_edges=set()), output)

    def test_contradictory_edge_checks_are_invalid(self):
        contradiction = edge_check()['contradiction_check']
        invalid = [edge_check(reason=''), edge_check(edge_built=True),
                   edge_check(contradiction_check={**contradiction, 'relation_supported': True}),
                   edge_check(contradiction_check={**contradiction, 'scope_supported': False,
                                                 'relation_supported': True})]
        for check in invalid:
            with self.subTest(check=check), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_cw_output(cw_output(edge_checks=[check]))
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(cw_output(placement={'parent_ids': ['obj-parent']},
                                            edge_reviews=[edge_review()], edge_checks=[edge_check()]))

    def test_withdraw_only_existing_edges_and_never_the_same_kept_edge(self):
        withdraw = {'child_id': 'obj-child', 'parent_id': 'obj-parent', 'reason': '范围冲突'}
        output = cw_output(placement={'reparent': [{'child_id': 'obj-child', 'remove_parent_ids': ['obj-parent']}]},
                           withdrawn_edges=[withdraw])
        self.assertEqual(dw.validate_cw_output(output, existing_edges={('obj-child', 'obj-parent')}), output)
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(output, existing_edges=set())
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(cw_output(placement={'parent_ids': ['obj-parent']},
                                            edge_reviews=[edge_review()], withdrawn_edges=[withdraw]),
                                  existing_edges={('obj-child', 'obj-parent')})

    def test_role_forbids_article_applicability_and_path_mutation(self):
        for field in ('message_assessments', 'path_review', 'path_adjustments', 'extra_nodes', 'catalog_requests'):
            with self.subTest(field=field), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_cw_output(cw_output(**{field: []}))
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(cw_output(decision='approve'))

    def test_cw_forbids_external_citations(self):
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(cw_output(external_citations=[]))

    def test_target_alias_cannot_hide_self_edge(self):
        output = cw_output(placement={'parent_ids': ['target']}, edge_reviews=[edge_review(parent_id='target')])
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(output)

    def test_merge_requires_distinct_source_and_canonical_target(self):
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output({'decision': 'merge', 'object_ref': 'obj-x', 'target_id': 'obj-x', 'reason': '等价'})

    def test_nested_malformed_role_output_reports_contract_error(self):
        malformed = [cw_output(placement={'parent_ids': [[]]}), cw_output(edge_checks=[[]]),
                     cw_output(placement={'new_nodes': [{'ref': ['new:a']}]}),
                     cw_output(placement={'reparent': [{'child_id': [], 'add_parent_ids': ['x']}]})]
        for output in malformed:
            with self.subTest(output=output), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_cw_output(output)


class CatalogRequestIdentityTests(unittest.TestCase):
    def test_fingerprint_is_canonical_across_evidence_and_key_order(self):
        original = request()
        equivalent = dict(reversed(list(request(path_id='p2', quote='耐压试验', reason='另一条证据').items())))
        self.assertEqual(dw.catalog_request_fingerprint(original), dw.catalog_request_fingerprint(equivalent))
        self.assertEqual(len(dw.catalog_request_fingerprint(original)), 64)
        self.assertEqual(dw.catalog_child_ticket_id('m1', original), dw.catalog_child_ticket_id('m1', equivalent))

    def test_operation_endpoints_and_message_identity_change_child_id(self):
        original = request()
        for different in (request(parent_ref='other-parent'), request(object_ref='other-child'),
                          request(operation='withdraw_parent')):
            self.assertNotEqual(dw.catalog_request_fingerprint(original), dw.catalog_request_fingerprint(different))
        self.assertNotEqual(dw.catalog_child_ticket_id('m1', original),
                            dw.catalog_child_ticket_id('m2', request(message_id='m2', source='m2')))

    def test_malformed_request_or_wrong_message_has_no_child_identity(self):
        with self.assertRaises(dw.DualWorkerContractError):
            dw.catalog_request_fingerprint(request(operation='unknown'))
        with self.assertRaises(dw.DualWorkerContractError):
            dw.catalog_child_ticket_id('m2', request())

    def test_canonical_reference_prevents_cross_path_false_splits(self):
        first = request(object_ref='new:p1-item')
        second = request(object_ref='new:p2-item', path_id='p2', quote='耐压试验')
        canonical_first = {'new:p1-item': 'obj-child'}
        canonical_second = {'new:p2-item': 'obj-child'}
        self.assertEqual(dw.catalog_request_fingerprint(first, canonical_refs=canonical_first),
                         dw.catalog_request_fingerprint(second, canonical_refs=canonical_second))
        self.assertEqual(dw.catalog_child_ticket_id('m1', first, canonical_refs=canonical_first),
                         dw.catalog_child_ticket_id('m1', request()))
        self.assertEqual(dw.catalog_child_ticket_id('m1', first, canonical_refs=canonical_first),
                         dw.catalog_child_ticket_id('m1', second, canonical_refs=canonical_second))

    def test_unresolved_path_local_references_do_not_false_merge(self):
        first = request(object_ref='new:item')
        other_path = request(object_ref='new:item', path_id='p2')
        self.assertNotEqual(dw.catalog_child_ticket_id('m1', first), dw.catalog_child_ticket_id('m1', other_path))
        self.assertNotEqual(dw.catalog_child_ticket_id('m1', first, canonical_refs={'new:item': 'obj-one'}),
                            dw.catalog_child_ticket_id('m1', other_path, canonical_refs={'new:item': 'obj-two'}))


class PromptContractTests(unittest.TestCase):
    def test_roles_have_distinct_prompts_and_structured_output_guidance(self):
        from demo_superagent1.prompts import load_prompt

        aw = load_prompt('aw-prompt')
        cw = load_prompt('cw-prompt')
        self.assertIn('ArticleScopeWorker', aw)
        self.assertIn('catalog_requests', aw)
        self.assertIn('CatalogPlacementWorker', cw)
        self.assertIn('edge_decisions', cw)
        self.assertNotIn('edge_checks', cw)
        self.assertNotIn('withdrawn_edges', cw)
        self.assertNotIn('external_citations', cw)
        self.assertNotEqual(aw, cw)

    def test_aw_prompt_binds_provisional_object_mapping_and_strict_request_shape(self):
        from demo_superagent1.prompts import load_prompt

        aw = load_prompt('aw-prompt')
        self.assertIn('request.object_ref', aw)
        self.assertIn('cw_output.object_id', aw)
        self.assertIn('validation_feedback', aw)
        self.assertIn('scope_hint', aw)
        self.assertIn('catalog_requests', aw)
        self.assertIn('"article_assessment":{"applicability":"applies","reason":', aw)
        self.assertIn('"path_review":[{"position":0,"action":"new","ref":"new:n1"', aw)
        self.assertIn('"catalog_requests":[{"operation":"create","object_ref":"new:n1"', aw)
        self.assertIn('path_review.ref 必须等于 catalog_requests.object_ref', aw)
        self.assertIn('程序从当前票据绑定 message_id、path_id、source', aw)
        self.assertIn('绝不对末端输出 new 或 reuse', aw)
        self.assertIn('reason 必须具体、非空', aw)
        self.assertIn('`repair_kind="fields"`', aw)
        self.assertIn('`repair_kind="rewrite"`', aw)
