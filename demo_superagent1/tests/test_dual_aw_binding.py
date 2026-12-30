import unittest

from demo_superagent1.db import stable_id
from demo_superagent1.flow import dual_worker as dw


MESSAGE = {'id': 'm1', 'title': '液冷设备', 'body': '液冷设备包含歧管并连接CDU。'}
TICKET = {
    'ticket_id': 'aw-1', 'ticket_type': 'TAGGER_AW', 'parent_ticket_id': None,
    'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 'snapshot-1',
    'catalog_fingerprint': 'fp1', 'context_policy': 'aw_path_only',
    'origin': 'tagger', 'worker_role': 'AW',
}
PATH = {
    'path_id': 'p1', 'why': '文章描述设备组成',
    'nodes': [
        {'name': '液冷设备', 'object_id': 'old-parent', 'quote': '液冷设备'},
        {'name': '歧管', 'object_id': 'old-child', 'quote': '歧管'},
        {'name': 'CDU', 'object_id': 'old-terminal', 'quote': 'CDU'},
    ],
}


def create_request(**changes):
    return {
        'operation': 'create', 'object_ref': 'new:manifold', 'name': '歧管',
        'message_id': 'm1', 'path_id': 'p1', 'source': 'm1',
        'quote': '歧管', 'reason': '文章明确描述该对象', **changes,
    }


def provisional_dependency(request=None, **changes):
    request = request or create_request()
    cw_output = changes.pop('cw_output', {
        'decision': 'create', 'object_ref': request['object_ref'],
        'name': '歧管', 'one_liner': '分配冷却液', 'scope_hint': '冷却液分配部件',
        'reason': '对象定义成立',
    })
    return {
        'ticket_id': 'cw-created-manifold',
        'ticket_type': 'AW_CHILD_CW',
        'parent_ticket_id': 'aw-1',
        'message_id': 'm1',
        'path_id': 'p1',
        'request': request,
        'result': {
            'cw_output': cw_output,
            'catalog_context': {'object_index': [{'id': 'must-not-copy'}], 'edges': []},
        },
        **changes,
    }


def article_context(path=PATH, dependencies=()):
    return dw.build_aw_article_context(path, list(dependencies))


def new_prefix_row(position=1, ref='new:manifold'):
    return {
        'path_id': 'p1', 'position': position, 'action': 'new', 'ref': ref,
        'source': 'm1', 'quote': '歧管', 'reason': '文章描述该路径前缀',
    }


class ArticleBindingTests(unittest.TestCase):
    def test_malformed_reviews_always_produce_structured_feedback(self):
        for rows in (None, [new_prefix_row(ref=['new:wrong-type'])]):
            with self.subTest(rows=rows), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_aw_output({'decision': 'approve', 'path_review': rows}, TICKET,
                                      message=MESSAGE, article_context=article_context())

    def test_shared_prefix_and_extra_position_are_valid_across_split_paths(self):
        output = {'decision': 'approve', 'path_adjustments': [{
            'path_id': 'p1', 'source': 'm1', 'quote': MESSAGE['body'], 'reason': '共享设备前缀',
            'paths': [[0, 1], [0, 2], [0, 3]], 'extra_nodes': [{'object_id': 'part', 'quote': '歧管'}],
        }]}
        context = article_context()
        context['article_objects'] = [{'id': 'part', 'name': '已核验正式对象'}]
        self.assertEqual(output, dw.validate_aw_output(output, TICKET, message=MESSAGE,
                                                      article_context=context))

    def test_extra_nodes_rejects_sibling_path_id_as_object_id(self):
        context = article_context()
        context['sibling_paths'] = [{'path_id': 'path_9d66d17018b7b857', 'nodes': []}]
        output = {'decision': 'approve', 'path_adjustments': [{
            'path_id': 'p1', 'source': 'm1', 'quote': MESSAGE['body'], 'reason': '拆分路径',
            'paths': [[0, 1, 2, 3]],
            'extra_nodes': [{'object_id': 'path_9d66d17018b7b857', 'quote': '歧管'}],
        }]}

        with self.assertRaises(dw.DualWorkerContractError) as raised:
            dw.validate_aw_output(output, TICKET, message=MESSAGE, article_context=context)

        self.assertIn('/path_adjustments/0/extra_nodes/0/object_id', raised.exception.feedback)
        self.assertIn('path_id', raised.exception.feedback['/path_adjustments/0/extra_nodes/0/object_id'])

    def test_new_prefix_binds_to_matching_current_ticket_create_without_second_request(self):
        request = create_request()
        output = {'decision': 'approve', 'path_review': [new_prefix_row()], 'catalog_requests': []}
        context = article_context(dependencies=[provisional_dependency(request)])

        validated = dw.validate_aw_output(
            output, TICKET, message=MESSAGE,
            article_context=context,
        )

        self.assertEqual(output, validated)
        self.assertNotIn('catalog_context', context['provisional_catalog_snapshot']['dependencies'][0])
        self.assertNotIn('snapshot', context['provisional_catalog_snapshot']['dependencies'][0])

    def test_new_prefix_binding_rejects_wrong_reference_or_evidence(self):
        output = {'decision': 'approve', 'path_review': [new_prefix_row()], 'catalog_requests': []}
        dependencies = [
            provisional_dependency(cw_output={
                'decision': 'create', 'object_ref': 'new:other', 'name': '歧管',
                'one_liner': '分配冷却液', 'scope_hint': '冷却液分配部件', 'reason': '对象定义成立',
            }),
            provisional_dependency(create_request(message_id='m2', source='m2')),
            provisional_dependency(create_request(path_id='p2')),
            provisional_dependency(create_request(source='m2')),
        ]

        for dependency in dependencies:
            with self.subTest(dependency=dependency), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_aw_output(
                    output, TICKET, message=MESSAGE,
                    article_context=article_context(dependencies=[dependency]),
                )

    def test_new_prefix_binding_rejects_failed_or_cross_ticket_dependency(self):
        output = {'decision': 'approve', 'path_review': [new_prefix_row()], 'catalog_requests': []}
        dependencies = [
            provisional_dependency(cw_output={
                'decision': 'reject', 'object_ref': 'new:manifold', 'reason': '范围不成立',
            }),
            provisional_dependency(parent_ticket_id='other-aw'),
            provisional_dependency(ticket_type='TAGGER_CW'),
            provisional_dependency(message_id='m2'),
        ]

        for dependency in dependencies:
            with self.subTest(dependency=dependency), self.assertRaises(dw.DualWorkerContractError):
                dw.validate_aw_output(
                    output, TICKET, message=MESSAGE,
                    article_context=article_context(dependencies=[dependency]),
                )

    def test_unreferenced_non_create_cw_results_do_not_fail_aw_validation(self):
        outputs = [
            {'decision': 'reuse', 'object_id': 'formal-object', 'reason': '已有对象'},
            {'decision': 'merge', 'object_ref': 'new:manifold', 'target_id': 'formal-object', 'reason': '同义对象'},
            {'decision': 'reject', 'reason': '证据不足'},
        ]
        output = {'decision': 'approve'}

        for cw_output in outputs:
            with self.subTest(cw_output=cw_output):
                dependency = provisional_dependency(cw_output=cw_output)
                self.assertEqual(output, dw.validate_aw_output(
                    output, TICKET, message=MESSAGE,
                    article_context=article_context(dependencies=[dependency]),
                ))

    def test_current_tagger_cw_root_can_supply_a_matching_provisional_create(self):
        dependency = provisional_dependency(ticket_type='TAGGER_CW', parent_ticket_id=None)
        output = {'decision': 'approve', 'path_review': [new_prefix_row()], 'catalog_requests': []}

        self.assertEqual(output, dw.validate_aw_output(
            output, TICKET, message=MESSAGE,
            article_context=article_context(dependencies=[dependency]),
        ))

    def test_path_review_positions_must_be_nonterminal_and_in_range(self):
        for position in (2, 3):
            output = {'decision': 'approve', 'path_review': [new_prefix_row(position=position)]}
            with self.subTest(position=position), self.assertRaises(dw.DualWorkerContractError) as raised:
                dw.validate_aw_output(output, TICKET, message=MESSAGE, article_context=article_context())
            self.assertIn('/path_review/0/position', raised.exception.feedback)
            self.assertIn('[0, 1]', raised.exception.feedback['/path_review/0/position'])

    def test_terminal_reject_requires_a_matching_cw_rejection(self):
        singleton = {'path_id': 'p1', 'why': '单节点路径', 'nodes': [PATH['nodes'][-1]]}
        output = {'decision': 'approve', 'path_review': [{
            'path_id': 'p1', 'position': 0, 'action': 'reject', 'source': 'm1',
            'quote': 'CDU', 'reason': '目录审核拒绝该末端',
        }]}

        with self.assertRaises(dw.DualWorkerContractError) as raised:
            dw.validate_aw_output(output, TICKET, message=MESSAGE, article_context=article_context(path=singleton))

        self.assertIn('/path_review/0/action', raised.exception.feedback)
        self.assertIn('CW reject', raised.exception.feedback['/path_review/0/action'])

    def test_singleton_terminal_reject_needs_no_empty_path_adjustment(self):
        singleton = {'path_id': 'p1', 'why': '单节点路径', 'nodes': [{'name': 'CDU', 'quote': 'CDU'}]}
        ref = 'new:' + stable_id('ref', 'm1', 'p1', 0)
        request = {'operation': 'create', 'object_ref': ref, 'name': 'CDU', 'message_id': 'm1',
                   'path_id': 'p1', 'source': 'm1', 'quote': 'CDU', 'reason': '检查原路径末端'}
        dependency = provisional_dependency(request, cw_output={
            'decision': 'reject', 'object_ref': ref, 'reason': '没有足够证据确认目录定义',
        })
        output = {'decision': 'approve', 'path_review': [{
            'path_id': 'p1', 'position': 0, 'action': 'reject', 'source': 'm1',
            'quote': 'CDU', 'reason': 'CW reject 后不再把该末端放入文章路径',
        }]}

        self.assertEqual(output, dw.validate_aw_output(
            output, TICKET, message=MESSAGE,
            article_context=article_context(path=singleton, dependencies=[dependency]),
        ))

    def test_singleton_path_reports_no_valid_prefix_positions(self):
        singleton = {'path_id': 'p1', 'why': '单节点路径', 'nodes': [PATH['nodes'][-1]]}
        output = {'decision': 'approve', 'path_review': [new_prefix_row(position=0)]}

        with self.assertRaises(dw.DualWorkerContractError) as raised:
            dw.validate_aw_output(output, TICKET, message=MESSAGE,
                                  article_context=article_context(path=singleton))

        self.assertIn('/path_review/0/position', raised.exception.feedback)
        self.assertIn('[]', raised.exception.feedback['/path_review/0/position'])

    def test_reuse_may_replace_an_existing_prefix_with_another_formal_object(self):
        output = {'decision': 'approve', 'path_review': [{
            'path_id': 'p1', 'position': 0, 'action': 'reuse', 'object_id': 'replacement-object',
            'source': 'm1', 'quote': '液冷设备', 'reason': '原文范围与替代正式对象一致',
        }]}

        self.assertEqual(output, dw.validate_aw_output(
            output, TICKET, message=MESSAGE, article_context=article_context(),
        ))

    def test_path_adjustment_positions_must_be_in_source_path_range(self):
        output = {'decision': 'approve', 'path_adjustments': [{
            'path_id': 'p1', 'source': 'm1', 'quote': '液冷设备连接CDU',
            'reason': '拆分不连续路径', 'paths': [[0, 3]],
        }]}

        with self.assertRaises(dw.DualWorkerContractError) as raised:
            dw.validate_aw_output(output, TICKET, message=MESSAGE, article_context=article_context())

        self.assertIn('/path_adjustments/0/paths', raised.exception.feedback)
        self.assertIn('[0, 1, 2]', raised.exception.feedback['/path_adjustments/0/paths'])


if __name__ == '__main__':
    unittest.main()
