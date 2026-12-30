import unittest

from demo_superagent1.flow import dual_worker as dw
from demo_superagent1.flow.article_adjustments import adjustment_errors
from demo_superagent1.tests.test_dual_aw_binding import MESSAGE, PATH, TICKET, article_context


class DeliveryPositionTests(unittest.TestCase):
    def setUp(self):
        self.context = article_context()
        self.context['article_objects'] = [{'id': 'part-1'}, {'id': 'part-2'}]
        self.extra = [{'object_id': 'part-1', 'quote': '设备'}, {'object_id': 'part-2', 'quote': '歧管'}]
        self.edit = {'path_id': 'p1', 'source': 'm1', 'quote': MESSAGE['body'], 'reason': '保留新增分支',
                     'paths': [[0, 1, 2]], 'extra_nodes': self.extra}
        self.output = {'decision': 'approve', 'path_adjustments': [self.edit]}
        self.paths = [({'message_id': 'm1', 'message': MESSAGE}, PATH)]

    def validate(self):
        return dw.validate_aw_output(self.output, TICKET, message=MESSAGE, article_context=self.context)

    def test_same_draft_needs_both_declared_extras_and_complete_paths(self):
        # real-b-02 alternated between retaining the declarations and retaining the indices.
        key = '/path_adjustments/0/paths'
        for extras, groups, expected in [
                (self.extra, [[0, 1, 2]], [0, 1, 2, 3, 4]),
                ([], [[0, 1, 2, 3], [0, 1, 2, 4]], [0, 1, 2])]:
            self.edit.update(extra_nodes=extras, paths=groups)
            with self.subTest(extras=extras):
                with self.assertRaises(dw.DualWorkerContractError) as raised:
                    self.validate()
                message = raised.exception.feedback[key]
                self.assertEqual(message, adjustment_errors(self.paths, self.output)[key])
                self.assertIn(str(expected), message)
                self.assertIn('extra_nodes', message)
        self.edit.update(extra_nodes=self.extra, paths=[[0, 1, 2, 3], [0, 1, 2, 4]])
        self.assertEqual({}, adjustment_errors(self.paths, self.validate()))

    def test_rejected_positions_are_holes_and_extras_keep_their_original_offsets(self):
        self.output.update(path_review=[{'path_id': 'p1', 'position': 1, 'action': 'reject',
                                         'source': 'm1', 'reason': '并非独立对象', 'quote': '歧管'}],
                           message_assessments=[{'message_id': 'm1', 'applicability': 'does_not_apply',
                                                 'reason': '原末端不适用'}])
        for invalid in ([[0, 1, 2]], [[0, 3]], [[0, 3, 4, 4]], [[0, 3, 4], [0, 3, 4]], [[False, 3, 4]]):
            self.edit['paths'] = invalid
            with self.subTest(paths=invalid), self.assertRaises(dw.DualWorkerContractError) as raised:
                self.validate()
            self.assertIn('[0, 3, 4]', raised.exception.feedback['/path_adjustments/0/paths'])
        self.edit['paths'] = [[0, 3], [0, 4]]
        self.assertEqual({}, adjustment_errors(self.paths, self.validate()))

    def test_invalid_extra_evidence_or_cross_path_never_grants_positions(self):
        self.edit.update(paths=[[0, 1, 2, 3, 4]])
        for tweak in ({'path_id': 'p2'}, {'source': 'm2'},
                      {'extra_nodes': [self.extra[0], {'object_id': 'part-2', 'quote': '非原文'}]},
                      {'extra_nodes': [self.extra[0], {'object_id': 'unknown', 'quote': '设备'}]}):
            self.output['path_adjustments'] = [{**self.edit, **tweak}]
            with self.subTest(tweak=tweak), self.assertRaises(dw.DualWorkerContractError):
                self.validate()
