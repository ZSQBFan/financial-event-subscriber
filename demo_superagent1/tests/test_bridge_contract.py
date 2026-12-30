import unittest
import json

from demo_superagent1.flow import dual_worker as dw
from demo_superagent1.tests import test_dual_cw_review as cw
from demo_superagent1.tests.test_dual_aw_binding import MESSAGE, TICKET, article_context


class BridgeContractTests(unittest.TestCase):
    def test_extra_is_independent_of_surviving_original_positions_and_other_extras(self):
        context = article_context()
        context['article_objects'] = [{'id': 'new-part'}]
        def validate(ids, reviews=()):
            edit = dict(reason='补充遗漏', quote='歧管', paths=[list(range(3 + len(ids)))],
                        extra_nodes=[dict(object_id=identity, quote='歧管') for identity in ids])
            data = dict(article_assessment=dict(applicability='applies', reason='有据'),
                        path_review=list(reviews), path_adjustments=[edit])
            return dw.validate_aw_output(data, TICKET, message=MESSAGE, article_context=context)

        for ids in (['old-parent'], ['old-terminal'], ['new-part', 'new-part']):
            with self.assertRaises(dw.DualWorkerContractError) as exc:
                validate(ids)
            self.assertIn(f'/path_adjustments/0/extra_nodes/{len(ids)-1}/object_id', exc.exception.feedback)
        validate(['new-part'])

    def test_one_aggregate_edit_per_path_even_when_rows_individually_cover_it(self):
        edit = {'reason': '并列对象', 'quote': '液冷设备', 'paths': [[0], [1], [2]]}
        for groups in ([[2]], edit['paths']):
            data = {'article_assessment': {'applicability': 'applies', 'reason': '有据'},
                    'path_adjustments': [edit, dict(edit, paths=groups, quote='歧管')]}
            with self.assertRaises(dw.DualWorkerContractError) as exc:
                dw.validate_aw_output(data, TICKET, message=MESSAGE, article_context=article_context())
            self.assertIn('一项', exc.exception.feedback['/path_adjustments'])
            self.assertIn('paths', exc.exception.feedback['/path_adjustments'])

    def test_intermediate_name_collision_is_repairable_at_cw_not_after_aw(self):
        prior = [{'object_ref': 'new:pre', 'name': 'Cluster'}]
        node = dict(ref='new:middle', name=' cluster ', one_liner='集群', scope_hint='设施')
        output = dict(cw.VALID, new_nodes=[node], edge_decisions=[], used_root_ids=[])
        for name in (' cluster ', cw.VALID['name']):
            with self.assertRaises(dw.DualWorkerContractError) as exc:
                dw.validate_cw_output(dict(output, new_nodes=[dict(node, name=name)]),
                                      request=cw.REQUEST, provisional_creates=prior, existing_edges=set())
            self.assertIn('/new_nodes/0/name', exc.exception.feedback)
        good = dict(output, new_nodes=[dict(node, name='液冷系统')])
        self.assertEqual(good, dw.validate_cw_output(good, request=cw.REQUEST, provisional_creates=prior,
                                                    existing_edges=set()))

    def test_root_scoped_object_reject_uses_frozen_ref_without_changing_raw_answer(self):
        fixture = cw.DualCwReviewStepsTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        raw = {'decision': 'reject', 'reason': '不是独立对象', 'used_root_ids': []}
        model = cw.SequenceModel(cw.result(raw), cw.result(raw))
        envelope = fixture.run_cw(model)
        self.assertEqual(1, len(model.calls))
        self.assertEqual(dict(raw, object_ref=cw.REQUEST['object_ref'], edge_decisions=[]), envelope['cw_output'])
        self.assertEqual(raw, json.loads(fixture.worker_runs()[0]['response_json'])['payload'])
        for invalid in (dict(raw, object_ref='new:other'), dict(raw, used_root_ids=['unknown'])):
            with self.assertRaises(dw.DualWorkerContractError):
                fixture.run_cw(cw.SequenceModel(cw.result(invalid), cw.result(invalid)))
        with self.assertRaises(dw.DualWorkerContractError):
            dw.validate_cw_output(raw, request=cw.REQUEST)
