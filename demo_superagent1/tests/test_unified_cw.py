"""CW feedback and exact source binding through the live worker entry point."""
import json
import unittest

from demo_superagent1.db import now
from demo_superagent1.flow.dual_worker import DualWorkerContractError, validate_cw_output
from demo_superagent1.tests import test_dual_cw_review as cw


PROMETHEUS_ID = 'obj_eaff86887ec4665c'
PROMETHEUS_REF = 'new:ref_631ceca869043459'
# real-b-02: ticket_16b23a52fa481ef5 / run_d4af9f114fee2880.
ORIGINAL_REUSE = {
    'decision': 'reuse', 'object_id': PROMETHEUS_ID,
    'reason': ('工单引文“Prometheus supercluster in New Albany, Ohio”点名对象与目录既有正式对象 '
               'obj_eaff86887ec4665c（Prometheus supercluster）同义：该对象 scope_hint 明确限定为 '
               'Prometheus 超级计算机集群设施本体，含其所在地（俄亥俄州 New Albany）及作为 AI 算力负荷的能源供应安排，'
               '与本次创建请求的名称、所在地及供电安排语境一致，因此不新建而复用既有对象身份。原文所述 TerraPower '
               '与 Oklo 待开发核电项目属于该集群供电安排中的具体发电商/核电项目，已被该对象 scope_hint 明确排除在外，'
               '不作为本次对象。'),
}


class UnifiedCwTests(unittest.TestCase):
    def setUp(self):
        self.review = cw.DualCwReviewStepsTests()
        self.addCleanup(self.review.doCleanups)
        self.review.setUp()

    def add_object(self, identity, name, scope):
        with self.review.db.transaction() as conn:
            conn.execute("INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
                         "VALUES (?,'object',?,?,'fixture',?)", (name, name, scope, now()))
            conn.execute('INSERT INTO object_nodes(id,tag_name) VALUES (?,?)', (identity, name))

    def test_one_revision_combines_independent_errors_without_invalid_edge_cascades(self):
        self.add_object('child', '机房管线', '仅机房管线')
        self.add_object('parent', '冷板', '冷板本体；排除机房管线')
        edge = {'child_id': 'child', 'parent_id': 'parent', 'action': 'add',
                'relation': 'composition', 'reason': '保留该对候选供核验'}
        first = dict(cw.VALID, reason='', used_root_ids=['not-a-root'], edge_decisions=[edge,
                     dict(edge, child_id='not-an-endpoint', parent_id='not-an-endpoint', reason='')])
        repaired_edge = {key: value for key, value in edge.items() if key != 'relation'}
        repaired_edge.update(action='reject', reason='父级明确排除机房管线。')
        fixed = dict(cw.VALID, name='耐压冷板', used_root_ids=[], edge_decisions=[repaired_edge])
        model = cw.SequenceModel(cw.result(first), cw.result(fixed))

        envelope = self.review.run_cw(model)

        feedback = model.calls[1][1]['validation_feedback']
        self.assertEqual({'/reason', '/used_root_ids', '/name', '/edge_decisions/0/action',
                          '/edge_decisions/1/child_id', '/edge_decisions/1/parent_id',
                          '/edge_decisions/1/reason'}, set(feedback))
        self.assertIn('排除机房管线', feedback['/edge_decisions/0/action'])
        self.assertEqual(fixed, envelope['cw_output'])
        self.assertEqual([{'child_id': 'child', 'parent_id': 'parent'}], envelope['edge_candidates'])
        self.assertEqual(model.projections[0], model.projections[1])
        runs = [json.loads(row['response_json']) for row in self.review.worker_runs()]
        self.assertEqual(first, runs[0]['payload'])
        self.assertEqual(feedback, runs[1]['repair']['validation_feedback'])
        self.assertIsNone(self.review.store.get('cw-1')['result'])
        self.assertEqual(0, self.review.db.one('SELECT count(*) FROM object_edges')[0])

    def test_live_sparse_reuse_binds_frozen_create_ref_without_rewriting_model_audit(self):
        self.review.claim['request'] = dict(cw.REQUEST, object_ref=PROMETHEUS_REF, name='Prometheus supercluster')
        self.add_object(PROMETHEUS_ID, 'Prometheus supercluster', 'New Albany 设施及其能源供应')
        model = cw.SequenceModel(cw.result(ORIGINAL_REUSE))

        envelope = self.review.run_cw(model)

        self.assertEqual(dict(ORIGINAL_REUSE, object_ref=PROMETHEUS_REF), envelope['cw_output'])
        self.assertEqual([], envelope['edge_candidates'])
        self.assertEqual(1, len(model.calls))
        self.assertEqual(ORIGINAL_REUSE, json.loads(self.review.worker_runs()[0]['response_json'])['payload'])
        self.assertEqual(ORIGINAL_REUSE, validate_cw_output(ORIGINAL_REUSE, request=self.review.claim['request']))

    def test_live_sparse_reuse_requires_active_formal_object(self):
        self.add_object(PROMETHEUS_ID, 'Inactive Prometheus', 'New Albany')
        with self.review.db.transaction() as conn:
            conn.execute("UPDATE tags SET status='inactive' WHERE name='Inactive Prometheus'")
        model = cw.SequenceModel(cw.result(ORIGINAL_REUSE), cw.result(ORIGINAL_REUSE))

        with self.assertRaises(DualWorkerContractError) as raised:
            self.review.run_cw(model)

        self.assertIn('/object_id', raised.exception.feedback)
        self.assertEqual(2, len(model.calls))
        self.assertIsNone(self.review.store.get('cw-1')['result'])

    def test_sparse_reuse_revision_still_requires_prior_edge_disposition(self):
        self.add_object(PROMETHEUS_ID, 'Prometheus supercluster', 'New Albany')
        self.add_object('parent', '候选目录父级', '另行评估关系')
        candidate = dict(child_id='target', parent_id='parent', action='add', relation='composition', reason='')
        first = dict(ORIGINAL_REUSE, edge_decisions=[candidate])
        model = cw.SequenceModel(cw.result(first), cw.result(ORIGINAL_REUSE))

        with self.assertRaises(DualWorkerContractError) as raised:
            self.review.run_cw(model)

        self.assertIn('/edge_candidates', raised.exception.feedback)
        self.assertIn('parent', raised.exception.feedback['/edge_candidates'])
        self.assertEqual(2, len(model.calls))
        self.assertIsNone(self.review.store.get('cw-1')['result'])

    def test_explicit_wrong_source_is_not_rebound_when_other_fields_also_fail(self):
        self.add_object(PROMETHEUS_ID, 'Prometheus supercluster', 'New Albany')
        invalid = dict(ORIGINAL_REUSE, object_ref='new:other-request', used_root_ids=['unknown-root'])
        model = cw.SequenceModel(cw.result(invalid), cw.result(invalid))

        with self.assertRaises(DualWorkerContractError) as raised:
            self.review.run_cw(model)

        self.assertEqual({'/object_ref', '/used_root_ids'}, set(raised.exception.feedback))
        self.assertEqual(2, len(model.calls))
        self.assertEqual(invalid, json.loads(self.review.worker_runs()[0]['response_json'])['payload'])
        self.assertIsNone(self.review.store.get('cw-1')['result'])

    def test_name_feedback_uses_original_alias_index_after_deduplication(self):
        self.add_object('existing', 'Occupied Name', 'Only the existing object')
        first = dict(cw.VALID, aliases=[' 冷板 ', 'Occupied Name'], edge_decisions=[])
        fixed = dict(cw.VALID, aliases=['Independent Name'], edge_decisions=[])
        model = cw.SequenceModel(cw.result(first), cw.result(fixed))

        envelope = self.review.run_cw(model)

        self.assertEqual({'/aliases/1'}, set(model.calls[1][1]['validation_feedback']))
        self.assertEqual(fixed, envelope['cw_output'])

    def test_invalid_edge_action_does_not_hide_other_edge_scope_at_its_wire_index(self):
        self.add_object('child', '机房管线', '仅机房管线')
        self.add_object('parent', '液冷设备', '液冷设备本体；排除机房管线')
        malformed = {'child_id': 'target', 'parent_id': 'parent', 'reason': '漏填动作'}
        conflicting = {'child_id': 'child', 'parent_id': 'parent', 'action': 'add',
                       'relation': 'composition', 'reason': ''}
        first = dict(cw.VALID, name='耐压冷板', edge_decisions=[None, malformed, conflicting])
        repaired = dict(first, edge_decisions=[dict(malformed, action='reject'), {
            'child_id': 'child', 'parent_id': 'parent', 'action': 'reject', 'reason': '父级排除机房管线'}])
        model = cw.SequenceModel(cw.result(first), cw.result(repaired))

        envelope = self.review.run_cw(model)

        self.assertEqual({'/edge_decisions/0', '/edge_decisions/1/action', '/edge_decisions/2/action',
                          '/edge_decisions/2/reason'}, set(model.calls[1][1]['validation_feedback']))
        self.assertEqual(['reject', 'reject'], [row['action'] for row in envelope['cw_output']['edge_decisions']])

    def test_missing_object_decision_does_not_hide_formal_edge_scope(self):
        self.add_object('child', '机房管线', '仅机房管线')
        self.add_object('parent', '液冷设备', '液冷设备本体；排除机房管线')
        edge = dict(child_id='child', parent_id='parent', action='add', relation='composition', reason='有待核对')
        first = dict(reason='遗漏对象判决', edge_decisions=[edge])
        fixed = dict(cw.VALID, edge_decisions=[dict(child_id='child', parent_id='parent', action='reject',
                                                   reason='父级明确排除机房管线')])
        model = cw.SequenceModel(cw.result(first), cw.result(fixed))

        self.assertEqual(fixed, self.review.run_cw(model)['cw_output'])
        feedback = model.calls[1][1]['validation_feedback']
        self.assertEqual({'/decision', '/edge_decisions/0/action'}, set(feedback))
        self.assertEqual('Required field.', feedback['/decision'])
