"""CW scope feedback before the Final Gate, using the first-run Wegovy draft."""
import json
import unittest
from copy import deepcopy

from demo_superagent1.db import now
from demo_superagent1.flow import cw_edge_decisions
from demo_superagent1.flow.dual_worker import (
    DualWorkerContractError, catalog_edge_candidates, validate_cw_output,
)
from demo_superagent1.tests import test_dual_cw_review as cw


# real-c-15, ticket_95de3ee44eaddaa5, run_56abaa3fc1968776.
# Raw model payload and the two endpoint definitions from its frozen projection;
# unrelated catalog rows are elided so the test does not require local artifacts.
PARENT = 'new:ref_8022cd9f171cdd87'
CHILD_OTHER = 'obj_0c34a33ce7934c35'
CHILD_EXCLUDED = 'obj_2202ccfecda5c681'
CLAUSE = '不含具体药品产品（Wegovy 注射剂、口服 Wegovy、Ozempic、司美格鲁肽制剂等）本体、试验结果或监管审批事件'
REQUEST = {'object_ref': PARENT, 'operation': 'create'}
ORIGINAL = {
    'decision': 'create', 'name': '慢性体重管理治疗选择', 'used_root_ids': [],
    'one_liner': '慢性体重管理可用治疗选项（注射剂与口服剂型等）的集合',
    'scope_hint': '慢性体重管理（weight management）治疗选择的类别本体，含可选剂型与用药途径（如注射剂、口服片剂）；' + CLAUSE,
    'reason': '正文以该批准新增口服剂型、与既有注射剂选择并列的方式描述慢性体重管理的治疗选择集合，属于可独立跟踪的类别对象；不替代具体产品对象。',
    'edge_decisions': [
        dict(child_id=CHILD_OTHER, parent_id='target', action='add', relation='scope_inclusion',
             reason='父级范围为慢性体重管理治疗选择这一类别，覆盖可选剂型与用药途径，排除具体药品本体、试验与审批事件；只谈口服 Wegovy 片剂这一口服剂型，其仍是慢性体重管理治疗选择之一，父标签适用。'),
        dict(child_id=CHILD_EXCLUDED, parent_id='target', action='add', relation='scope_inclusion',
             reason='父级范围为慢性体重管理治疗选择这一类别，覆盖可选剂型与用药途径，排除具体药品本体、试验与审批事件；只谈口服 Wegovy 该口服剂型产品时，其属于慢性体重管理治疗选择之一，父标签适用。'),
    ],
}
CATALOG = {'edges': [], 'object_index': [
    dict(id=CHILD_EXCLUDED, name='口服 Wegovy', aliases=['oral Wegovy', 'Wegovy 口服制剂'],
         one_liner='Novo Nordisk 的口服司美格鲁肽减重产品（oral Wegovy），含其获 FDA 批准上市这一状态',
         scope_hint='口服 Wegovy（口服司美格鲁肽减重制剂）这一产品本体，含其美国 FDA 批准与上市状态；不含 Wegovy 注射剂、Ozempic 注射剂、司美格鲁肽口服制剂整体类别或司美格鲁肽一类药品整体'),
    dict(id=CHILD_OTHER, name='口服 Wegovy（司美格鲁肽日服片剂）',
         aliases=['口服司美格鲁肽片剂', 'oral semaglutide pill for chronic weight management', 'Wegovy oral tablet'],
         one_liner='Novo Nordisk 每日一次口服的司美格鲁肽减重制剂（Wegovy 片剂），用于慢性体重管理，已获美国 FDA 批准上市',
         scope_hint='口服 Wegovy 这一日服司美格鲁肽片剂产品本体，含其作为慢性体重管理治疗的美国获批与上市可得状态；不含 Wegovy 注射剂、Ozempic 注射剂、司美格鲁肽每周注射制剂或司美格鲁肽药品整体'),
]}


def validate(payload, catalog=CATALOG, request=REQUEST, previous=()):
    return validate_cw_output(
        payload, request=request, previous_edge_candidates=previous,
        existing_edges={(row['child_id'], row['parent_id']) for row in catalog['edges']},
        allowed_object_ids={row['id'] for row in catalog['object_index']},
    )


class FirstScopeTests(unittest.TestCase):
    def test_original_wegovy_draft_reports_only_the_exact_conflicting_add(self):
        output = validate(ORIGINAL)
        self.assertEqual([PARENT, PARENT], [row['parent_id'] for row in output['edge_decisions']])
        before = deepcopy(output)
        with self.assertRaises(DualWorkerContractError) as raised:
            cw_edge_decisions.validate_edge_scopes(output, CATALOG)
        feedback = raised.exception.feedback
        self.assertEqual({'/edge_decisions/1/action'}, set(feedback))
        for value in (PARENT, CHILD_EXCLUDED, CLAUSE, 'reject', 'relation', '完整'):
            self.assertIn(value, feedback['/edge_decisions/1/action'])
        self.assertEqual(before, output)

    def test_reject_resolves_conflict_without_dropping_other_candidate(self):
        fixed = deepcopy(ORIGINAL)
        first, second = fixed['edge_decisions']
        second.pop('relation')
        second.update(action='reject', reason='父级范围明确排除口服 Wegovy 产品本体。')
        previous = catalog_edge_candidates(ORIGINAL, REQUEST, canonical=False)
        output = validate(fixed, previous=previous)
        self.assertIsNone(cw_edge_decisions.validate_edge_scopes(output, CATALOG))
        self.assertEqual(dict(first, parent_id=PARENT), output['edge_decisions'][0])
        self.assertEqual(dict(second, parent_id=PARENT), output['edge_decisions'][1])
        with self.assertRaises(DualWorkerContractError):
            validate(dict(fixed, edge_decisions=[first]), previous=previous)

    def test_keep_on_conflicting_existing_edge_requires_an_explicit_verdict(self):
        parent = dict(id='parent', name='治疗选项', scope_hint='仅追踪治疗选项；排除 oral Wegovy')
        child = CATALOG['object_index'][0]
        pair = dict(child_id=child['id'], parent_id=parent['id'])
        catalog = {'object_index': [parent, child], 'edges': [pair]}
        request = {'object_ref': child['id'], 'operation': 'reuse'}
        kept = dict(pair, action='keep', relation='composition', reason='仍保留目录原有关系')
        payload = dict(decision='reuse', object_id=child['id'], edge_decisions=[kept], reason='复用目录对象')
        output = validate(payload, catalog, request)
        with self.assertRaises(DualWorkerContractError) as raised:
            cw_edge_decisions.validate_edge_scopes(output, catalog)
        feedback = raised.exception.feedback['/edge_decisions/0/action']
        self.assertIn('排除 oral Wegovy', feedback)
        self.assertIn('remove', feedback)
        self.assertNotIn('reject', feedback)
        self.assertEqual([kept], output['edge_decisions'])

        removed = dict(pair, action='remove', reason='核对发现现有边与父级范围冲突')
        revision = validate(dict(payload, edge_decisions=[removed]), catalog, request)
        self.assertIsNone(cw_edge_decisions.validate_edge_scopes(revision, catalog))

    def test_new_intermediate_endpoint_uses_its_same_ticket_scope(self):
        intermediate = dict(ref='new:intermediate', name='治疗选项组', one_liner='治疗方式分类',
                            scope_hint='按治疗方式区分；不含口服 Wegovy')
        edge = dict(ORIGINAL['edge_decisions'][1], parent_id=intermediate['ref'])
        draft = dict(ORIGINAL, new_nodes=[intermediate], edge_decisions=[edge])
        with self.assertRaises(DualWorkerContractError) as raised:
            cw_edge_decisions.validate_edge_scopes(validate(draft), CATALOG)
        self.assertIn(intermediate['ref'], raised.exception.feedback['/edge_decisions/0/action'])


class FirstScopeReviewTests(unittest.TestCase):
    def setUp(self):
        self.review = cw.DualCwReviewStepsTests()
        self.addCleanup(self.review.doCleanups)
        self.review.setUp()
        # The isolated review fixture uses its own request ref; the raw `target`
        # placeholder and the stable catalog IDs are the same as the real draft.
        with self.review.db.transaction(immediate=True) as conn:
            for row in CATALOG['object_index']:
                conn.execute('''INSERT INTO tags(name,kind,aliases_json,one_liner,scope_hint,created_by,created_at)
                                VALUES (?,'object',?,?,?,'fixture',?)''', (
                    row['name'], json.dumps(row['aliases']), row['one_liner'], row['scope_hint'], now()))
                conn.execute('INSERT INTO object_nodes(id,tag_name) VALUES (?,?)', (row['id'], row['name']))

    def assert_scope_revision(self, model):
        self.assertEqual(2, len(model.calls))
        self.assertEqual(model.projections[0], model.projections[1])
        feedback = model.calls[1][1]['validation_feedback']
        self.assertEqual({'/edge_decisions/1/action'}, set(feedback))
        self.assertIn(CHILD_EXCLUDED, feedback['/edge_decisions/1/action'])
        self.assertIn('reject', feedback['/edge_decisions/1/action'])
        first, second = (json.loads(row['response_json']) for row in self.review.worker_runs())
        self.assertEqual(ORIGINAL, first['payload'])
        self.assertEqual(feedback, second['repair']['validation_feedback'])
        self.assertEqual(0, self.review.db.one('SELECT count(*) FROM object_edges')[0])

    def test_cw_revision_preserves_and_resolves_both_candidates(self):
        good = deepcopy(ORIGINAL)
        rejected = good['edge_decisions'][1]
        rejected.pop('relation')
        rejected.update(action='reject', reason='范围明确排除口服 Wegovy 产品本体')
        model = cw.SequenceModel(cw.result(ORIGINAL), cw.result(good))
        envelope = self.review.run_cw(model)
        self.assert_scope_revision(model)
        parent = self.review.claim['request']['object_ref']
        self.assertEqual([{'child_id': child, 'parent_id': parent} for child in (CHILD_OTHER, CHILD_EXCLUDED)],
                         envelope['edge_candidates'])
        self.assertEqual(['add', 'reject'], [row['action'] for row in envelope['cw_output']['edge_decisions']])

    def test_cw_revision_that_drops_conflicting_candidate_still_fails(self):
        dropped = dict(ORIGINAL, edge_decisions=ORIGINAL['edge_decisions'][:1])
        model = cw.SequenceModel(cw.result(ORIGINAL), cw.result(dropped))
        with self.assertRaises(DualWorkerContractError) as raised:
            self.review.run_cw(model)
        self.assert_scope_revision(model)
        self.assertIn(CHILD_EXCLUDED, raised.exception.feedback['/edge_decisions'])
        self.assertIsNone(self.review.store.get('cw-1')['result'])
