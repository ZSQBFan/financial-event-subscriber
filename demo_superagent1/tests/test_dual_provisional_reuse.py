"""Same-commit provisional identity through real ticket and catalog writes."""
import json
import unittest

from demo_superagent1.db import stable_id
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.tests import test_dual_final_gate as gate_fixture
from demo_superagent1.tests import test_dual_pipeline_integration as pipeline_fixture


def _setup_siblings(case, *, reuse_target=None, groups=None, independent=False):
    case.setUp()
    case.message['body'] = '欧洲暴风风险由巨灾再保险承接，续签灾害再保保单。'
    with case.db.transaction() as conn:
        conn.execute('UPDATE messages SET body=? WHERE id=?', (case.message['body'], 'm'))
    middle = case.known('续签')
    prefix_ref = 'new:' + stable_id('ref', 'm', 'p', 0)
    terminal_ref = 'new:' + stable_id('ref', 'm', 'p', 2)
    nodes = [{'name': '巨灾再保险', 'quote': '巨灾再保险'}, middle,
             {'name': '灾害再保', 'quote': '灾害再保'}]
    aw = {'decision': 'approve', 'path_review': [
        {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': prefix_ref,
         'source': 'm', 'quote': '巨灾再保险', 'reason': 'CW 已核验原候选'}]}
    if groups is not None:
        aw['path_adjustments'] = [{'path_id': 'p', 'source': 'm', 'quote': '续签灾害再保',
                                  'reason': '明确保留共享引文所在的独立路径', 'paths': groups}]

    def output(request):
        is_terminal = request['object_ref'] == terminal_ref
        if is_terminal and not independent:
            return {'decision': 'reuse_provisional', 'target_ref': reuse_target or prefix_ref,
                    'reason': '原文是同一再保险合同的简称'}
        return {'decision': 'create', 'object_ref': request['object_ref'], 'name': '巨灾再保险',
                'one_liner': '对集中式灾害风险提供再保险',
                'scope_hint': '仅洪灾风险' if is_terminal else '限巨灾风险',
                'aliases': ['Catastrophe reinsurance'], 'reason': '原文明确讨论该合同类型'}

    case.prepare_catalog(nodes, aw, output)
    return prefix_ref, terminal_ref


def test_cw_sees_only_verified_preceding_sibling_create():
    case = gate_fixture.FinalGateTests()
    try:
        prefix_ref, _ = _setup_siblings(case)
        assert case.cw[0]['catalog_context'].get('provisional_creates', []) == []
        assert case.cw[1]['catalog_context'].get('provisional_creates') == [{
            'ticket_id': case.store.catalog_dependencies(case.tid)[0]['ticket_id'],
            'object_ref': prefix_ref, 'name': '巨灾再保险',
            'one_liner': '对集中式灾害风险提供再保险', 'scope_hint': '限巨灾风险',
            'source': 'm', 'quote': '巨灾再保险'}]
    finally:
        case.doCleanups()


def test_final_gate_coalesces_explicit_sibling_reuse_without_losing_other_nodes():
    case = gate_fixture.FinalGateTests()
    try:
        prefix_ref, terminal_ref = _setup_siblings(case)
        result = case.commit()
        [path] = load_paths(case.db, 'm')
        assert [(node['name'], node['quote']) for node in path['nodes']] == [
            ('续签', '续签'), ('巨灾再保险', '灾害再保')]
        assert {obj['name'] for obj in load_object_index(case.db)} == {'续签', '巨灾再保险'}
        assert result['cw_outputs'][1]['target_ref'] == prefix_ref
        assert 'object_id' not in result['cw_outputs'][1]
        assert case.store.get(case.tid)['request']['path']['nodes'][0]['quote'] == '巨灾再保险'
        assert case.store.catalog_dependencies(case.tid)[1]['request']['object_ref'] == terminal_ref
        assert case.db.all('PRAGMA foreign_key_check') == []
    finally:
        case.doCleanups()


def test_final_gate_rejects_unverified_sibling_target_without_partial_writes():
    case = gate_fixture.FinalGateTests()
    try:
        _setup_siblings(case, reuse_target='new:other-commit-group')
        case.assert_unchanged('unchanged, verified earlier sibling create')
    finally:
        case.doCleanups()


def test_final_gate_rechecks_sibling_definition_against_consumers_frozen_view():
    case = gate_fixture.FinalGateTests()
    try:
        _setup_siblings(case)
        producer = case.store.catalog_dependencies(case.tid)[0]['ticket_id']
        case.cw[0]['cw_output']['scope_hint'] = '另一个修订中的保险范围'
        with case.db.transaction() as conn:
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                         (json.dumps(case.cw[0]), producer))
        case.assert_unchanged('unchanged, verified earlier sibling create')
    finally:
        case.doCleanups()


def test_confirmed_shared_path_and_catalog_roll_back_together():
    case = gate_fixture.FinalGateTests()
    try:
        _setup_siblings(case)
        before = list(case.db.conn.iterdump())
        with case.assertRaisesRegex(RuntimeError, 'caller rollback'):
            with case.db.transaction(immediate=True):
                case.commit()
                assert case.store.get(case.tid)['state'] == 'COMMITTED'
                assert load_paths(case.db, 'm')
                raise RuntimeError('caller rollback')
        assert list(case.db.conn.iterdump()) == before
    finally:
        case.doCleanups()


def test_shared_ref_is_folded_within_each_adjusted_path_not_across_paths():
    case = gate_fixture.FinalGateTests()
    try:
        _setup_siblings(case, groups=[[0, 1, 2], [0]])
        case.commit()
        assert {tuple((node['name'], node['quote']) for node in path['nodes'])
                for path in load_paths(case.db, 'm')} == {
            (('续签', '续签'), ('巨灾再保险', '灾害再保')), (('巨灾再保险', '巨灾再保险'),)}
    finally:
        case.doCleanups()


def test_same_name_with_independent_scopes_is_not_silently_coalesced():
    case = gate_fixture.FinalGateTests()
    try:
        _setup_siblings(case, independent=True)
        case.assert_unchanged('前缀与末端指向同一对象|created object name or alias conflicts')
    finally:
        case.doCleanups()


def test_compact_cw_edge_is_derived_to_writer_and_kept_in_source_audit():
    case = gate_fixture.FinalGateTests()
    try:
        case.setUp()
        parent = case.known('液冷设备', '包含分配冷却液的歧管等组件')['object_id']
        case.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: {**case.create(request), 'edge_decisions': [
                                 {'child_id': request['object_ref'], 'parent_id': parent,
                                  'action': 'add', 'relation': 'composition', 'reason': '父级明确包含分液组件'}]})
        result = case.commit()
        child = load_paths(case.db, 'm')[0]['nodes'][0]['object_id']
        assert [tuple(row)[:2] for row in case.db.all('SELECT * FROM object_edges')] == [(child, parent)]
        assert result['cw_outputs'][0]['edge_decisions'][0]['action'] == 'add'
        assert 'placement' not in result['cw_outputs'][0]
    finally:
        case.doCleanups()


def test_compact_keep_rechecks_endpoint_scope_without_rewriting_existing_edge():
    case = gate_fixture.FinalGateTests()
    try:
        case.setUp()
        parent = case.known('液冷设备', '整机；排除歧管')['object_id']
        child = case.known('歧管')['object_id']
        with case.db.transaction() as conn:
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (child, parent, 'fixture'))
        case.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: {'decision': 'reuse', 'object_id': child, 'reason': '同一对象',
                                 'edge_decisions': [{'child_id': child, 'parent_id': parent, 'action': 'keep',
                                     'relation': 'composition', 'reason': '声称父级仍含歧管'}]})
        case.assert_unchanged('排除')
    finally:
        case.doCleanups()


def test_intermediate_ref_cannot_rebind_to_later_siblings_formal_object():
    from demo_superagent1.flow.dual_worker import validate_cw_output

    case = gate_fixture.FinalGateTests()
    try:
        case.setUp()
        formal = case.known('分配歧管', '歧管及分液组件')['object_id']
        terminal = case.known('冷板')
        first_ref, later_ref = ('new:' + stable_id('ref', 'm', 'p', i) for i in range(2))
        aw = {'decision': 'approve',
              'path_review': [{'path_id': 'p', 'position': 0, 'action': 'new', 'ref': first_ref,
                               'source': 'm', 'quote': 'CDU', 'reason': '原文明确讨论 CDU'},
                              {'path_id': 'p', 'position': 1, 'action': 'reuse', 'object_id': formal,
                               'reason': '原文所称歧管即目录中的分配歧管'}]}

        def review(request):
            if request['object_ref'] != first_ref:
                return {'decision': 'reuse', 'object_id': formal, 'reason': '复用规范对象',
                        'edge_decisions': []}
            return {'decision': 'create', 'object_ref': first_ref, 'name': 'CDU',
                    'one_liner': '液冷控制单元', 'scope_hint': 'CDU', 'reason': '原文支持 CDU',
                    'new_nodes': [{'ref': later_ref, 'name': '液冷控制设备',
                                   'one_liner': '归类 CDU 等', 'scope_hint': '包含 CDU 等液冷控制设备'}],
                    'edge_decisions': [{'child_id': first_ref, 'parent_id': later_ref, 'action': 'add',
                                        'relation': 'composition', 'reason': '本票新建父级明确覆盖 CDU'}]}

        case.prepare_catalog([{'name': 'CDU', 'quote': 'CDU'}, {'name': '歧管', 'quote': '歧管'}, terminal],
                             aw, review)
        for dependency in case.store.catalog_dependencies(case.tid):
            envelope = dependency['result']
            context = envelope['catalog_context']
            validate_cw_output(envelope['cw_output'], ticket=dependency, request=dependency['request'],
                               existing_edges={(row['child_id'], row['parent_id']) for row in context['edges']},
                               allowed_object_ids={row['id'] for row in context['object_index']},
                               provisional_creates=context.get('provisional_creates', []))
        # Each ref is legal in its own review. The atomic gate must not turn
        # CW1's local parent into the formal object approved by CW2.
        case.assert_unchanged(r'(?i)ref|引用')
    finally:
        case.doCleanups()


def _prepare_same_edge_verdicts(case, actions, *, existing):
    case.setUp()
    child = case.known('管件')['object_id']
    parent = case.known('液冷设备', '范围含液冷管件')['object_id']
    if existing:
        with case.db.transaction() as conn:
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (child, parent, 'fixture'))
    prefix = 'new:' + stable_id('ref', 'm', 'p', 0)
    aw = {'decision': 'approve', 'path_review': [
        {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': prefix,
         'source': 'm', 'quote': 'CDU', 'reason': '原文明确讨论 CDU'}]}
    reasons = ('第一票独立核验的管件与液冷设备范围', '第二票独立核验的管件与液冷设备范围')

    def review(request):
        position = 0 if request['object_ref'] == prefix else 1
        action = actions[position]
        edge = {'child_id': child, 'parent_id': parent, 'action': action, 'reason': reasons[position]}
        if action in ('add', 'keep'):
            edge['relation'] = 'scope_inclusion'
        return {**case.create(request), 'edge_decisions': [edge]}

    case.prepare_catalog([{'name': 'CDU', 'quote': 'CDU'}, {'name': '冷板', 'quote': '冷板'}], aw, review)
    return child, parent, reasons


def _assert_same_edge_conflict(actions, *, existing):
    case = gate_fixture.FinalGateTests()
    try:
        _prepare_same_edge_verdicts(case, actions, existing=existing)
        case.assert_unchanged(r'(?i)conflict|冲突')
    finally:
        case.doCleanups()


def test_same_edge_keep_remove_conflict_rolls_back_atomically():
    _assert_same_edge_conflict(('keep', 'remove'), existing=True)


def test_same_edge_add_reject_conflict_rolls_back_atomically():
    _assert_same_edge_conflict(('add', 'reject'), existing=False)


def test_same_edge_agreeing_sibling_verdicts_write_once_with_both_audits():
    case = gate_fixture.FinalGateTests()
    try:
        child, parent, reasons = _prepare_same_edge_verdicts(case, ('add', 'add'), existing=False)
        result = case.commit()
        assert [tuple(row) for row in case.db.all('SELECT child_id,parent_id,decision_id FROM object_edges')] == [
            (child, parent, result['decision_id'])]
        assert [output['edge_decisions'][0]['reason'] for output in result['cw_outputs']] == list(reasons)
    finally:
        case.doCleanups()


def test_compact_reuse_cannot_claim_aliases_that_are_not_persisted():
    case = gate_fixture.FinalGateTests()
    try:
        case.setUp()
        formal = case.known('分配歧管')['object_id']
        case.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: {'decision': 'reuse', 'object_id': formal,
                                              'aliases': ['歧管'], 'reason': '同义对象', 'edge_decisions': []})
        case.assert_unchanged('/aliases')
    finally:
        case.doCleanups()


def test_formal_prefix_resolution_uses_same_identity_for_parent_write_and_edge_review():
    for mode in ('merge', 'reuse'):
        case = gate_fixture.FinalGateTests()
        try:
            case.setUp()
            child = case.known('分配歧管', '液冷流体分配组件')['object_id']
            parent = case.known('液冷设备', '包含分配歧管等液冷组件')['object_id']
            ref = 'new:' + stable_id('ref', 'm', 'p', 0)
            request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                       'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '核对规范对象名称'}
            aw = {'decision': 'approve', 'catalog_requests': [request], 'path_review': [
                {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref,
                 'source': 'm', 'quote': '歧管', 'reason': '原文支持分配歧管'}]}
            case.prepare_catalog([{'name': '歧管', 'quote': '歧管'}, case.known('CDU')], aw, lambda _: {
                'decision': mode, 'reason': '原文支持正式 ID', 'object_ref': ref,
                'target_id' if mode == 'merge' else 'object_id': child,
                'placement': {'parent_ids': [parent]}, 'edge_reviews': [
                    {'child_id': 'target', 'parent_id': parent, 'relation_type': 'composition',
                     'fully_covered': True, 'exclusion_conflict': False, 'reason': '父级含有分液组件'}]})
            result = case.commit()
            assert [tuple(row)[:2] for row in case.db.all('SELECT * FROM object_edges')] == [(child, parent)]
            assert result['decision']['edge_reviews'][0]['child_id'] == child
            assert result['decision']['placement']['reparent'][0]['child_id'] == child
        finally:
            case.doCleanups()


def test_production_pipeline_reuses_provisional_sibling_in_one_aw_call():
    class Model(ModelAdapter):
        def __init__(self):
            super().__init__('fake')
            self.aw_calls = 0
            self.cw_calls = []

        def plan_cw_research(self, request, message, routing, *, local_tool=None):
            return ModelResult({'action': 'new', 'reason': '独立目录核验'}, 'fake', 'fixture', 'router', 0)

        def tag(self, message, index, feedback=None):
            return ModelResult({'tags': [], 'proposals': [], 'paths': [{
                'path_id': 'reinsurance-path', 'why': '消息说明续签再保险合同', 'nodes': [
                    {'name': '巨灾再保险', 'quote': '巨灾再保险', 'scope_hint': '为巨灾风险再保险'},
                    {'name': '灾害再保', 'quote': '灾害再保', 'scope_hint': '为灾害风险再保险'}]}]},
                'fake', 'fixture', 'tag', 0)

        def review_cw(self, ticket, request, message, tools, **kwargs):
            prior = tools.context().get('provisional_creates', [])
            self.cw_calls.append((request['object_ref'], prior))
            if request['name'] == '巨灾再保险':
                result = {'decision': 'create', 'object_ref': request['object_ref'], 'name': '巨灾再保险',
                          'reason': '来源支持巨灾再保险', 'one_liner': '为灾害风险提供再保险',
                          'scope_hint': '限巨灾事件再保险', 'aliases': [], 'edge_decisions': []}
            else:
                result = {'decision': 'reuse_provisional', 'target_ref': prior[0]['object_ref'],
                          'reason': '原文所述为同一巨灾再保险合同'}
            return ModelResult(result, 'fake', 'fixture', 'cw', 0)

        def review_aw(self, ticket, message, article_context, previous_result=None, **kwargs):
            self.aw_calls += 1
            return ModelResult({'article_assessment': {'applicability': 'applies',
                                                        'reason': '原文支持同一对象的两处表述'}},
                               'fake', 'fixture', 'aw', 0)

    case = pipeline_fixture.TypedPipelineIntegrationTests()
    try:
        case.setUp()
        model = Model()
        message = {'id': 'cat-reinsurance', 'title': '巨灾再保险', 'body': '原合同继续覆盖灾害再保。'}
        enqueue(case.db, message)
        delivered = []
        report = run_pipeline(case.db, model, lambda payload: delivered.append(payload) or {
            'event_id': payload['event_id']}, taggers=1, reviewers=1, poll_interval=0.001)
        assert report['delivered'] == 1, (report, [dict(row) for row in case.db.all(
            'SELECT ticket_type,state,result_json FROM dual_tickets')])
        assert model.aw_calls == 1
        assert len(model.cw_calls) == 2
        assert model.cw_calls[0][1] == []
        assert model.cw_calls[1][1][0]['object_ref'] == model.cw_calls[0][0]
        [saved] = load_paths(case.db, message['id'])
        assert [(n['name'], n['quote']) for n in saved['nodes']] == [('巨灾再保险', '灾害再保')]
        assert sum(obj['name'] == '巨灾再保险' for obj in load_object_index(case.db)) == 1
        assert case.db.all('PRAGMA foreign_key_check') == []
    finally:
        case.doCleanups()


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(unittest.FunctionTestCase(test) for test in (
        test_cw_sees_only_verified_preceding_sibling_create,
        test_final_gate_coalesces_explicit_sibling_reuse_without_losing_other_nodes,
        test_final_gate_rejects_unverified_sibling_target_without_partial_writes,
        test_final_gate_rechecks_sibling_definition_against_consumers_frozen_view,
        test_confirmed_shared_path_and_catalog_roll_back_together,
        test_shared_ref_is_folded_within_each_adjusted_path_not_across_paths,
        test_same_name_with_independent_scopes_is_not_silently_coalesced,
        test_compact_cw_edge_is_derived_to_writer_and_kept_in_source_audit,
        test_compact_keep_rechecks_endpoint_scope_without_rewriting_existing_edge,
        test_intermediate_ref_cannot_rebind_to_later_siblings_formal_object,
        test_same_edge_keep_remove_conflict_rolls_back_atomically,
        test_same_edge_add_reject_conflict_rolls_back_atomically,
        test_same_edge_agreeing_sibling_verdicts_write_once_with_both_audits,
        test_compact_reuse_cannot_claim_aliases_that_are_not_persisted,
        test_formal_prefix_resolution_uses_same_identity_for_parent_write_and_edge_review,
        test_production_pipeline_reuses_provisional_sibling_in_one_aw_call,
    ))
