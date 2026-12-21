import unittest
from ..flow.review import _requires_structural_worker_rewrite
from ..flow.worker import validate_worker_decision, WorkerFormatError
from ..flow.article_adjustments import adjustment_errors

class SemanticIndependent(unittest.TestCase):
    def test_category_suffix_is_not_required_in_headline(self):
        from ..flow.reuse_context import comparison_candidates
        ev = dict(message_id='m', message=dict(title='Pre-owned vehicle prices fall',
                  body='Car and truck prices fell.'), quote='Car and truck prices fell')
        rows = [dict(id='a', name='Pre-owned vehicles component', aliases=[]),
                dict(id='b', name='Pre-owned vehicle insurance component', aliases=[]),
                dict(id='c', name='Vehicle index', aliases=[])]
        self.assertEqual([c['object_id'] for c in comparison_candidates([ev], rows)], ['a'])

    def test_component_claim_cannot_pass_as_another_root_fact(self):
        from ..object_tagging import gate_objects
        rows = [('June US CPI was up 0.3% from May', '总体美国CPI月度上涨'),
                ('used-car and truck prices fell 0.7%', '二手车与卡车价格作为独立分项下跌0.7%'),
                ('tariff-sensitive apparel rose 0.4%', '关税敏感服装价格独立上涨，属于CPI分项的单独数据')]
        message = dict(id='m', title='', body=', '.join(q for q, _ in rows))
        index = [dict(id='p', name='Index', assignable=True, parents=[])]
        draft = {'paths': [dict(why=w, nodes=[dict(object_id='p', quote=q)]) for q, w in rows]}
        issues = {}
        gated, errors = gate_objects(message, draft, index, repair_issues=issues)
        self.assertEqual(set(issues), {'/paths/1/nodes', '/paths/2/nodes'})
        self.assertEqual(len(gated['paths']), 1)
        self.assertTrue(all(i['kind'] == 'structure' for i in issues.values()))
        for path, why in zip(draft['paths'], ['总指数发布', '同一指标月度变动', '同一指标年度变动']):
            path['why'] = why
        gated, errors = gate_objects(message, draft, index)
        self.assertFalse(errors)
        self.assertEqual(len(gated['paths']), 3)

    def test_change_shape_requires_full_repair(self):
        self.assertTrue(_requires_structural_worker_rewrite({'decision':'approve_with_changes'}, [], {'/change':'missing'}))

    def test_siblings_in_one_path_need_explicit_review(self):
        ev = dict(message_id='m',message=dict(title='',body='The module uses valves and filters.'))
        path = dict(path_id='x', nodes=[dict(object_id='module', quote='module'),dict(quote='valves'),dict(quote='filters')])
        decision = dict(decision='approve',path_review=[dict(action='new',path_id='x',position=1,ref='new:v')],
                        placement=dict(parent_ids=['module'],reparent=[dict(child_id='new:v',add_parent_ids=['module'])]))
        self.assertIn('/path_adjustments',adjustment_errors([(ev,path)],decision))
        decision['path_adjustments'] = [dict(path_id='x',source='m',quote='valves and filters',reason='two independent components',paths=[[0,1],[0,2]])]
        self.assertFalse(adjustment_errors([(ev,path)],decision))
        decision['path_adjustments'][0]['paths']=[[0,1,2]]
        self.assertIn('/path_adjustments',adjustment_errors([(ev,path)],decision))

    def test_independent_siblings_without_placement_still_need_article_split(self):
        ev = dict(message_id='m', message=dict(body='An assembly needs valves and filters.'))
        path = dict(path_id='p', nodes=[dict(quote='assembly'), dict(quote='valves'), dict(quote='filters')])
        row = dict(path_id='p', position=1, action='new', reason='与 filters 并列的独立部件')
        decision = dict(decision='approve', path_review=[row])
        self.assertIn('/path_adjustments', adjustment_errors([(ev, path)], decision))
        decision['path_adjustments'] = [dict(path_id='p', source='m', quote='valves and filters',
                                              reason='independent', paths=[[0, 1], [0, 2]])]
        self.assertFalse(adjustment_errors([(ev, path)], decision))
        del decision['path_adjustments']
        row['reason'] = '不是并列关系'
        self.assertFalse(adjustment_errors([(ev, path)], decision))

    def test_terminal_duplicate_is_reported_before_write(self):
        class Empty:
            def one(self,*args):return None
            def all(self,*args):return []
        decision=dict(decision='approve_with_changes', change='rename', tag_name='Freight',one_liner='Freight',scope_hint='Freight prices',research_body='Freight',kind='object',aliases=[],placement={'new_nodes':[dict(name='Freight',ref='new:f',one_liner='Other',scope_hint='other')]})
        with self.assertRaises(WorkerFormatError) as caught:
            validate_worker_decision(Empty(),dict(kind='object',proposed_name='Rate'),decision,live=True,evidence=[])
        self.assertIn('/placement/new_nodes/0',caught.exception.feedback)

    def test_repeated_terminal_intent_is_one_edge_but_sibling_is_not(self):
        from ..flow.edge_review import remembered_intents, intent_errors
        decision = {'decision':'approve','tag_name':'Freight', 'placement':{
            'new_nodes':[{'name':'Freight','ref':'new:f','parent_ids':['P']},
                         {'name':'Volume','ref':'new:v','parent_ids':['P']}], 'parent_ids':['P']}}
        previous = remembered_intents(decision)
        self.assertEqual(previous, {('target','P'),('new:v','P')})
        revised = {'decision':'approve','tag_name':'Freight','placement':{'parent_ids':['P']}}
        self.assertIn('/withdrawn_edges',intent_errors(previous,revised))
        revised['withdrawn_edges']=[{'child_id':'new:v','parent_id':'P','reason':'Volume is independent'}]
        self.assertFalse(intent_errors(previous,revised))
        revised['placement']={}
        self.assertIn('/withdrawn_edges',intent_errors(previous,revised))

    def test_separate_components_excluded_by_parent(self):
        from ..flow.review_scope import _explicit_exclusion
        parent={'scope_hint':'纳入整机及配置；排除单一部件（如阀门）层面的独立对象。'}
        self.assertTrue(_explicit_exclusion(parent,{'name':'动力装置','one_liner':'系统的核心部件。'}))
        self.assertFalse(_explicit_exclusion(parent,{'name':'整机交期','one_liner':'整机交货时间。'}))

    def test_renamed_prefix_requires_same_origin_and_object(self):
        from ..flow.edge_review import EdgeHistory
        from copy import deepcopy
        history = EdgeHistory()
        prefix = dict(path_id='article',position=2,action='new',name='Valve',ref='new:v')
        first = dict(path_review=[prefix], placement=dict(reparent=[dict(child_id='new:v',add_parent_ids=['P'])]))
        self.assertFalse(history.check(first))
        updated = dict(path_review=[dict(prefix, ref='new:valve')],withdrawn_edges=[dict(child_id='new:valve',parent_id='P',reason='scope excludes it')])
        for bad in (dict(position=1),dict(path_id='other'),dict(name='Filter')):
            draft = deepcopy(updated)
            draft['path_review'][0].update(bad)
            self.assertIn('/withdrawn_edges',deepcopy(history).check(draft))
        self.assertIn('/withdrawn_edges',deepcopy(history).check(dict(path_review=updated['path_review'])))
        self.assertFalse(history.check(updated))

    def test_excluded_independent_components_of_aggregate(self):
        from ..flow.review_scope import _explicit_exclusion
        parent = dict(scope_hint='含总指数及分类构成；排除交通等单一分项自身及其他体系。')
        self.assertTrue(_explicit_exclusion(parent,dict(name='食品分项',one_liner='食品价格分项指数。')))
        self.assertFalse(_explicit_exclusion(parent,dict(name='指数修订',one_liner='总指数的历史修订。')))

    def test_qualified_exclusion_does_not_exclude_unrelated_component(self):
        from ..flow.review_scope import _explicit_exclusion
        parent = {'scope_hint':'纳入设备采购；排除 XYZ 单一部件层面的独立对象。'}
        self.assertIsNone(_explicit_exclusion(parent, {'name':'冷却件','one_liner':'服务器的独立部件。'}))
        self.assertTrue(_explicit_exclusion(parent, {'name':'部件甲','one_liner':'XYZ 中的控制部件。'}))
        self.assertIsNone(_explicit_exclusion(parent, {'name':'部件乙','one_liner':'非 XYZ 的独立部件。'}))

    def test_short_headline_and_long_body_are_a_comparison_not_an_auto_merge(self):
        from ..flow.reuse_context import comparison_candidates
        ev = {'message_id':'x','message':{'title':'May transport index: pre-owned vehicles fall',
              'body':'Used cars and trucks fell 0.5%.'},'quote':'Used cars and trucks fell 0.5%.'}
        objects = [dict(id='v',name='交通指数二手车',aliases=['pre-owned vehicle index'],
                       scope_hint='monthly index for used vehicles'),
                   dict(id='w',name='unrelated index',aliases=[],scope_hint='other')]
        rows = comparison_candidates([ev], objects)
        self.assertEqual([r['object_id'] for r in rows], ['v'])
        self.assertEqual(rows[0]['title'], ev['message']['title'])
        self.assertEqual(rows[0]['proposal_quote'], ev['quote'])
        self.assertNotIn('decision', rows[0])
        ev['message']['title'] = 'May transport index rose'
        self.assertEqual(comparison_candidates([ev], objects), [])

    def test_supplement_is_bound_to_one_article_and_keeps_original_positions(self):
        from ..flow.article_adjustments import adjustment_errors
        ev = dict(message_id='m',message=dict(title='',body='Factory A produces valves.'))
        path = dict(path_id='p',nodes=[dict(quote='valves')])
        row = dict(path_id='p',source='m',quote='Factory A produces valves',reason='explicit subject',
                   extra_nodes=[dict(object_id='existing',quote='Factory A')],paths=[[1,0]])
        d=dict(decision='approve',path_adjustments=[row]); self.assertFalse(adjustment_errors([(ev,path)],d))
        row['extra_nodes'][0]['quote']='Factory B'
        self.assertTrue(adjustment_errors([(ev,path)],d))
        row['extra_nodes'][0]['quote']='Factory A';row['paths']=[[1]]
        self.assertTrue(adjustment_errors([(ev,path)],d))

    def test_duplicate_prefix_feedback_preserves_specific_terminal(self):
        from ..flow.article_adjustments import terminal_guidance
        ev = dict(message_id='m', quote='valve certification',candidate={'path':{'nodes':[
            dict(name='Industrial valve',quote='valve'),dict(name='Valve certification',quote='valve certification')]}})
        feedback = terminal_guidance([ev], 'Industrial valve', 'Valve certification')
        self.assertIn('Valve certification', feedback)
        self.assertIn('Industrial valve', feedback)
        self.assertIn('valve certification', feedback)
        self.assertIn('merge_to_existing', feedback)
        self.assertNotIn('None', terminal_guidance([], None, 'Valve certification'))

    def test_formal_and_target_refer_to_one_child_only(self):
        from ..flow.edge_review import EdgeHistory
        h = EdgeHistory(catalog=[dict(id='o', name='Index', parents=['r']),
                                 dict(id='other', name='Sales', parents=[])])
        merge = dict(decision='approve_with_changes', change='merge_to_existing', merge_to_existing='Index')
        self.assertFalse(h.check(dict(merge, placement=dict(parent_ids=['r'], reparent=[dict(child_id='o', add_parent_ids=['r'])]))))
        self.assertFalse(h.check(dict(merge, placement=dict(parent_ids=['r']))))
        self.assertFalse(h.check(merge))
        self.assertFalse(h.check(dict(merge, placement=dict(reparent=[dict(child_id='other',add_parent_ids=['r'])]))))
        self.assertIn('/withdrawn_edges', h.check(merge))

    def test_actual_new_edge_cannot_disappear_on_target_change(self):
        from ..flow.edge_review import EdgeHistory
        h = EdgeHistory(catalog=[dict(id='a', name='Alpha', parents=[]),dict(id='b', name='Beta',parents=[])])
        self.assertFalse(h.check(dict(decision='approve',tag_name='Alpha',placement=dict(parent_ids=['r']))))
        self.assertIn('/withdrawn_edges',h.check(dict(decision='approve',tag_name='Beta',placement=dict(parent_ids=['r']))))
