import unittest
from unittest.mock import patch

from demo_superagent1 import prompts
from demo_superagent1.flow import dual_cw_tools
from demo_superagent1.flow import dual_worker
from demo_superagent1.model import ModelAdapter, ModelResult


AW_TICKET = {
    'ticket_id': 'aw-1', 'ticket_type': 'TAGGER_AW', 'parent_ticket_id': None,
    'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 'snapshot-1',
    'catalog_fingerprint': 'catalog-fp-1', 'context_policy': 'aw_path_only',
    'origin': 'tagger', 'worker_role': 'AW',
}
CW_TICKET = {
    'ticket_id': 'cw-1', 'ticket_type': 'AW_CHILD_CW', 'parent_ticket_id': 'aw-1',
    'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 'snapshot-1',
    'catalog_fingerprint': 'catalog-fp-1', 'context_policy': 'cw_catalog_only',
    'origin': 'aw', 'worker_role': 'CW',
}
MESSAGE = {'id': 'm1', 'title': 'CDU与歧管', 'body': '冷板进行耐压测试。'}
ARTICLE_CONTEXT = {'path': {'path_id': 'p1', 'nodes': [{'name': 'CDU'}]}, 'sibling_paths': []}
REQUEST = {'operation': 'add_parent', 'object_ref': 'obj-child', 'parent_ref': 'obj-parent',
           'message_id': 'm1', 'path_id': 'p1', 'quote': 'CDU与歧管', 'source': 'm1',
           'reason': '需要核验候选目录关系'}
CATALOG_CONTEXT = {
    'snapshot_id': 'snapshot-1',
    'catalog_fingerprint': 'catalog-fp-1',
    'object_index': [
        {'id': 'obj-cooling', 'name': '冷却系统', 'aliases': ['冷却', 'CDU'],
         'one_liner': '冷却相关设施的正式目录对象',
         'scope_hint': '追踪冷却系统组成；明确排除耐压测试',
         'assignable': True, 'parents': [], 'has_children': True},
        {'id': 'obj-cold-plate', 'name': '冷板', 'aliases': ['冷却板'],
         'one_liner': '液冷回路中的换热部件', 'scope_hint': '追踪冷板本体及其规格',
         'assignable': True, 'parents': ['obj-cooling'], 'has_children': False},
    ],
    'edges': [{'child_id': 'obj-cold-plate', 'parent_id': 'obj-cooling'}],
}
CATALOG_CONTEXT['catalog_fingerprint'] = dual_worker.catalog_projection_fingerprint(
    CATALOG_CONTEXT['object_index'], CATALOG_CONTEXT['edges'])
CW_TICKET['catalog_fingerprint'] = CATALOG_CONTEXT['catalog_fingerprint']


class CatalogReadContext:
    def __init__(self, catalog_context=None):
        self.calls = []
        self.catalog_context = catalog_context or CATALOG_CONTEXT
        self.context_calls = 0

    def context(self):
        self.context_calls += 1
        return self.catalog_context

    def invoke(self, name, args):
        self.calls.append((name, args))
        return {'read': name}


class DualPromptLoaderTests(unittest.TestCase):
    def test_router_reuses_preview_ticket_ids_without_repeating_two_lists(self):
        adapter = ModelAdapter('live', model='fixture')
        routing = {'pending_query_results': [{'ticket_id': 'a'}], 'legal_actions': ['new', 'attach', 'group'],
                   'attach_candidate_ids': ['a'], 'group_candidate_ids': ['a']}
        with patch.object(adapter, 'request') as invoke:
            adapter.plan_cw_research(REQUEST, MESSAGE, routing, local_tool=None)
        data = invoke.call_args.args[1]
        self.assertNotIn('attach_candidate_ids', data)
        self.assertNotIn('group_candidate_ids', data)
        self.assertEqual(data['pending_query_results'], [{'ticket_id': 'a'}])
        self.assertEqual(routing['attach_candidate_ids'], ['a'])

    def test_cw_root_definitions_appear_only_once_without_mutating_frozen_snapshot(self):
        adapter = ModelAdapter('live', model='fixture')
        projection = dict(CATALOG_CONTEXT, root_objects=CATALOG_CONTEXT['object_index'][:1],
                          allowed_root_ids=['obj-cooling'])
        with patch.object(adapter, 'request') as invoke:
            adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, CatalogReadContext(projection))
        data = invoke.call_args.args[1]['catalog_context']
        self.assertNotIn('root_objects', data)
        self.assertEqual(data['allowed_root_ids'], ['obj-cooling'])
        self.assertEqual(data['object_index'], CATALOG_CONTEXT['object_index'])
        self.assertIn('root_objects', projection)

    def test_aw_loader_loads_only_aw_prompt(self):
        with patch.object(prompts, 'load_prompt', return_value='AW prompt') as load:
            self.assertEqual(prompts.aw_prompt(), 'AW prompt')
        load.assert_called_once_with('aw-prompt')

    def test_cw_loader_loads_only_cw_prompt(self):
        with patch.object(prompts, 'load_prompt', return_value='CW prompt') as load:
            self.assertEqual(prompts.cw_prompt(), 'CW prompt')
        load.assert_called_once_with('cw-prompt')


class ArticleModelTests(unittest.TestCase):
    def test_aw_sends_only_article_context_without_tools_at_worker_stage(self):
        adapter = ModelAdapter('live', model='fixture')
        returned = ModelResult({'decision': 'approve'}, 'live', 'fixture', '', 0)
        expected_context = {'ticket': AW_TICKET, 'message': MESSAGE, 'article_context': ARTICLE_CONTEXT}

        with patch.object(adapter, 'request', return_value=returned) as request:
            result = adapter.review_aw(AW_TICKET, MESSAGE, ARTICLE_CONTEXT)

        self.assertIs(result, returned)
        self.assertEqual(request.call_args.args, (prompts.aw_prompt(), expected_context))
        self.assertEqual(request.call_args.kwargs, {'tools': None, 'stage': 'worker', 'previous_result': None})

    def test_aw_offline_fixture_is_stable_and_passes_aw_validator(self):
        adapter = ModelAdapter('fake')
        first = adapter.review_aw(AW_TICKET, MESSAGE, ARTICLE_CONTEXT)
        second = adapter.review_aw(AW_TICKET, MESSAGE, ARTICLE_CONTEXT)

        self.assertEqual(first.payload, second.payload)
        self.assertEqual(dual_worker.validate_aw_output(first.payload, AW_TICKET, message=MESSAGE), first.payload)
        self.assertEqual(first.params, {'stage': 'worker'})

    def test_aw_resume_forwards_previous_result(self):
        adapter = ModelAdapter('live', model='fixture')
        previous = ModelResult({'draft': True}, 'live', 'fixture', '', 0)
        with patch.object(adapter, 'request', return_value=previous) as request:
            adapter.review_aw(AW_TICKET, MESSAGE, ARTICLE_CONTEXT, previous_result=previous)
        self.assertIs(request.call_args.kwargs['previous_result'], previous)

    def test_aw_rejects_a_valid_cw_ticket(self):
        adapter = ModelAdapter('live', model='fixture')
        with patch.object(adapter, 'request', return_value=ModelResult({}, 'live', 'fixture', '', 0)):
            with self.assertRaises(dual_worker.DualWorkerContractError):
                adapter.review_aw(CW_TICKET, MESSAGE, ARTICLE_CONTEXT)


class CatalogModelTests(unittest.TestCase):
    def test_cw_rejects_a_valid_aw_ticket(self):
        adapter = ModelAdapter('live', model='fixture')
        with patch.object(adapter, 'request', return_value=ModelResult({}, 'live', 'fixture', '', 0)):
            with self.assertRaises(dual_worker.DualWorkerContractError):
                adapter.review_cw(AW_TICKET, {}, MESSAGE, object())

    def test_cw_requires_an_invoke_capable_read_context(self):
        adapter = ModelAdapter('live', model='fixture')
        with self.assertRaises(dual_worker.DualWorkerContractError):
            adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, object())

    def test_cw_rejects_catalog_contents_changed_under_unchanged_metadata(self):
        adapter = ModelAdapter('live', model='fixture')
        index = [dict(row) for row in CATALOG_CONTEXT['object_index']]
        fingerprint = dual_worker.catalog_projection_fingerprint(index, CATALOG_CONTEXT['edges'])
        index[0]['scope_hint'] = 'changed without updating its fingerprint'
        projection = {**CATALOG_CONTEXT, 'object_index': index, 'catalog_fingerprint': fingerprint}
        ticket = {**CW_TICKET, 'catalog_fingerprint': fingerprint}
        returned = ModelResult({'decision': 'reject', 'reason': 'fixture'}, 'live', 'fixture', '', 0)

        with patch.object(adapter, 'request', return_value=returned):
            with self.assertRaises(dual_worker.DualWorkerContractError):
                adapter.review_cw(ticket, REQUEST, MESSAGE, CatalogReadContext(projection))

    def test_cw_rejects_edge_list_changed_under_unchanged_fingerprint(self):
        adapter = ModelAdapter('live', model='fixture')
        projection = {**CATALOG_CONTEXT, 'edges': []}
        returned = ModelResult({'decision': 'reject', 'reason': 'fixture'}, 'live', 'fixture', '', 0)

        with patch.object(adapter, 'request', return_value=returned):
            with self.assertRaises(dual_worker.DualWorkerContractError):
                adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, CatalogReadContext(projection))

    def test_cw_accepts_a_self_consistent_current_catalog_after_ticket_drift(self):
        adapter = ModelAdapter('live', model='fixture')
        ticket = {**CW_TICKET, 'catalog_fingerprint': 'older-ticket-fingerprint'}
        returned = ModelResult({'decision': 'reject', 'reason': 'fixture'}, 'live', 'fixture', '', 0)

        with patch.object(adapter, 'request', return_value=returned) as model_request:
            result = adapter.review_cw(ticket, REQUEST, MESSAGE, CatalogReadContext(CATALOG_CONTEXT))

        self.assertIs(result, returned)
        self.assertEqual(CATALOG_CONTEXT['catalog_fingerprint'],
                         model_request.call_args.args[1]['ticket']['catalog_fingerprint'])

    def test_cw_request_uses_only_cw_tools_and_the_invoker(self):
        adapter = ModelAdapter('live', model='fixture')
        catalog_context = CatalogReadContext(CATALOG_CONTEXT)
        returned = ModelResult({'decision': 'reject', 'reason': 'fixture'}, 'live', 'fixture', '', 0)
        expected_context = {'ticket': CW_TICKET, 'request': REQUEST,
                            'message': {'id': 'm1', 'title': 'CDU与歧管'},
                            'catalog_context': CATALOG_CONTEXT}

        with patch.object(adapter, 'request', return_value=returned) as model_request:
            result = adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, catalog_context)

        self.assertIs(result, returned)
        args, kwargs = model_request.call_args
        self.assertEqual(args, (prompts.cw_prompt(), expected_context))
        self.assertEqual(kwargs, {'tools': dual_cw_tools.CW_TOOL_DEFINITIONS,
                                  'local_tool': catalog_context.invoke, 'stage': 'worker',
                                  'previous_result': None, 'allow_continuation_tools': False})
        self.assertEqual([tool['function']['name'] for tool in kwargs['tools']],
                         ['get_parent_aw_detail', 'get_cw_ticket_evidence',
                          'get_cw_related_message_chain'])
        self.assertEqual(kwargs['local_tool']('get_cw_ticket_evidence', {'ticket_id': 'cw-1'}),
                         {'read': 'get_cw_ticket_evidence'})
        self.assertEqual(catalog_context.calls,
                         [('get_cw_ticket_evidence', {'ticket_id': 'cw-1'})])
        self.assertEqual(catalog_context.context_calls, 1)

    def test_cw_resume_forwards_previous_result_with_same_tool_set(self):
        adapter = ModelAdapter('live', model='fixture')
        previous = ModelResult({'draft': True}, 'live', 'fixture', '', 0)
        with patch.object(adapter, 'request', return_value=previous) as model_request:
            adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, CatalogReadContext(),
                              previous_result=previous)

        self.assertIs(model_request.call_args.kwargs['previous_result'], previous)
        self.assertTrue(model_request.call_args.kwargs['allow_continuation_tools'])
        self.assertEqual(model_request.call_args.kwargs['tools'], dual_cw_tools.CW_TOOL_DEFINITIONS)

    def test_cw_offline_fixture_is_stable_and_passes_cw_validator(self):
        adapter = ModelAdapter('fake')
        first = adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, CatalogReadContext())
        second = adapter.review_cw(CW_TICKET, REQUEST, MESSAGE, CatalogReadContext())

        self.assertEqual(first.payload, second.payload)
        self.assertEqual(dual_worker.validate_cw_output(first.payload, ticket=CW_TICKET), first.payload)
        self.assertEqual(first.params, {'stage': 'worker'})


if __name__ == '__main__':
    unittest.main()
