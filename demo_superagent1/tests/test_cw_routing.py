"""Exercise typed research routing without a network model."""
from contextlib import closing
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.flow import cw_routing
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.flow.dual_worker import TicketContext
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.routing import RouteError
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object


# ready-flash-03, sidecar attempt_finished sequence 85, request
# d5305ab1935a4926867ec99d3b4e4f06. HTTP 200 body and normalized response agree.
RECORDED_CW_ROUTE_TEXT = (
    '{"action":"group","ticket_id":"ticket_d18a1164039bc62c","reason":"候选工单与本请求均引用同一原文事件：'
    '美国FDA宣布注射用司美格鲁肽短缺结束，涉及Novo Nordisk的Ozempic与Wegovy注射剂并影响配制商执法时间表，'
    '共享事件定义、范围与法规状态研究；"}</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>'
)
MALFORMED_CW_ROUTE_TEXT = RECORDED_CW_ROUTE_TEXT[:-len(
    '</｜｜DSML｜｜ parameter>\n</｜｜DSML｜｜ invoke>\n</｜｜DSML｜｜ calls>'
)] + ' explanation'


def chat_response(content):
    return {'choices': [{'finish_reason': 'stop', 'index': 0,
                         'message': {'role': 'assistant', 'content': content}}],
            'model': 'deepseek-flash', 'usage': {'prompt_tokens': 1387, 'completion_tokens': 93}}


def chat_tool_response(name, arguments):
    response = chat_response(None)
    choice = response['choices'][0]
    choice['finish_reason'] = 'tool_calls'
    choice['message']['tool_calls'] = [{
        'id': 'tool-call', 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(arguments)},
    }]
    return response


def ticket(kind='TAGGER_CW', *, ticket_id='cw-new'):
    return TicketContext(
        ticket_id=ticket_id, ticket_type=kind, parent_ticket_id='aw-parent' if kind == 'AW_CHILD_CW' else None,
        message_id='m', path_id='path', catalog_snapshot_id='snapshot', catalog_fingerprint='fingerprint',
        context_policy='aw_path_only' if kind == 'TAGGER_AW' else 'cw_catalog_only',
        origin='aw' if kind == 'AW_CHILD_CW' else 'tagger', worker_role='AW' if kind == 'TAGGER_AW' else 'CW',
    )


class RecordingModel:
    def __init__(self, answer):
        self.answer = answer
        self.calls = []

    def plan_cw_research(self, request, message, routing, *, local_tool=None):
        self.calls.append((request, message, routing, local_tool))
        return ModelResult(self.answer, 'fake', 'fixture', 'CW router', 0)


class CWResearchRoutingTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))
        self.message = {'id': 'm', 'title': '冷板耐压测试', 'body': '冷板耐压测试，补充内容仅在正文中。'}
        self.request = {'operation': 'create', 'name': '耐压测试', 'quote': '耐压测试',
                        'message_id': 'm', 'path_id': 'path', 'source': 'm'}
        self.db.conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                             'VALUES(?,?,?,?,?,?,?,?)',
                             ('m', 'fixture', 'event', self.message['title'], self.message['body'], '{}', 'm', now()))
        self.db.conn.commit()

    def test_recorded_dsml_tail_routes_successfully_in_one_transport(self):
        target = 'ticket_d18a1164039bc62c'
        store = DualTicketStore(self.db)
        store.enqueue(ticket(ticket_id=target))
        store.enqueue(ticket())
        model = ModelAdapter('live')
        model._prepared_routes['router'] = ({'api': 'openai-chat', 'model': 'deepseek-flash',
                                             'reasoning_effort': 'none'}, 'https://fixture.invalid', 'fixture')
        with patch.object(model, '_request_once', return_value=(
                chat_response(RECORDED_CW_ROUTE_TEXT), None, None)) as transport:
            route = run_inline(cw_routing.route_cw_research(
                self.db, ticket(), self.request, self.message, model, candidates=store.cw_candidates('cw-new')))
        self.assertEqual(transport.call_count, 1)
        self.assertEqual((route['action'], route['ticket_id']), ('group', target))
        self.assertEqual(route['candidate_ticket_ids'], [target])
        cw_routing.validate_cw_route_record(self.db, ticket(), route)
        runs = self.db.all('SELECT * FROM model_runs ORDER BY rowid')
        self.assertEqual(len(runs), 1)
        self.assertEqual(route['model_run_ids'], [row['id'] for row in runs])
        self.assertEqual(route['model_run_id'], runs[0]['id'])
        self.assertIsNone(runs[0]['error'])
        response = json.loads(runs[0]['response_json'])
        self.assertEqual(response['raw']['choices'][0]['message']['content'], RECORDED_CW_ROUTE_TEXT)
        audits = [json.loads(row['output_json']) for row in self.db.all(
            "SELECT output_json FROM query_audit WHERE operation='cw_research_route' ORDER BY rowid")]
        self.assertEqual([row['model_run_id'] for row in audits], route['model_run_ids'])

    def replay_model(self, responses):
        model = ModelAdapter('live')
        model._prepared_routes['router'] = ({'api': 'openai-chat', 'model': 'deepseek-flash',
                                             'reasoning_effort': 'none'}, 'https://fixture.invalid', 'fixture')
        transport = self.enterContext(patch.object(model, '_request_once', side_effect=responses))
        return model, transport

    def test_json_repair_budget_stops_after_second_malformed_response(self):
        model, transport = self.replay_model([(chat_response(MALFORMED_CW_ROUTE_TEXT), None, None)] * 3)
        with self.assertRaisesRegex(RouteError, 'Extra data') as error:
            run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message, model))
        self.assertEqual(error.exception.kind, 'routing_request_error')
        self.assertEqual(transport.call_count, 2)
        runs = self.db.all('SELECT id,error,response_json FROM model_runs ORDER BY rowid')
        self.assertEqual(len(runs), 2)
        self.assertTrue(all('Extra data' in row['error'] for row in runs))
        self.assertEqual(json.loads(runs[-1]['response_json'])['repair']['original_model_run_id'], runs[0]['id'])
        audit = json.loads(self.db.one(
            "SELECT output_json FROM query_audit WHERE operation='cw_research_route' ORDER BY rowid DESC LIMIT 1"
        )['output_json'])
        self.assertEqual(audit['model_run_ids'], [row['id'] for row in runs])

    def test_repaired_json_cannot_expand_frozen_route_candidates_or_actions(self):
        target = 'ticket_d18a1164039bc62c'
        candidate = {**ticket(ticket_id=target).to_dict(), 'request': self.request}
        invalid = [
            {'action': 'group', 'ticket_id': 'outside'},
            {'action': 'attach', 'ticket_id': 'aw-parent'},
            {'action': 'new', 'ticket_id': target},
            {'action': 'inspect_detail', 'ticket_id': target},
            {'action': 'reuse', 'ticket_id': target},
            {'action': 'new', 'candidate_ticket_ids': ['outside']},
            {'action': 'new', 'parent_ticket_id': 'outside'},
        ]
        for payload in invalid:
            with self.subTest(payload=payload):
                model, transport = self.replay_model([
                    (chat_response(MALFORMED_CW_ROUTE_TEXT), None, None),
                    (chat_response(json.dumps(payload)), None, None),
                ])
                with self.assertRaises(RouteError) as error:
                    run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message,
                                                           model, candidates=[candidate]))
                self.assertEqual(error.exception.kind, 'routing_semantic')
                self.assertEqual(transport.call_count, 2)
                audit = json.loads(self.db.one(
                    "SELECT output_json FROM query_audit WHERE operation='cw_research_route' "
                    'ORDER BY rowid DESC LIMIT 1')['output_json'])
                self.assertEqual(audit['candidate_ticket_ids'], [target])
                self.assertEqual(len(audit['model_run_ids']), 2)

    def test_transport_failure_does_not_start_json_repair(self):
        model, transport = self.replay_model([(None, 'HTTP 503: exhausted', None)])
        with self.assertRaisesRegex(RouteError, 'HTTP 503'):
            run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message, model))
        self.assertEqual(transport.call_count, 1)
        self.assertEqual(len(self.db.all('SELECT id FROM model_runs')), 1)

    def test_both_cw_ticket_types_run_model_even_with_no_candidates(self):
        for kind in ('TAGGER_CW', 'AW_CHILD_CW'):
            with self.subTest(kind=kind):
                context = ticket(kind, ticket_id=kind)
                model = RecordingModel({'action': 'new', 'reason': '独立研究'})
                route = run_inline(cw_routing.route_cw_research(self.db, context, self.request, self.message, model))
                self.assertEqual(1, len(model.calls))
                self.assertEqual(['new'], model.calls[0][2]['legal_actions'])
                self.assertEqual('new', route['action'])
                self.assertIsNone(route['ticket_id'])
                self.assertEqual(context.parent_ticket_id, route['parent_ticket_id'])
                self.assertIsNotNone(self.db.one('SELECT id FROM model_runs WHERE id=?', (route['model_run_id'],)))
        outputs = [json.loads(row['output_json']) for row in
                   self.db.all("SELECT output_json FROM query_audit WHERE operation='cw_research_route'")]
        self.assertEqual(2, len(outputs))
        self.assertCountEqual(['TAGGER_CW', 'AW_CHILD_CW'], [row['ticket_type'] for row in outputs])
        self.assertTrue(all(row['candidate_ticket_ids'] == [] for row in outputs))

    def test_group_without_exact_match_can_select_either_cw_type_but_not_aw_or_legacy_chain(self):
        context = ticket('AW_CHILD_CW')
        candidates = [
            {**ticket('TAGGER_CW', ticket_id='cw-tagger').to_dict(),
             'request': {'name': '液冷质检', 'quote': '测试压力极限'}},
            {**ticket('AW_CHILD_CW', ticket_id='cw-child').to_dict(),
             'request': {'name': '板式换热器检验'}},
            {**ticket('TAGGER_AW', ticket_id='aw-parent').to_dict(), 'request': self.request},
            {'id': 'legacy-chain', 'type': 'tag_review', 'request': self.request},
        ]
        model = RecordingModel({'action': 'group', 'ticket_id': 'cw-child', 'reason': '可共享试验标准'})
        route = run_inline(cw_routing.route_cw_research(self.db, context, self.request, self.message, model,
                                                       candidates=candidates))
        self.assertEqual({'cw-tagger', 'cw-child'}, set(model.calls[0][2]['group_candidate_ids']))
        self.assertEqual('none', model.calls[0][2]['route_hint']['match'])
        self.assertEqual('cw-child', route['ticket_id'])
        self.assertEqual('aw-parent', route['parent_ticket_id'])
        self.assertEqual(['cw-tagger', 'cw-child'], route['candidate_ticket_ids'])
        self.assertNotIn('candidate_ticket_ids', model.calls[0][2])
        audit = self.db.one("SELECT output_json FROM query_audit WHERE operation='cw_research_route'")
        self.assertEqual(['cw-tagger', 'cw-child'], json.loads(audit['output_json'])['candidate_ticket_ids'])

    def test_rejects_disallowed_target_and_records_failed_decision(self):
        candidate = {**ticket('AW_CHILD_CW', ticket_id='cw-other').to_dict(), 'request': self.request}
        for bad_id in ('unknown', 'aw-parent', 'cw-new', ['cw-other']):
            with self.subTest(bad_id=bad_id):
                model = RecordingModel({'action': 'attach', 'ticket_id': bad_id})
                with self.assertRaisesRegex(RouteError, 'target ticket ID'):
                    run_inline(cw_routing.route_cw_research(self.db, ticket('AW_CHILD_CW'), self.request,
                                                            self.message, model, candidates=[candidate]))
                self.assertEqual(2, len(model.calls))
        outputs = [json.loads(row['output_json']) for row in
                   self.db.all("SELECT output_json FROM query_audit WHERE operation='cw_research_route'")]
        self.assertEqual(8, len(outputs))
        for row in outputs:
            self.assertIn('error', row)
            self.assertEqual({'/ticket_id'}, set(row['validation_feedback']))
            self.assertEqual(['cw-other'], row['candidate_ticket_ids'])
            self.assertIsNotNone(self.db.one('SELECT id FROM model_runs WHERE id=?', (row['model_run_id'],)))

    def test_model_may_not_supply_coordinator_candidate_metadata(self):
        model = RecordingModel({'action': 'new', 'candidate_ticket_ids': ['fake']})
        with self.assertRaisesRegex(RouteError, 'only action, ticket_id and reason'):
            run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message, model))

    def test_validate_record_rechecks_route_shortlist_and_current_persisted_target(self):
        store = DualTicketStore(self.db)
        for tid, kind in (('okay', 'TAGGER_CW'), ('not-listed', 'TAGGER_CW'), ('aw-parent', 'TAGGER_AW'),
                          ('cw-new', 'TAGGER_CW'), ('future', 'TAGGER_CW')):
            store.enqueue(ticket(kind, ticket_id=tid))
        current = store.get('cw-new')

        def route(action='attach', target='okay', shortlist=None, *, role='cw-research-route:TAGGER_CW:cw-new'):
            result = ModelResult({'action': action, 'ticket_id': target}, 'fake', 'fixture', 'fixture', 0)
            return {'source_ticket_id': 'cw-new', 'ticket_type': 'TAGGER_CW', 'parent_ticket_id': None,
                    'action': action, 'ticket_id': target, 'model_run_id': record_model(self.db, role, result),
                    'candidate_ticket_ids': ['okay'] if shortlist is None else shortlist}

        validate = cw_routing.validate_cw_route_record
        valid = route()
        validate(self.db, current, valid)
        validate(self.db, current, route('new', None, []))
        for invalid in (
            route(target='not-listed'),
            route(target='future', shortlist=['future']),
            route(target='aw-parent', shortlist=['aw-parent']),
            route(target='missing', shortlist=['missing']),
            route(action='new'),
            route(action='reuse'),
            route(role='cw-research-route:AW_CHILD_CW:cw-new'),
            {**valid, 'candidate_ticket_ids': 'okay'},
            {**valid, 'candidate_ticket_ids': ['okay', 'okay']},
            {key: value for key, value in valid.items() if key != 'candidate_ticket_ids'},
        ):
            with self.subTest(route=invalid), self.assertRaises(ValueError):
                validate(self.db, current, invalid)

        self.db.conn.execute("UPDATE dual_tickets SET state='FAILED' WHERE ticket_id='okay'")
        with self.assertRaisesRegex(ValueError, 'target'):
            validate(self.db, current, valid)

    def test_exact_alias_or_object_id_is_only_a_hint_even_if_unique(self):
        request = {**self.request, 'object_ref': 'object-one'}
        for alternative in ({'name': '热力测试', 'aliases': ['耐压测试']}, {'object_ref': 'object-one'}):
            with self.subTest(alternative=alternative):
                candidate = {**ticket(ticket_id='cw-existing').to_dict(), 'request': alternative}
                model = RecordingModel({'action': 'new', 'reason': '本条不同范围'})
                route = run_inline(cw_routing.route_cw_research(self.db, ticket(), request, self.message,
                                                               model, candidates=[candidate]))
                context = model.calls[0][2]
                self.assertEqual({'match': 'unique', 'candidate_ticket_ids': ['cw-existing']}, context['route_hint'])
                self.assertEqual('new', route['action'])

    def test_live_adapter_exposes_only_cw_router_tools_and_records_search_results(self):
        class LiveFixture(ModelAdapter):
            def request(self, prompt, context, tools=None, *, local_tool=None, stage=None):
                self.seen = (prompt, context, tools, stage)
                search = local_tool('search_cw_tickets', {'queries': ['耐压']})
                ids = [row['ticket_id'] for row in search['matches']['耐压']]
                return ModelResult({'action': 'group', 'ticket_id': ids[0]}, self.mode, 'fixture', prompt, 0)

        candidates = [
            {**ticket(ticket_id='ok').to_dict(), 'request': {'name': '电气件', 'quote': '耐压值', 'path_review': 'HIDDEN'},
             'continuation': {'secret': 'HIDDEN'}},
            {**ticket('TAGGER_AW', ticket_id='aw').to_dict(), 'request': {'name': '耐压 AW'}},
            {**ticket(ticket_id='failed').to_dict(), 'request': {'name': '耐压失败'}, 'state': 'failed'},
        ]
        model = LiveFixture('live')
        result = run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message, model,
                                                        candidates=candidates))
        prompt, call_context, tools, stage = model.seen
        self.assertEqual('ok', result['ticket_id'])
        self.assertEqual('router', stage)
        self.assertIn('CWResearchRouter', prompt)
        self.assertEqual(['search_cw_tickets', 'get_cw_ticket_evidence', 'lookup_cw_catalog_objects'],
                         [tool['function']['name'] for tool in tools])
        self.assertEqual({'id': 'm', 'title': '冷板耐压测试'}, call_context['message'])
        self.assertNotIn('HIDDEN', json.dumps(call_context))
        row = self.db.one("SELECT output_json FROM query_audit WHERE operation='search_cw_tickets'")
        self.assertEqual(['ok'], [match['ticket_id'] for match in json.loads(row['output_json'])['matches']['耐压']])

    def test_json_repair_can_read_current_source_on_demand_and_audits_it(self):
        model, transport = self.replay_model([
            (chat_response(MALFORMED_CW_ROUTE_TEXT), None, None),
            (chat_tool_response('get_cw_ticket_evidence', {'ticket_id': 'cw-new'}), None, None),
            (chat_response('{"action":"new","reason":"独立研究"}'), None, None),
        ])
        route = run_inline(cw_routing.route_cw_research(self.db, ticket(), self.request, self.message, model))

        self.assertEqual('new', route['action'])
        sent = [json.dumps(call.args[2], ensure_ascii=False) for call in transport.call_args_list]
        self.assertEqual(3, len(sent))
        self.assertNotIn(self.message['body'], sent[0])
        self.assertNotIn(self.message['body'], sent[1])
        self.assertIn(self.message['body'], sent[2])
        row = self.db.one("SELECT input_json,output_json FROM query_audit WHERE operation='get_cw_ticket_evidence'")
        self.assertEqual(route['model_run_id'], json.loads(row['input_json'])['model_run_id'])
        self.assertEqual(self.message['body'], json.loads(row['output_json'])['message']['body'])

    def test_router_lookup_is_lazy_read_only_and_does_not_expand_candidates(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        db = self.enterContext(closing(Database(Path(folder) / 'router.sqlite')))
        db.conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                        'VALUES(?,?,?,?,?,?,?,?)',
                        ('m', 'fixture', 'event', self.message['title'], self.message['body'], '{}', 'm', now()))
        db.conn.commit()
        with db.transaction() as conn:
            def add(name, alias, definition, scope):
                conn.execute('INSERT INTO tags(name,kind,aliases_json,one_liner,scope_hint,created_by,created_at) '
                             "VALUES (?,'object',?,?,?,'fixture',?)", (name, json.dumps([alias]), definition, scope, now()))
                return ensure_object(conn, name)

            other = add('A', 'other', 'Cool plate alternative', 'different purpose')
            exact = add('B', 'COOL PLATE', 'heat exchanger', 'liquid cooling')
        request = self.request
        outer = self

        class ToolModel(RecordingModel):
            def plan_cw_research(self, request, message, routing, *, local_tool=None):
                with ThreadPoolExecutor(max_workers=1) as pool:
                    def call(name, args):
                        return pool.submit(local_tool, name, args).result()

                    bad = call('get_cw_ticket_evidence', {'ticket_id': 'another-cw'})
                    outer.assertIn('error', bad)
                    outer.assertIn('error', call('lookup_cw_catalog_objects', {'query': 'cool', 'limit': True}))
                    first = call('lookup_cw_catalog_objects', {'query': 'cool plate', 'limit': 1})
                    outer.assertEqual([exact], [node['id'] for node in first['objects']])
                    outer.assertEqual(1, first['next_offset'])
                    second = call('lookup_cw_catalog_objects', {'query': 'cool plate', 'offset': first['next_offset']})
                    outer.assertEqual([other], [node['id'] for node in second['objects']])
                    outer.assertIsNone(second['next_offset'])
                    full = call('lookup_cw_catalog_objects', {'query': 'cool plate'})
                    outer.assertEqual([exact, other], [node['id'] for node in full['objects']])
                    scope = call('lookup_cw_catalog_objects', {'query': 'liquid cooling'})
                    outer.assertEqual([exact], [node['id'] for node in scope['objects']])
                    by_id = call('lookup_cw_catalog_objects', {'query': other})
                    outer.assertEqual([other], [node['id'] for node in by_id['objects']])
                return super().plan_cw_research(request, message, routing, local_tool=local_tool)

        candidate = {**ticket(ticket_id='another-cw').to_dict(), 'request': {'name': 'another'}}
        with patch.object(cw_routing, 'load_object_index', wraps=cw_routing.load_object_index) as index:
            steps = cw_routing.route_cw_research(db, ticket(), request, self.message,
                                                ToolModel({'action': 'group', 'ticket_id': exact}), candidates=[candidate])
            self.addCleanup(steps.close)
            call = next(steps)
            index.assert_not_called()
            result = call()
            self.assertEqual(1, index.call_count)
            self.assertEqual(0, db.one('SELECT count(*) FROM query_audit')[0])
            retry = steps.send(result)
            repeated = retry()
            self.assertEqual(1, index.call_count)
            with self.assertRaisesRegex(RouteError, 'target ticket ID'):
                steps.send(repeated)

        rows = self.db.all('SELECT * FROM query_audit')
        self.assertEqual([], rows)  # The independent file fixture owns the audit rows.
        rows = db.all('SELECT operation,input_json,output_json FROM query_audit ORDER BY rowid')
        operations = ['get_cw_ticket_evidence', *['lookup_cw_catalog_objects'] * 6, 'cw_research_route']
        self.assertEqual(operations * 2, [row['operation'] for row in rows])
        self.assertEqual(['another-cw'], json.loads(rows[-1]['output_json'])['candidate_ticket_ids'])
        self.assertEqual(2, db.one('SELECT count(*) FROM tags')[0])
        self.assertEqual(0, db.one('SELECT count(*) FROM object_edges')[0])


class TaggerPathDispatchTests(unittest.TestCase):
    def setUp(self):
        self.objects = [
            {'id': 'p', 'name': '冷板', 'aliases': ['冷却板'], 'assignable': True, 'parents': []},
            {'id': 'c', 'name': '耐压测试', 'assignable': True, 'parents': [], 'scope_hint': '通用耐压'},
        ]
        self.nodes = [{'object_id': 'p', 'name': '冷板'}, {'object_id': 'c', 'name': '耐压测试'}]

    def test_known_active_objects_are_aw_only_without_inferring_a_directory_edge(self):
        self.assertEqual('PATH_ONLY', cw_routing.classify_tagger_path({'path': {'nodes': self.nodes}}, self.objects))

    def test_tagged_unknown_or_conflicting_catalog_data_requires_cw_first(self):
        cases = [
            ({'nodes': [{'name': '新品'}]}, self.objects),
            ({'nodes': self.nodes}, [{**self.objects[0], 'assignable': False}, self.objects[1]]),
            ({'nodes': self.nodes}, [*self.objects, {'id': 'other', 'name': '其他', 'aliases': ['冷板'], 'assignable': True}]),
            ({'nodes': self.nodes}, [{**self.objects[0], 'parents': ['missing']}, self.objects[1]]),
            ({'nodes': self.nodes, 'catalog_requests': [{'operation': 'reparent'}]}, self.objects),
            ({'nodes': self.nodes, 'suggested_parent_ids': ['p']}, self.objects),
            ({'nodes': [self.nodes[0], {**self.nodes[1], 'scope_hint': '仅限冷板'}]}, self.objects),
        ]
        for path, objects in cases:
            with self.subTest(path=path, objects=objects):
                self.assertEqual('CATALOG_FIRST', cw_routing.classify_tagger_path(path, objects))

    def test_stale_catalog_snapshot_never_gets_code_direct_dispatch(self):
        with self.assertRaisesRegex(RouteError, 'snapshot') as error:
            cw_routing.classify_tagger_path({'nodes': self.nodes}, self.objects, expected_catalog_fingerprint='old',
                                            current_catalog_fingerprint='new')
        self.assertEqual('catalog_snapshot_stale', error.exception.kind)
