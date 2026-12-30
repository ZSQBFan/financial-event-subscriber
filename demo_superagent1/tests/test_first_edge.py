"""Final Gate regressions for an AW child that reviews a reused object's edge."""
import unittest

from demo_superagent1.db import stable_id
from demo_superagent1.flow.cw_routing import route_cw_research
from demo_superagent1.flow.dual_cw_tools import CWReadTools
from demo_superagent1.flow.dual_final_gate import dual_catalog_fingerprint
from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.flow.dual_scheduler import AW_QUEUE, CW_ROUTER_QUEUE, CW_WORKER_QUEUE
from demo_superagent1.flow.dual_worker import catalog_request_fingerprint, validate_ticket_context
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelResult
from demo_superagent1.objects import load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.tests import test_dual_final_gate as gate_fixture


class _NewResearchRouter:
    def plan_cw_research(self, request, message, routing, *, local_tool=None):
        return ModelResult({'action': 'new', 'reason': '独立目录核验'}, 'fixture', 'fixture', 'router', 0)


class FirstEdgeTests(unittest.TestCase):
    def _prepare(self, *, variant=None):
        fixture = gate_fixture.FinalGateTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        product = fixture.known('歧管', '冷却液分配及耐压测试')['object_id']
        company = fixture.known('液冷设备', '包含歧管等分液组件')['object_id']
        path = {'path_id': 'p', 'why': '原文所述歧管测试',
                'nodes': [{'name': '歧管耐压测试', 'quote': '耐压测试'}]}
        fixture.fp = dual_catalog_fingerprint(fixture.db)
        work, = build_typed_path_work(fixture.message, {'paths': [path]}, load_object_index(fixture.db),
                                      's', fixture.fp)['paths']
        root, = work['cw']
        # Keep the immutable evidence path exactly as it appeared at intake.
        fixture.evidence = [{'message_id': 'm', 'message': fixture.message, 'quote': '耐压测试',
                             'candidate': {'path': path}}]
        fixture.tid = work['aw'].ticket_id
        fixture.aw = {'decision': 'approve'}
        fixture.cw = []
        store = fixture.store

        def finish_cw(context, output):
            ticket = store.get(context.ticket_id)
            router = store.claim(context.ticket_id, CW_ROUTER_QUEUE)
            route = run_inline(route_cw_research(fixture.db, ticket, ticket['request'], fixture.message,
                                                  _NewResearchRouter(), candidates=[]))
            self.assertTrue(store.finish_route(context.ticket_id, router['claim_token'], route))
            claim = store.claim(context.ticket_id, CW_WORKER_QUEUE)
            envelope = {'cw_output': output, 'catalog_snapshot_id': 'provisional',
                        'catalog_context': CWReadTools(fixture.db, current_ticket_id=context.ticket_id,
                                                      audit=lambda *args: None).context()}
            self.assertTrue(store.finish_cw(context.ticket_id, claim['claim_token'], envelope))
            fixture.cw.append(envelope)

        store.enqueue_catalog_first(work['aw'], root['context'], root['request'], root['request_fingerprint'],
                                    continuation={'path': path})
        ref = root['request']['object_ref']
        reuse = {'decision': 'reuse', 'object_id': product, 'object_ref': ref, 'reason': '同一正式对象'}
        add = {'child_id': product, 'parent_id': company, 'action': 'add', 'relation': 'composition',
               'reason': '父级范围覆盖该分液组件'}
        create = dict(fixture.create(root['request']), edge_decisions=[])
        finish_cw(root['context'], create if variant == 'duplicate-create' else dict(reuse, edge_decisions=[add]))
        aw = store.claim(fixture.tid, AW_QUEUE)
        request = {key: root['request'][key] for key in ('message_id', 'source', 'path_id', 'quote', 'object_ref')}
        request.update(operation='add_parent', parent_ref=product, reason='追加审核父边')
        reject = {'child_id': product, 'parent_id': product, 'action': 'reject', 'reason': '自指边'}
        output = dict(reuse, edge_decisions=[reject])
        if variant == 'wrong-target':
            output = dict(reuse, object_id=company, edge_decisions=[dict(reject, child_id=company)])
        elif variant == 'different-quote':
            request['quote'] = '歧管'
        elif variant == 'conflicting-edge':
            request['parent_ref'] = company
            output['edge_decisions'] = [dict(reject, parent_id=company, reason='并非包含关系')]
        elif variant == 'duplicate-create':
            output = dict(create, edge_decisions=[dict(reject, child_id=ref, reason='并非包含关系')])
        child = validate_ticket_context(dict(root['context'].to_dict(), ticket_type='AW_CHILD_CW',
                                             parent_ticket_id=fixture.tid, origin='aw',
                                             ticket_id=stable_id('cw-child', fixture.tid, ref)))
        self.assertTrue(store.park_aw(fixture.tid, aw['claim_token'],
                                     [(child, request, catalog_request_fingerprint(request))], {'path': path}))
        finish_cw(child, output)
        resumed = store.claim(fixture.tid, AW_QUEUE)
        self.assertTrue(store.finish_aw(fixture.tid, resumed['claim_token'], fixture.aw))
        fixture.token = store.claim(fixture.tid, AW_QUEUE)['claim_token']
        return fixture, product, company, (add, reject)

    def test_same_binding_keeps_original_edge_and_child_reject_in_the_commit(self):
        fixture, product, company, (add, reject) = self._prepare()

        result = fixture.commit()

        saved = fixture.store.get(fixture.tid)
        self.assertEqual('COMMITTED', saved['state'])
        self.assertEqual([[add], [reject]], [row['edge_decisions'] for row in saved['result']['cw_outputs']])
        self.assertEqual([(product, company, result['decision_id'])],
                         [tuple(row) for row in fixture.db.all('SELECT * FROM object_edges')])
        self.assertEqual([product], [node['object_id'] for node in load_paths(fixture.db, 'm')[0]['nodes']])
        self.assertEqual(2, fixture.db.one('SELECT count(*) FROM object_nodes')[0])

    def test_different_binding_or_quote_rolls_back_the_gate(self):
        for variant in ('wrong-target', 'different-quote'):
            with self.subTest(variant=variant):
                fixture, *_ = self._prepare(variant=variant)
                fixture.assert_unchanged('conflicting CW definition')

    def test_contradictory_edge_disposition_rolls_back_the_gate(self):
        fixture, *_ = self._prepare(variant='conflicting-edge')
        fixture.assert_unchanged('conflicting CW edge decisions')

    def test_child_cannot_create_a_second_object_definition(self):
        fixture, *_ = self._prepare(variant='duplicate-create')
        fixture.assert_unchanged('conflicting CW definition')
