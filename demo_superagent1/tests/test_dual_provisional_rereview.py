"""Typed catalog re-review preserves CW provisional identity and read evidence."""
import unittest

from demo_superagent1.db import stable_id
from demo_superagent1.flow.cw_routing import route_cw_research
from demo_superagent1.flow.dual_cw_tools import CWReadTools
from demo_superagent1.flow.dual_scheduler import AW_QUEUE, CW_ROUTER_QUEUE, CW_WORKER_QUEUE
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests import test_dual_final_gate as gate_fixture


class ProvisionalRereviewTests(unittest.TestCase):
    def setUp(self):
        self.case = gate_fixture.FinalGateTests()
        self.addCleanup(self.case.doCleanups)
        self.case.setUp()

    def prepare(self, *, reader):
        case = self.case
        self.root = case.known('液冷设备')['object_id']
        self.ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        # An independent dependency sits between the producer and the consumer.
        # Its frozen tool context also advertises the producer; its verdict does not use it.
        names = ('CDU', '歧管', '冷板')
        nodes = [{'name': name, 'quote': name} for name in names]
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': pos, 'action': 'new', 'source': 'm', 'quote': name,
             'ref': 'new:' + stable_id('ref', 'm', 'p', pos), 'reason': '目录工单确认'}
            for pos, name in enumerate(names[:-1])
        ]}

        def output(request):
            if request['name'] == '冷板':
                return {'decision': 'reuse_provisional', 'target_ref': self.ref,
                        'reason': '夹具中为同一对象的另一称谓'}
            create = case.create(request)
            if request['name'] == reader:
                create.update(used_root_ids=[self.root], edge_decisions=[])
            return create

        case.prepare_catalog(nodes, aw, output)
        dependencies = self.dependencies()
        self.assertEqual([d['request']['name'] for d in dependencies], list(names))
        summaries = [d['result']['catalog_context'].get('provisional_creates') for d in dependencies]
        self.assertEqual([row['object_ref'] for row in summaries[1]], [self.ref])
        self.assertEqual(summaries[2][0]['object_ref'], self.ref)
        return dependencies

    def dependencies(self):
        return self.case.store.catalog_dependencies(self.case.tid)

    def drift_root(self):
        case = self.case
        with case.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='变更后的目录范围' WHERE name='液冷设备'")
        self.assertTrue(case.store.requeue_catalog_drift(case.tid, case.token))
        self.assertEqual(case.store.get(case.tid)['state'], 'WAITING_CATALOG')
        self.assertEqual(case.db.one('SELECT attempts FROM dual_catalog_rereviews')[0], 1)

    def finish_retry(self, initial, *, output=None):
        case = self.case
        ticket_id = initial['ticket_id']
        claim = case.store.claim(ticket_id, CW_ROUTER_QUEUE)
        self.assertIsNotNone(claim)

        class Router:
            def plan_cw_research(self, request, message, routing, *, local_tool=None):
                return ModelResult({'action': 'new', 'reason': '目录范围变化后独立核验'},
                                   'fixture', 'fixture', 'router', 0)

        route = run_inline(route_cw_research(case.db, claim, claim['request'], case.message, Router(),
                                             candidates=case.store.cw_candidates(ticket_id)))
        self.assertTrue(case.store.finish_route(ticket_id, claim['claim_token'], route))
        worker = case.store.claim(ticket_id, CW_WORKER_QUEUE)
        self.assertIsNotNone(worker)
        context = CWReadTools(case.db, current_ticket_id=ticket_id, audit=lambda *args: None).context()
        envelope = dict(initial['result'], catalog_fingerprint=worker['catalog_fingerprint'],
                        catalog_context=context)
        if output is not None:
            envelope['cw_output'] = output
        self.assertTrue(case.store.finish_cw(ticket_id, worker['claim_token'], envelope))
        return context

    def commit_retries(self):
        case = self.case
        resumed = case.store.claim(case.tid, AW_QUEUE)
        self.assertEqual(resumed['claim_from'], 'RESUME_AW')
        self.assertTrue(case.store.finish_aw(case.tid, resumed['claim_token'], case.aw))
        gate = case.store.claim(case.tid, AW_QUEUE)
        case.token, case.fp = gate['claim_token'], gate['catalog_fingerprint']
        case.cw = [d['result'] for d in self.dependencies()]
        case.commit()
        self.assertEqual(case.store.get(case.tid)['state'], 'COMMITTED')
        self.assertEqual([node['quote'] for node in load_paths(case.db, 'm')[0]['nodes']], ['歧管', '冷板'])

    def test_unaffected_producer_and_consumer_keep_original_frozen_evidence(self):
        producer, independent, consumer = self.prepare(reader='歧管')
        self.drift_root()
        current_producer, current_independent, current_consumer = self.dependencies()
        self.assertEqual(current_independent['state'], 'READY')
        for old, current in ((producer, current_producer), (consumer, current_consumer)):
            self.assertEqual(current['state'], 'PROVISIONAL_SNAPSHOT')
            self.assertEqual(current['result'], old['result'])
            self.assertEqual(current['route'], old['route'])
        self.finish_retry(independent)
        self.commit_retries()

    def test_affected_producer_requeues_only_its_explicit_consumer(self):
        producer, independent, consumer = self.prepare(reader='CDU')
        self.drift_root()
        current = self.dependencies()
        self.assertEqual([d['ticket_id'] for d in current],
                         [producer['ticket_id'], independent['ticket_id'], consumer['ticket_id']])
        self.assertEqual([d['state'] for d in current], ['READY', 'PROVISIONAL_SNAPSHOT', 'READY'])
        self.assertEqual(current[1]['result'], independent['result'])
        self.assertIsNone(self.case.store.claim(consumer['ticket_id'], CW_ROUTER_QUEUE))
        revised = dict(producer['result']['cw_output'], scope_hint='重新审阅后的对象边界')
        self.finish_retry(producer, output=revised)
        context = self.finish_retry(consumer)
        observed = next(row for row in context['provisional_creates'] if row['object_ref'] == self.ref)
        self.assertEqual(observed['scope_hint'], revised['scope_hint'])
        self.commit_retries()

    def test_producer_name_conflict_retries_consumer_without_false_conflict_feedback(self):
        producer, independent, consumer = self.prepare(reader='歧管')
        case = self.case
        case.known('已存在目录对象')
        with case.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?', ('["CDU"]', '已存在目录对象'))
        self.assertTrue(case.store.requeue_catalog_name_conflict(case.tid, case.token))
        current_producer, current_independent, current_consumer = self.dependencies()
        self.assertEqual([d['state'] for d in (current_producer, current_independent, current_consumer)],
                         ['READY', 'PROVISIONAL_SNAPSHOT', 'READY'])
        feedback = current_producer['continuation']['catalog_conflict_rebase']
        self.assertEqual(feedback['previous_output'], producer['result']['cw_output'])
        self.assertEqual(feedback['sibling_outputs'], [
            {'ticket_id': independent['ticket_id'], 'cw_output': independent['result']['cw_output']}])
        self.assertNotIn('catalog_conflict_rebase', current_consumer.get('continuation') or {})
        revised = dict(producer['result']['cw_output'], name='冷却液分配单元')
        self.finish_retry(producer, output=revised)
        context = self.finish_retry(consumer)
        self.assertEqual(next(row['name'] for row in context['provisional_creates']
                              if row['object_ref'] == self.ref), revised['name'])
        self.commit_retries()
