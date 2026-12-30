"""CW evidence tools exercise the persisted typed queue, never the legacy chain."""
import json
import unittest

from demo_superagent1.db import Database, now
from demo_superagent1.flow import dual_cw_tools as tools
from demo_superagent1.flow.dual_final_gate import dual_catalog_fingerprint
from demo_superagent1.flow.dual_worker import catalog_projection_fingerprint
from demo_superagent1.flow.cw_routing import route_cw_research
from demo_superagent1.flow.dual_scheduler import AW_QUEUE, CW_ROUTER_QUEUE, DualTicketStore
from demo_superagent1.flow.dual_worker import (AW_CONTEXT_POLICY, CW_CONTEXT_POLICY,
                                              TicketContext, catalog_request_fingerprint)
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelResult
from demo_superagent1.objects import ensure_object


class CWToolsTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.store = DualTicketStore(self.db)
        self.make_message('m1')

    def make_message(self, mid):
        self.db.conn.execute('INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)',
                             (mid, 'news', 'article', 'Cooling system', '冷板与耐压测试独立覆盖。', '{}',
                              'hash-' + mid, 'pending', 1, now()))
        self.db.conn.commit()

    def context(self, tid, mid='m1', kind='TAGGER_CW', parent=None, path_id='p1'):
        aw = kind == 'TAGGER_AW'
        return TicketContext(tid, kind, parent, mid, path_id, 'snapshot', 'fingerprint',
                             AW_CONTEXT_POLICY if aw else CW_CONTEXT_POLICY,
                             'aw' if parent else 'tagger', 'AW' if aw else 'CW')

    def request(self, mid='m1', **extra):
        return {'operation': 'create', 'object_ref': 'new:0', 'name': '冷板',
                'message_id': mid, 'path_id': 'p1', 'source': mid, 'quote': '冷板',
                'reason': '正文明确提及', **extra}

    def enqueue_cw(self, tid, mid='m1', request=None):
        request = request or self.request(mid)
        self.store.enqueue(self.context(tid, mid), request=request)

    def parked_child(self, parent='aw', child='cw'):
        self.store.enqueue(self.context(parent, kind='TAGGER_AW'), request={'private_article_paths': ['hidden']})
        claimed = self.store.claim(parent, AW_QUEUE)
        req = self.request()
        self.store.park_aw(parent, claimed['claim_token'],
                           [(self.context(child, kind='AW_CHILD_CW', parent=parent), req,
                             catalog_request_fingerprint(req))],
                           {'checkpoint': {'message_assessments': ['hidden'], 'secret': 'not for CW'}})
        return req

    def read_audits(self):
        return [dict(row) for row in self.db.all('SELECT * FROM query_audit ORDER BY rowid')]

    def test_bound_parent_projection_contains_only_linked_request(self):
        request = self.parked_child()
        reader = tools.CWReadTools(self.db, current_ticket_id='cw')
        result = reader.get_parent_aw_detail('aw', 'cw')
        self.assertEqual(result, {'parent_ticket_id': 'aw', 'child_ticket_id': 'cw',
                                  'message_id': 'm1', 'path_id': 'p1', 'catalog_request': request})
        audit, = self.read_audits()
        self.assertEqual(audit['operation'], 'get_parent_aw_detail')
        self.assertEqual(audit['message_id'], 'm1')
        self.assertEqual(json.loads(audit['output_json']), result)

    def test_evidence_returns_continuous_request_quote_from_original_message(self):
        self.enqueue_cw('cw')
        reader = tools.CWReadTools(self.db, current_ticket_id='cw')
        result = reader.get_cw_ticket_evidence('cw')
        self.assertEqual(result, {'ticket_id': 'cw', 'ticket_type': 'TAGGER_CW',
                                  'message': {'id': 'm1', 'title': 'Cooling system',
                                              'body': '冷板与耐压测试独立覆盖。', 'origin': 'news'},
                                  'path_id': 'p1', 'source': 'm1', 'quote': '冷板'})
        audit, = self.read_audits()
        self.assertEqual(audit['operation'], 'get_cw_ticket_evidence')
        self.assertEqual(json.loads(audit['output_json']), result)

    def route(self, source, action, target, *, run_role=None, error=None):
        claimed = self.store.claim(source, CW_ROUTER_QUEUE)
        run_id = record_model(self.db, run_role or f"cw-research-route:{claimed['ticket_type']}:{source}",
                              ModelResult({'action': action, 'ticket_id': target}, 'fake', 'fixture',
                                          'fixture', 0, error=error))
        route = {
            'source_ticket_id': source, 'parent_ticket_id': claimed['parent_ticket_id'],
            'ticket_type': claimed['ticket_type'], 'action': action, 'ticket_id': target,
            'model_run_id': run_id,
            'candidate_ticket_ids': [row['ticket_id'] for row in self.store.cw_candidates(source)],
        }
        self.assertTrue(self.store.finish_route(source, claimed['claim_token'], route))
        return route

    def replace_route(self, source, route):
        self.db.conn.execute('UPDATE dual_tickets SET route_json=? WHERE ticket_id=?', (json.dumps(route), source))
        self.db.conn.commit()

    def test_related_chain_traverses_only_persisted_cw_research_relations(self):
        self.parked_child(child='child')
        self.route('child', 'new', None)
        for tid in ('cw2', 'cw3', 'unrelated', 'spoof'):
            self.make_message(tid)
            self.enqueue_cw(tid, tid)
        self.route('cw2', 'group', 'child')
        self.route('cw3', 'attach', 'cw2')
        self.route('unrelated', 'new', None)
        self.route('spoof', 'attach', 'child')
        # Simulate legacy/corrupt persistence; a route pointing to AW isn't CW evidence.
        spoof = self.store.get('spoof')['route']
        self.replace_route('spoof', {**spoof, 'ticket_id': 'aw'})
        reader = tools.CWReadTools(self.db, current_ticket_id='cw3')
        result = reader.get_cw_related_message_chain('cw2', depth=2, limit=10)
        self.assertEqual([(row['ticket_id'], row['depth']) for row in result['tickets']],
                         [('cw2', 0), ('child', 1), ('cw3', 1)])
        self.assertEqual({(rel['source_ticket_id'], rel['action'], rel['ticket_id']) for rel in result['relations']},
                         {('cw2', 'group', 'child'), ('cw3', 'attach', 'cw2')})
        self.assertFalse(result['truncated'])
        self.assertEqual(reader.get_cw_ticket_evidence('child')['quote'], '冷板')
        self.assertIn('error', reader.get_cw_ticket_evidence('spoof'))
        audit = self.read_audits()[0]
        self.assertEqual(audit['operation'], 'get_cw_related_message_chain')
        self.assertEqual(json.loads(audit['output_json']), result)

    def test_callable_and_definitions_on_read_only_snapshot_use_deferred_audit(self):
        self.enqueue_cw('cw')
        self.assertCountEqual([entry['function']['name'] for entry in tools.CW_TOOL_DEFINITIONS],
                              ['get_parent_aw_detail', 'get_cw_ticket_evidence', 'get_cw_related_message_chain'])
        entries = []
        with Database.review_reader(self.db.path, self.db.conn.serialize()) as db:
            reader = tools.CWReadTools(db, current_ticket_id='cw', audit=lambda *entry: entries.append(entry))
            self.assertEqual(reader('get_cw_ticket_evidence', {'ticket_id': 'cw'})['quote'], '冷板')
            self.assertIn('error', reader.invoke('get_cw_ticket_evidence', {'ticket_id': 'cw', 'extra': 'bad'}))
            self.assertIn('error', reader('get_tag_review_ticket_detail', {'ticket_id': 'cw'}))
        self.assertEqual([entry[1] for entry in entries], ['get_cw_ticket_evidence',
                                                           'get_cw_ticket_evidence', 'cw_tool_invalid'])
        self.assertEqual(self.read_audits(), [])

    def test_context_projects_formal_catalog_from_frozen_reader(self):
        self.enqueue_cw('cw')
        with self.db.transaction() as conn:
            def add(name, alias, definition, scope):
                conn.execute('''INSERT INTO tags (name,kind,aliases_json,one_liner,scope_hint,created_by,created_at)
                    VALUES (?,'object',?,?,?,'fixture',?)''', (name, json.dumps([alias]), definition, scope, now()))
                return ensure_object(conn, name)

            parent = add('冷却系统', '冷却', '散热设施', '排除耐压测试')
            child = add('冷板', '板', '换热部件', '液冷用')
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (child, parent, 'fixture'))
        original = self.db.conn.serialize()
        self.db.conn.execute("UPDATE tags SET scope_hint='排除歧管' WHERE name='冷却系统'")
        self.db.conn.commit()
        changed = self.db.conn.serialize()

        views = []
        for image in (original, changed):
            with Database.review_reader(self.db.path, image) as db:
                reader = tools.CWReadTools(db, current_ticket_id='cw', audit=lambda *_: None)
                views.append(reader.context())
        before, after = views
        self.assertEqual(before['snapshot_id'], 'snapshot')
        self.assertEqual(before['catalog_fingerprint'],
                         catalog_projection_fingerprint(before['object_index'], before['edges']))
        self.assertEqual(after['catalog_fingerprint'],
                         catalog_projection_fingerprint(after['object_index'], after['edges']))
        self.assertNotEqual(before['catalog_fingerprint'], after['catalog_fingerprint'])
        self.assertEqual(before['edges'], [{'child_id': child, 'parent_id': parent}])
        nodes = {node['id']: node for node in before['object_index']}
        self.assertEqual(nodes[parent]['aliases'], ['冷却'])
        self.assertEqual(nodes[parent]['one_liner'], '散热设施')
        self.assertEqual(nodes[parent]['scope_hint'], '排除耐压测试')
        self.assertEqual(nodes[child]['parents'], [parent])
        self.assertEqual(next(node for node in after['object_index'] if node['id'] == parent)['scope_hint'], '排除歧管')
        self.assertNotEqual(before, after)
        json.dumps(before)

    def test_context_fingerprint_is_recomputed_from_the_returned_catalog(self):
        self.enqueue_cw('cw')
        reader = tools.CWReadTools(self.db, current_ticket_id='cw', audit=lambda *_: None)
        before = reader.context()
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO tags (name,kind,aliases_json,one_liner,scope_hint,created_by,created_at)
                VALUES ('Added after enqueue','object','["added alias"]','definition','scope','fixture',?)''', (now(),))
            ensure_object(conn, 'Added after enqueue')
        after = reader.context()

        self.assertNotEqual(before['object_index'], after['object_index'])
        self.assertEqual(dual_catalog_fingerprint(self.db), after['catalog_fingerprint'])

    def test_unrelated_or_incoming_only_cw_cannot_be_an_evidence_or_chain_root(self):
        for tid in ('current', 'incoming', 'unrelated'):
            self.enqueue_cw(tid)
        self.route('current', 'new', None)
        self.route('incoming', 'attach', 'current')
        reader = tools.CWReadTools(self.db, current_ticket_id='current')
        for tid in ('incoming', 'unrelated'):
            self.assertIn('error', reader.get_cw_ticket_evidence(tid))
            self.assertIn('error', reader.get_cw_related_message_chain(tid))
        self.assertEqual([row['ticket_id'] for row in reader.get_cw_related_message_chain('current')['tickets']],
                         ['current'])

    def test_route_requires_matching_successful_model_run_and_exact_ticket_identity(self):
        self.enqueue_cw('target')
        self.enqueue_cw('alternate')
        self.parked_child(parent='aw', child='current')
        route = self.route('current', 'attach', 'target')
        alternate = self.route('alternate', 'group', 'target')
        wrong_type_run = record_model(self.db, 'cw-research-route:TAGGER_CW:current',
                                      ModelResult({'action': 'attach', 'ticket_id': 'target'},
                                                  'fake', 'fixture', 'fixture', 0))
        failed_run = record_model(self.db, 'cw-research-route:AW_CHILD_CW:current',
                                  ModelResult({'action': 'attach', 'ticket_id': 'target'},
                                              'fake', 'fixture', 'fixture', 1, error='route failure'))
        for altered in (
            {**route, 'model_run_id': 'missing'},
            {**route, 'model_run_id': alternate['model_run_id']},
            {**route, 'model_run_id': wrong_type_run},
            {**route, 'model_run_id': failed_run},
            {**route, 'source_ticket_id': 'alternate'},
            {**route, 'parent_ticket_id': None},
            {**route, 'ticket_type': 'TAGGER_CW'},
            {key: value for key, value in route.items() if key != 'source_ticket_id'},
            {key: value for key, value in route.items() if key != 'parent_ticket_id'},
            {**route, 'candidate_ticket_ids': ['alternate']},
            {key: value for key, value in route.items() if key != 'candidate_ticket_ids'},
            {**route, 'action': 'group'},
            {**route, 'ticket_id': 'alternate'},
        ):
            with self.subTest(route=altered):
                self.replace_route('current', altered)
                reader = tools.CWReadTools(self.db, current_ticket_id='current')
                self.assertIn('error', reader.get_cw_ticket_evidence('target'))
                self.assertIn('error', reader.get_cw_ticket_evidence('alternate'))
                self.assertIn('error', reader.get_cw_related_message_chain('target'))
                self.assertEqual(reader.get_cw_related_message_chain('current')['relations'], [])
        self.replace_route('current', route)
        reader = tools.CWReadTools(self.db, current_ticket_id='current')
        self.assertEqual(reader.get_cw_ticket_evidence('target')['ticket_id'], 'target')
        self.assertEqual(reader.get_cw_ticket_evidence('alternate')['ticket_id'], 'alternate')

    def test_router_output_spans_store_and_frozen_worker_reader(self):
        class Model:
            def plan_cw_research(self, request, message, routing, *, local_tool):
                return ModelResult({'action': 'group', 'ticket_id': 'target'}, 'fake', 'fixture', 'router', 0)

        self.enqueue_cw('target')
        self.enqueue_cw('current')
        claimed = self.store.claim('current', CW_ROUTER_QUEUE)
        message = dict(self.db.one("SELECT * FROM messages WHERE id='m1'"))
        route = run_inline(route_cw_research(self.db, claimed, claimed['request'], message, Model(),
                                            candidates=self.store.cw_candidates('current')))
        self.assertTrue(self.store.finish_route('current', claimed['claim_token'], route))
        with Database.review_reader(self.db.path, self.db.conn.serialize()) as db:
            reader = tools.CWReadTools(db, current_ticket_id='current', audit=lambda *_: None)
            self.assertEqual(reader.get_cw_ticket_evidence('target')['quote'], '冷板')
            self.assertEqual(reader.get_cw_related_message_chain('current')['relations'], [{
                'source_ticket_id': 'current', 'action': 'group', 'ticket_id': 'target',
                'model_run_id': route['model_run_id'],
            }])

    def test_parent_binding_rejects_other_aw_or_other_child(self):
        self.parked_child()
        self.store.enqueue(self.context('other', kind='TAGGER_AW'))
        self.enqueue_cw('direct')
        reader = tools.CWReadTools(self.db, current_ticket_id='cw')
        self.assertIn('error', reader.get_parent_aw_detail('other', 'cw'))
        self.assertIn('error', reader.get_parent_aw_detail('aw', 'direct'))
        other = tools.CWReadTools(self.db, current_ticket_id='direct')
        self.assertIn('error', other.get_parent_aw_detail('aw', 'direct'))
        self.assertEqual(len(self.read_audits()), 3)

    def test_parent_detail_never_projects_invalid_child_quote(self):
        req = self.parked_child()
        self.db.conn.execute("UPDATE dual_tickets SET request_json=? WHERE ticket_id='cw'",
                             (json.dumps({**req, 'quote': '原文不存在'}),))
        self.db.conn.commit()
        reader = tools.CWReadTools(self.db, current_ticket_id='cw')
        self.assertIn('error', reader.get_parent_aw_detail('aw', 'cw'))
        audit, = self.read_audits()
        self.assertIn('error', json.loads(audit['output_json']))

    def test_evidence_rejects_aw_cross_message_path_and_discontinuous_quote(self):
        self.parked_child()
        for tid, req in (
                ('wrong-source', self.request(source='m2')),
                ('wrong-path', self.request(path_id='p2')),
                ('wrong-message', self.request(message_id='m2')),
                ('gap', self.request(quote='冷板独立覆盖'))):
            self.enqueue_cw(tid, request=req)
        for tid in ['aw', 'missing', 'wrong-source', 'wrong-path', 'wrong-message', 'gap']:
            with self.subTest(tid=tid):
                reader = tools.CWReadTools(self.db, current_ticket_id=tid if tid not in ('missing', 'aw') else 'cw')
                self.assertIn('error', reader.get_cw_ticket_evidence(tid))
        self.assertEqual(len(self.read_audits()), 6)

    def test_chain_honors_depth_limit_and_rejects_non_cw_root(self):
        self.parked_child()
        self.enqueue_cw('second')
        self.enqueue_cw('third')
        self.route('cw', 'new', None)
        self.route('second', 'attach', 'cw')
        self.route('third', 'group', 'second')
        reader = tools.CWReadTools(self.db, current_ticket_id='third')
        for depth, limit, expected in [(0, 10, ['cw']), (1, 10, ['cw', 'second']),
                                       (5, 1, ['cw'])]:
            result = reader.get_cw_related_message_chain('cw', depth=depth, limit=limit)
            self.assertEqual([r['ticket_id'] for r in result['tickets']], expected)
            self.assertTrue(result['truncated'])
        for depth, limit in [(6, 10), (1, 51), (True, 5), (1, 0), (-1, 10)]:
            self.assertIn('error', reader.get_cw_related_message_chain('cw', depth, limit))
        self.assertIn('error', reader.get_cw_related_message_chain('aw'))
        self.assertEqual(len(self.read_audits()), 9)

    def test_chain_ignores_unproven_route_without_crossing_a_bad_evidence_bridge(self):
        for tid in ('root', 'bad', 'downstream', 'unproven'):
            self.enqueue_cw(tid, request=self.request(quote='虚构内容') if tid == 'bad' else None)
        self.route('root', 'new', None)
        self.route('bad', 'attach', 'root')
        self.route('downstream', 'group', 'bad')
        unproven = self.route('unproven', 'attach', 'root')
        self.replace_route('unproven', {**unproven, 'source_ticket_id': 'another-ticket'})
        reader = tools.CWReadTools(self.db, current_ticket_id='downstream')
        self.assertIn('error', reader.get_cw_ticket_evidence('root'))
        self.assertIn('error', reader.get_cw_related_message_chain('root'))
        result = reader.get_cw_related_message_chain('downstream')
        self.assertEqual([r['ticket_id'] for r in result['tickets']], ['downstream'])
        self.assertEqual(result['relations'], [])
