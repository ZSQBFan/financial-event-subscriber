"""Exercise Final Gate through real typed claims and SQLite transactions."""
import json
import unittest
from copy import deepcopy

from demo_superagent1.db import Database, content_hash, now, stable_id
from demo_superagent1.flow.dual_final_gate import commit_dual_review, dual_catalog_fingerprint
from demo_superagent1.flow.dual_cw_tools import CWReadTools
from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.flow.dual_scheduler import AW_QUEUE, CW_ROUTER_QUEUE, CW_WORKER_QUEUE, DualTicketStore
from demo_superagent1.flow.dual_worker import (CW_CONTEXT_POLICY, catalog_projection_fingerprint,
                                               validate_ticket_context)
from demo_superagent1.flow.cw_routing import route_cw_research
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelResult
from demo_superagent1.objects import ensure_object, load_object_index
from demo_superagent1.paths import load_paths


class FinalGateTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.store = DualTicketStore(self.db)
        self.message = {'id': 'm', 'title': '液冷设备', 'body': 'CDU与歧管，冷板及耐压测试。'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                VALUES('m','fixture','news',?,?,?,?,?)''', (self.message['title'], self.message['body'],
                         json.dumps(self.message), content_hash(self.message), now()))

    def known(self, name, scope=None):
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES(?,'object','[]',?,?,'active','fixture',?,NULL)",
                         (name, name, scope or name, now()))
            return {'object_id': ensure_object(conn, name), 'name': name, 'quote': name}

    def add_message(self, mid):
        message = {'id': mid, 'title': '液冷设备', 'body': 'CDU与歧管，冷板及耐压测试。'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                VALUES(?, 'fixture', 'news', ?, ?, ?, ?, ?)''',
                         (mid, message['title'], message['body'], json.dumps(message), content_hash(message), now()))
        return message

    def prepare(self, nodes, *, aw=None, catalog=None, catalog_context=None):
        path = {'path_id': 'p', 'nodes': nodes, 'why': '原文所述设备'}
        index = load_object_index(self.db)
        self.fp = dual_catalog_fingerprint(self.db)
        work, = build_typed_path_work(self.message, {'paths': [path]}, index, 's', self.fp)['paths']
        self.tid = work['aw'].ticket_id
        self.evidence = [{'message_id': self.message['id'], 'message': self.message, 'quote': nodes[-1]['quote'],
                          'candidate': {'path': path}}]
        self.aw = aw or {'decision': 'approve'}
        self.cw = []
        if catalog is not None:
            self.prepare_catalog(nodes, self.aw, catalog, catalog_context=catalog_context)
            return
        if catalog is None:
            self.store.enqueue(work['aw'], request={'path': path})
        claim = self.store.claim(self.tid, AW_QUEUE)
        self.store.finish_aw(self.tid, claim['claim_token'], self.aw)
        self.token = self.store.claim(self.tid, AW_QUEUE)['claim_token']

    def prepare_catalog(self, nodes, aw, output_factory, *, catalog_context=None, path_id='p',
                        catalog_requests=None):
        path = {'path_id': path_id, 'nodes': nodes, 'why': '原文所述设备'}
        if catalog_requests:
            path['catalog_requests'] = catalog_requests
        index = load_object_index(self.db)
        self.fp = dual_catalog_fingerprint(self.db)
        work, = build_typed_path_work(self.message, {'paths': [path]}, index, 's', self.fp)['paths']
        self.tid = work['aw'].ticket_id
        self.evidence = [{'message_id': self.message['id'], 'message': self.message, 'quote': nodes[-1]['quote'],
                          'candidate': {'path': path}}]
        self.aw = aw
        self.cw = []
        self.store.enqueue(work['aw'], request={'path': path})
        claim = self.store.claim(self.tid, AW_QUEUE)
        children = []
        for position, dependency in enumerate(work['cw']):
            values = dependency['context'].to_dict()
            values.update(ticket_id=stable_id('cw-child', self.tid, dependency['request_fingerprint']),
                          ticket_type='AW_CHILD_CW', parent_ticket_id=self.tid, origin='aw',
                          worker_role='CW', context_policy=CW_CONTEXT_POLICY)
            child = validate_ticket_context(values)
            children.append((child, dependency['request'], dependency['request_fingerprint']))
        self.store.park_aw(self.tid, claim['claim_token'], children, {'path': path})
        for child in self.store.catalog_dependencies(self.tid):
            router = self.store.claim(child['ticket_id'], CW_ROUTER_QUEUE)
            class Router:
                def plan_cw_research(self, request, message, routing, *, local_tool=None):
                    return ModelResult({'action': 'new', 'reason': '独立目录核验'},
                                       'fixture', 'fixture', 'router', 0)
            route = run_inline(route_cw_research(self.db, child, child['request'], self.message, Router(),
                                                 candidates=self.store.cw_candidates(child['ticket_id'])))
            self.store.finish_route(child['ticket_id'], router['claim_token'], route)
            worker = self.store.claim(child['ticket_id'], CW_WORKER_QUEUE)
            frozen_context = (CWReadTools(self.db, current_ticket_id=child['ticket_id'],
                                          audit=lambda *args: None).context()
                              if catalog_context is None else catalog_context)
            envelope = {'cw_output': output_factory(child['request']), 'catalog_snapshot_id': 'provisional',
                        'catalog_fingerprint': self.fp, 'provisional_snapshot': {},
                        'catalog_context': frozen_context}
            self.store.finish_cw(child['ticket_id'], worker['claim_token'], envelope)
            self.cw.append(envelope)
        resumed = self.store.claim(self.tid, AW_QUEUE)
        self.store.finish_aw(self.tid, resumed['claim_token'], self.aw)
        self.token = self.store.claim(self.tid, AW_QUEUE)['claim_token']

    def gate_state(self):
        return {key: getattr(self, key) for key in ('tid', 'token', 'aw', 'cw', 'evidence', 'fp')}

    def use_gate_state(self, state):
        for key, value in state.items():
            setattr(self, key, value)

    def commit(self):
        return commit_dual_review(self.db, self.store, self.tid, self.token, aw_output=self.aw,
                                  cw_outputs=self.cw, evidence=self.evidence, catalog_fingerprint=self.fp)

    def test_path_only_joins_caller_transaction_without_inventing_edges(self):
        nodes = [self.known('液冷设备'), self.known('CDU')]
        self.prepare(nodes)
        before = load_object_index(self.db)
        with self.assertRaisesRegex(RuntimeError, 'caller rollback'):
            with self.db.transaction(immediate=True):
                first = self.commit()
                self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])
                self.assertEqual(nodes, load_paths(self.db, 'm')[0]['nodes'])
                raise RuntimeError('caller rollback')
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(self.tid)['state'])
        self.assertEqual([], load_paths(self.db, 'm'))
        result = self.commit()
        self.assertEqual(first['decision_id'], result['decision_id'])
        self.assertEqual(result['decision_id'], self.db.one('SELECT decision_id FROM message_tag_paths')[0])
        self.assertEqual(before, load_object_index(self.db))
        self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])
        self.assertEqual([], self.db.all('PRAGMA foreign_key_check'))

    def test_catalog_first_root_checkpoint_keeps_the_frozen_article_path(self):
        path = {'path_id': 'p', 'nodes': [{'name': '歧管', 'quote': '歧管'}], 'why': '路径证据'}
        self.fp = dual_catalog_fingerprint(self.db)
        work, = build_typed_path_work(self.message, {'paths': [path]}, [], 's', self.fp)['paths']
        self.tid, = [work['aw'].ticket_id]
        self.evidence = [{'message_id': 'm', 'message': self.message, 'quote': '歧管', 'candidate': {'path': path}}]
        self.aw = {'decision': 'approve'}
        dependency, = work['cw']
        self.store.enqueue_catalog_first(work['aw'], dependency['context'], dependency['request'],
                                         dependency['request_fingerprint'], continuation={'path': path})
        child = self.store.get(dependency['context'].ticket_id)
        router = self.store.claim(child['ticket_id'], CW_ROUTER_QUEUE)
        class Router:
            def plan_cw_research(self, request, message, routing, *, local_tool=None):
                return ModelResult({'action': 'new', 'reason': 'new object'}, 'fixture', 'fixture', 'router', 0)
        route = run_inline(route_cw_research(self.db, child, child['request'], self.message, Router(), candidates=[]))
        self.store.finish_route(child['ticket_id'], router['claim_token'], route)
        worker = self.store.claim(child['ticket_id'], CW_WORKER_QUEUE)
        envelope = {'cw_output': self.create(dependency['request']), 'catalog_snapshot_id': 'provisional',
                    'catalog_fingerprint': self.fp, 'provisional_snapshot': {},
                    'catalog_context': CWReadTools(self.db, current_ticket_id=child['ticket_id'],
                                                   audit=lambda *args: None).context()}
        self.store.finish_cw(child['ticket_id'], worker['claim_token'], envelope)
        aw = self.store.claim(self.tid, AW_QUEUE)
        self.store.finish_aw(self.tid, aw['claim_token'], self.aw)
        self.token = self.store.claim(self.tid, AW_QUEUE)['claim_token']
        self.cw = [envelope]
        result = commit_dual_review(self.db, self.store, self.tid, self.token, aw_output=self.aw,
                                    cw_outputs=self.cw, evidence=self.evidence, catalog_fingerprint=self.fp)
        self.assertEqual('歧管', result['tag_name'])
        self.assertEqual(['歧管'], [node['name'] for node in load_paths(self.db, 'm')[0]['nodes']])

    def create(self, request):
        return {'decision': 'create', 'reason': '独立组件', 'object_ref': request['object_ref'],
                'name': request['name'], 'aliases': ['Manifold'] if request['name'] == '歧管' else [],
                'one_liner': '分配冷却液的组件',
                'scope_hint': '液冷歧管'}

    def placed(self, request, parent):
        return dict(self.create(request), placement={'parent_ids': [parent]}, edge_reviews=[{
            'child_id': 'target', 'parent_id': parent, 'relation_type': 'composition',
            'fully_covered': True, 'exclusion_conflict': False, 'reason': '父级明确包含分液组件'}])

    def test_catalog_first_writes_only_the_audited_edge_in_the_same_transaction(self):
        parent = self.known('液冷设备', '包含歧管等分液组件')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda req: self.placed(req, parent))
        with self.assertRaisesRegex(RuntimeError, 'after gate'):
            with self.db.transaction(immediate=True):
                result = self.commit()
                child = load_paths(self.db, 'm')[0]['nodes'][0]['object_id']
                self.assertEqual([(child, parent, result['decision_id'])],
                                 [tuple(r) for r in self.db.all('SELECT * FROM object_edges')])
                raise RuntimeError('after gate')
        self.assertEqual([], load_paths(self.db, 'm'))
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual(['液冷设备'], [row['name'] for row in load_object_index(self.db)])
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(self.tid)['state'])
        self.assertEqual(result['decision_id'], self.commit()['decision_id'])

    def test_unrelated_root_creation_does_not_stale_an_independent_gate(self):
        original_message = self.message
        self.message = self.add_message('m-cdu')
        self.prepare_catalog([{'name': 'CDU', 'quote': 'CDU'}], {'decision': 'approve'}, self.create,
                             path_id='cdu-path')
        first = self.gate_state()
        self.message = original_message
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'}, self.create,
                             path_id='manifold-path')
        second = self.gate_state()

        self.use_gate_state(first)
        self.assertEqual('CDU', self.commit()['tag_name'])
        self.use_gate_state(second)
        result = self.commit()

        self.assertEqual('歧管', result['tag_name'])
        self.assertEqual({'CDU', '歧管'}, {row['name'] for row in load_object_index(self.db)})
        self.assertEqual('COMMITTED', self.store.get(second['tid'])['state'])

    def test_legacy_redundant_evidence_on_unchanged_reuse_is_kept_in_audit_only(self):
        prefix, terminal = self.known('液冷设备'), self.known('CDU')
        aw = {'decision': 'approve', 'path_review': [{'position': 0, 'path_id': 'p', 'action': 'reuse',
              'object_id': prefix['object_id'], 'source': 'm', 'quote': '液冷设备', 'reason': '原文所述主体'}]}
        self.prepare([prefix, terminal], aw=aw)
        result = self.commit()
        self.assertEqual(result['aw_output'], aw)
        self.assertEqual(len(load_paths(self.db, 'm')[0]['nodes']), 2)

    def test_legacy_redundant_reuse_still_checks_its_quote(self):
        prefix, terminal = self.known('液冷设备'), self.known('CDU')
        self.prepare([prefix, terminal], aw={'decision': 'approve', 'path_review': [
            {'position': 0, 'path_id': 'p', 'action': 'reuse', 'object_id': prefix['object_id'],
             'source': 'm', 'quote': '文中不存在', 'reason': '原文所述主体'}]})
        self.assert_unchanged('/quote')

    def test_changed_parent_scope_in_object_index_fails_without_partial_write(self):
        parent = self.known('液冷设备')['object_id']
        original_message = self.message
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: self.placed(request, parent), path_id='parented-path')
        dependent = self.gate_state()
        self.message = self.add_message('m-cdu')
        self.prepare_catalog([{'name': 'CDU', 'quote': 'CDU'}], {'decision': 'approve'}, self.create,
                             path_id='cdu-path')
        independent = self.gate_state()
        self.message = original_message

        self.use_gate_state(independent)
        self.commit()
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET scope_hint=? WHERE name=?', ('液冷设备（排除歧管）', '液冷设备'))
        self.use_gate_state(dependent)
        self.assert_unchanged('stale catalog endpoint definition')
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(dependent['tid'])['state'])

    def prepare_sequential_cw(self, *, unrelated_child=False):
        # Simulate a concurrent writer between two valid, differently timed CW views.
        root = self.known('外部根')['object_id'] if unrelated_child else None
        nodes = [{'name': 'CDU', 'quote': 'CDU'}, {'name': '歧管', 'quote': '歧管'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        def review(req):
            nonlocal root
            if req['name'] == 'CDU':
                if unrelated_child:
                    child = self.known('外部子项')['object_id']
                    with self.db.transaction() as conn:
                        conn.execute('INSERT INTO object_edges VALUES(?,?,?)', (child, root, 'fixture'))
                else:
                    root = self.known('新根')['object_id']
                return self.create(req)
            return dict(self.create(req), used_root_ids=[] if unrelated_child else [root])
        self.prepare_catalog(nodes, {'decision': 'approve', 'path_review': [
            dict(path_id='p', position=0, action='new', ref=ref, quote='CDU', reason='核验', source='m')]}, review)

    def test_later_root_comparison_does_not_retroactively_expand_first_cw_read_set(self):
        self.prepare_sequential_cw()
        self.assertEqual('歧管', self.commit()['tag_name'])

    def test_unrelated_child_flag_change_does_not_repeat_either_cw(self):
        self.prepare_sequential_cw(unrelated_child=True)
        self.assertEqual('歧管', self.commit()['tag_name'])

    def test_later_owners_real_scope_drift_still_blocks_commit(self):
        self.prepare_sequential_cw()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='范围更新' WHERE name='新根'")
        self.assert_unchanged('stale catalog endpoint definition')

    def test_concurrent_root_alias_conflict_fails_without_partial_write(self):
        def shared_alias(request):
            return dict(self.create(request), aliases=['shared-tooling'])

        original_message = self.message
        self.message = self.add_message('m-cdu')
        self.prepare_catalog([{'name': 'CDU', 'quote': 'CDU'}], {'decision': 'approve'}, shared_alias,
                             path_id='cdu-alias-path')
        first = self.gate_state()
        self.message = original_message
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'}, shared_alias,
                             path_id='manifold-alias-path')
        second = self.gate_state()

        self.use_gate_state(first)
        self.commit()
        self.use_gate_state(second)
        self.assert_unchanged('alias')
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(second['tid'])['state'])

    def test_concurrent_edge_competition_fails_without_partial_write(self):
        parent = self.known('液冷设备', '包含歧管等部件')['object_id']
        child = self.known('歧管', '冷却液分配管路')['object_id']

        def add_edge(request):
            return {'decision': 'reuse', 'reason': '复用正式对象并审核新增父边',
                    'object_ref': request['object_ref'], 'object_id': child,
                    'placement': {'parent_ids': [parent]},
                    'edge_reviews': [{'child_id': 'target', 'parent_id': parent,
                                      'relation_type': 'composition', 'fully_covered': True,
                                      'exclusion_conflict': False, 'reason': '父级定义明确包含歧管'}]}

        original_message = self.message
        self.message = self.add_message('m-edge-a')
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'}, add_edge,
                             path_id='edge-a-path')
        first = self.gate_state()
        self.message = original_message
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'}, add_edge,
                             path_id='edge-b-path')
        second = self.gate_state()

        self.use_gate_state(first)
        self.commit()
        self.use_gate_state(second)
        self.assert_unchanged('stale catalog endpoint definition|stale reviewed catalog edge')
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(second['tid'])['state'])

    def assert_unchanged(self, reason):
        before = list(self.db.conn.iterdump())
        with self.assertRaisesRegex(ValueError, reason):
            self.commit()
        self.assertEqual(before, list(self.db.conn.iterdump()))

    def test_explicit_exclusion_overrides_positive_edge_review(self):
        parent = self.known('液冷设备', '整机；排除歧管')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda req: self.placed(req, parent))
        self.assert_unchanged('排除')

    def test_root_id_is_not_full_parent_context(self):
        parent = self.known('液冷设备')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog_context={},
                     catalog=lambda req: dict(self.placed(req, parent), used_root_ids=[parent]))
        self.assert_unchanged('CW catalog context 缺少父级完整详情、snapshot 标识或目录边')

    def test_final_gate_rejects_used_root_id_outside_the_frozen_root_set(self):
        parent = self.known('液冷设备')['object_id']
        unrelated_root = self.known('独立对象')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda req: self.placed(req, parent))
        dependency = self.cw[0]
        dependency['cw_output']['used_root_ids'] = [unrelated_root]
        self.assert_unchanged('CW output differs from the frozen dependency')

    def test_cw_catalog_context_rejects_stale_snapshot(self):
        parent = self.known('液冷设备')['object_id']
        index = load_object_index(self.db)
        fingerprint = dual_catalog_fingerprint(self.db)
        stale = {'snapshot_id': 'wrong', 'catalog_fingerprint': fingerprint,
                 'object_index': index, 'edges': []}
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog_context=stale,
                     catalog=lambda req: self.placed(req, parent))
        self.assert_unchanged('snapshot')

    def test_cw_catalog_context_rejects_mismatched_edges(self):
        parent = self.known('液冷设备')['object_id']
        index = load_object_index(self.db)
        edges = [{'child_id': parent, 'parent_id': 'wrong'}]
        inconsistent = {'snapshot_id': 's', 'catalog_fingerprint': catalog_projection_fingerprint(index, edges),
                        'object_index': index, 'edges': edges}
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog_context=inconsistent,
                     catalog=lambda req: self.placed(req, parent))
        self.assert_unchanged('edges')

    def test_cw_catalog_context_rejects_unrelated_content_changed_under_old_fingerprint(self):
        parent = self.known('液冷设备')['object_id']
        unrelated = self.known('Unrelated catalog object')['object_id']
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: self.placed(request, parent))
        dependency, = self.store.catalog_dependencies(self.tid)
        envelope = deepcopy(dependency['result'])
        row = next(item for item in envelope['catalog_context']['object_index'] if item['id'] == unrelated)
        row['scope_hint'] = 'tampered unrelated scope'
        with self.db.transaction() as conn:
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                         (json.dumps(envelope), dependency['ticket_id']))
        self.cw = [envelope]

        self.assert_unchanged('fingerprint')

    def test_cw_catalog_context_rejects_edge_list_changed_under_old_fingerprint(self):
        parent = self.known('液冷设备')['object_id']
        self.prepare_catalog([{'name': '歧管', 'quote': '歧管'}], {'decision': 'approve'},
                             lambda request: self.placed(request, parent))
        dependency, = self.store.catalog_dependencies(self.tid)
        envelope = deepcopy(dependency['result'])
        envelope['catalog_context']['edges'] = [{'child_id': parent, 'parent_id': 'unrelated-parent'}]
        with self.db.transaction() as conn:
            conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                         (json.dumps(envelope), dependency['ticket_id']))
        self.cw = [envelope]

        self.assert_unchanged('fingerprint')

    def test_covered_but_no_edge_is_retained_only_as_a_check(self):
        parent = self.known('液冷设备')['object_id']
        output = dict(self.create({'name': '歧管', 'object_ref': 'new:local'}), edge_checks=[{
            'child_id': 'new:local', 'parent_id': parent, 'coverage_acknowledged': True,
            'edge_built': False, 'reason': '共现覆盖不证明永久包含',
            'contradiction_check': {'scope_supported': True, 'relation_supported': False,
                                    'exclusion_conflict': False, 'result': 'no_edge'}}])
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda request: dict(output, object_ref=request['object_ref']))
        result = self.commit()
        child = next(row for row in load_object_index(self.db) if row['name'] == '歧管')
        self.assertEqual([], child['parents'])
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual(output['edge_checks'], result['cw_outputs'][0]['edge_checks'])

    def test_reject_decision_does_not_write_path_object_or_edge(self):
        self.prepare([{'name': '歧管', 'quote': '歧管'}], aw={'decision': 'reject'})
        before = load_object_index(self.db)
        result = self.commit()
        self.assertEqual([], load_paths(self.db, 'm'))
        self.assertEqual(before, load_object_index(self.db))
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual('reject', result['decision']['decision'])

    def test_create_cannot_take_an_alias_owned_by_another_object(self):
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES('Existing','object','[\"Manifold\"]','Existing','Existing','active','fixture',?,NULL)",
                         (now(),))
            ensure_object(conn, 'Existing')
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=self.create)
        self.assert_unchanged('alias')

    def test_frozen_create_self_aliases_are_canonicalized_before_final_gate(self):
        self.prepare([{'name': 'CDU', 'quote': 'CDU'}], catalog=lambda request: dict(
            self.create(request), aliases=['CDU', ' cdu ', 'Cooling unit', 'COOLING UNIT', 'Cooling unit']))
        frozen = deepcopy(self.cw)

        result = self.commit()

        self.assertEqual(result['cw_outputs'][0]['aliases'], ['Cooling unit'])
        self.assertEqual(json.loads(self.db.one("SELECT aliases_json FROM tags WHERE name='CDU'")[0]),
                         ['Cooling unit'])
        self.assertEqual(self.cw, frozen)
        self.assertEqual(self.store.catalog_dependencies(self.tid)[0]['result']['cw_output']['aliases'],
                         frozen[0]['cw_output']['aliases'])

    def test_merge_cannot_add_an_alias_owned_by_another_object(self):
        target = self.known('Canonical target')['object_id']
        self.known('Alias owner')
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?', (json.dumps(['Taken']), 'Alias owner'))

        def merge_with_taken_alias(request):
            return {'decision': 'merge', 'object_ref': request['object_ref'], 'target_id': target,
                    'aliases': ['Taken'], 'reason': '合并同义对象并保留其别名'}

        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=merge_with_taken_alias)
        self.assert_unchanged('alias')

    def test_cw_rename_preserves_object_identity_paths_edges_and_existing_aliases(self):
        parent = self.known('液冷设备')['object_id']
        child = self.known('歧管')['object_id']
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?',
                         (json.dumps(['液冷简称']), '液冷设备'))
            conn.execute('INSERT INTO object_edges VALUES (?,?,?)', (child, parent, 'fixture-edge'))
        request = {'operation': 'rename', 'object_ref': parent, 'new_name': 'NewName',
                   'message_id': 'm', 'path_id': 'p', 'source': 'm', 'quote': '液冷设备',
                   'reason': '原文与目录共同支持更准确的正式名称'}
        aw = {'decision': 'approve', 'catalog_requests': [request]}
        nodes = [{'object_id': parent, 'name': '液冷设备', 'quote': '液冷设备'}]
        self.prepare_catalog(nodes, aw, lambda row: {
            'decision': 'rename', 'object_ref': row['object_ref'], 'object_id': parent,
            'new_name': 'NewName', 'aliases': ['新简称'], 'reason': '复核后更新正式对象名'},
            catalog_requests=[request])

        result = self.commit()

        renamed, = [row for row in load_object_index(self.db) if row['id'] == parent]
        self.assertEqual('NewName', renamed['name'])
        self.assertEqual(['液冷简称', '新简称', '液冷设备'], renamed['aliases'])
        self.assertEqual([(child, parent, 'fixture-edge')],
                         [tuple(row) for row in self.db.all('SELECT * FROM object_edges')])
        self.assertEqual([(parent, 'NewName')],
                         [(node['object_id'], node['name']) for node in load_paths(self.db, 'm')[0]['nodes']])
        self.assertEqual('rename', result['cw_outputs'][0]['decision'])
        self.assertEqual(('approve_with_changes', 'rename', 'NewName'),
                         (result['decision']['decision'], result['decision']['change'], result['decision']['tag_name']))

    def test_aw_does_not_apply_records_reject_without_applying_cw_rename(self):
        existing = self.known('Manifold')
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?',
                         (json.dumps(['existing-alias']), 'Manifold'))
        request = {'operation': 'rename', 'object_ref': existing['object_id'], 'new_name': 'Renamed Manifold',
                   'message_id': 'm', 'path_id': 'p', 'source': 'm', 'quote': '歧管',
                   'reason': '核对正式目录名称'}
        aw = {'decision': 'approve', 'catalog_requests': [request], 'message_assessments': [{
            'message_id': 'm', 'applicability': 'does_not_apply', 'reason': '消息未讨论该正式对象'}]}
        nodes = [{'object_id': existing['object_id'], 'name': 'Manifold', 'quote': '歧管'}]
        self.prepare_catalog(nodes, aw, lambda row: {
            'decision': 'rename', 'object_ref': row['object_ref'], 'object_id': existing['object_id'],
            'new_name': 'Renamed Manifold', 'aliases': ['new-alias'], 'reason': '目录术语标准化'},
            catalog_requests=[request])
        protected_tables = ('tags', 'object_nodes', 'object_edges', 'message_tag_paths',
                            'message_tag_path_nodes', 'message_tags', 'handoffs', 'handoff_delivery')
        before_index = load_object_index(self.db)
        before_tables = {name: [tuple(row) for row in self.db.all('SELECT * FROM ' + name)]
                         for name in protected_tables}

        result = self.commit()

        self.assertEqual('reject', result['decision']['decision'])
        self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])
        self.assertEqual('rename', result['cw_outputs'][0]['decision'])
        self.assertEqual(before_index, load_object_index(self.db))
        for name in protected_tables:
            self.assertEqual(before_tables[name], [tuple(row) for row in self.db.all('SELECT * FROM ' + name)], name)
        self.assertEqual([], load_paths(self.db, 'm'))

    def test_no_applicable_message_does_not_write_unresolved_terminal(self):
        self.prepare([{'name': '歧管', 'quote': '歧管'}], aw={
            'decision': 'approve', 'message_assessments': [{
                'message_id': 'm', 'applicability': 'does_not_apply', 'reason': '消息未讨论设备主体'}]})
        result = self.commit()
        self.assertEqual([], load_paths(self.db, 'm'))
        self.assertEqual([], load_object_index(self.db))
        self.assertEqual('reject', result['decision']['decision'])

    def test_cw_rejected_terminal_keeps_an_approved_created_prefix_as_a_singleton_path(self):
        message = {'id': 'm-lng', 'title': 'LNG需求', 'body': '全球LNG需求增长，亚洲LNG需求保持稳定。'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                VALUES(?, 'fixture', 'news', ?, ?, ?, ?, ?)''',
                         (message['id'], message['title'], message['body'], json.dumps(message),
                          content_hash(message), now()))
        self.message = message
        nodes = [{'name': '全球LNG需求', 'quote': '全球LNG需求'},
                 {'name': '亚洲LNG需求', 'quote': '亚洲LNG需求'}]
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': 'new:' + stable_id('ref', 'm-lng', 'p', 0),
             'source': 'm-lng', 'quote': '全球LNG需求', 'reason': '保留文章明确讨论的全球需求'},
            {'path_id': 'p', 'position': 1, 'action': 'reject',
             'source': 'm-lng', 'quote': '亚洲LNG需求', 'reason': 'CW 未确认该末端为可审核正式对象'},
        ], 'path_adjustments': [{
            'path_id': 'p', 'source': 'm-lng', 'quote': '全球LNG需求增长，亚洲LNG需求保持稳定',
            'reason': '移除被拒末端并保留已认可前缀', 'paths': [[0]],
        }]}

        def resolve(request):
            if request['name'] == '全球LNG需求':
                return self.create(request)
            return {'decision': 'reject', 'object_ref': request['object_ref'], 'reason': '末端范围未获目录审核支持'}

        self.prepare_catalog(nodes, aw, resolve, path_id='p')

        result = self.commit()

        saved = load_paths(self.db, 'm-lng')
        self.assertEqual([['全球LNG需求']], [[node['name'] for node in path['nodes']] for path in saved])
        self.assertEqual({'全球LNG需求'}, {row['name'] for row in load_object_index(self.db)})
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual('reject', result['decision']['decision'])
        self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])

    def test_terminal_does_not_apply_keeps_explicitly_approved_prefix(self):
        nodes = [{'name': 'CDU', 'quote': 'CDU'}, {'name': '歧管', 'quote': '歧管'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        aw = {'decision': 'approve_with_changes', 'message_assessments': [{
            'message_id': 'm', 'applicability': 'does_not_apply',
            'reason': '末端未获确认，原文仍明确讨论CDU主体', 'quote': 'CDU与歧管',
        }], 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref,
             'source': 'm', 'quote': 'CDU', 'reason': '保留原文支持且CW已审核的设备主体'},
            {'path_id': 'p', 'position': 1, 'action': 'reject',
             'source': 'm', 'quote': '歧管', 'reason': 'CW未认可原末端'},
        ], 'path_adjustments': [{
            'path_id': 'p', 'source': 'm', 'quote': 'CDU与歧管',
            'reason': '只移除未获认可末端，保留独立主体', 'paths': [[0]],
        }]}
        self.prepare_catalog(nodes, aw, lambda request: self.create(request)
                             if request['name'] == 'CDU' else {
                                 'decision': 'reject', 'object_ref': request['object_ref'],
                                 'reason': '未确认末端范围',
                             })

        result = self.commit()

        self.assertEqual([['CDU']], [[node['name'] for node in path['nodes']]
                                     for path in load_paths(self.db, 'm')])
        self.assertEqual({'CDU'}, {row['name'] for row in load_object_index(self.db)})
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual(aw, result['aw_output'])
        self.assertEqual('reject', result['decision']['decision'])
        self.assertEqual([], self.db.all('PRAGMA foreign_key_check'))

    def test_whole_article_rejection_does_not_materialize_provisional_prefix(self):
        nodes = [{'name': 'CDU', 'quote': 'CDU'}, {'name': '歧管', 'quote': '歧管'}]
        aw = {'decision': 'reject', 'path_review': [{
            'path_id': 'p', 'position': 0, 'action': 'new',
            'ref': 'new:' + stable_id('ref', 'm', 'p', 0), 'source': 'm',
            'quote': 'CDU', 'reason': '前缀映射仅供审计，整条路径已驳回',
        }]}
        self.prepare_catalog(nodes, aw, self.create)
        before = load_object_index(self.db)

        result = self.commit()

        self.assertEqual(before, load_object_index(self.db))
        self.assertEqual([], load_paths(self.db, 'm'))
        self.assertEqual([], self.db.all('SELECT * FROM message_tags'))
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual(aw, result['aw_output'])
        self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])

    def test_cw_rejected_terminal_preserves_three_split_paths(self):
        message = {'id': 'real-market-11', 'title': 'Clean spark spreads vary with power and gas prices',
                   'body': 'The US Energy Information Administration explained that clean spark spreads '
                           'depend on electricity and natural-gas prices and plant efficiency.'}
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                VALUES(?, 'fixture', 'news', ?, ?, ?, ?, ?)''',
                         (message['id'], message['title'], message['body'], json.dumps(message),
                          content_hash(message), now()))
        self.message = message
        nodes = [self.known('electricity'), self.known('natural-gas prices'),
                 self.known('clean spark spreads'), {'name': 'plant efficiency', 'quote': 'plant efficiency'}]
        aw = {'decision': 'approve', 'path_review': [{
            'path_id': 'p', 'position': 3, 'action': 'reject', 'source': message['id'],
            'quote': 'plant efficiency', 'reason': 'CW rejected this as a standalone catalog object',
        }], 'path_adjustments': [{
            'path_id': 'p', 'source': message['id'], 'quote': message['body'],
            'reason': 'Keep the three reviewed article objects as independent paths', 'paths': [[0], [1], [2]],
        }]}
        self.prepare_catalog(nodes, aw, lambda request: {
            'decision': 'reject', 'object_ref': request['object_ref'], 'reason': 'No independent catalog scope',
        }, path_id='p')

        result = self.commit()

        saved = load_paths(self.db, message['id'])
        self.assertEqual(sorted([['electricity'], ['natural-gas prices'], ['clean spark spreads']]),
                         sorted([[node['name'] for node in path['nodes']] for path in saved]))
        self.assertNotIn('plant efficiency', {row['name'] for row in load_object_index(self.db)})
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))
        self.assertEqual('reject', result['decision']['decision'])

    def test_parallel_article_nodes_are_split_into_separate_paths_not_parent_child(self):
        cdu = self.known('CDU')['object_id']
        manifold = self.known('歧管')['object_id']
        self.prepare([{'object_id': cdu, 'name': 'CDU', 'quote': 'CDU'},
                      {'object_id': manifold, 'name': '歧管', 'quote': '歧管'}], aw={
            'decision': 'approve', 'path_adjustments': [{
                'path_id': 'p', 'source': 'm', 'quote': 'CDU与歧管', 'reason': '两者是并列设施',
                'paths': [[0], [1]]}]})
        self.commit()
        paths = load_paths(self.db, 'm')
        self.assertEqual({('CDU',), ('歧管',)}, {tuple(node['name'] for node in row['nodes']) for row in paths})
        self.assertEqual([], self.db.all('SELECT * FROM object_edges'))

    def test_self_contradictory_no_edge_check_rolls_back_all_rows(self):
        parent = self.known('液冷设备')['object_id']
        output = dict(self.create({'name': '歧管', 'object_ref': 'new:local'}), edge_checks=[{
            'child_id': 'new:local', 'parent_id': parent, 'coverage_acknowledged': True,
            'edge_built': False, 'reason': '声称关系成立但不连边',
            'contradiction_check': {'scope_supported': True, 'relation_supported': True,
                                    'exclusion_conflict': False, 'result': 'no_edge'}}])
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda request: dict(output, object_ref=request['object_ref']))
        self.assert_unchanged('contradicts')

    def test_catalog_first_binds_new_definition_to_terminal_and_audits_both_candidates(self):
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=self.create)
        with self.assertRaisesRegex(ValueError, 'CW'):
            self.cw[0]['cw_output']['scope_hint'] = '被篡改的范围'
            self.commit()
        self.cw[0]['cw_output']['scope_hint'] = '液冷歧管'
        self.assertEqual([], load_object_index(self.db))
        result = self.commit()
        created, = load_object_index(self.db)
        self.assertEqual(('歧管', ['Manifold'], '液冷歧管', '分配冷却液的组件'),
                         tuple(created[key] for key in ('name', 'aliases', 'scope_hint', 'one_liner')))
        self.assertEqual(created['id'], load_paths(self.db, 'm')[0]['nodes'][0]['object_id'])
        audit = self.store.get(self.tid)['result']
        self.assertEqual(self.aw, audit['aw_output'])
        self.assertEqual([self.cw[0]['cw_output']], audit['cw_outputs'])
        self.assertEqual(result['decision_id'], self.db.one('SELECT created_by_decision_id FROM object_nodes')[0])
        for table in ('tickets', 'ticket_evidence', 'external_citations', 'worker_decisions'):
            self.assertEqual([], self.db.all('SELECT * FROM ' + table))

    def test_cw_definitions_resolve_every_new_path_position(self):
        nodes = [{'name': '液冷设备', 'scope_hint': '液冷设备', 'quote': '液冷设备'},
                 {'name': 'CDU', 'scope_hint': '冷量分配设备', 'quote': 'CDU'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        request = {'operation': 'create', 'object_ref': ref, 'name': nodes[0]['name'], 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '液冷设备', 'reason': 'path prefix'}
        aw = {'decision': 'approve', 'catalog_requests': [request], 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '液冷设备', 'reason': 'CW supplies the formal definition'}]}
        self.prepare(nodes, aw=aw, catalog=self.create)
        result = self.commit()
        path = load_paths(self.db, 'm')[0]
        self.assertEqual(['液冷设备', 'CDU'], [node['name'] for node in path['nodes']])
        objects = {row['name']: row for row in load_object_index(self.db)}
        self.assertEqual('分配冷却液的组件', objects['液冷设备']['one_liner'])
        self.assertEqual('液冷歧管', objects['液冷设备']['scope_hint'])
        self.assertEqual(2, len(result['cw_outputs']))

    def test_final_gate_binds_path_reference_to_frozen_create_without_duplicate_request(self):
        nodes = [{'name': '歧管', 'quote': '歧管'}, {'name': 'CDU', 'quote': 'CDU'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '原文所述设备'}
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '歧管', 'reason': 'CW create 已确认临时引用'}]}
        self.prepare_catalog(nodes, aw, self.create, catalog_requests=[request])

        self.commit()

        path = load_paths(self.db, 'm')[0]
        self.assertEqual(['歧管', 'CDU'], [node['name'] for node in path['nodes']])

    def test_split_extra_creates_are_written_atomically_only_when_consumed(self):
        requests = [dict(operation='create', object_ref=ref, name=name, quote=name, message_id='m',
                         source='m', path_id='p', reason='并列补充')
                    for ref, name in [('new:extra', '歧管'), ('new:unused', '冷板')]]
        aw = {'decision': 'approve', 'path_adjustments': [dict(path_id='p', source='m', quote='CDU与歧管',
              reason='并列设备', paths=[[0], [1]], extra_nodes=[dict(object_id='new:extra', quote='歧管')])]}
        self.prepare_catalog([self.known('CDU')], aw, self.create, catalog_requests=requests)
        with self.assertRaisesRegex(RuntimeError, 'rollback'):
            with self.db.transaction(immediate=True):
                self.commit()
                raise RuntimeError('rollback')
        self.assertEqual(['CDU'], [row['name'] for row in load_object_index(self.db)])
        self.commit()
        self.assertEqual({'CDU', '歧管'}, {row['name'] for row in load_object_index(self.db)})
        self.assertEqual({'CDU', '歧管'}, {p['nodes'][0]['quote'] for p in load_paths(self.db, 'm')})
        self.assertEqual([], self.db.all('PRAGMA foreign_key_check'))

    def test_provisional_create_preserves_evidence_when_replacing_formal_prefix(self):
        nodes = [self.known('液冷设备'), self.known('CDU')]
        ref = 'new:corrected-prefix'
        request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '替换宽泛前缀'}
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '歧管', 'reason': '原文明确讨论歧管，替换宽泛前缀'}]}
        self.prepare_catalog(nodes, aw, self.create, catalog_requests=[request])

        result = self.commit()

        self.assertEqual(['歧管', 'CDU'], [node['name'] for node in load_paths(self.db, 'm')[0]['nodes']])
        review, = result['decision']['path_review']
        self.assertEqual(('m', '歧管', aw['path_review'][0]['reason']),
                         (review['source'], review['quote'], review['reason']))
        self.assertEqual({'液冷设备', 'CDU', '歧管'}, {obj['name'] for obj in load_object_index(self.db)})
        self.assertEqual([], self.db.all('PRAGMA foreign_key_check'))

    def _assert_reused_prefix_replacement(self, mode):
        nodes = [self.known('液冷设备'), self.known('CDU')]
        target = self.known('歧管')['object_id']
        ref = 'new:corrected-prefix'
        request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '核对替代对象身份'}
        aw = {'decision': 'approve', 'catalog_requests': [request], 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '歧管', 'reason': '以明确讨论的歧管替换宽泛前缀'}]}
        def resolved(_):
            return {'decision': mode, 'object_ref': ref, 'reason': '匹配已有歧管',
                    'target_id' if mode == 'merge' else 'object_id': target}
        self.prepare_catalog(nodes, aw, resolved, catalog_requests=[request])

        result = self.commit()

        review, = result['decision']['path_review']
        self.assertEqual(('reuse', target, 'm', '歧管', aw['path_review'][0]['reason']),
                         tuple(review[key] for key in ('action', 'object_id', 'source', 'quote', 'reason')))
        self.assertEqual([target, nodes[-1]['object_id']],
                         [node['object_id'] for node in load_paths(self.db, 'm')[0]['nodes']])
        self.assertEqual(3, len(load_object_index(self.db)))

    def test_provisional_reuse_preserves_formal_prefix_replacement_evidence(self):
        self._assert_reused_prefix_replacement('reuse')

    def test_provisional_merge_preserves_formal_prefix_replacement_evidence(self):
        self._assert_reused_prefix_replacement('merge')

    def test_cw_created_path_prefix_keeps_approved_aliases(self):
        nodes = [{'name': '歧管', 'quote': '歧管'}, {'name': 'CDU', 'quote': 'CDU'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '新建文章路径前缀'}
        aw = {'decision': 'approve', 'catalog_requests': [request], 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '歧管', 'reason': 'CW 已确认正式前缀'}]}
        self.prepare_catalog(nodes, aw, self.create)

        self.commit()

        prefix = next(row for row in load_object_index(self.db) if row['name'] == '歧管')
        self.assertEqual(['Manifold'], prefix['aliases'])

    def test_cw_created_path_prefix_alias_collision_leaves_no_partial_write(self):
        self.known('Alias owner')
        with self.db.transaction() as conn:
            conn.execute('UPDATE tags SET aliases_json=? WHERE name=?', (json.dumps(['Manifold']), 'Alias owner'))
        nodes = [{'name': '歧管', 'quote': '歧管'}, {'name': 'CDU', 'quote': 'CDU'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        request = {'operation': 'create', 'object_ref': ref, 'name': '歧管', 'message_id': 'm',
                   'path_id': 'p', 'source': 'm', 'quote': '歧管', 'reason': '新建文章路径前缀'}
        aw = {'decision': 'approve', 'catalog_requests': [request], 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'source': 'm',
             'quote': '歧管', 'reason': 'CW 已确认正式前缀'}]}
        self.prepare_catalog(nodes, aw, self.create)

        self.assert_unchanged('alias')

    def test_cw_can_reuse_a_frozen_object_by_id_for_a_new_tagger_path(self):
        existing = self.known('歧管')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda request: {
            'decision': 'reuse', 'reason': '精确复用', 'object_ref': request['object_ref'], 'object_id': existing})
        result = self.commit()
        self.assertEqual(existing, load_paths(self.db, 'm')[0]['nodes'][0]['object_id'])
        self.assertEqual(1, len(load_object_index(self.db)))
        self.assertEqual('reuse', result['cw_outputs'][0]['decision'])
        self.assertNotIn('one_liner', result['decision'])

    def test_cw_merge_maps_new_article_terminal_to_existing_target(self):
        existing = self.known('冷却液分配歧管')['object_id']
        self.prepare([{'name': '歧管', 'quote': '歧管'}], catalog=lambda request: {
            'decision': 'merge', 'reason': '与正式对象完全同义',
            'object_ref': request['object_ref'], 'target_id': existing})
        result = self.commit()
        self.assertEqual(existing, load_paths(self.db, 'm')[0]['nodes'][0]['object_id'])
        self.assertEqual(1, len(load_object_index(self.db)))
        self.assertEqual('merge_to_existing', result['decision']['change'])
        self.assertEqual('冷却液分配歧管', result['decision']['merge_to_existing'])

    def test_cw_reuse_of_formal_object_can_commit_its_explicit_add_parent(self):
        parent = self.known('液冷设备', '包含歧管等部件')['object_id']
        child = self.known('歧管', '冷却液分配管路')['object_id']
        node = {'object_id': child, 'name': '歧管', 'quote': '歧管', 'suggested_parent_ids': [parent]}

        def reuse(request):
            return {'decision': 'reuse', 'reason': '复用明确对象并审核新增父边',
                    'object_ref': request['object_ref'], 'object_id': child,
                    'placement': {'parent_ids': [parent]},
                    'edge_reviews': [{'child_id': 'target', 'parent_id': parent,
                                      'relation_type': 'composition', 'fully_covered': True,
                                      'exclusion_conflict': False, 'reason': '父级定义明确包含歧管'}]}

        self.prepare([node], catalog=reuse)
        result = self.commit()
        self.assertEqual([(child, parent, result['decision_id'])],
                         [tuple(row) for row in self.db.all('SELECT * FROM object_edges')])
        self.assertEqual(child, load_paths(self.db, 'm')[0]['nodes'][0]['object_id'])

    def test_merge_cannot_replace_a_formal_directory_edge_request(self):
        parent = self.known('液冷设备')['object_id']
        child = self.known('歧管')['object_id']
        node = {'object_id': child, 'name': '歧管', 'quote': '歧管', 'suggested_parent_ids': [parent]}
        self.prepare([node], catalog=lambda request: {
            'decision': 'merge', 'reason': 'merge is not an add-parent decision',
            'object_ref': request['object_ref'], 'target_id': parent})
        self.assert_unchanged('merge')

    def test_claim_owner_and_ticket_fingerprint_bind_gate_but_unrelated_drift_passes(self):
        self.prepare([self.known('CDU')])
        owner = self.token
        ticket_fingerprint = self.fp
        statements = []
        self.db.conn.set_trace_callback(statements.append)
        self.token = 'obsolete'
        with self.assertRaisesRegex(ValueError, 'claim'):
            self.commit()
        self.assertFalse(any('INSERT INTO message_tag_paths' in sql for sql in statements))
        self.token = owner
        self.known('冷板')
        self.fp = dual_catalog_fingerprint(self.db)
        with self.assertRaisesRegex(ValueError, 'snapshot'):
            self.commit()
        self.fp = ticket_fingerprint
        self.commit()
        self.assertEqual('COMMITTED', self.store.get(self.tid)['state'])
        self.assertEqual('CDU', load_paths(self.db, 'm')[0]['nodes'][0]['name'])
        self.assertTrue(any('INSERT INTO message_tag_paths' in sql for sql in statements))

    def test_evidence_must_match_the_current_message_and_claimed_path(self):
        self.prepare([self.known('CDU')])
        ev, = self.evidence
        path = ev['candidate']['path']
        for bad in (dict(ev, message_id='other'), dict(ev, message=dict(self.message, body='CDU')),
                    dict(ev, candidate={'path': dict(path, path_id='other')}),
                    dict(ev, candidate={'path': dict(path, nodes=[dict(path['nodes'][0], object_id='other')])}),
                    dict(ev, quote='冷板'), dict(ev, quote='不存在')):
            with self.subTest(bad=bad):
                self.evidence = [bad]
                with self.assertRaises(ValueError):
                    self.commit()
                self.assertEqual([], load_paths(self.db, 'm'))
                self.assertEqual('RUNNING_FINAL_GATE', self.store.get(self.tid)['state'])

    def test_gate_accepts_only_the_claims_frozen_role_outputs(self):
        self.prepare([self.known('CDU')])
        self.cw = [{'decision': 'reuse', 'reason': '来自其他路径',
                    'object_id': self.evidence[0]['candidate']['path']['nodes'][0]['object_id']}]
        with self.assertRaisesRegex(ValueError, 'CW'):
            self.commit()
        self.cw = []
        self.aw['message_assessments'] = [{'message_id': 'm', 'applicability': 'applies', 'reason': '替换原判'}]
        with self.assertRaisesRegex(ValueError, 'AW'):
            self.commit()
        self.assertEqual('RUNNING_FINAL_GATE', self.store.get(self.tid)['state'])
        self.assertEqual([], load_paths(self.db, 'm'))

    def test_path_only_approve_with_changes_does_not_need_legacy_rename(self):
        nodes = [self.known('液冷设备'), self.known('CDU')]
        adjustment = {
            'path_id': 'p', 'source': 'm', 'quote': 'CDU与歧管',
            'reason': '主体和末端分别形成路径', 'paths': [[0], [1]],
        }
        self.prepare(nodes, aw={'decision': 'approve_with_changes', 'path_adjustments': [adjustment]})

        result = self.commit()

        self.assertEqual('approve', result['decision']['decision'])
        self.assertNotIn('change', result['decision'])
        self.assertEqual([['液冷设备'], ['CDU']], [
            [node['name'] for node in path['nodes']] for path in load_paths(self.db, 'm')
        ])
