"""Final Gate must treat a consumed CW create as an explicit catalog endpoint."""
import unittest

from demo_superagent1.objects import load_object_index
from demo_superagent1.paths import load_paths
from demo_superagent1.tests import test_dual_final_gate as gate_fixture


class BridgeExtraTests(unittest.TestCase):
    def setUp(self):
        self.gate = gate_fixture.FinalGateTests()
        self.gate.setUp()
        self.addCleanup(self.gate.doCleanups)

    def prepare(self, *, parent_scope='液冷设备包含歧管等分液组件', consumed=True, add_edge=True,
                extra_quote='歧管'):
        parent = self.gate.known('液冷设备', parent_scope)['object_id']
        terminal = self.gate.known('CDU')
        extra = 'new:extra'
        request = dict(operation='create', object_ref=extra, name='歧管', quote='歧管',
                       message_id='m', source='m', path_id='p', reason='原文并列补充')
        aw = {'decision': 'approve'}
        if consumed:
            aw['path_adjustments'] = [dict(path_id='p', source='m', quote='CDU与歧管', reason='并列设备',
                                           paths=[[0, 1], [0, 2]],
                                           extra_nodes=[dict(object_id=extra, quote=extra_quote)])]

        def review(req):
            edges = [dict(child_id=extra, parent_id=parent, action='add', relation='composition',
                          reason='歧管是液冷设备的分液组件')] if add_edge else []
            return dict(self.gate.create(req), edge_decisions=edges)

        self.gate.prepare_catalog([{'object_id': parent, 'name': '液冷设备', 'quote': '液冷设备'}, terminal],
                                  aw, review, catalog_requests=[request])
        return parent

    def test_consumed_extra_create_commits_explicit_edge_and_split_paths_atomically(self):
        parent = self.prepare()
        db = self.gate.db
        before = list(db.conn.iterdump())
        with self.assertRaisesRegex(RuntimeError, 'caller rollback'):
            with db.transaction(immediate=True):
                result = self.gate.commit()
                extra = next(row for row in load_object_index(db) if row['name'] == '歧管')
                self.assertEqual([(extra['id'], parent, result['decision_id'])],
                                 [tuple(row) for row in db.all('SELECT * FROM object_edges')])
                raise RuntimeError('caller rollback')
        self.assertEqual(before, list(db.conn.iterdump()))

        self.gate.commit()
        paths = load_paths(db, 'm')
        self.assertEqual({('液冷设备', 'CDU'), ('液冷设备', '歧管')},
                         {tuple(node['name'] for node in path['nodes']) for path in paths})
        extra = next(row for row in load_object_index(db) if row['name'] == '歧管')
        self.assertEqual(['Manifold'], extra['aliases'])
        self.assertEqual([(extra['id'], parent)],
                         [tuple(row) for row in db.all('SELECT child_id,parent_id FROM object_edges')])
        self.assertEqual([], db.all('PRAGMA foreign_key_check'))
        self.assertEqual('COMMITTED', self.gate.store.get(self.gate.tid)['state'])

    def test_consumed_extra_without_explicit_review_does_not_create_edge(self):
        self.prepare(add_edge=False)
        self.gate.commit()
        self.assertIn('歧管', {row['name'] for row in load_object_index(self.gate.db)})
        self.assertEqual([], self.gate.db.all('SELECT * FROM object_edges'))

    def test_unused_cw_create_is_not_available_as_an_edge_endpoint(self):
        self.prepare(consumed=False)
        self.gate.assert_unchanged('本次审核声明的 new: 引用')

    def test_consumed_extra_still_requires_exact_article_evidence(self):
        self.prepare(extra_quote='消息中没有此对象引文')
        self.gate.assert_unchanged('逐字引文')

    def test_consumed_extra_still_subject_to_parent_scope_exclusions(self):
        self.prepare(parent_scope='整机；排除歧管')
        self.gate.assert_unchanged('范围明确排除')
