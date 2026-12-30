"""Only coalesce positions whose shared identity the catalog actually verified."""
import unittest

from demo_superagent1.db import stable_id
from demo_superagent1.paths import load_paths
from demo_superagent1.tests import test_dual_final_gate as gate_fixture


class DuplicateDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.case = gate_fixture.FinalGateTests()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.identity = self.case.known('CDU')['object_id']

    def reuse(self, request):
        return {'decision': 'reuse', 'object_ref': request['object_ref'],
                'object_id': self.identity, 'reason': '原文中的同一台液冷设备'}

    def test_two_verified_prefixes_share_identity_and_keep_original_evidence(self):
        tail = self.case.known('歧管')
        nodes = [{'name': '装置', 'quote': '液冷设备'}, {'name': '分配装置', 'quote': 'CDU'}, tail]
        rows = [{'path_id': 'p', 'position': pos, 'action': 'reuse', 'object_id': self.identity,
                 'reason': '沿用已核实的正式设备'} for pos in (0, 1)]
        self.case.prepare_catalog(nodes, {'decision': 'approve', 'path_review': rows}, self.reuse)
        result = self.case.commit()
        [path] = load_paths(self.case.db, 'm')
        self.assertEqual([self.identity, tail['object_id']], [n['object_id'] for n in path['nodes']])
        self.assertEqual(rows, result['aw_output']['path_review'])
        self.assertEqual(['液冷设备', 'CDU'], [d['request']['quote'] for d in
                                            self.case.store.catalog_dependencies(self.case.tid)])
        self.assertEqual([], self.case.db.all('PRAGMA foreign_key_check'))

    def test_verified_terminal_wins_without_removing_independent_split_path(self):
        nodes = [{'name': '装置', 'quote': '液冷设备'}, self.case.known('歧管'),
                 {'name': '分配装置', 'quote': 'CDU'}]
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'reuse', 'object_id': self.identity,
             'reason': '目录核验通过'}], 'path_adjustments': [
            {'path_id': 'p', 'source': 'm', 'quote': 'CDU与歧管', 'reason': '分别保留',
             'paths': [[0, 1, 2], [0]]}]}
        self.case.prepare_catalog(nodes, aw, self.reuse)
        result = self.case.commit()
        self.assertEqual({('歧管', 'CDU'), ('液冷设备',)},
                         {tuple(n['quote'] for n in p['nodes']) for p in load_paths(self.case.db, 'm')})
        self.assertEqual([self.identity, self.identity], [c['object_id'] for c in result['cw_outputs']])

    def test_aw_cannot_force_different_catalog_targets_into_one_prefix(self):
        other = self.case.known('冷板')['object_id']
        nodes = [{'name': '装置', 'quote': '液冷设备'}, {'name': '板件', 'quote': '冷板'},
                 self.case.known('歧管')]
        rows = [{'path_id': 'p', 'position': pos, 'action': 'reuse', 'object_id': self.identity,
                 'reason': '试图把另一个正式对象折叠到首节点'} for pos in (0, 1)]

        def different_targets(request):
            identity = other if request['quote'] == '冷板' else self.identity
            return dict(self.reuse(request), object_id=identity)

        self.case.prepare_catalog(nodes, {'decision': 'approve', 'path_review': rows}, different_targets)
        self.case.assert_unchanged('重复对象')

    def test_independent_identical_creates_are_not_proof_of_identity(self):
        nodes = [{'name': '设备', 'quote': '液冷设备'}, {'name': '设备规格', 'quote': 'CDU'}]
        ref = 'new:' + stable_id('ref', 'm', 'p', 0)
        aw = {'decision': 'approve', 'path_review': [
            {'path_id': 'p', 'position': 0, 'action': 'new', 'ref': ref, 'reason': '已有目录审核',
             'source': 'm', 'quote': '液冷设备'}]}

        def create(request):
            return dict(self.case.create(request), name='液冷单元', one_liner='定义', scope_hint='范围')

        self.case.prepare_catalog(nodes, aw, create)
        self.case.assert_unchanged('前缀与末端指向同一对象|created object name or alias conflicts')
