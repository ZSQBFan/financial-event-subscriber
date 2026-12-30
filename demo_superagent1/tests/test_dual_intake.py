"""Map actual Tagger gate output to AW and CW work without opening a database."""
from copy import deepcopy
import unittest

from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.flow.dual_worker import (DualWorkerContractError, catalog_request_fingerprint,
                                            validate_ticket_context)
from demo_superagent1.object_tagging import gate_objects


class TypedPathWorkTests(unittest.TestCase):
    def setUp(self):
        self.message = {'id': 'm1', 'title': '液冷设备', 'body': 'CDU 与歧管，冷板及耐压试验。'}
        self.index = [
            {'id': 'cooling', 'name': '液冷设备', 'scope_hint': '液冷设备', 'aliases': [],
             'assignable': True, 'parents': [], 'has_children': True},
            {'id': 'cdu', 'name': 'CDU', 'scope_hint': '冷量分配装置', 'aliases': [],
             'assignable': True, 'parents': ['cooling'], 'has_children': False},
        ]

    def gate(self, **payload):
        gated, errors = gate_objects(self.message, payload, self.index)
        self.assertEqual([], errors)
        return gated

    def build(self, gated):
        inputs = self.message, gated, self.index, 'snapshot', 'fp'
        before = deepcopy(inputs)
        work = build_typed_path_work(*inputs)
        self.assertEqual(before, inputs)
        self.assertEqual(work, build_typed_path_work(*inputs))
        return work

    def assert_context(self, ticket, role, path):
        self.assertEqual(ticket, validate_ticket_context(ticket.to_dict()))
        self.assertEqual(('TAGGER_' + role, role, 'tagger', None),
                         (ticket.ticket_type, ticket.worker_role, ticket.origin, ticket.parent_ticket_id))
        self.assertEqual(('m1', path['path_id'], 'snapshot', 'fp'),
                          (ticket.message_id, ticket.path_id, ticket.catalog_snapshot_id, ticket.catalog_fingerprint))

    def without_object_refs(self, path):
        result = deepcopy(path)
        for node in result['nodes']:
            node.pop('object_ref', None)
        return result

    def assert_frozen_refs(self, work):
        refs = [node.get('object_ref') for node in work['path']['nodes']]
        self.assertTrue(all(isinstance(ref, str) and ref.strip() for ref in refs))
        request_refs = {row['request']['object_ref'] for row in work['cw']}
        self.assertTrue(request_refs.issubset(set(refs)))

    def test_known_direct_path_becomes_one_aw_without_catalog_work(self):
        gated = self.gate(paths=[{'why': '设备主体', 'nodes': [
            {'object_id': 'cooling', 'quote': '液冷设备'}, {'object_id': 'cdu', 'quote': 'CDU'}]}])
        work, = self.build(gated)['paths']
        self.assertEqual(('PATH_ONLY', 'm1', []), (work['route'], work['source'], work['cw']))
        self.assertEqual(self.without_object_refs(gated['paths'][0]), self.without_object_refs(work['path']))
        self.assert_frozen_refs(work)
        self.assertIsNot(gated['paths'][0]['nodes'], work['path']['nodes'])
        self.assert_context(work['aw'], 'AW', work['path'])

    def test_root_only_tag_from_gate_gets_a_stable_aw_singleton_without_a_why(self):
        tag = {'object_id': 'cooling', 'quote': '液冷设备'}
        gated = self.gate(tags=[tag])
        self.assertNotIn('paths', gated)
        self.assertEqual([], gated['proposals'])
        result = self.build(gated)
        self.assertEqual(1, len(result['paths']))
        work, = result['paths']
        self.assertEqual(('PATH_ONLY', 'm1', []), (work['route'], work['source'], work['cw']))
        self.assert_context(work['aw'], 'AW', work['path'])
        self.assertTrue(work['path']['why'].strip())
        self.assertEqual([{**tag, 'name': '液冷设备', 'scope_hint': '液冷设备'}],
                         self.without_object_refs(work['path'])['nodes'])
        self.assert_frozen_refs(work)
        self.assertEqual(work['aw'], self.build(self.gate(tags=[{**tag, 'why': '另一说法'}]))['paths'][0]['aw'])

    def test_only_unknown_prefix_goes_to_cw_even_when_terminal_is_known(self):
        gated = self.gate(paths=[{'why': '设备与歧管', 'nodes': [
            {'name': '歧管', 'scope_hint': '管路', 'quote': '歧管'}, {'object_id': 'cdu', 'quote': 'CDU'}]}])
        work, = self.build(gated)['paths']
        path = gated['proposals'][0]['path']
        self.assertEqual('CATALOG_FIRST', work['route'])
        self.assertEqual(path, self.without_object_refs(work['path']))
        self.assert_frozen_refs(work)
        cw, = work['cw']
        self.assert_context(work['aw'], 'AW', path)
        self.assert_context(cw['context'], 'CW', path)
        self.assertNotEqual(work['aw'].ticket_id, cw['context'].ticket_id)
        request = cw['request']
        self.assertEqual('create', request['operation'])
        self.assertTrue(request['object_ref'].startswith('new:'))
        self.assertEqual(('歧管', '歧管', 'm1', 'm1', path['path_id'], path['why']),
                         tuple(request[k] for k in ('name', 'quote', 'source', 'message_id', 'path_id', 'reason')))
        self.assertEqual(catalog_request_fingerprint(request), cw['request_fingerprint'])

    def test_multiple_unknowns_keep_order_and_never_share_temporary_ids_across_paths(self):
        gated = self.gate(paths=[
            {'why': '多个新节点', 'nodes': [
                {'name': '冷板', 'scope_hint': '板', 'quote': '冷板'},
                {'name': '耐压试验', 'scope_hint': '试验', 'quote': '耐压试验'}]},
            {'why': '另一条路径', 'nodes': [{'name': '歧管', 'scope_hint': '管路', 'quote': '歧管'}]},
        ])
        first, second = self.build(gated)['paths']
        self.assertEqual(['CATALOG_FIRST'] * 2, [first['route'], second['route']])
        combined = first['cw'] + second['cw']
        self.assertEqual(['冷板', '耐压试验', '歧管'], [cw['request']['quote'] for cw in combined])
        self.assertEqual(['create'] * 3, [cw['request']['operation'] for cw in combined])
        self.assertEqual(3, len({cw['context'].ticket_id for cw in combined}))
        self.assertEqual(3, len({cw['request']['object_ref'] for cw in combined}))

    def test_path_and_object_proposal_dedupe_only_by_path_id(self):
        gated = self.gate(paths=[
            {'why': '设备主体', 'nodes': [{'object_id': 'cooling', 'quote': '液冷设备'},
                                          {'object_id': 'cdu', 'quote': 'CDU'}]},
            {'why': '单独讨论', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]},
        ])
        gated['paths'].append(deepcopy(gated['proposals'][0]['path']))
        result = self.build(gated)
        self.assertEqual([self.without_object_refs(path) for path in gated['paths']],
                         [self.without_object_refs(row['path']) for row in result['paths']])
        for work in result['paths']:
            self.assert_frozen_refs(work)
        self.assertEqual(['PATH_ONLY'] * 2, [row['route'] for row in result['paths']])
        self.assertEqual(2, len({row['aw'].ticket_id for row in result['paths']}))

    def test_nonobject_proposals_retain_original_data_outside_typed_paths(self):
        gated = self.gate(paths=[{'why': '设备', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        legacy = [{'kind': 'entity', 'quote': 'CDU', 'name': 'CDU'},
                  {'kind': 'theme', 'path': {'path_id': 'legacy'}, 'name': '液冷设备'}]
        gated['proposals'].extend(legacy)
        work = self.build(gated)
        self.assertEqual(1, len(work['paths']))
        self.assertEqual(legacy, work.get('legacy_items'))
        self.assertIsNot(legacy[1]['path'], work['legacy_items'][1]['path'])

    def test_independent_root_alongside_pending_path_preserves_legacy_tags(self):
        root = {'object_id': 'cooling', 'quote': '液冷设备'}
        gated = self.gate(tags=[{**root, 'why': '独立证据'}], paths=[{
            'why': '另一个设备讨论', 'nodes': [root, {'name': '歧管', 'quote': '歧管', 'scope_hint': '管路'}]}])
        legacy = {'kind': 'theme', 'name': '液冷设备', 'quote': '液冷设备'}
        gated['tags'].append(legacy)
        result = self.build(gated)
        self.assertEqual(['PATH_ONLY', 'CATALOG_FIRST'], [w['route'] for w in result['paths']])
        self.assertEqual('独立证据', result['paths'][0]['path']['why'])
        self.assertEqual([legacy], result['legacy_items'])
        self.assertIsNot(legacy, result['legacy_items'][0])

    def test_pathless_object_gets_same_singleton_id_as_tagger_path(self):
        node = {'name': '歧管', 'scope_hint': '液冷管路', 'quote': '歧管'}
        gated = self.gate(proposals=[{**node, 'why': '管路'}])
        equivalent = self.gate(paths=[{'nodes': [node], 'why': '不同说法'}])['proposals'][0]['path']
        work, = self.build(gated)['paths']
        self.assertEqual(equivalent['path_id'], work['aw'].path_id)
        self.assertEqual([node], self.without_object_refs(work['path'])['nodes'])
        self.assert_frozen_refs(work)
        self.assertEqual('CATALOG_FIRST', work['route'])
        self.assertEqual('m1', work['cw'][0]['request']['source'])  # not the legacy origin 'model'

    def test_explicit_catalog_requests_on_duplicate_proposal_survive_deduplication(self):
        self.index.append({**self.index[0], 'id': 'pipe', 'name': '管路'})
        gated = self.gate(paths=[{'why': '单独讨论', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        proposal, = gated['proposals']
        gated['paths'].append(deepcopy(proposal['path']))
        evidence = {'message_id': 'm1', 'source': 'm1', 'path_id': proposal['path']['path_id'],
                    'quote': 'CDU', 'reason': '复核归属', 'object_ref': 'cdu'}
        requests = [{**evidence, 'operation': 'reparent', 'old_parent_ref': 'cooling', 'parent_ref': 'pipe'},
                    {**evidence, 'operation': 'rename', 'new_name': '冷量分配装置'}]
        proposal['catalog_requests'] = requests
        work, = self.build(gated)['paths']
        self.assertEqual('CATALOG_FIRST', work['route'])
        self.assertEqual(requests, [cw['request'] for cw in work['cw']])
        self.assertEqual(2, len({cw['context'].ticket_id for cw in work['cw']}))

    def test_suggested_parents_are_separate_requests_bound_to_the_temporary_target(self):
        gated = self.gate(proposals=[{'name': '歧管', 'scope_hint': '分配管路', 'quote': '歧管',
                                      'why': '请求复核归属', 'suggested_parent_ids': ['cooling', 'cdu']}])
        gated['proposals'] *= 2
        work, = self.build(gated)['paths']
        self.assertEqual(['create', 'add_parent', 'add_parent'], [cw['request']['operation'] for cw in work['cw']])
        create, *edges = [cw['request'] for cw in work['cw']]
        self.assertEqual(['cooling', 'cdu'], [request['parent_ref'] for request in edges])
        for request in edges:
            self.assertEqual(create['object_ref'], request['object_ref'])
            self.assertEqual(('m1', '歧管', work['aw'].path_id),
                             (request['source'], request['quote'], request['path_id']))
            self.assertNotIn('placement', request)

    def test_missing_parent_without_any_reliable_endpoint_blocks_the_mapping(self):
        gated = self.gate(paths=[{'why': '本路径也有新对象', 'nodes': [
            {'object_id': 'cdu', 'quote': 'CDU'}, {'name': '歧管', 'scope_hint': '管路', 'quote': '歧管'}]}])
        path = gated['proposals'][0]['path']
        index = [self.index[0], {**self.index[1], 'parents': ['gone']}]
        with self.assertRaises(DualWorkerContractError) as error:
            build_typed_path_work(self.message, gated, index, 'snapshot', 'fp')
        self.assertIn('missing_parent', str(error.exception))
        self.assertIn(path['path_id'], str(error.exception))
        self.assertIn('CDU', str(error.exception))

    def test_known_conflicts_request_reuse_verification_only_for_the_explicit_id(self):
        gated = self.gate(paths=[{'why': '本路径也有新对象', 'nodes': [
            {'object_id': 'cdu', 'quote': 'CDU'}, {'name': '歧管', 'scope_hint': '管路', 'quote': '歧管'}]}])
        path = gated['proposals'][0]['path']
        for reason, changes in [('alias_collision', {'aliases': ['液冷设备']}),
                                ('name_conflict', {'name': '另一对象'}),
                                ('scope_conflict', {'scope_hint': '其他产品'})]:
            with self.subTest(reason=reason):
                index = [self.index[0], {**self.index[1], **changes}]
                work, = build_typed_path_work(self.message, gated, index, 'snapshot', 'fp')['paths']
                self.assertEqual('CATALOG_FIRST', work['route'])
                self.assertEqual(path, self.without_object_refs(work['path']))
                self.assert_frozen_refs(work)
                conflict, new = work['cw']
                request = conflict['request']
                self.assert_context(conflict['context'], 'CW', path)
                self.assertEqual(catalog_request_fingerprint(request), conflict['request_fingerprint'])
                self.assertEqual(('reuse', 'cdu', 'CDU', 'm1'),
                                 tuple(request[k] for k in ('operation', 'target_ref', 'quote', 'source')))
                self.assertIn(reason, request['reason'])
                self.assertTrue(request['object_ref'].startswith('new:'))
                self.assertNotEqual(new['request']['object_ref'], request['object_ref'])
                self.assertEqual('歧管', new['request']['name'])

    def test_inactive_or_disappeared_id_yields_named_candidate_not_an_invented_target(self):
        gated = self.gate(tags=[{'object_id': 'cooling', 'quote': '液冷设备'}])
        other = {**self.index[1], 'name': '液冷设备', 'parents': []}
        for index in ([other], [{**self.index[0], 'assignable': False}, other]):
            with self.subTest(index=index):
                work, = build_typed_path_work(self.message, gated, index, 'snapshot', 'fp')['paths']
                self.assertEqual('CATALOG_FIRST', work['route'])
                self.assertEqual('cooling', work['path']['nodes'][0]['object_id'])
                cw, = work['cw']
                request = cw['request']
                self.assert_context(cw['context'], 'CW', work['path'])
                self.assertEqual(catalog_request_fingerprint(request), cw['request_fingerprint'])
                self.assertEqual(('create', '液冷设备', '液冷设备', 'm1'),
                                 tuple(request[k] for k in ('operation', 'name', 'quote', 'source')))
                self.assertTrue(request['object_ref'].startswith('new:'))
                self.assertIn('unknown_or_inactive_object', request['reason'])
                self.assertIn('cooling', request['reason'])
                self.assertFalse({'target_ref', 'parent_ref'} & request.keys())

    def test_same_snapshot_gate_alias_collision_preserves_candidate_name_for_research(self):
        self.index[1]['aliases'] = ['液冷设备']
        gated = self.gate(tags=[{'object_id': 'cooling', 'quote': '液冷设备'}])
        work, = self.build(gated)['paths']
        self.assertEqual('CATALOG_FIRST', work['route'])
        cw, = work['cw']
        request = cw['request']
        self.assertEqual(('reuse', 'cooling'), (request['operation'], request['target_ref']))
        self.assertIn('alias_collision', request['reason'])
        self.assertIn('液冷设备', request['reason'])
        self.assertEqual(catalog_request_fingerprint(request), cw['request_fingerprint'])

    def test_unbound_or_noncontinuous_evidence_fails_closed(self):
        gated = self.gate(paths=[{'why': '设备', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        path = gated['proposals'][0]['path']
        request = {'operation': 'rename', 'object_ref': 'cdu', 'new_name': '冷量分配装置',
                   'message_id': 'm1', 'source': 'm1', 'path_id': path['path_id'], 'quote': 'CDU', 'reason': '复核'}
        for changes in ({'quote': 'CDU歧管'}, {'path_id': 'another'}, {'source': 'other', 'message_id': 'other'}):
            with self.subTest(changes=changes), self.assertRaises(DualWorkerContractError):
                self.build({'paths': [{**path, 'catalog_requests': [{**request, **changes}]}]})
        path['nodes'][0]['quote'] = 'CDU歧管'
        with self.assertRaisesRegex(DualWorkerContractError, 'quote'):
            self.build(gated)

    def test_catalog_signals_without_reliable_endpoints_require_coordinator_resolution(self):
        gated = self.gate(paths=[{'why': '设备', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        proposal, = gated['proposals']
        for changes in ({'reparent': True}, {'catalog_intent': 'rename'}, {'alias_collision': True},
                        {'suggested_parent_ids': ['not-in-snapshot']}, {'suggested_parent_ids': 'cooling'},
                        {'catalog_requests': {'operation': 'remove'}}):
            with self.subTest(changes=changes), self.assertRaises(DualWorkerContractError):
                self.build({'proposals': [{**proposal, **changes}]})

    def test_invalid_or_conflicting_path_cannot_replace_the_original(self):
        gated = self.gate(paths=[{'why': '设备', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        path = gated['proposals'][0]['path']
        for bad in (None, {}, {**path, 'nodes': []}, {**path, 'nodes': [{'quote': '歧管'}]},
                    {**path, 'nodes': [{'object_id': 'cooling', 'quote': '液冷设备'}]}):
            with self.subTest(path=bad), self.assertRaises(DualWorkerContractError):
                self.build({'paths': [bad], 'proposals': gated['proposals']})
        with self.assertRaises(DualWorkerContractError):
            self.build({'proposals': [{'kind': 'object', 'quote': 'CDU', 'why': '无对象身份'}]})

    def test_explicit_parent_request_needs_a_resolvable_endpoint_and_unique_evidence(self):
        gated = self.gate(paths=[{'why': '设备', 'nodes': [{'object_id': 'cdu', 'quote': 'CDU'}]}])
        path = gated['proposals'][0]['path']
        request = {'operation': 'add_parent', 'object_ref': 'cdu', 'parent_ref': 'cooling',
                   'message_id': 'm1', 'source': 'm1', 'path_id': path['path_id'], 'quote': 'CDU', 'reason': '复核'}
        for requests in ([{**request, 'parent_ref': 'missing'}], [{**request, 'object_ref': 'new:missing'}],
                         [request, {**request, 'quote': '液冷设备'}]):
            with self.subTest(requests=requests), self.assertRaises(DualWorkerContractError):
                self.build({'paths': [{**path, 'catalog_requests': requests}]})
