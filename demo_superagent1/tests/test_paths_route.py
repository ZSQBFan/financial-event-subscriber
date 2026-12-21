"""Path-specific routing identity and evidence contracts, without model calls."""
from contextlib import closing
import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.flow import chains
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.flow.routing import _persist_route, _route_proposal, _ticket_candidates
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.review_trees import DirectoryTrees, ticket_roots_many
from demo_superagent1.flow.tickets import _proposal_key, _routed_evidence, ticket_detail, ticket_outline
from demo_superagent1.model import ModelAdapter, ModelResult


def proposal(path_id, ancestor='Compute', leaf='Hopper'):
    return {'name': leaf, 'kind': 'object', 'quote': leaf, 'scope_hint': leaf,
            'why': 'The article discusses this chain',
            'path': {'path_id': path_id, 'why': 'Article chain', 'nodes': [
                {'name': ancestor, 'quote': ancestor, 'scope_hint': ancestor},
                {'name': leaf, 'quote': leaf, 'scope_hint': leaf}]}}


class PathRouteTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))

    def message(self, mid, proposals):
        message = {'id': mid, 'title': 'Compute Architecture Hopper Blackwell'}
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                         'VALUES(?,?,?,?,?,?,?,?)',
                         (mid, 'fixture', 'event', message['title'], '', json.dumps(message), mid, now()))
        set_stage(self.db, mid, 'tagger', 'completed', result={'proposals': proposals})

    def test_same_leaf_quote_different_paths_survive_registration_and_recovery(self):
        first, second = proposal('path-one'), proposal('path-two', 'Architecture')
        self.message('m', [first, second])
        chains.recover(self.db)
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM proposal_routes')[0])
        _persist_route(self.db, 'm', first, 'new', None)
        _persist_route(self.db, 'm', second, 'new', None)
        chains.recover(self.db)
        _persist_route(self.db, 'm', second, 'new', None)
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM tickets')[0])
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM ticket_evidence')[0])
        self.assertEqual({'routed'}, {row['state'] for row in self.db.all('SELECT state FROM proposal_routes')})

    def test_ticket_evidence_uses_persisted_proposal_path_even_after_checkpoint_changes(self):
        first, second = proposal('path-one'), proposal('path-two', 'Architecture')
        self.message('m', [first, second])
        _persist_route(self.db, 'm', first, 'new', None)
        _persist_route(self.db, 'm', second, 'new', None)
        set_stage(self.db, 'm', 'tagger', 'completed', result={'proposals': [first]})
        for item in (first, second):
            detail = ticket_detail(self.db, chains.route_id('m', item))
            self.assertEqual(item['path'], detail['evidence'][0]['candidate']['path'])
        coverage = {_proposal_key(row) for row in _routed_evidence(self.db, 'm')}
        self.assertEqual({_proposal_key(first), _proposal_key(second)}, coverage)
        self.assertEqual(2, len(coverage))

    def test_same_message_same_endpoint_different_paths_can_group_and_keep_own_evidence(self):
        first, second = proposal('path-one'), proposal('path-two', 'Architecture')
        self.message('m', [first, second])
        _persist_route(self.db, 'm', first, 'new', None)
        chains.start_sync_route(self.db, 'm', second)
        candidates, actions = _ticket_candidates(self.db, 'm', second, 30)
        first_tid = chains.route_id('m', first)
        self.assertEqual([first_tid], actions['group'])
        self.assertEqual([], actions['attach'])
        self.assertEqual(first['path'], candidates[first_tid]['path'])
        _persist_route(self.db, 'm', second, 'group', first_tid)
        self.assertEqual(second['path'], ticket_detail(self.db, chains.route_id('m', second))['evidence'][0]['candidate']['path'])
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM tickets')[0])

    def test_shared_new_ancestor_is_exposed_for_research_coordination(self):
        first, second = proposal('path-one'), proposal('path-two', leaf='Blackwell')
        self.message('a', [first])
        self.message('b', [second])
        _persist_route(self.db, 'a', first, 'new', None)
        chains.start_sync_route(self.db, 'b', second)
        candidates, actions = _ticket_candidates(self.db, 'b', second, 30)
        first_tid = chains.route_id('a', first)
        self.assertIn(first_tid, actions['group'])
        shared = candidates[first_tid]['path_context']['shared_nodes']
        self.assertEqual(['Compute'], [node['name'] for node in shared])
        _persist_route(self.db, 'b', second, 'group', first_tid)
        self.assertEqual(chains.get_proposal(self.db, first_tid)['chain_id'],
                         chains.get_proposal(self.db, chains.route_id('b', second))['chain_id'])

    def test_path_object_ids_follow_current_multi_parent_roots_for_dispatch(self):
        item = proposal('path-one')
        item['path']['nodes'][0]['object_id'] = 'child'
        self.message('m', [item])
        _persist_route(self.db, 'm', item, 'new', None)
        tid = chains.route_id('m', item)
        tickets = [{'id': tid, 'kind': 'object'}]
        trees = DirectoryTrees([{'id': 'root-a', 'parents': [], 'assignable': True},
                                {'id': 'root-b', 'parents': [], 'assignable': True},
                                {'id': 'child', 'parents': ['root-a'], 'assignable': True}])
        self.assertEqual({'root-a'}, ticket_roots_many(self.db, tickets, trees)[tid])
        trees = DirectoryTrees([{'id': 'root-b', 'parents': [], 'assignable': True},
                                {'id': 'child', 'parents': ['root-b'], 'assignable': True}])
        self.assertEqual({'root-b'}, ticket_roots_many(self.db, tickets, trees)[tid])
        detail = {'id': tid, 'kind': 'object', 'evidence': [{'candidate': {
            **item, 'path': {'nodes': [{'object_id': 'root-b'}]}}}]}
        self.assertEqual({'root-b'}, ticket_roots_many(self.db, [detail], trees)[tid])

    def test_cross_message_attach_reuses_research_but_preserves_independent_path_evidence(self):
        first, second = proposal('path-one'), proposal('path-two', 'Architecture')
        self.message('a', [first])
        self.message('b', [second])
        _persist_route(self.db, 'a', first, 'new', None)
        first_tid = chains.route_id('a', first)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='completed',decision_json=?,research_body=? WHERE id=?",
                         (json.dumps({'decision': 'approve', 'tag_name': 'Hopper'}), 'Shared architecture research', first_tid))
        chains.start_sync_route(self.db, 'b', second)
        candidates, actions = _ticket_candidates(self.db, 'b', second, 30)
        self.assertIn(first_tid, actions['attach'])
        self.assertEqual(first['path'], candidates[first_tid]['path'])
        _persist_route(self.db, 'b', second, 'attach', first_tid)
        second_tid = chains.route_id('b', second)
        detail = ticket_detail(self.db, second_tid)
        self.assertEqual(first_tid, detail['reused_from'])
        self.assertEqual(2, detail['round'])
        self.assertEqual(second['path'], detail['evidence'][0]['candidate']['path'])
        self.assertEqual(first['path'], detail['prior_rounds'][0]['evidence'][0]['candidate']['path'])
        # Loss of the mutable Tagger checkpoint still leaves authoritative routed evidence.
        with self.db.transaction() as conn:
            conn.execute('DELETE FROM stage_ledger')
        chains.recover(self.db)
        self.assertEqual(second['path'], ticket_detail(self.db, second_tid)['evidence'][0]['candidate']['path'])
        self.assertEqual(2, self.db.one('SELECT COUNT(*) FROM proposal_routes')[0])

    def test_outline_exposes_exact_path_before_and_after_formal_ticket_creation(self):
        item = proposal('path-one')
        self.message('m', [item])
        chains.start_sync_route(self.db, 'm', item)
        tid = chains.route_id('m', item)
        self.assertEqual(item['path'], ticket_outline(self.db, tid)['path'])
        _persist_route(self.db, 'm', item, 'new', None)
        self.assertEqual(item['path'], ticket_outline(self.db, tid)['path'])

    def test_router_request_and_model_audit_distinguish_same_endpoint_paths(self):
        first, second = proposal('path-one'), proposal('path-two', 'Architecture')
        self.message('m', [first, second])
        first_tid = chains.route_id('m', first)
        model = ModelAdapter('fake')
        calls = []
        replies = iter([{'action': 'new'}, {'action': 'inspect_detail', 'ticket_id': first_tid},
                        {'action': 'group', 'ticket_id': first_tid}])

        def plan(item, message, context, **kwargs):
            calls.append((item, context))
            return ModelResult(next(replies), 'fake', 'fixture', '', 0)

        with patch.object(model, 'plan_proposal', side_effect=plan):
            for item in (first, second):
                run_inline(_route_proposal(self.db, 'm', {'id': 'm'}, item, model))
        self.assertEqual(second['path'], calls[-1][0]['path'])
        inspected = calls[-1][1]['pending_query_results'][0]['detail']
        self.assertEqual(first['path'], inspected['evidence'][0]['candidate']['path'])
        roles = [row['role'] for row in self.db.all('SELECT role FROM model_runs')]
        self.assertTrue(any('path-one' in role for role in roles), roles)
        self.assertTrue(any('path-two' in role for role in roles), roles)


if __name__ == '__main__':
    unittest.main()
