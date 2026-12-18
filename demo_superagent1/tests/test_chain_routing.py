from __future__ import annotations

import unittest
from pathlib import Path
from contextlib import closing
import json
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.flow import chains
from demo_superagent1.flow.routing import _ticket_candidates, current_route_claim, route_claim
from demo_superagent1.flow.tickets import ticket_detail, ticket_outline


class RouteClaimTests(unittest.TestCase):
    def test_claim_is_visible_only_inside_generator_resume_scope(self):
        with route_claim('claim-1'):
            self.assertEqual('claim-1', current_route_claim())
        self.assertIsNone(current_route_claim())

    def test_nested_claim_restores_outer_token(self):
        with route_claim('claim-1'):
            with route_claim('claim-2'):
                self.assertEqual('claim-2', current_route_claim())
            self.assertEqual('claim-1', current_route_claim())


class RouterChainPromptTests(unittest.TestCase):
    def test_prompt_explains_chain_order_and_pending_target_constraints(self):
        prompt = (Path(__file__).parents[1] / 'prompts' / 'router-prompt.txt').read_text()
        self.assertIn('chain_context', prompt)
        self.assertIn('不可作为成链目标', prompt)
        self.assertIn('更早开始路由', prompt)


class RoutingCandidatePoolTests(unittest.TestCase):
    def test_pending_candidate_is_inspectable_but_not_a_route_target(self):
        source = {'name': 'Current proposal', 'kind': 'theme', 'quote': 'Current evidence',
                  'scope_hint': 'Current scope'}
        peer = {'name': 'Earlier proposal', 'kind': 'theme', 'quote': 'Private evidence',
                'scope_hint': 'Earlier scope'}
        own_tid = chains.route_id('current', source)
        peer_tid = chains.route_id('earlier', peer)
        pool = [
            {'tid': own_tid, 'mid': 'current', 'item': source, 'state': 'routing', 'seq': 2,
             'chain_id': own_tid, 'chain_position': 0, 'eligible': False},
            {'tid': peer_tid, 'mid': 'earlier', 'item': peer, 'state': 'pending', 'seq': None,
             'chain_id': peer_tid, 'chain_position': 0, 'eligible': False},
        ]
        with closing(Database(':memory:')) as db, patch.object(chains, 'pool', return_value=pool):
            candidates, actions = _ticket_candidates(db, 'current', source, 30)

        self.assertEqual([peer_tid], list(candidates))
        self.assertFalse(candidates[peer_tid]['eligible'])
        self.assertEqual('pending', candidates[peer_tid]['state'])
        self.assertEqual([], actions['attach'])
        self.assertEqual([], actions['group'])
        self.assertNotIn('quote', candidates[peer_tid])
        self.assertNotIn('item', candidates[peer_tid])
        self.assertNotIn('Private evidence', repr(candidates[peer_tid]))

    def test_routing_candidates_are_actionable_with_compact_chain_context(self):
        source = {'name': 'Current proposal', 'kind': 'theme', 'quote': 'Current evidence',
                  'scope_hint': 'Current scope'}
        routing_item = {'name': 'Different proposal', 'kind': 'theme', 'quote': 'Routing evidence',
                        'scope_hint': 'Different scope'}
        same_message_item = {'name': 'Peer proposal', 'kind': 'theme', 'quote': 'Peer evidence',
                             'scope_hint': 'Peer scope'}
        own_tid = chains.route_id('current', source)
        routing_tid = chains.route_id('earlier', routing_item)
        peer_tid = chains.route_id('current', same_message_item)
        pool = [
            {'tid': own_tid, 'mid': 'current', 'item': source, 'state': 'routing', 'seq': 2,
             'chain_id': own_tid, 'chain_position': 0, 'eligible': False},
            {'tid': routing_tid, 'mid': 'earlier', 'item': routing_item, 'state': 'routing', 'seq': 1,
             'chain_id': routing_tid, 'chain_position': 0, 'eligible': True},
            {'tid': peer_tid, 'mid': 'current', 'item': same_message_item, 'state': 'routing', 'seq': 1,
             'chain_id': peer_tid, 'chain_position': 0, 'eligible': True},
        ]
        with closing(Database(':memory:')) as db, patch.object(chains, 'pool', return_value=pool):
            candidates, actions = _ticket_candidates(db, 'current', source, 30)

        self.assertEqual({routing_tid, peer_tid}, set(candidates))
        self.assertEqual({routing_tid, peer_tid}, set(actions['group']))
        self.assertEqual({'chain_id': routing_tid, 'position': 0, 'predecessor': None},
                         candidates[routing_tid]['chain_context'])

    def test_same_message_peer_can_be_grouped_but_never_attached(self):
        source = {'name': 'B', 'kind': 'theme', 'quote': 'B evidence', 'scope_hint': 'B scope'}
        peer = {'name': 'A', 'kind': 'theme', 'quote': 'A evidence', 'scope_hint': 'A scope'}
        own_tid = chains.route_id('same-message', source)
        peer_tid = chains.route_id('same-message', peer)
        pool = [
            {'tid': own_tid, 'mid': 'same-message', 'item': source, 'state': 'routing', 'seq': 2,
             'chain_id': own_tid, 'chain_position': 0, 'eligible': False},
            {'tid': peer_tid, 'mid': 'same-message', 'item': peer, 'state': 'routing', 'seq': 1,
             'chain_id': peer_tid, 'chain_position': 0, 'eligible': True},
        ]
        with closing(Database(':memory:')) as db, patch.object(chains, 'pool', return_value=pool):
            candidates, actions = _ticket_candidates(db, 'same-message', source, 30)

        self.assertIn(peer_tid, candidates)
        self.assertEqual([peer_tid], actions['group'])
        self.assertEqual([], actions['attach'])

    def test_pending_ticket_reads_keep_original_message_and_quote(self):
        item = {'name': 'Earlier proposal', 'kind': 'theme', 'quote': 'Private evidence',
                'scope_hint': 'Earlier scope', 'why': 'Source context'}
        message = {'id': 'earlier', 'title': 'Original title', 'body': 'Original body'}
        entry = {'tid': 'stable-ticket', 'mid': 'earlier', 'item': item, 'state': 'routing',
                 'seq': 1, 'chain_id': 'stable-ticket', 'chain_position': 0, 'eligible': False}
        with closing(Database(':memory:')) as db:
            db.conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                            'VALUES(?,?,?,?,?,?,?,?)',
                            ('earlier', 'fixture', 'event', message['title'], message['body'],
                             json.dumps(message), 'fixture-hash', now()))
            with patch.object(chains, 'get_proposal', return_value=entry):
                outline = ticket_outline(db, 'stable-ticket')
                detail = ticket_detail(db, 'stable-ticket')

        self.assertEqual('not_created', outline['review_status'])
        self.assertEqual('routing', outline['status'])
        self.assertEqual('Private evidence', detail['evidence'][0]['quote'])
        self.assertEqual(message, detail['evidence'][0]['message'])
        self.assertEqual('Source context', detail['evidence'][0]['why'])
        self.assertEqual('not_created', detail['review_status'])


if __name__ == '__main__':
    unittest.main()
