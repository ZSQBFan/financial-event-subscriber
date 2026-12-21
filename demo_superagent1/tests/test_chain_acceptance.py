"""Persistent end-to-end acceptance tests for proposal chains."""
from __future__ import annotations

import json
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.tests.chain_acceptance_fixture import (
    ChainAcceptanceFixture,
    ChainAcceptanceModel,
    EventLog,
    deliver_to_sqlite,
    message,
    proposal,
)


class ProposalChainAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.fixture = ChainAcceptanceFixture(Path(self.temporary_directory.name))
        self.addCleanup(self.fixture.close)

    def test_slow_router_can_be_extended_while_unrelated_message_delivers(self):
        slow_started = threading.Event()
        unrelated_delivered = threading.Event()
        events = EventLog()

        def route(item, incoming, context):
            if incoming['id'] == 'A':
                slow_started.set()
                self.assertTrue(unrelated_delivered.wait(5), 'independent C delivery waited for slow A routing')
                extension = self.fixture.wait_for_route('B', state='routed', action='group')
                events.add('A-plan-returning')
                self.assertIsNotNone(extension['chain_id'])
                return {'action': 'new'}

            if incoming['id'] == 'B':
                self.assertTrue(slow_started.wait(5), 'B was routed before A entered the model')
                candidate, = [row for row in context['pending_query_results'] if row.get('mid') == 'A']
                self.assertEqual(candidate['state'], 'routing')
                self.assertTrue(candidate['eligible'], 'a routing-in-progress proposal must accept an earlier extension')
                self.assertIn(candidate['tid'], context['group_candidate_ids'])
                events.add('B-overlapped-A')
                return {'action': 'group', 'ticket_id': candidate['tid']}

            return {'action': 'new'}

        def review(ticket, evidence):
            if ticket['proposed_name'] == 'C':
                events.add('C-review')

        model = ChainAcceptanceModel(
            {'A': [proposal('A')], 'B': [proposal('B')], 'C': [proposal('C')]},
            plan=route,
            review=review,
        )
        self.fixture.enqueue(message('A', 'A'), message('B', 'B'), message('C', 'C'))
        report = self.fixture.run(
            model,
            taggers=3,
            reviewers=3,
            router_concurrency=3,
            multiplier=2,
            deliver=deliver_to_sqlite(self.fixture, events, {'C': unrelated_delivered}),
        )

        routes = {row['mid']: row for row in self.fixture.route_rows()}
        self.assertEqual(report['intake_failed'], 0, {'report': report, 'routes': routes})
        self.assertEqual(report['delivered'], 3, {'report': report, 'routes': routes})
        self.assertEqual(routes['B']['target_tid'], routes['A']['tid'])
        self.assertEqual(routes['B']['action'], 'group')
        self.assertEqual(routes['B']['chain_id'], routes['A']['chain_id'])
        self.assertGreater(routes['B']['chain_position'], routes['A']['chain_position'])
        observed = events.snapshot()
        self.assertLess(observed.index('B-overlapped-A'), observed.index('A-plan-returning'))
        self.assertLess(observed.index('C-delivering'), observed.index('A-plan-returning'))

    def test_linking_an_inflight_predecessor_moves_its_committed_successor_chain(self):
        a_started = threading.Event()
        review_order = []
        review_lock = threading.Lock()

        def route(item, incoming, context):
            if incoming['id'] == 'A':
                a_started.set()
                self.fixture.wait_for_route('B', state='routed', action='group')
                target, = [row for row in context['pending_query_results'] if row.get('mid') == 'X']
                return {'action': 'group', 'ticket_id': target['tid']}
            if incoming['id'] == 'B':
                self.assertTrue(a_started.wait(5), 'B did not observe A in flight')
                target, = [row for row in context['pending_query_results'] if row.get('mid') == 'A']
                self.assertEqual(target['state'], 'routing')
                return {'action': 'group', 'ticket_id': target['tid']}
            return {'action': 'new'}

        def record_review(ticket, evidence):
            with review_lock:
                review_order.append(ticket['proposed_name'])

        model = ChainAcceptanceModel(
            {'X': [proposal('X')], 'A': [proposal('A')], 'B': [proposal('B')]},
            plan=route,
            review=record_review,
        )
        self.fixture.enqueue(message('X', 'X'), message('A', 'A'), message('B', 'B'))
        report = self.fixture.run(model, taggers=3, reviewers=3, router_concurrency=3, multiplier=2)

        routes = {row['mid']: row for row in self.fixture.route_rows()}
        self.assertEqual(report['intake_failed'], 0, {'report': report, 'routes': routes})
        self.assertEqual(report['delivered'], 3)
        self.assertEqual(len({routes[mid]['chain_id'] for mid in ('X', 'A', 'B')}), 1)
        self.assertEqual([routes[mid]['chain_position'] for mid in ('X', 'A', 'B')], [0, 1, 2])
        self.assertEqual(review_order, ['X', 'A', 'B'])
        self.assertEqual([row['message_id'] for row in self.fixture.db.all(
            'SELECT e.message_id FROM ticket_evidence e JOIN proposal_routes p ON p.tid=e.ticket_id '
            'ORDER BY p.chain_position')], ['X', 'A', 'B'])
        group = self.fixture.db.one('SELECT group_id FROM tickets WHERE id=?', (routes['X']['tid'],))['group_id']
        research = self.fixture.db.one('SELECT research_body,research_decision_id FROM ticket_groups WHERE id=?',
                                       (group,))
        self.assertTrue(research['research_body'])
        self.assertIsNotNone(research['research_decision_id'])

    def test_completed_chain_accepts_multiple_new_sources_once(self):
        seed_model = ChainAcceptanceModel(
            {'X': [proposal('X')]},
            plan=lambda item, incoming, context: {'action': 'new'},
        )
        self.fixture.enqueue(message('X', 'X'))
        first = self.fixture.run(seed_model, taggers=1, reviewers=1, router_concurrency=1)
        self.assertEqual(first['delivered'], 1)
        original_decisions = self.fixture.db.one(
            'SELECT COUNT(*) FROM worker_decisions WHERE ticket_id=?',
            (self.fixture.db.one("SELECT tid FROM proposal_routes WHERE mid='X'")['tid'],),
        )[0]

        def append(item, incoming, context):
            target, = [row for row in context['pending_query_results'] if row.get('mid') == 'X']
            self.assertTrue(target['eligible'])
            return {'action': 'group', 'ticket_id': target['tid']}

        model = ChainAcceptanceModel(
            {'B': [proposal('B')], 'C': [proposal('C')]},
            plan=append,
        )
        self.fixture.enqueue(message('B', 'B'), message('C', 'C'))
        second = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2, multiplier=2)

        routes = {row['mid']: row for row in self.fixture.route_rows()}
        members = [routes[mid] for mid in ('X', 'B', 'C')]
        self.assertEqual(second['intake_failed'], 0, {'report': second, 'routes': routes})
        self.assertEqual(second['delivered'], 2)
        self.assertEqual(len({row['chain_id'] for row in members}), 1)
        self.assertEqual(sorted(row['chain_position'] for row in members), [0, 1, 2])
        self.assertEqual(len({row['tid'] for row in members}), 3)
        self.assertEqual(original_decisions, 1)
        self.assertEqual(self.fixture.db.one(
            'SELECT COUNT(*) FROM worker_decisions WHERE ticket_id=?', (routes['X']['tid'],)
        )[0], original_decisions)
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM ticket_evidence WHERE ticket_id IN (?,?,?)',
                                             tuple(row['tid'] for row in members))[0], 3)

    def test_detail_inspection_of_inflight_proposal_is_audited_and_resolved(self):
        a_started = threading.Event()
        b_requests = 0
        detail_contexts = []

        def route(item, incoming, context):
            nonlocal b_requests
            if incoming['id'] == 'A':
                a_started.set()
                self.fixture.wait_for_route('B', state='routed', action='group')
                return {'action': 'new'}
            self.assertTrue(a_started.wait(5), 'A did not enter routing before B')
            candidate, = [row for row in context['pending_query_results'] if row.get('mid') == 'A']
            if b_requests == 0:
                b_requests += 1
                self.assertNotIn('quote', candidate)
                self.assertNotIn('message', candidate)
                self.assertNotIn('evidence', candidate)
                return {'action': 'inspect_detail', 'ticket_id': candidate['tid']}
            b_requests += 1
            detail_contexts.append(candidate)
            return {'action': 'group', 'ticket_id': candidate['tid']}

        model = ChainAcceptanceModel(
            {'A': [proposal('A')], 'B': [proposal('B')]},
            plan=route,
        )
        self.fixture.enqueue(message('A', 'A'), message('B', 'B'))
        report = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2, multiplier=2)

        routes = {row['mid']: row for row in self.fixture.route_rows()}
        self.assertEqual(report['intake_failed'], 0, {'report': report, 'routes': routes})
        self.assertEqual(report['delivered'], 2)
        inspected, = detail_contexts
        self.assertEqual(inspected['detail']['review_status'], 'not_created')
        self.assertEqual(inspected['detail']['evidence'][0]['message']['id'], 'A')
        self.assertEqual(inspected['detail']['evidence'][0]['quote'], 'A')
        self.assertEqual(self.fixture.db.one(
            "SELECT COUNT(*) FROM query_audit WHERE message_id='B' "
            "AND operation='get_tag_review_ticket_detail'"
        )[0], 1)
        edge = (routes['B']['tid'], routes['A']['tid'])
        self.assertEqual([tuple(row) for row in self.fixture.db.all(
            'SELECT ticket_id,inspected_ticket_id FROM ticket_inspections')], [edge])

    def test_same_message_reviews_serialize_while_another_message_overlaps(self):
        m_one_review_started = threading.Event()
        n_one_review_started = threading.Event()
        first_message_reviewed = threading.Event()
        m_one_started = threading.Event()
        repeat_candidate_seen = threading.Event()
        same_message_requests = 0
        inspection_contexts = []
        repeat_attach_candidates = []
        repeat_target_ids = []
        review_names = []
        review_names_lock = threading.Lock()

        def review(ticket, evidence):
            name = ticket['proposed_name']
            with review_names_lock:
                review_names.append(name)
            if name == 'M-one':
                m_one_review_started.set()
                self.assertTrue(n_one_review_started.wait(5),
                                f'independent N review did not overlap; started={review_names}')
            elif name == 'N-one':
                n_one_review_started.set()
                self.assertTrue(m_one_review_started.wait(5),
                                f'M-one review did not overlap independent N; started={review_names}')
            elif name == 'M-two':
                self.assertTrue(first_message_reviewed.is_set(), 'same-message reviews overlapped')

        def route(item, incoming, context):
            nonlocal same_message_requests
            if item['name'] == 'M-one':
                m_one_started.set()
                self.assertTrue(repeat_candidate_seen.wait(5), 'case-folded proposal did not inspect its peer')
                self.fixture.wait_for_route('M', state='routed', action='group')
                return {'action': 'new'}
            if item['name'] == 'm-one':
                self.assertTrue(m_one_started.wait(5), 'same-message predecessor did not enter routing')
                target, = [row for row in context['pending_query_results']
                           if row.get('mid') == 'M' and row.get('proposed_name') == 'M-one']
                repeat_attach_candidates.extend(context['attach_candidate_ids'])
                repeat_target_ids.append(target['tid'])
                repeat_candidate_seen.set()
                return {'action': 'new'}
            if item['name'] != 'M-two':
                return {'action': 'new'}
            self.assertTrue(m_one_started.wait(5), 'same-message predecessor did not enter routing')
            target, = [row for row in context['pending_query_results']
                       if row.get('mid') == 'M' and row.get('proposed_name') == 'M-one']
            if same_message_requests == 0:
                same_message_requests += 1
                return {'action': 'inspect_detail', 'ticket_id': target['tid']}
            same_message_requests += 1
            inspection_contexts.append(target)
            return {'action': 'group', 'ticket_id': target['tid']}

        def review_completed(ticket, evidence):
            if ticket['proposed_name'] == 'M-one':
                first_message_reviewed.set()

        model = ChainAcceptanceModel(
            {'M': [proposal('M-one'), proposal('M-two'), proposal('m-one')], 'N': [proposal('N-one')]},
            plan=route,
            review=review,
            review_completed=review_completed,
        )
        self.fixture.enqueue(message('M', 'M-one', 'M-two', 'm-one'), message('N', 'N-one'))
        report = self.fixture.run(model, taggers=2, reviewers=3, router_concurrency=3, multiplier=2)

        self.assertEqual(report['intake_failed'], 0, report)
        self.assertEqual(report['review_failed'], 0, report)
        self.assertEqual(report['delivered'], 2)
        self.assertTrue(first_message_reviewed.is_set())
        m_routes = {json.loads(row['item_json'])['name']: row for row in self.fixture.route_rows()
                    if row['mid'] == 'M'}
        self.assertEqual(m_routes['M-two']['action'], 'group')
        self.assertEqual(m_routes['M-two']['target_tid'], m_routes['M-one']['tid'])
        self.assertEqual(m_routes['M-two']['chain_id'], m_routes['M-one']['chain_id'])
        self.assertEqual(m_routes['m-one']['action'], 'new')
        self.assertNotIn(repeat_target_ids[0], repeat_attach_candidates,
                         'same-message evidence must not be offered as attach')
        self.assertEqual(inspection_contexts[0]['detail']['evidence'][0]['message']['id'], 'M')
        self.assertEqual([tuple(row) for row in self.fixture.db.all(
            'SELECT ticket_id,inspected_ticket_id FROM ticket_inspections')],
            [(m_routes['M-two']['tid'], m_routes['M-one']['tid'])])
        self.assertEqual(self.fixture.db.one(
            "SELECT COUNT(*) FROM query_audit WHERE message_id='M' "
            "AND operation='get_tag_review_ticket_detail'"
        )[0], 1)

    def test_retry_failed_resumes_only_failed_proposal_and_delivers_once(self):
        attempts = {'P-retry': 0}

        def route(item, incoming, context):
            if item['name'] == 'P-retry':
                attempts['P-retry'] += 1
                if attempts['P-retry'] == 1:
                    raise RuntimeError('one-shot router fixture failure')
            return {'action': 'new'}

        model = ChainAcceptanceModel(
            {'P': [proposal('P-good'), proposal('P-retry')], 'Q': [proposal('Q-alone')]},
            plan=route,
        )
        self.fixture.enqueue(message('P', 'P-good', 'P-retry'), message('Q', 'Q-alone'))
        first = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2, multiplier=2)

        first_routes = {json.loads(row['item_json'])['name']: row for row in self.fixture.route_rows()}
        self.assertEqual(first['intake_failed'], 1, {'report': first, 'routes': first_routes})
        self.assertEqual(first['delivered'], 1)
        self.assertEqual(first_routes['P-good']['state'], 'routed')
        self.assertEqual(first_routes['P-retry']['state'], 'failed')
        self.assertEqual(first_routes['Q-alone']['state'], 'routed')
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM tickets WHERE proposed_name=?',
                                             ('P-good',))[0], 1)

        recovered = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2,
                                     multiplier=2, retry_failed=True)
        routes = self.fixture.route_rows()
        p_routes = [row for row in routes if row['mid'] == 'P']
        routes_by_name = {json.loads(row['item_json'])['name']: row for row in routes}
        self.assertEqual(recovered['intake_failed'], 0, {'report': recovered, 'routes': routes})
        self.assertEqual(recovered['delivered'], 1)
        self.assertEqual(len(p_routes), 2)
        self.assertTrue(all(row['state'] == 'routed' for row in p_routes))
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM tickets WHERE proposed_name=?',
                                             ('P-good',))[0], 1)
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM tickets WHERE proposed_name=?',
                                             ('P-retry',))[0], 1)
        self.assertEqual(routes_by_name['P-good']['state'], 'routed')
        self.assertEqual(routes_by_name['P-retry']['state'], 'routed')
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM ticket_evidence WHERE message_id=?',
                                             ('P',))[0], 2)
        self.assertEqual(self.fixture.db.one('SELECT COUNT(*) FROM handoff_delivery WHERE status=?',
                                             ('delivered',))[0], 2)
        self.assertTrue(all(self.fixture.db.one(
            "SELECT attempt FROM stage_ledger WHERE message_id=? AND stage='tagger'", (mid,)
        )['attempt'] == 1 for mid in ('P', 'Q')))

    def test_failed_predecessor_preserves_successor_route_and_unrelated_delivery(self):
        predecessor_attempts = 0
        successor_attempts = 0
        predecessor_started = threading.Event()

        def route(item, incoming, context):
            nonlocal predecessor_attempts, successor_attempts
            if item['name'] == 'P-fail':
                predecessor_attempts += 1
                if predecessor_attempts == 1:
                    predecessor_started.set()
                    self.fixture.wait_for_route('P', state='routed', action='group')
                    raise RuntimeError('one-shot predecessor route failure')
                return {'action': 'new'}
            if item['name'] == 'P-successor':
                successor_attempts += 1
                self.assertTrue(predecessor_started.wait(5), 'predecessor did not enter routing')
                target, = [row for row in context['pending_query_results']
                           if row.get('mid') == 'P' and row.get('proposed_name') == 'P-fail']
                return {'action': 'group', 'ticket_id': target['tid']}
            return {'action': 'new'}

        model = ChainAcceptanceModel(
            {'P': [proposal('P-fail'), proposal('P-successor')], 'Q': [proposal('Q-independent')]},
            plan=route,
        )
        self.fixture.enqueue(message('P', 'P-fail', 'P-successor'), message('Q', 'Q-independent'))
        first = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2, multiplier=2)

        first_routes = {json.loads(row['item_json'])['name']: row for row in self.fixture.route_rows()}
        self.assertEqual(
            (first['intake_failed'], first['intake_completed'], first['delivery_attempts'], first['delivered']),
            (1, 1, 1, 1),
            {'report': first, 'routes': first_routes},
        )
        self.assertEqual(first_routes['P-fail']['state'], 'failed')
        self.assertEqual(first_routes['P-successor']['state'], 'routed')
        self.assertEqual(first_routes['P-successor']['action'], 'group')
        self.assertEqual(first_routes['P-successor']['target_tid'], first_routes['P-fail']['tid'])
        self.assertEqual(first_routes['P-successor']['chain_id'], first_routes['P-fail']['chain_id'])
        self.assertGreater(first_routes['P-successor']['chain_position'], first_routes['P-fail']['chain_position'])
        self.assertEqual(first_routes['Q-independent']['state'], 'routed')
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM handoffs WHERE message_id='Q'")[0], 1)
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM handoffs WHERE message_id='P'")[0], 0)

        recovered = self.fixture.run(model, taggers=2, reviewers=2, router_concurrency=2,
                                     multiplier=2, retry_failed=True)
        routes = {json.loads(row['item_json'])['name']: row for row in self.fixture.route_rows()}
        self.assertEqual(
            (recovered['intake_failed'], recovered['intake_completed'],
             recovered['delivery_attempts'], recovered['delivered']),
            (0, 1, 1, 1),
            {'report': recovered, 'routes': routes},
        )
        self.assertEqual(predecessor_attempts, 2)
        self.assertEqual(successor_attempts, 1)
        self.assertEqual(routes['P-fail']['state'], 'routed')
        self.assertEqual(routes['P-successor']['state'], 'routed')
        self.assertEqual(routes['P-successor']['action'], 'group')
        self.assertEqual(routes['P-successor']['target_tid'], routes['P-fail']['tid'])
        self.assertEqual(routes['P-successor']['chain_id'], routes['P-fail']['chain_id'])
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM tickets WHERE proposed_name='P-successor'")[0], 1)
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM tickets WHERE proposed_name='P-fail'")[0], 1)
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM handoffs WHERE message_id='Q'")[0], 1)
        self.assertEqual(self.fixture.db.one("SELECT COUNT(*) FROM handoffs WHERE message_id='P'")[0], 1)

    def test_terminal_review_failure_releases_successor_without_tagging_failed_object(self):
        reviewed = []

        def route(item, incoming, context):
            if item['name'] == 'P-successor':
                target, = [row for row in context['pending_query_results']
                           if row.get('mid') == 'P' and row.get('proposed_name') == 'P-fail']
                return {'action': 'group', 'ticket_id': target['tid']}
            return {'action': 'new'}

        class TerminalFailureModel(ChainAcceptanceModel):
            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                reviewed.append(ticket['proposed_name'])
                result = super().review(ticket, evidence, index, feedback, history_lookup)
                if ticket['proposed_name'] == 'P-fail':
                    result.payload['decision'] = 'invalid'
                return result

        model = TerminalFailureModel(
            {'P': [proposal('P-fail'), proposal('P-successor')]},
            plan=route,
        )
        self.fixture.enqueue(message('P', 'P-fail', 'P-successor'))
        report = self.fixture.run(model, taggers=1, reviewers=1, router_concurrency=1, multiplier=2)

        routes = {json.loads(row['item_json'])['name']: row for row in self.fixture.route_rows()}
        self.assertEqual(report['intake_failed'], 0, {'report': report, 'routes': routes})
        self.assertEqual(report['review_failed'], 1, {'report': report, 'routes': routes})
        self.assertEqual(report['delivered'], 1)
        self.assertGreaterEqual(reviewed.count('P-fail'), 1)
        self.assertEqual(reviewed[-1], 'P-successor')
        self.assertLess(routes['P-fail']['chain_position'], routes['P-successor']['chain_position'])
        failed = self.fixture.db.one('SELECT status FROM tickets WHERE id=?', (routes['P-fail']['tid'],))
        successor = self.fixture.db.one('SELECT status FROM tickets WHERE id=?', (routes['P-successor']['tid'],))
        self.assertEqual('failed', failed['status'])
        self.assertEqual('completed', successor['status'])
        self.assertIsNone(self.fixture.db.one("SELECT 1 FROM message_tags WHERE message_id='P' AND tag_name='P-fail'"))
        self.assertIsNotNone(self.fixture.db.one(
            "SELECT 1 FROM message_tags WHERE message_id='P' AND tag_name='P-successor'"))
        handoff = self.fixture.db.one("SELECT status,payload_json FROM handoffs WHERE message_id='P'")
        self.assertEqual('ready', handoff['status'])
        self.assertEqual(['P-successor'], [row['tag_name'] for row in json.loads(handoff['payload_json'])['tags']])


if __name__ == '__main__':
    unittest.main()
