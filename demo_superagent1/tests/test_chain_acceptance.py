"""Business acceptance of typed article units and CW research chains."""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, approve_article, article, existing, path, seed_object,
)


def result(payload=None, *, error=None):
    return ModelResult(payload, 'fake', 'fixture', 'typed research test', 0, error=error)


class ConfirmingModel(TypedPathsAcceptanceModel):
    """Use an AW child to research a known object without changing the catalog."""

    def __init__(self, paths, *, needs_child, router=None, cw=None):
        super().__init__(paths, aw=self.confirm, cw=cw or self.reuse)
        self.needs_child = needs_child
        self.router = router

    def confirm(self, ticket, message, context):
        payload = approve_article(message)
        node = context['path']['nodes'][-1]
        if self.needs_child(message['id'], node['quote']) and 'provisional_catalog_snapshot' not in context:
            payload['catalog_requests'] = [dict(operation='reuse', object_ref=f'new:confirm-{ticket.path_id}',
                                                target_ref=node['object_id'], message_id=ticket.message_id,
                                                path_id=ticket.path_id, source=ticket.message_id, quote=node['quote'],
                                                reason='Verify the known object scope before article review.')]
        return payload

    def plan_cw_research(self, request, message, routing, *, local_tool):
        fallback = super().plan_cw_research(request, message, routing, local_tool=local_tool)
        return self.router(request, message, routing, local_tool) if self.router else fallback

    @staticmethod
    def reuse(ticket, request, message, context):
        return {'decision': 'reuse', 'object_ref': request['object_ref'], 'object_id': request['target_ref'],
                'reason': 'The source fits the existing object scope.'}


def head_for(routing, quote):
    return next(row['ticket_id'] for row in routing['pending_query_results'] if row['request']['quote'] == quote)


class TypedChainAcceptanceTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.source, self.sink = directory / 'source.sqlite', directory / 'sink.sqlite'
        self.db = self.enterContext(closing(Database(self.source)))
        self.deliveries = []

    def fixture_paths(self, **messages):
        names = dict.fromkeys(name for group in messages.values() for name in group)
        ids = {name: seed_object(self.db, name) for name in names}
        return {mid: [path(existing(ids[name], name)) for name in group] for mid, group in messages.items()}

    def queue(self, **messages):
        for mid, names in messages.items():
            enqueue(self.db, article(mid, *names))

    def deliver(self, payload):
        self.deliveries.append(payload)
        return sqlite_delivery(self.sink, payload)

    def drain(self, model, **kwargs):
        stats = run_pipeline(self.db, model, kwargs.pop('deliver', self.deliver), poll_interval=.001, **kwargs)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_inspections')[0], 0)
        return stats

    def assert_delivered(self, model, count, **kwargs):
        stats = self.drain(model, **kwargs)
        self.assertEqual((stats['intake_failed'], stats['dual_ticket_failed_rows'], stats['delivered']),
                         (0, 0, count), (stats, self.rows(state='FAILED')))

    def rows(self, *, role=None, state=None, mid=None):
        return [dict(row) for row in self.db.all('SELECT * FROM dual_tickets ORDER BY rowid')
                if (role is None or row['worker_role'] == role) and (state is None or row['state'] == state)
                and (mid is None or row['message_id'] == mid)]

    def assert_path_tags(self, mid, *names):
        self.assertCountEqual([node['name'] for saved in load_paths(self.db, mid) for node in saved['nodes']], names)

    def test_slow_cw_route_can_be_grouped_while_unrelated_message_delivers(self):
        paths = self.fixture_paths(A=('Chip',), B=('Rack',), C=('Copper',))
        started, grouped, c_delivered = Event(), Event(), Event()

        class Model(ConfirmingModel):
            def tag(self, incoming, index, feedback=None):
                if incoming['id'] == 'B' and not started.wait(5):
                    raise AssertionError('A did not start routing')
                return super().tag(incoming, index, feedback)

        def route(request, message, routing, tool):
            if message['id'] == 'A':
                started.set()
                self.assertTrue(grouped.wait(5), 'B did not finish routing while A was still in-flight')
                self.assertTrue(c_delivered.wait(5), 'unrelated C delivery waited for A')
                return result({'action': 'new'})
            candidate, = routing['pending_query_results']
            self.assertEqual(candidate['state'], 'RUNNING_CW_ROUTER')
            self.assertEqual(candidate['ticket_type'], 'AW_CHILD_CW')
            return result({'action': 'group', 'ticket_id': candidate['ticket_id']})

        def cw(ticket, request, message, context):
            if message['id'] == 'B':
                grouped.set()
            return ConfirmingModel.reuse(ticket, request, message, context)

        def deliver(payload):
            receipt = self.deliver(payload)
            if payload['message_id'] == 'C':
                c_delivered.set()
            return receipt

        model = Model(paths, needs_child=lambda mid, quote: mid != 'C', router=route, cw=cw)
        self.queue(A=('Chip',), B=('Rack',), C=('Copper',))
        self.assert_delivered(model, 3, taggers=3, reviewers=3, deliver=deliver)
        a, b = self.rows(role='CW')
        link = json.loads(b['route_json'])
        self.assertEqual((link['action'], link['ticket_id']), ('group', a['ticket_id']))
        self.assertNotEqual(b['parent_ticket_id'], a['parent_ticket_id'])
        self.assert_path_tags('A', 'Chip')
        self.assert_path_tags('B', 'Rack')
        self.assert_path_tags('C', 'Copper')

    def test_transitive_grouping_is_research_not_parentage_or_article_path(self):
        paths = self.fixture_paths(X=('Chip',), A=('Rack',), B=('Power',))
        predecessor = {'A': 'Chip', 'B': 'Rack'}
        traces = {}

        def route(request, message, routing, tool):
            if quote := predecessor.get(message['id']):
                return result({'action': 'group', 'ticket_id': head_for(routing, quote)})
            return result({'action': 'new'})

        def cw(ticket, request, message, context):
            traces[message['id']] = context.invoke('get_cw_related_message_chain', {'ticket_id': ticket.ticket_id})
            return ConfirmingModel.reuse(ticket, request, message, context)

        model = ConfirmingModel(paths, needs_child=lambda *_: True, router=route, cw=cw)
        for mid, name in [('X', 'Chip'), ('A', 'Rack'), ('B', 'Power')]:
            self.queue(**{mid: (name,)})
            self.assert_delivered(model, 1)
            self.assert_path_tags(mid, name)
        x, a, b = self.rows(role='CW')
        chain = traces['B']
        self.assertEqual([(row['message']['id'], row['quote'], row['depth']) for row in chain['tickets']],
                         [('B', 'Power', 0), ('A', 'Rack', 1), ('X', 'Chip', 2)])
        self.assertEqual({(row['source_ticket_id'], row['ticket_id']) for row in chain['relations']},
                         {(b['ticket_id'], a['ticket_id']), (a['ticket_id'], x['ticket_id'])})
        self.assertEqual(len({row['parent_ticket_id'] for row in (x, a, b)}), 3)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 0)

    def test_completed_research_group_accepts_multiple_sources_without_revising_history(self):
        paths = self.fixture_paths(X=('Chip',), B=('Rack',), C=('Power',))

        def route(request, message, routing, tool):
            return (result({'action': 'new'}) if message['id'] == 'X'
                    else result({'action': 'attach', 'ticket_id': head_for(routing, 'Chip')}))

        model = ConfirmingModel(paths, needs_child=lambda *_: True, router=route)
        self.queue(X=('Chip',))
        self.assert_delivered(model, 1)
        original, published = self.rows(mid='X'), load_paths(self.db, 'X')
        self.queue(B=('Rack',), C=('Power',))
        self.assert_delivered(model, 2, reviewers=2)
        self.queue(X=('Chip',), B=('Rack',), C=('Power',))
        self.assert_delivered(model, 0)
        self.assertEqual((self.rows(mid='X'), load_paths(self.db, 'X')), (original, published))
        head, *later = self.rows(role='CW')
        self.assertEqual(len(later), 2)
        for row in later:
            link = json.loads(row['route_json'])
            self.assertEqual((link['action'], link['ticket_id']), ('attach', head['ticket_id']))
        self.assertEqual(len({delivery['event_id'] for delivery in self.deliveries}), 3)
        self.assert_path_tags('B', 'Rack')
        self.assert_path_tags('C', 'Power')

    def test_cw_detail_is_audited_and_bound_to_the_owning_aw_path(self):
        paths = self.fixture_paths(A=('Chip', 'Rack'))
        projected = {}

        def cw(ticket, request, message, context):
            parent = dict(parent_ticket_id=ticket.parent_ticket_id, child_ticket_id=ticket.ticket_id)
            own = context.invoke('get_parent_aw_detail', parent)
            self.assertIn('error', context.invoke('get_parent_aw_detail', {**parent, 'child_ticket_id': 'other'}))
            self.assertEqual(set(own), {'parent_ticket_id', 'child_ticket_id', 'message_id', 'path_id', 'catalog_request'})
            self.assertEqual(own['catalog_request'], request)
            projected[request['quote']] = own
            return ConfirmingModel.reuse(ticket, request, message, context)

        model = ConfirmingModel(paths, needs_child=lambda *_: True, cw=cw)
        self.queue(A=('Chip', 'Rack'))
        self.assert_delivered(model, 1)
        self.assertEqual(set(projected), {'Chip', 'Rack'})
        self.assertNotEqual(projected['Chip']['path_id'], projected['Rack']['path_id'])
        self.assertNotEqual(projected['Chip']['parent_ticket_id'], projected['Rack']['parent_ticket_id'])
        audits = self.db.all("SELECT output_json FROM query_audit WHERE operation='get_parent_aw_detail'")
        outcomes = [json.loads(row[0]) for row in audits]
        self.assertEqual(sum('error' in output for output in outcomes), 2)
        self.assertCountEqual([output for output in outcomes if 'error' not in output], list(projected.values()))
        self.assert_path_tags('A', 'Chip', 'Rack')

    def test_same_message_aw_siblings_serialize_while_another_message_overlaps(self):
        paths = self.fixture_paths(M=('Chip', 'Rack'), N=('Power',))
        m_entered, n_entered = Event(), Event()
        reviewed = []

        def aw(ticket, message, context):
            name = context['path']['nodes'][-1]['name']
            reviewed.append(name)
            if name == 'Chip':
                m_entered.set()
                self.assertTrue(n_entered.wait(5), 'independent AW N did not overlap')
            elif name == 'Power':
                n_entered.set()
                self.assertTrue(m_entered.wait(5), 'independent AW M did not overlap')
            else:
                with Database.review_reader(self.source) as reader:
                    self.assertEqual([row['nodes'][0]['name'] for row in load_paths(reader, 'M')], ['Chip'])
            return approve_article(message)

        self.queue(M=('Chip', 'Rack'), N=('Power',))
        self.assert_delivered(TypedPathsAcceptanceModel(paths, aw=aw), 2, reviewers=3)
        self.assertCountEqual(reviewed, ['Chip', 'Rack', 'Power'])
        self.assertLess(reviewed.index('Chip'), reviewed.index('Rack'))
        self.assert_path_tags('M', 'Chip', 'Rack')
        self.assert_path_tags('N', 'Power')

    def test_restart_resumes_only_interrupted_child_and_delivers_message_once(self):
        class Restart(BaseException):
            pass

        paths = self.fixture_paths(P=('Chip', 'Rack'), Q=('Power',))
        started = []

        def route(request, message, routing, tool):
            started.append(request['quote'])
            if len(started) == 1:
                raise Restart
            return result({'action': 'new'})

        model = ConfirmingModel(paths, needs_child=lambda mid, quote: quote == 'Rack', router=route)
        self.queue(Q=('Power',))
        self.assert_delivered(model, 1)
        self.queue(P=('Chip', 'Rack'))
        with self.assertRaises(Restart):
            self.drain(model)
        self.assert_path_tags('P', 'Chip')
        ready, = self.rows(role='AW', state='COMMITTED', mid='P')
        interrupted, = self.rows(role='CW', state='RUNNING_CW_ROUTER', mid='P')
        self.assertIsNone(interrupted['route_json'])
        self.assertEqual([row['message_id'] for row in self.deliveries], ['Q'])

        self.assert_delivered(model, 1)
        self.assert_delivered(model, 0)
        child, = self.rows(role='CW', mid='P')
        self.assertEqual((child['ticket_id'], child['state']), (interrupted['ticket_id'], 'PROVISIONAL_SNAPSHOT'))
        self.assertEqual(next(row for row in self.rows(role='AW', mid='P') if row['ticket_id'] == ready['ticket_id']),
                         ready)
        self.assertEqual(started, ['Rack', 'Rack'])
        self.assertEqual([row['message_id'] for row in self.deliveries], ['Q', 'P'])
        self.assert_path_tags('P', 'Chip', 'Rack')
        for mid in ('P', 'Q'):
            self.assertEqual(self.db.one("SELECT attempt FROM stage_ledger WHERE message_id=? AND stage='tagger'",
                                         (mid,))[0], 1)

    def test_failed_research_candidate_is_filtered_without_breaking_prior_group(self):
        paths = self.fixture_paths(X=('Chip',), A=('Rack',), B=('Power',))

        def route(request, message, routing, tool):
            if message['id'] == 'X':
                return result({'action': 'new'})
            target = head_for(routing, 'Chip')
            if message['id'] == 'A':
                return result(error='fixture CW Router failure')
            self.assertEqual(routing['group_candidate_ids'], [target])
            return result({'action': 'group', 'ticket_id': target})

        model = ConfirmingModel(paths, needs_child=lambda *_: True, router=route)
        self.queue(X=('Chip',))
        self.assert_delivered(model, 1)
        head, = self.rows(role='CW', mid='X')
        self.queue(A=('Rack',))
        stats = self.drain(model)
        self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (2, 0), stats)
        self.queue(B=('Power',))
        stats = self.drain(model)
        self.assertEqual((stats['dual_ticket_failed_rows'], stats['delivered']), (2, 1), stats)
        failed, = self.rows(role='CW', mid='A')
        successor, = self.rows(role='CW', mid='B')
        self.assertIn('fixture CW Router failure', json.loads(failed['result_json'])['error'])
        self.assertIsNone(failed['route_json'])
        self.assertEqual(json.loads(successor['route_json'])['ticket_id'], head['ticket_id'])
        self.assertEqual(self.rows(role='CW', mid='X'), [head])
        self.assert_path_tags('A')
        self.assert_path_tags('B', 'Power')

    def test_retry_failed_reopens_only_failed_child_and_preserves_committed_sibling(self):
        paths = self.fixture_paths(P=('Chip', 'Rack'), Q=('Power',))
        attempts = []

        def route(request, message, routing, tool):
            attempts.append(request['quote'])
            if len(attempts) == 1:
                return result(error='one-shot CW Router fixture failure')
            return result({'action': 'new'})

        model = ConfirmingModel(paths, needs_child=lambda mid, quote: quote == 'Rack', router=route)
        self.queue(P=('Chip', 'Rack'), Q=('Power',))
        first = self.drain(model, reviewers=2)
        self.assertEqual((first['intake_failed'], first['dual_ticket_failed_rows'], first['delivered']),
                         (0, 2, 1), first)
        failed, = self.rows(role='CW', state='FAILED', mid='P')
        parent, = self.rows(role='AW', state='FAILED', mid='P')
        good, = self.rows(role='AW', state='COMMITTED', mid='P')
        independent, = self.rows(role='AW', state='COMMITTED', mid='Q')
        self.assertEqual(failed['parent_ticket_id'], parent['ticket_id'])
        self.assertIn('one-shot CW Router fixture failure', json.loads(failed['result_json'])['error'])
        self.assert_path_tags('P', 'Chip')
        self.assertEqual([row['message_id'] for row in self.deliveries], ['Q'])

        # Ordinary restart must leave terminal work dormant until explicit retry.
        dormant = self.drain(model, reviewers=2)
        self.assertEqual((dormant['dual_ticket_failed_rows'], dormant['delivered']), (2, 0), dormant)
        self.assertEqual(attempts, ['Rack'])
        self.assertEqual(self.rows(role='CW', mid='P'), [failed])

        self.assert_delivered(model, 1, reviewers=2, retry_failed=True)
        self.assert_delivered(model, 0)
        recovered, = self.rows(role='CW', mid='P')
        self.assertEqual((recovered['ticket_id'], recovered['state']),
                         (failed['ticket_id'], 'PROVISIONAL_SNAPSHOT'))
        parents = {row['ticket_id']: row for row in self.rows(role='AW', mid='P')}
        self.assertEqual(set(parents), {parent['ticket_id'], good['ticket_id']})
        self.assertEqual(parents[good['ticket_id']], good)
        self.assertEqual(parents[parent['ticket_id']]['state'], 'COMMITTED')
        self.assertEqual(self.rows(role='AW', mid='Q'), [independent])
        self.assertEqual(attempts, ['Rack', 'Rack'])
        self.assert_path_tags('P', 'Chip', 'Rack')
        self.assert_path_tags('Q', 'Power')
        self.assertEqual([row['message_id'] for row in self.deliveries], ['Q', 'P'])
        self.assertEqual(len({row['event_id'] for row in self.deliveries}), 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM dual_catalog_dependencies')[0], 1)
        for mid in ('P', 'Q'):
            self.assertEqual(self.db.one("SELECT attempt FROM stage_ledger WHERE message_id=? AND stage='tagger'",
                                         (mid,))[0], 1)

    def test_failed_inflight_research_predecessor_preserves_successor_and_recovers_once(self):
        paths = self.fixture_paths(A=('Chip',), B=('Rack',), C=('Copper',), D=('Steel',))
        started, successor_reviewed, c_delivered = Event(), Event(), Event()
        route_attempts = []
        predecessor_evidence = []

        class Model(ConfirmingModel):
            def tag(self, incoming, index, feedback=None):
                if incoming['id'] == 'B' and not started.wait(5):
                    raise AssertionError('A did not start routing')
                return super().tag(incoming, index, feedback)

        def route(request, message, routing, tool):
            mid = message['id']
            route_attempts.append(mid)
            if mid == 'A':
                if route_attempts.count('A') == 1:
                    started.set()
                    self.assertTrue(successor_reviewed.wait(5), 'CW successor did not review in flight')
                    self.assertTrue(c_delivered.wait(5), 'unrelated C delivery waited for A')
                    return result(error='one-shot predecessor CW route failure')
                return result({'action': 'new'})
            candidate, = routing['pending_query_results']
            self.assertEqual(candidate['state'], 'RUNNING_CW_ROUTER' if mid == 'B' else 'PROVISIONAL_SNAPSHOT')
            self.assertEqual(candidate['request']['quote'], 'Chip' if mid == 'B' else 'Rack')
            self.assertEqual(routing['group_candidate_ids'], [candidate['ticket_id']])
            return result({'action': 'group', 'ticket_id': candidate['ticket_id']})

        def cw(ticket, request, message, context):
            if message['id'] == 'B':
                chain = context.invoke('get_cw_related_message_chain', {'ticket_id': ticket.ticket_id})
                self.assertEqual([(row['message']['id'], row['quote']) for row in chain['tickets']],
                                 [('B', 'Rack'), ('A', 'Chip')])
                predecessor_evidence.append(chain['tickets'][1]['ticket_id'])
                successor_reviewed.set()
            elif message['id'] == 'D':
                chain = context.invoke('get_cw_related_message_chain', {'ticket_id': ticket.ticket_id})
                self.assertEqual([(row['message']['id'], row['quote']) for row in chain['tickets']],
                                 [('D', 'Steel'), ('B', 'Rack')])
                self.assertIn('error', context.invoke('get_cw_ticket_evidence',
                                                      {'ticket_id': predecessor_evidence[0]}))
            return ConfirmingModel.reuse(ticket, request, message, context)

        def deliver(payload):
            receipt = self.deliver(payload)
            if payload['message_id'] == 'C':
                c_delivered.set()
            return receipt

        model = Model(paths, needs_child=lambda mid, quote: mid != 'C', router=route, cw=cw)
        self.queue(A=('Chip',), B=('Rack',), C=('Copper',))
        first = self.drain(model, taggers=3, reviewers=3, deliver=deliver)
        self.assertEqual((first['intake_failed'], first['dual_ticket_failed_rows'], first['delivered']),
                         (0, 2, 2), (first, self.rows(state='FAILED')))
        failed, = self.rows(role='CW', state='FAILED', mid='A')
        successor, = self.rows(role='CW', mid='B')
        link = json.loads(successor['route_json'])
        self.assertEqual((link['action'], link['ticket_id']), ('group', failed['ticket_id']))
        self.assertEqual(predecessor_evidence, [failed['ticket_id']])
        self.assertEqual(successor['state'], 'PROVISIONAL_SNAPSHOT')
        self.assertCountEqual([row['message_id'] for row in self.deliveries], ['B', 'C'])
        self.assert_path_tags('A')
        self.assert_path_tags('B', 'Rack')
        self.assert_path_tags('C', 'Copper')
        committed_b, published_b = self.rows(mid='B'), load_paths(self.db, 'B')
        b_dependencies = [tuple(row) for row in self.db.all(
            'SELECT * FROM dual_catalog_dependencies WHERE cw_ticket_id=?', (successor['ticket_id'],))]
        self.assertEqual(b_dependencies, [(successor['parent_ticket_id'], successor['ticket_id'], 0)])

        # A was eligible when B selected it, but is no longer eligible for
        # fresh routing or evidence reads. D can independently reuse B.
        self.queue(D=('Steel',))
        later = self.drain(model)
        self.assertEqual((later['dual_ticket_failed_rows'], later['delivered']), (2, 1), later)
        d, = self.rows(role='CW', mid='D')
        self.assertEqual(json.loads(d['route_json'])['ticket_id'], successor['ticket_id'])
        self.assert_path_tags('D', 'Steel')
        self.assertEqual(self.db.one("SELECT count(*) FROM query_audit WHERE message_id='D' "
                                     "AND operation='get_cw_ticket_evidence'")[0], 1)

        self.assert_delivered(model, 1, retry_failed=True)
        self.assert_delivered(model, 0)
        recovered, = self.rows(role='CW', mid='A')
        self.assertEqual((recovered['ticket_id'], recovered['state']),
                         (failed['ticket_id'], 'PROVISIONAL_SNAPSHOT'))
        self.assertEqual((self.rows(mid='B'), load_paths(self.db, 'B')), (committed_b, published_b))
        self.assertEqual([tuple(row) for row in self.db.all(
            'SELECT * FROM dual_catalog_dependencies WHERE cw_ticket_id=?', (successor['ticket_id'],))],
                         b_dependencies)
        self.assertEqual(route_attempts, ['A', 'B', 'D', 'A'])
        self.assert_path_tags('A', 'Chip')
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 0)
        self.assertCountEqual([row['message_id'] for row in self.deliveries], ['A', 'B', 'C', 'D'])
        self.assertEqual(len({row['event_id'] for row in self.deliveries}), 4)

    def test_terminal_aw_failure_releases_sibling_but_blocks_partial_message_delivery(self):
        paths = self.fixture_paths(P=('Chip', 'Rack'), Q=('Power',))
        reviewed = []

        def aw(ticket, message, context):
            name = context['path']['nodes'][-1]['name']
            reviewed.append(name)
            return {'decision': 'invalid'} if name == 'Chip' else approve_article(message)

        self.queue(P=('Chip', 'Rack'), Q=('Power',))
        stats = self.drain(TypedPathsAcceptanceModel(paths, aw=aw), reviewers=2)
        self.assertEqual((stats['intake_failed'], stats['dual_ticket_failed_rows'], stats['delivered']),
                         (0, 1, 1), stats)
        self.assertLess(reviewed.index('Chip'), reviewed.index('Rack'))
        self.assertEqual([row['state'] for row in self.rows(role='AW', mid='P')], ['FAILED', 'COMMITTED'])
        self.assert_path_tags('P', 'Rack')
        self.assert_path_tags('Q', 'Power')
        self.assertEqual([payload['message_id'] for payload in self.deliveries], ['Q'])
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE message_id='P' AND status='ready'")[0], 0)
