"""Current-directory dispatch policy, exercised without a model service."""
import unittest
from unittest.mock import patch
import json
from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.objects import ensure_object, apply_placement
from demo_superagent1.flow.review_trees import DirectoryTrees, ticket_roots
from demo_superagent1.flow import group_research
from demo_superagent1.flow.group_research import eligible_group_review
from demo_superagent1.flow.review_dispatch import MAX_TREE_BYPASSES, select_review
from concurrent.futures import Future, ThreadPoolExecutor
from types import SimpleNamespace
from demo_superagent1.flow.review_dispatch import ReviewQueue


class DirectoryTreeTests(unittest.TestCase):
    def test_soft_spread_unknown_overlap_and_bounded_bypass(self):
        tickets = [{'id': key, 'kind': 'object'} for key in ('overlap', 'unknown', 'different')]
        active = [{'id': 'active', 'kind': 'object'}]
        roots = {'active': {'a'}, 'overlap': {'a'}, 'unknown': set(), 'different': {'b'}}
        bypasses = {}
        with patch('demo_superagent1.flow.review_dispatch.eligible_group_review', return_value=True), \
             patch('demo_superagent1.flow.review_dispatch.ticket_roots', side_effect=lambda db, t, trees: roots[t['id']]):
            self.assertEqual(select_review(None, tickets, active, trees=object(), bypasses=bypasses)['id'], 'different')
            self.assertEqual(select_review(None, tickets[:2], active, trees=object())['id'], 'unknown')
            self.assertEqual(select_review(None, tickets[:1], active, trees=object())['id'], 'overlap')
            for _ in range(7):
                select_review(None, tickets, active, trees=object(), bypasses=bypasses)
            self.assertEqual(select_review(None, tickets, active, trees=object(), bypasses=bypasses)['id'], 'overlap')
            self.assertEqual(select_review(None, tickets, active, trees=object(), fifo=True)['id'], 'overlap')

    def test_all_parent_paths_and_assignable_tree_size(self):
        index = [
            {'id': 'a', 'parents': [], 'assignable': True},
            {'id': 'b', 'parents': [], 'assignable': False},
            {'id': 'c', 'parents': ['a', 'b'], 'assignable': True},
            {'id': 'd', 'parents': ['c', 'a'], 'assignable': True},
        ]
        trees = DirectoryTrees(index)
        self.assertEqual(trees.roots_for_nodes(['d']), {'a', 'b'})
        self.assertEqual(trees.descendants(['b']), {'b', 'c', 'd'})
        self.assertEqual(trees.tree_size('a'), 3)
        self.assertEqual(trees.tree_size('b'), 2)
        self.assertEqual(trees.roots_for_nodes(['missing']), set())
        index[0]['parents'] = ['b']
        self.assertEqual(DirectoryTrees(index).roots_for_nodes(['d']), {'b'})


class InspectionDispatchTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.tickets = {}
        with self.db.transaction() as conn:
            for tid in ('active', 'related', 'unknown', 'same', 'different'):
                conn.execute('INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at) '
                             "VALUES(?,'tag_review','queued',?,?,?,'object','now','now')", (tid, tid, tid, tid))
                self.tickets[tid] = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (tid,)))
            conn.execute("INSERT INTO ticket_inspections VALUES('active','related')")
        self.roots = {'active': {'a'}, 'related': {'b'}, 'unknown': set(), 'same': {'a'}, 'different': {'c'}}

    def choose(self, ids, **kwargs):
        return select_review(self.db, [self.tickets[tid] for tid in ids], [self.tickets['active']],
                             roots=self.roots, trees=object(), **kwargs)

    def test_related_different_tree_yields_to_unrelated_same_tree(self):
        self.assertEqual(self.choose(['related', 'same'])['id'], 'same')

    def test_reverse_inspection_also_yields_to_unrelated_work(self):
        with self.db.transaction() as conn:
            conn.execute('DELETE FROM ticket_inspections')
            conn.execute("INSERT INTO ticket_inspections VALUES('related','active')")
        self.assertEqual(self.choose(['related', 'same'])['id'], 'same')

    def test_only_related_work_is_selected_without_waiting(self):
        self.assertEqual(self.choose(['related'])['id'], 'related')

    def test_inspections_preserve_unrelated_tree_order(self):
        self.assertEqual(self.choose(['related', 'same', 'unknown', 'different'])['id'], 'different')
        self.assertEqual(self.choose(['related', 'same', 'unknown'])['id'], 'unknown')

    def test_starved_related_work_gets_priority_before_soft_spread(self):
        bypasses, stats = {}, {}
        for _ in range(MAX_TREE_BYPASSES):
            self.assertEqual(self.choose(['related', 'same'], bypasses=bypasses, stats=stats)['id'], 'same')
        self.assertEqual(self.choose(['related', 'same'], bypasses=bypasses, stats=stats)['id'], 'related')
        self.assertNotIn('related', bypasses)
        self.assertEqual(stats['inspection_dispatch_deferrals'], MAX_TREE_BYPASSES)

    def test_same_group_is_still_hard_exclusion_even_after_starvation(self):
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO ticket_groups(id,kind,title,created_at) VALUES('g','object','g','now')")
            conn.execute("UPDATE tickets SET group_id='g' WHERE id IN ('active','related')")
        self.assertIsNone(self.choose(['related'], bypasses={'related': MAX_TREE_BYPASSES}))
        self.assertEqual(self.choose(['related', 'same'], bypasses={'related': MAX_TREE_BYPASSES})['id'], 'same')

    def test_inspection_reads_chunk_large_rounds_and_deduplicate_requested_ids(self):
        ids = ['related', *[f'missing-{i}' for i in range(800)]]
        statements = []
        self.db.conn.set_trace_callback(statements.append)
        try:
            links = group_research.inspection_links(self.db, [*ids, *ids])
        finally:
            self.db.conn.set_trace_callback(None)
        self.assertEqual(links['related'], {'active'})
        self.assertEqual(len(links), 801)
        self.assertEqual(len(statements), 3)

    def test_deferral_stat_counts_changed_selections_instead_of_avoided_duplicates(self):
        stats = {}
        self.assertEqual(self.choose(['related', 'same'], stats=stats)['id'], 'same')
        self.assertEqual(stats['inspection_dispatch_deferrals'], 1)
        # Relation alone is not a deferral when the old tree policy picks the same work.
        self.assertEqual(self.choose(['different', 'related'], stats=stats)['id'], 'different')
        self.assertEqual(self.choose(['related'], stats=stats)['id'], 'related')
        self.assertEqual(self.choose(['related', 'same'], fifo=True, stats=stats)['id'], 'related')
        self.assertEqual(stats['inspection_dispatch_deferrals'], 1)


class TicketRootTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.ids = {}
        with self.db.transaction() as conn:
            for name in ('A', 'B', 'A1', 'A2', 'B1', 'Both'):
                conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                             (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
                self.ids[name] = ensure_object(conn, name)
            for child, parents in [('A1', ['A']), ('A2', ['A']), ('B1', ['B']), ('Both', ['A', 'B'])]:
                apply_placement(conn, self.ids[child], {'parent_ids': [self.ids[p] for p in parents]}, 'fixture')
            stamp = now()
            message = {'id': 'm', 'title': 'Novel', 'body': ''}
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         ('m', 'fixture', 'event', 'Novel', '', json.dumps(message), content_hash(message), stamp))
            conn.execute('''INSERT INTO tag_proposals(id,proposed_name,kind,why,quote,source,status,raw_json,created_at)
                            VALUES(?,?,?,?,?,?,?,?,?)''',
                         ('proposal-m', 'Novel', 'object', 'Novel is explicitly discussed.', 'Novel', 'fixture',
                          'pending', json.dumps({'name': 'Novel', 'kind': 'object', 'scope_hint': 'Novel',
                                                 'quote': 'Novel'}), stamp))
            conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at)
                            VALUES(?,'tag_review','queued',?,?,?,?,?,?)''',
                         ('ticket-m', 'Review Novel', 'Is Novel a distinct object?', 'Novel', 'object', stamp, stamp))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         ('ticket-m', 'm', 'proposal-m', 'Novel', 'Novel is explicitly discussed.', stamp))
        self.ticket = dict(self.db.one('SELECT * FROM tickets'))

    def attach(self, names, source='superagent-1'):
        with self.db.transaction() as conn:
            for name in names:
                conn.execute('INSERT INTO message_tags VALUES(?,?,?,?,?,?,?)', ('m', name, source, '', 'Novel', None, None))

    def test_inspection_links_include_both_directions_and_completed_neighbors(self):
        columns = [row['name'] for row in self.db.all('PRAGMA table_info(tickets)')]
        with self.db.transaction() as conn:
            for tid in ('completed', 'reverse', 'unrelated'):
                other = {**self.ticket, 'id': tid, 'status': 'completed'}
                conn.execute(f'INSERT INTO tickets({",".join(columns)}) VALUES({",".join("?" for _ in columns)})',
                             tuple(other[key] for key in columns))
            conn.executemany('INSERT INTO ticket_inspections VALUES(?,?)',
                             [(self.ticket['id'], 'completed'), ('reverse', self.ticket['id'])])
        self.assertEqual(group_research.inspection_links(self.db, [self.ticket['id'], 'completed', 'unrelated']),
                         {self.ticket['id']: {'completed', 'reverse'}, 'completed': {self.ticket['id']},
                          'unrelated': set()})

    def test_vote_by_unique_ids_all_roots_and_size_tiebreak(self):
        self.attach(['Both'])
        self.assertEqual(ticket_roots(self.db, self.ticket), {self.ids['A']})
        self.attach(['B1'])
        self.assertEqual(ticket_roots(self.db, self.ticket), {self.ids['B']})
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET status='retired' WHERE name='B1'")
        self.assertEqual(ticket_roots(self.db, self.ticket), {self.ids['A']})

    def test_valid_parent_wins_and_invalid_parent_falls_back(self):
        self.attach(['B1'])
        detail = {**self.ticket, 'evidence': [{'candidate': {'suggested_parent_ids': [self.ids['A1'], self.ids['Both']]}}]}
        self.assertEqual(ticket_roots(self.db, detail), {self.ids['A'], self.ids['B']})
        detail['evidence'][0]['candidate']['suggested_parent_ids'] = ['missing']
        self.assertEqual(ticket_roots(self.db, detail), {self.ids['B']})

    def test_zero_votes_ignore_worker_and_non_object_sources(self):
        self.attach(['A1'], source='worker')
        self.assertEqual(ticket_roots(self.db, self.ticket), set())

    def test_message_intersection_blocks_and_live_membership_is_reloaded(self):
        # Persist a second ticket sharing this message, without a group.
        columns = [row['name'] for row in self.db.all('PRAGMA table_info(tickets)')]
        other = {**self.ticket, 'id': 'other'}
        with self.db.transaction() as conn:
            conn.execute(f'INSERT INTO tickets({",".join(columns)}) VALUES({",".join("?" for _ in columns)})',
                         tuple(other[key] for key in columns))
            conn.execute('INSERT INTO ticket_evidence SELECT ?,message_id,proposal_id,quote,why,created_at '
                         'FROM ticket_evidence WHERE ticket_id=?', ('other', self.ticket['id']))
        self.assertFalse(eligible_group_review(other, [self.ticket], db=self.db))
        self.assertIsNone(select_review(self.db, [other], [self.ticket],
                                        bypasses={'other': MAX_TREE_BYPASSES}))
        with self.db.transaction() as conn:
            conn.execute("DELETE FROM ticket_evidence WHERE ticket_id='other'")
        self.assertTrue(eligible_group_review(other, [self.ticket], db=self.db))
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO ticket_groups(id,kind,title,created_at) VALUES('g','object','g','now')")
            conn.execute("UPDATE tickets SET group_id='g'")
        self.assertFalse(eligible_group_review(other, [self.ticket], db=self.db))


class ReviewQueueTests(unittest.TestCase):
    def test_future_completing_after_advance_stays_in_wait_set(self):
        future = Future()
        queue = ReviewQueue(SimpleNamespace())
        queue.add(SimpleNamespace(ticket_id='a'), future)
        self.assertEqual(queue.advance(SimpleNamespace()), (False, []))
        future.set_result('completed between advance and waiting')
        self.assertEqual(queue.waiting(), [future])

    def test_ready_work_crosses_slow_head_and_suspended_followup(self):
        first, second, followup = Future(), Future(), Future()
        committed = []
        class Coordinator:
            def commit_steps(self, claim, value):
                if value == 'first':
                    yield lambda: followup.result()
                committed.append(value)
                return {'ticket_id': claim.ticket_id}
        queue = ReviewQueue(Coordinator())
        queue.add(SimpleNamespace(ticket_id='a'), first)
        queue.add(SimpleNamespace(ticket_id='b'), second)
        second.set_result('second')
        with ThreadPoolExecutor(2) as executor:
            progressed, results = queue.advance(executor)
            self.assertTrue(progressed)
            self.assertEqual(results, [{'ticket_id': 'b'}])
            self.assertEqual(committed, ['second'])
            first.set_result('first')
            queue.advance(executor)
            self.assertEqual(len(queue), 1)
            self.assertEqual(queue.waiting(), [queue.jobs[0].work.future])
            third = Future(); third.set_result('third')
            queue.add(SimpleNamespace(ticket_id='c'), third)
            queue.advance(executor)
            self.assertEqual(committed, ['second', 'third'])
            followup.set_result(None)
        queue.advance(executor)
        self.assertEqual(committed, ['second', 'third', 'first'])
        self.assertEqual(len(queue), 0)

    def test_fifo_does_not_wait_on_ready_non_head(self):
        a, b = Future(), Future(); b.set_result('b')
        queue = ReviewQueue(SimpleNamespace(), fifo=True)
        queue.add(SimpleNamespace(ticket_id='a'), a)
        queue.add(SimpleNamespace(ticket_id='b'), b)
        self.assertEqual(queue.waiting(), [a])
        self.assertEqual(queue.advance(SimpleNamespace()), (False, []))
