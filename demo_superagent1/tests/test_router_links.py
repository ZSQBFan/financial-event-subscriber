from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now, stable_id
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_cw_tools import CWReadTools
from demo_superagent1.flow.intake import route_steps
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.flow.routing import _persist_route
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import TypedPathsAcceptanceModel, path, proposed
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket


def seed_route_message(db, mid, title):
    message = {'id': mid, 'title': title, 'revision': 1}
    with db.transaction() as conn:
        conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                        VALUES(?,?,?,?,?,?,?,?)''',
                     (mid, 'fixture', 'event', title, '', json.dumps(message), content_hash(message), now()))
    return message


def route_legacy_checkpoint(db, mid, title, proposals, model):
    """Replay pre-dual persisted proposals at the Router boundary, not through Tagger."""
    message = seed_route_message(db, mid, title)
    set_stage(db, mid, 'tagger', 'completed', input_fingerprint=content_hash(message),
              result={'tags': [], 'proposals': proposals})
    return run_inline(route_steps(db, message, model))


class RouterInspectionSchemaTests(unittest.TestCase):
    def test_inspections_have_foreign_keys_primary_key_and_reverse_index(self):
        with closing(Database(':memory:')) as db:
            columns = db.all('PRAGMA table_info(ticket_inspections)')
            self.assertEqual(['ticket_id', 'inspected_ticket_id'], [r['name'] for r in columns])
            self.assertEqual([1, 2], [r['pk'] for r in columns])
            references = db.all('PRAGMA foreign_key_list(ticket_inspections)')
            self.assertEqual({'ticket_id', 'inspected_ticket_id'}, {r['from'] for r in references})
            self.assertTrue(all(r['table'] == 'tickets' and r['to'] == 'id' for r in references))
            index = db.all('PRAGMA index_info(idx_ticket_inspections_inspected)')
            self.assertEqual(['inspected_ticket_id', 'ticket_id'], [r['name'] for r in index])
            with self.assertRaises(sqlite3.IntegrityError):
                db.conn.execute('INSERT INTO ticket_inspections VALUES(?,?)', ('missing', 'other'))

    def test_existing_database_gets_additive_inspection_table(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'legacy.sqlite'
            with closing(Database(path)) as db:
                proposal = {'name': 'Legacy copper', 'kind': 'theme', 'quote': 'Legacy copper rose',
                            'scope_hint': 'Copper prices'}
                original = seed_legacy_ticket(db, {'id': 'legacy', 'title': proposal['quote']}, proposal)
                evidence = dict(db.one('SELECT * FROM ticket_evidence'))
                db.conn.execute('DROP TABLE ticket_inspections')
                db.conn.commit()
            with closing(Database(path)) as db:
                self.assertEqual(original, dict(db.one('SELECT * FROM tickets')))
                self.assertEqual(evidence, dict(db.one('SELECT * FROM ticket_evidence')))
                self.assertEqual([], db.all('SELECT * FROM ticket_inspections'))
                self.assertEqual([], db.all('PRAGMA foreign_key_check'))


class RouterInspectionLinkTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))
        self.proposal = {'name': 'Copper demand', 'kind': 'theme', 'quote': 'Copper demand rose',
                         'scope_hint': 'Industrial demand'}
        self.seed_id = seed_legacy_ticket(self.db, {'id': 'seed', 'title': self.proposal['quote']},
                                          self.proposal)['id']

    def route(self, mid, responses, *, proposals=None):
        model = ModelAdapter('live')
        replies = iter(responses)
        contexts = []

        def plan(proposal, message, context, *, previous_result=None):
            contexts.append(context)
            return ModelResult(next(replies), 'live', 'fixture', '', 0)

        with patch.object(model, 'plan_proposal', side_effect=plan):
            outcome = route_legacy_checkpoint(self.db, mid, self.proposal['quote'],
                                              proposals or [self.proposal], model)
        ticket = self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (mid,))
        return outcome, ticket['ticket_id'] if ticket else None, contexts

    def test_detail_then_new_persists_directed_link_without_grouping(self):
        outcome, tid, _ = self.route('new-detail', [
            {'action': 'inspect_detail', 'ticket_id': self.seed_id}, {'action': 'new'}])
        self.assertEqual('waiting_review', outcome['status'])
        self.assertEqual([(tid, self.seed_id)], [tuple(r) for r in self.db.all(
            'SELECT ticket_id,inspected_ticket_id FROM ticket_inspections')])
        self.assertIsNone(self.db.one('SELECT group_id FROM tickets WHERE id=?', (tid,))['group_id'])
        detail, = self.db.all("SELECT input_json FROM query_audit WHERE message_id='new-detail' "
                              "AND operation='get_tag_review_ticket_detail'")
        self.assertEqual(json.loads(detail[0])['id'], self.seed_id)
        _persist_route(self.db, 'new-detail', self.proposal, 'new', None)
        self.assertEqual(1, self.db.one('SELECT COUNT(*) FROM ticket_inspections')[0])

    def test_outline_and_invalid_inspection_do_not_create_links(self):
        outcome, tid, _ = self.route('outline-only', [
            {'action': 'inspect_outline', 'ticket_id': self.seed_id}, {'action': 'new'}])
        self.assertEqual('waiting_review', outcome['status'])
        self.assertIsNotNone(tid)
        outcome, tid, _ = self.route('invalid-detail', [
            {'action': 'inspect_detail', 'ticket_id': 'fabricated-ticket'},
            {'action': 'new', 'ticket_id': None}])
        self.assertEqual('waiting_review', outcome['status'])
        self.assertIsNotNone(tid)
        self.assertEqual([], self.db.all('SELECT * FROM ticket_inspections'))

    def test_model_supplied_inspection_ids_are_repaired_without_becoming_links(self):
        outcome, tid, contexts = self.route('forged-links', [
            {'action': 'new', 'inspected_ticket_ids': [self.seed_id]},
            {'patches': [{'path': '/inspected_ticket_ids', 'op': 'remove'}]}])
        self.assertEqual('waiting_review', outcome['status'])
        self.assertIsNotNone(tid)
        self.assertIn('/inspected_ticket_ids', contexts[1]['allowed_remove_paths'])
        self.assertEqual([], self.db.all('SELECT * FROM ticket_inspections'))

    def test_multiple_proposals_in_one_message_keep_inspections_separate(self):
        second = {**self.proposal, 'name': 'Copper supply'}
        outcome, _, _ = self.route('two-proposals', [
            {'action': 'inspect_detail', 'ticket_id': self.seed_id}, {'action': 'new'},
            {'action': 'new'}], proposals=[self.proposal, second])
        self.assertEqual('waiting_review', outcome['status'])
        edges = self.db.all('''SELECT t.proposed_name,i.inspected_ticket_id FROM ticket_inspections i
                               JOIN tickets t ON t.id=i.ticket_id''')
        self.assertEqual([('Copper demand', self.seed_id)], [tuple(r) for r in edges])

    def test_attach_keeps_actual_inspection_link_and_existing_group_semantics(self):
        outcome, tid, _ = self.route('attached-detail', [
            {'action': 'inspect_detail', 'ticket_id': self.seed_id},
            {'action': 'attach', 'ticket_id': self.seed_id}])
        self.assertEqual('waiting_review', outcome['status'])
        rows = self.db.all('SELECT id,group_id FROM tickets ORDER BY id')
        self.assertTrue(all(row['group_id'] for row in rows))
        self.assertEqual(1, len({row['group_id'] for row in rows}))
        self.assertEqual([(tid, self.seed_id)], [tuple(r) for r in self.db.all(
            'SELECT * FROM ticket_inspections')])

    def test_link_failure_rolls_back_ticket_proposal_and_evidence(self):
        seed_route_message(self.db, 'atomic', self.proposal['quote'])
        before = {table: self.db.one(f'SELECT COUNT(*) FROM {table}')[0]
                  for table in ('tickets', 'tag_proposals', 'ticket_evidence')}
        self.db.conn.execute('''CREATE TRIGGER fail_inspection BEFORE INSERT ON ticket_inspections
                               BEGIN SELECT RAISE(ABORT, 'inspection fixture failure'); END''')
        self.db.conn.commit()
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'inspection fixture failure'):
            _persist_route(self.db, 'atomic', self.proposal, 'new', None,
                           inspected_ticket_ids=[self.seed_id])
        self.assertEqual(before, {table: self.db.one(f'SELECT COUNT(*) FROM {table}')[0]
                                  for table in before})
        self.assertEqual([], self.db.all('SELECT * FROM ticket_inspections'))

    def test_group_keeps_actual_inspection_link_with_distinct_candidate(self):
        proposal = {**self.proposal, 'name': 'Copper industrial orders'}
        outcome, tid, _ = self.route('grouped-detail', [
            {'action': 'inspect_detail', 'ticket_id': self.seed_id},
            {'action': 'group', 'ticket_id': self.seed_id}], proposals=[proposal])
        self.assertEqual('waiting_review', outcome['status'])
        self.assertEqual([(tid, self.seed_id)], [tuple(r) for r in self.db.all(
            'SELECT * FROM ticket_inspections')])
        self.assertEqual(self.db.one('SELECT group_id FROM tickets WHERE id=?', (self.seed_id,))[0],
                         self.db.one('SELECT group_id FROM tickets WHERE id=?', (tid,))[0])

    def test_link_insert_filters_missing_self_and_duplicate_ticket_ids(self):
        _, tid, _ = self.route('filter-links', [{'action': 'new'}])
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute('INSERT INTO ticket_inspections VALUES(?,?)', (tid, tid))
        self.db.conn.rollback()
        proposal = {**self.proposal, 'name': 'Different candidate'}
        pid = stable_id('proposal', 'filter-links', proposal['name'], proposal['kind'],
                        proposal['quote'], proposal['scope_hint'])
        own_id = stable_id('ticket', pid)
        _persist_route(self.db, 'filter-links', proposal, 'new', None,
                       inspected_ticket_ids=[own_id, self.seed_id, self.seed_id, 'nonexistent'])
        self.assertEqual([(own_id, self.seed_id)], [tuple(r) for r in self.db.all(
            'SELECT * FROM ticket_inspections')])


class RouterPromptTests(unittest.TestCase):
    def test_prompt_explains_synonym_detail_first_and_related_new_boundary(self):
        prompt = (Path(__file__).parents[1] / 'prompts' / 'router-prompt.txt').read_text()
        self.assertIn('疑似同义', prompt)
        self.assertIn('同一事件', prompt)
        self.assertIn('先 inspect_detail', prompt)
        self.assertIn('优先 group', prompt)
        self.assertIn('相关但非同义', prompt)


class TypedResearchIsolationTests(unittest.TestCase):
    def test_catalog_research_scope_is_not_inherited_by_sibling_article_paths(self):
        messages = [{'id': 'prior', 'title': 'Copper basis'},
                    {'id': 'siblings', 'title': 'Copper demand and Copper supply'}]
        node_names = {'prior': ('Copper basis',), 'siblings': ('Copper demand', 'Copper supply')}

        def create(_ticket, request, _message, _context):
            name = request['name']
            return {'decision': 'create', 'object_ref': request['object_ref'], 'name': name, 'aliases': [],
                    'one_liner': name, 'scope_hint': name, 'reason': 'Source describes a distinct object.'}

        def plan(request, _message, _routing, *, local_tool):
            payload = {'action': 'new'}
            if request['name'] == 'Copper demand':
                result = local_tool('search_cw_tickets', {'queries': ['Copper basis']})
                prior, = result['matches']['Copper basis']
                self.assertEqual(prior['ticket_type'], 'TAGGER_CW')
                self.assertNotIn('evidence', prior)
                payload = {'action': 'group', 'ticket_id': prior['ticket_id']}
            return ModelResult(payload, 'fake', 'fixture', '', 0)

        model = TypedPathsAcceptanceModel(
            {mid: [path(proposed(name)) for name in names] for mid, names in node_names.items()}, cw=create)
        delivered = []

        def deliver(payload):
            delivered.append(payload)
            return {'event_id': payload['event_id']}

        with TemporaryDirectory() as directory:
            source = Path(directory) / 'source.sqlite'
            with closing(Database(source)) as db, patch.object(model, 'plan_cw_research', side_effect=plan):
                for message in messages:
                    enqueue(db, message)
                    report = run_pipeline(db, model, deliver, taggers=1, reviewers=1, poll_interval=.001)
                    self.assertEqual((report['dual_ticket_failed_rows'], report['delivered']), (0, 1), report)
            with closing(Database(source)) as db:
                tickets = {json.loads(row['request_json'])['name']: row for row in db.all(
                    "SELECT ticket_id,path_id,parent_ticket_id,request_json,route_json FROM dual_tickets "
                    "WHERE ticket_type='TAGGER_CW'")}
                prior, demand, supply = (tickets[name] for name in ('Copper basis', 'Copper demand', 'Copper supply'))
                self.assertNotEqual(demand['path_id'], supply['path_id'])
                self.assertIsNone(demand['parent_ticket_id'])
                self.assertIsNone(supply['parent_ticket_id'])
                selected = json.loads(demand['route_json'])
                self.assertEqual((selected['action'], selected['ticket_id']), ('group', prior['ticket_id']))
                independent = json.loads(supply['route_json'])
                self.assertEqual((independent['action'], independent['ticket_id']), ('new', None))
                search, = db.all("SELECT input_json FROM query_audit WHERE operation='search_cw_tickets' "
                                 "AND message_id='siblings'")
                self.assertEqual(json.loads(search[0]), {
                    'source_ticket_id': demand['ticket_id'], 'model_run_id': selected['model_run_id'],
                    'arguments': {'queries': ['Copper basis']},
                })
                self.assertEqual(db.all('SELECT * FROM ticket_inspections'), [])
                for ticket in (demand, supply):
                    tool = CWReadTools(db, current_ticket_id=ticket['ticket_id'])
                    own = tool.get_cw_ticket_evidence(ticket['ticket_id'])
                    self.assertEqual((own['message']['id'], own['path_id']), ('siblings', ticket['path_id']))
                    earlier = tool.get_cw_ticket_evidence(prior['ticket_id'])
                    if ticket is demand:
                        self.assertEqual((earlier['source'], earlier['quote']), ('prior', 'Copper basis'))
                    else:
                        self.assertIn('outside the current CW research scope', earlier['error'])
                self.assertEqual({tag['tag_name'] for tag in delivered[1]['tags']}, set(node_names['siblings']))
                self.assertCountEqual([[(node['name'], node['quote']) for node in result['nodes']]
                                       for result in load_paths(db, 'siblings')],
                                      [[(name, name)] for name in node_names['siblings']])
                self.assertEqual(db.all('SELECT * FROM object_edges'), [])


if __name__ == '__main__':
    unittest.main()
