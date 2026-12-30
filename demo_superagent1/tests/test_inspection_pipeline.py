"""CW research and article-path isolation through real Chat transport framing."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import approve_article


def chat_context(body):
    first = next(row for row in body['messages'] if row['role'] == 'user')
    return json.loads(first['content'].split('\n', 1)[1])


def chat_reply(payload):
    return {'choices': [{'message': {'content': json.dumps(payload)}}]}, None, None


def chat_tool(name, arguments):
    return {'choices': [{'message': {'content': None, 'tool_calls': [
        {'id': 'fixture-call', 'type': 'function', 'function': {
            'name': name, 'arguments': json.dumps(arguments)}}]}}]}, None, None


def live_chat_model():
    return ModelAdapter('live', model='fixture', api='openai-chat', base_url='https://model.example.test/v1',
                        stage_overrides={stage: {'model': stage} for stage in ('tagger', 'router', 'worker')})


def create_catalog_object(request):
    name = request['name']
    return dict(decision='create', object_ref=request['object_ref'], name=name, aliases=[], one_liner=name,
                scope_hint=f'Coverage for {name}', reason='The source supports a separate tracking scope.')


class CWResearchPipelineTests(unittest.TestCase):
    def run_case(self, earlier, *, action, merge):
        names = {'first': 'Direct liquid cooling', 'second': 'Chip liquid cooling'}
        if not merge:
            names['second'] = 'Rack cooling distribution'
        later = next(mid for mid in names if mid != earlier)
        calls, delivered, searched, related = [], [], [], []
        model = live_chat_model()
        winner_id = None

        def send(url, key, body, **kwargs):
            context = chat_context(body)
            stage, mid = body['model'], context['message']['id']
            tools = {item['function']['name'] for item in body.get('tools', [])}
            continuation = [json.loads(item['content']) for item in body['messages'] if item['role'] == 'tool']
            calls.append((mid, stage, context.get('ticket', {}).get('worker_role')))
            if stage == 'tagger':
                name = names[mid]
                return chat_reply({'paths': [{'why': 'Explicit article topic.', 'nodes': [
                    {'name': name, 'quote': name, 'scope_hint': name}]}]})
            ticket = context['ticket']
            if stage == 'router':
                self.assertEqual(ticket['ticket_type'], 'TAGGER_CW')
                self.assertEqual(tools, {'search_cw_tickets', 'get_cw_ticket_evidence', 'lookup_cw_catalog_objects'})
                self.assertNotIn('body', context['message'])
                self.assertNotIn('inspect_detail', context['legal_actions'])
                if mid == earlier:
                    self.assertEqual(context['legal_actions'], ['new'])
                    return chat_reply({'action': 'new'})
                (candidate,) = context['pending_query_results']
                self.assertEqual(candidate['ticket_type'], 'TAGGER_CW')
                self.assertEqual(context['route_hint']['match'], 'none')
                if not continuation:
                    self.assertNotIn('evidence', candidate)
                    return chat_tool('search_cw_tickets', {'queries': [names[earlier]]})
                self.assertEqual(continuation[0]['matches'][names[earlier]], [candidate])
                searched.append(candidate['ticket_id'])
                return chat_reply({'action': action, 'ticket_id': candidate['ticket_id']})
            if ticket['worker_role'] == 'AW':
                self.assertEqual(tools, set())
                self.assertEqual(context['article_context']['sibling_paths'], [])
                deps = context['article_context']['provisional_catalog_snapshot']['dependencies']
                self.assertEqual([row['request']['message_id'] for row in deps], [mid])
                self.assertEqual([row['request']['path_id'] for row in deps], [ticket['path_id']])
                return chat_reply(approve_article(context['message']))
            request = context['request']
            self.assertNotIn('web_fetch', tools)
            self.assertNotIn('lookup_cw_catalog_objects', tools)
            self.assertNotIn('body', context['message'])
            self.assertIn('get_cw_related_message_chain', tools)
            if mid == later:
                if not continuation:
                    return chat_tool('get_cw_related_message_chain', {'ticket_id': ticket['ticket_id']})
                related.append(continuation[0])
                if merge:
                    return chat_reply({'decision': 'merge', 'object_ref': request['object_ref'],
                                       'target_id': winner_id, 'reason': 'The two terms cover one object.'})
            return chat_reply(create_catalog_object(request))

        def deliver(payload):
            delivered.append(payload)
            return sqlite_delivery(sink, payload)

        with TemporaryDirectory() as folder:
            source, sink = Path(folder) / 'source.sqlite', Path(folder) / 'sink.sqlite'
            with closing(Database(source)) as db, patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True), \
                    patch.object(model, '_request_once', side_effect=send):
                for mid in (earlier, later):
                    enqueue(db, {'id': mid, 'title': names[mid], 'body': names[mid] + ' source evidence.'})
                    stats = run_pipeline(db, model, deliver, taggers=1, reviewers=2, poll_interval=.001)
                    failures = [dict(row) for row in db.all("SELECT * FROM dual_tickets WHERE state='FAILED'")]
                    self.assertEqual((stats['intake_failed'], stats['dual_ticket_failed_rows'], stats['delivered']),
                                     (0, 0, 1), (stats, failures, calls))
                    if mid == earlier:
                        winner_id = load_paths(db, mid)[0]['nodes'][0]['object_id']
                        published = load_paths(db, mid)
                self.assertEqual(len(searched), 1)
                self.assertEqual(len(related), 1)
                self.assertEqual(calls.count((later, 'router', 'CW')), 2)
                self.assertEqual(calls.count((later, 'worker', 'CW')), 2)
                self.assertEqual(calls.count((later, 'worker', 'AW')), 1)
                self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], 0)
                self.assertEqual(db.one('SELECT count(*) FROM ticket_inspections')[0], 0)
                self.assertEqual(db.one('SELECT count(*) FROM object_edges')[0], 0)
                self.assertEqual(db.one('SELECT count(*) FROM object_nodes')[0], 1 if merge else 2)
                self.assertEqual(load_paths(db, earlier), published)
                expected = {earlier: names[earlier], later: names[earlier] if merge else names[later]}
                self.assertEqual({row['message_id']: [tag['tag_name'] for tag in row['tags']]
                                  for row in delivered}, {mid: [name] for mid, name in expected.items()})
                self.assertEqual([row['message_id'] for row in delivered], [earlier, later])
                self.assertEqual(len({row['event_id'] for row in delivered}), 2)
                self.assertEqual({mid: load_paths(db, mid)[0]['nodes'][0]['quote'] for mid in names}, names)
                for operation in ('search_cw_tickets', 'get_cw_related_message_chain'):
                    self.assertEqual(db.one('SELECT count(*) FROM query_audit WHERE operation=? AND message_id=?',
                                            (operation, later))[0], 1)
                self.assertIn(names[earlier] + ' source evidence.', json.dumps(related[0]))
                self.assertIn(names[later] + ' source evidence.', json.dumps(related[0]))
                row = db.one("SELECT ticket_id,route_json,parent_ticket_id,result_json FROM dual_tickets WHERE worker_role='CW' "
                             "AND message_id=?", (later,))
                route = json.loads(row['route_json'])
                self.assertEqual((route['action'], route['ticket_id'], row['parent_ticket_id']),
                                 (action, searched[0], None))
                self.assertTrue(route['model_run_id'])
                cw_result = json.loads(row['result_json'])
                self.assertEqual(cw_result['cw_output']['decision'], 'merge' if merge else 'create')
                self.assertNotIn('message_assessments', cw_result['cw_output'])
                if merge:
                    self.assertEqual(cw_result['cw_output']['target_id'], winner_id)
                aw_result = json.loads(db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW' "
                                              "AND message_id=?", (later,))[0])
                decision = aw_result['decision']
                self.assertEqual(aw_result['aw_output'], approve_article({'id': later}))
                self.assertEqual([(assessment['message_id'], assessment['applicability'])
                                  for assessment in decision['message_assessments']], [(later, 'applies')])
                self.assertEqual(aw_result['cw_outputs'], [cw_result['cw_output']])
                self.assertTrue(aw_result['model_run_ids']['aw'])
                self.assertEqual(aw_result['model_run_ids']['cw'][0]['route_model_run_id'], route['model_run_id'])
                self.assertEqual(aw_result['model_run_ids']['cw'][0]['worker_model_run_id'],
                                 cw_result['model_run_id'])
                if merge:
                    self.assertEqual((decision['change'], decision['merge_to_existing']),
                                     ('merge_to_existing', names[earlier]))
                else:
                    self.assertNotIn('merge_to_existing', decision)
                tables = ('dual_tickets', 'dual_catalog_dependencies', 'model_runs', 'handoffs', 'message_tag_paths')
                before = {table: db.one(f'SELECT COUNT(*) FROM {table}')[0] for table in tables}

            with closing(Database(source)) as db, \
                    patch.object(model, '_request_once', side_effect=AssertionError('unexpected restart request')) as wire:
                for mid, name in names.items():
                    enqueue(db, {'id': mid, 'title': name, 'body': name + ' source evidence.'})
                restart = run_pipeline(db, model, deliver, reviewers=2)
                wire.assert_not_called()
                self.assertEqual(restart['delivery_attempts'], 0)
                self.assertEqual(before, {table: db.one(f'SELECT COUNT(*) FROM {table}')[0] for table in tables})
                self.assertEqual(db.all('PRAGMA foreign_key_check'), [])
            with closing(sqlite3.connect(sink)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM consumed_handoffs').fetchone()[0], 2)

    def test_later_group_uses_reviewed_research_and_cw_explicitly_merges(self):
        self.run_case('first', action='group', merge=True)

    def test_later_attach_in_reverse_source_order_keeps_distinct_aw_tickets(self):
        self.run_case('second', action='attach', merge=True)

    def test_related_group_can_keep_independent_objects_and_article_paths(self):
        self.run_case('first', action='group', merge=False)
