import io
import json
import os
import sqlite3
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from demo_superagent1.model import ModelAdapter
from demo_superagent1_singel.cli import main
from demo_superagent1_singel.mvp import Pipeline


def message(mid, title, body):
    return dict(id=mid, origin='fixture', title=title, body=body)


def new_topic(topic='US CPI'):
    return dict(action='new', topic=topic, scope='Coverage of ' + topic, reason='First item')


def payload(mid, quote, *, create=False):
    tag = dict(name='US CPI', kind='asset', quote=quote, why='The release reports US CPI')
    definition = dict(name='US CPI', kind='asset', one_liner='US consumer price index',
                      scope_hint='Includes US CPI; excludes PCE', aliases=['CPI'],
                      research_body='The source defines CPI', external_citations=[
                          dict(source_url='https://example.org/cpi', quote='Consumer Price Index')])
    return dict(message_id=mid, tags=[tag], new_tags=[definition] if create else [], rejected=[])


class ScriptedModel:
    def __init__(self, *outcomes):
        self.outcomes = iter(outcomes)
        self.calls = []

    def request(self, system, context, tools=None, *, history_lookup=None):
        self.calls.append(dict(context=context, tools=tools, history_lookup=history_lookup))
        outcome = next(self.outcomes)
        return SimpleNamespace(payload=outcome if isinstance(outcome, dict) else None,
                               error=outcome if isinstance(outcome, str) else None,
                               model='stub', usage=None, requests=[], tool_calls=[])


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)

    def test_worker_extends_same_ticket_with_prior_messages_and_tags(self):
        router = ScriptedModel(new_topic())

        def followup(ticket_id):
            return [dict(action='inspect_outline', ticket_id=ticket_id),
                    dict(action='inspect_detail', ticket_id=ticket_id),
                    dict(action='attach', ticket_id=ticket_id, reason='Same index')]
        worker = ScriptedModel(payload('a', 'CPI rises', create=True), payload('b', 'CPI revised'))
        app = Pipeline(self.db, router, worker)
        first = app.process(message('a', 'CPI rises', 'Shelter led the move.'))
        router.outcomes = iter(followup(first['ticket_id']))
        second = app.process(message('b', 'CPI revised', 'The prior reading moved lower.'))
        listed = router.calls[1]['context']['tickets'][0]
        expanded = router.calls[2]['context']['tickets'][0]
        detailed = router.calls[3]['context']['tickets'][0]
        self.assertNotIn('scope', listed)
        self.assertNotIn('detail', listed)
        self.assertEqual(expanded['outline']['scope'], 'Coverage of US CPI')
        self.assertNotIn('detail', expanded)
        self.assertEqual(detailed['detail']['messages'][0]['message']['body'], 'Shelter led the move.')
        self.assertEqual(first['status'], 'completed')
        self.assertEqual(first['ticket_id'], second['ticket_id'])
        self.assertEqual([x['name'] for x in second['tags']], ['US CPI'])
        self.assertEqual(router.calls[1]['context']['tickets'][0]['id'], first['ticket_id'])
        self.assertEqual(worker.calls[0]['context']['ticket_history'], [])
        self.assertEqual(worker.calls[1]['context']['ticket_history'][0]['message']['id'], 'a')
        self.assertEqual(worker.calls[1]['context']['full_tag_index'][0]['name'], 'US CPI')
        self.assertEqual({x['function']['name'] for x in worker.calls[1]['tools']},
                         {'web_search', 'web_fetch', 'tag_history'})
        self.assertIsNone(router.calls[0]['tools'])

    def test_only_current_message_can_supply_assignment_quote(self):
        router = ScriptedModel(new_topic())
        worker = ScriptedModel(payload('a', 'CPI rises', create=True), payload('b', 'CPI rises'))
        app = Pipeline(self.db, router, worker)
        first = app.process(message('a', 'CPI rises', 'Shelter led.'))
        router.outcomes = iter([dict(action='attach', ticket_id=first['ticket_id'], reason='Same index')])
        second = app.process(message('b', 'CPI revised', 'Prior values moved lower.'))
        self.assertEqual(second['status'], 'failed')
        self.assertEqual(second['tags'], [])
        self.assertEqual(self.db.execute('SELECT count(*) FROM message_tags').fetchone()[0], 1)

    def test_rejects_bad_new_definition_without_discarding_a_valid_row(self):
        bad = payload('b', 'CPI revised', create=True)
        bad['new_tags'][0].update(name='Unverified index', external_citations=[])
        bad['tags'].append(dict(name='Unverified index', kind='asset', quote='CPI revised', why='Claim'))
        router = ScriptedModel(new_topic(), new_topic('CPI forecasts'))
        worker = ScriptedModel(payload('a', 'CPI rises', create=True), bad)
        app = Pipeline(self.db, router, worker)
        first = app.process(message('a', 'CPI rises', 'Shelter led.'))
        second = app.process(message('b', 'CPI revised', 'Forecast review.'))
        self.assertNotEqual(first['ticket_id'], second['ticket_id'])
        self.assertEqual(second['status'], 'completed')
        self.assertEqual([t['name'] for t in second['tags']], ['US CPI'])
        self.assertEqual(second['new_tags'], [])
        self.assertEqual(len(second['invalid']), 2)
        self.assertEqual(self.db.execute('SELECT count(*) FROM tags').fetchone()[0], 1)
        lookup = worker.calls[1]['history_lookup']
        self.assertEqual([r['message_id'] for r in lookup(['US CPI'])['messages']], ['a'])
        self.assertIn('unknown_tags', lookup(['Missing']))

    def test_invalid_attach_does_not_create_or_change_tickets(self):
        router = ScriptedModel(new_topic())
        worker = ScriptedModel(payload('a', 'CPI rises', create=True))
        app = Pipeline(self.db, router, worker)
        app.process(message('a', 'CPI rises', 'Shelter led.'))
        router.outcomes = iter([dict(action='inspect_detail', ticket_id='unknown'),
                                dict(action='attach', ticket_id='unknown', reason='guess')])
        result = app.process(message('b', 'New message', 'The contents differ.'))
        self.assertEqual(result['status'], 'failed')
        self.assertIsNone(result['ticket_id'])
        self.assertTrue(router.calls[-1]['context']['final_choice_required'])
        self.assertEqual(len(worker.calls), 1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM tickets').fetchone()[0], 1)

    def test_worker_retry_retains_route_and_completed_replay_is_idempotent(self):
        router = ScriptedModel(new_topic())
        worker = ScriptedModel('upstream failed', payload('a', 'CPI rises', create=True))
        raw = message('a', 'CPI rises', 'Shelter led.')
        app = Pipeline(self.db, router, worker)
        failure = app.process(raw)
        self.assertEqual(failure['status'], 'failed')
        self.assertEqual(app.process(raw), failure)
        resumed = Pipeline(self.db, router, worker).process(raw, retry_failed=True)
        self.assertEqual(resumed['ticket_id'], failure['ticket_id'])
        self.assertEqual(resumed['status'], 'completed')
        self.assertEqual(app.process(raw, retry_failed=True), resumed)
        self.assertEqual(len(router.calls), 1)
        with self.assertRaisesRegex(ValueError, 'ID reused'):
            app.process({**raw, 'body': 'Changed content'})

    def test_refuses_existing_v1_database(self):
        self.db.execute('CREATE TABLE tickets(id TEXT)')
        with self.assertRaisesRegex(ValueError, 'another application'):
            Pipeline(self.db, None, None)
        self.assertEqual(self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(), [('tickets',)])

    def test_cli_exports_results_from_a_persistent_database(self):
        fake = ScriptedModel(new_topic(), payload('a', 'CPI rises', create=True))
        with TemporaryDirectory() as path:
            source, db = Path(path) / 'messages.jsonl', Path(path) / 'mvp.sqlite'
            source.write_text(json.dumps(message('a', 'CPI rises', 'Shelter led.')) + '\n', encoding='utf-8')
            args = ['--db', str(db), str(source)]
            with patch('demo_superagent1_singel.cli.ModelAdapter', return_value=fake):
                with redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(main(args), 0)
                    first = json.loads(out.getvalue())
                with redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(main(args), 0)
                    self.assertEqual(json.loads(out.getvalue()), first)
            self.assertEqual(first['status'], 'completed')
            self.assertEqual(len(fake.calls), 2)

    def test_worker_reuses_context_after_search(self):
        router = ScriptedModel(new_topic())
        settings = dict(LLM_API='openai-responses', LLM_BASE_URL='https://example.org/v1',
                        LLM_API_KEY='fixture', LLM_MODEL='fixture', LLM_MAX_TOOL_TURNS='2',
                        LLM_MAX_TOOL_CALLS_PER_TURN='8', LLM_TOOL_CONCURRENCY='1')
        search = dict(results=[dict(url='https://example.org/cpi', content='Consumer Price Index')])
        output = [dict(type='function_call', call_id='search1', name='web_search',
                       arguments=json.dumps(dict(query='CPI definition')))]
        final = [dict(type='message', content=[dict(type='output_text',
                                                   text=json.dumps(payload('a', 'CPI rises', create=True)))])]
        requests = []

        def transport(_url, _key, request):
            requests.append(json.loads(json.dumps(request)))
            return dict(model='fixture', output=output if len(requests) == 1 else final), None, None

        with patch.dict(os.environ, settings), patch.object(ModelAdapter, '_request_once', side_effect=transport), \
                patch('demo_superagent1.tools.execute_tool', return_value=search) as execute:
            worker = ModelAdapter('live')
            result = Pipeline(self.db, router, worker).process(message('a', 'CPI rises', 'Shelter led.'))
        self.assertEqual(result['status'], 'completed')
        self.assertEqual([t['name'] for t in result['new_tags']], ['US CPI'])
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0]['instructions'], requests[1]['instructions'])
        self.assertEqual(requests[0]['tools'], requests[1]['tools'])
        self.assertEqual(requests[0]['input'][0], requests[1]['input'][0])
        self.assertEqual(requests[1]['input'][-1], dict(type='function_call_output', call_id='search1',
                                                       output=json.dumps(search)))
        self.assertEqual(execute.call_args.args[:2], ('web_search', {'query': 'CPI definition'}))
