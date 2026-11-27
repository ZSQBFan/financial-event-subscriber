from __future__ import annotations

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from demo_superagent1 import cli
from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import (apply_worker_decision, create_handoff, ingest_message, receive_handoff, refresh_handoff,
                                       review_pending, set_stage, stage_row)
from scripts import run_live
from scripts.live_report import empty_snapshot, render


def fixture_messages():
    phases, _ = run_live.inputs(run_live.parser().parse_args(['--dry-run']))
    return {row['id']: row for rows in phases.values() for row in rows}


def proposal(name, quote, kind='theme'):
    return {'name': name, 'kind': kind, 'quote': quote}


def tag_result(*items):
    return ModelResult({'proposals': list(items)}, 'fake', 'test', 'tag', 0)


class RouteHandoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'run.sqlite'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.fake = ModelAdapter('fake')
        self.fixtures = fixture_messages()

    def seed(self, name, kind='theme'):
        with patch.object(self.fake, 'tag', return_value=tag_result(proposal(name, name, kind))):
            ingest_message(self.db, {'id': 'seed-' + name, 'title': name}, self.fake)
        return self.db.one('SELECT id FROM tickets WHERE proposed_name=?', (name,))[0]

    def route(self, message, items, replies):
        requests = []
        env = {'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://model.example.test/v1',
               'LLM_API_KEY': 'mock-key', 'LLM_MODEL': 'mock'}

        def respond(url, key, body):
            requests.append((body['messages'][0]['content'], json.loads(body['messages'][1]['content'].split('\n', 1)[1])))
            reply = next(replies)
            if isinstance(reply, Exception):
                raise reply
            return {'choices': [{'message': {'content': json.dumps(reply)}}]}, None, None

        with patch.dict(os.environ, env, clear=True), patch.object(ModelAdapter, '_request_once', side_effect=respond), \
                patch.object(ModelAdapter, 'tag', return_value=tag_result(*items)):
            result = ingest_message(self.db, message, ModelAdapter('live'))
        return result, requests

    def events(self, mid):
        return [tuple(row) for row in self.db.all('SELECT event_id,revision,status FROM handoffs WHERE message_id=?', (mid,))]

    def count(self, table, mid):
        return self.db.one(f'SELECT count(*) FROM {table} WHERE message_id=?', (mid,))[0]

    def test_repeated_outline_with_final_choice_and_persistent_inspection(self):
        tid = self.seed('企业服务安排')
        message = self.fixtures['sim-b-03']
        item = proposal('企业服务安排', 'enterprise service arrangement')
        read = {'action': 'inspect_outline', 'ticket_id': tid}
        failed, sent = self.route(message, [item], iter([read, read, read]))
        self.assertEqual(failed['failure_kind'], 'routing_semantic')
        self.assertIn('inspect_outline', failed['error'])
        self.assertIn(tid, failed['error'])
        self.assertEqual(self.count('ticket_evidence', message['id']), 0)
        self.assertEqual(self.events(message['id']), [])
        self.assertEqual(self.db.one("SELECT count(*) FROM query_audit WHERE operation='get_tag_review_ticket_outline'")[0], 1)
        self.assertEqual(set(sent[-1][1]['legal_actions']), {'attach', 'new'})
        self.assertEqual(sent[-1][1]['attach_candidate_ids'], [tid])
        self.assertIn('validation_feedback', sent[-1][1])
        recovered, sent = self.route(message, [item], iter([read, read, {'action': 'attach', 'ticket_id': tid}]))
        self.assertEqual(recovered['status'], 'waiting_review')
        self.assertEqual(self.count('ticket_evidence', message['id']), 1)
        self.assertEqual(stage_row(self.db, message['id'], 'route')['status'], 'completed')

    def test_can_inspect_different_candidates_and_exhaust_available_layers(self):
        ids = [self.seed(name) for name in ('Support', 'Hardware')]
        message = self.fixtures['sim-b-03']
        item = proposal('企业服务安排', 'enterprise service arrangement')
        reads = [{'action': 'inspect_' + level, 'ticket_id': tid} for level in ('outline', 'detail') for tid in ids]
        result, sent = self.route(message, [item], iter([*reads, {'action': 'new'}]))
        self.assertEqual(result['status'], 'waiting_review')
        self.assertEqual(len(sent), 5)
        self.assertEqual(set(sent[-1][1]['legal_actions']), {'attach', 'new'})
        shown = {row['id']: row for row in sent[-1][1]['pending_query_results']}
        for tid in ids:
            self.assertIn('outline', shown[tid])
            self.assertTrue(shown[tid]['detail']['evidence'])
            self.assertEqual(shown[tid]['available_inspections'], [])
        self.assertIn('attach', sent[-1][0])

    def test_illegal_attach_correction_and_persistent_failure(self):
        valid = self.seed('Used vehicle CPI')
        wrong_kind = self.seed('Used cars', 'asset')
        message = self.fixtures['sim-a-03']
        item = proposal('二手车分项', 'used-vehicle component')
        invalid = {'action': 'attach', 'ticket_id': wrong_kind}
        failed, sent = self.route(message, [item], iter([invalid, invalid]))
        self.assertEqual(failed['status'], 'route_failed')
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[1][1]['attach_candidate_ids'], [valid])
        self.assertIn(wrong_kind, sent[1][1]['validation_feedback'])
        self.assertEqual(self.count('ticket_evidence', message['id']), 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 2)
        result, _ = self.route(message, [item], iter([invalid, {'action': 'attach', 'ticket_id': valid}]))
        self.assertEqual(result['status'], 'waiting_review')
        self.assertEqual([row[0] for row in self.db.all('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (message['id'],))], [valid])

    def test_attach_rechecks_ticket_closed_after_the_model_request(self):
        closed = self.seed('Former candidate')
        remaining = self.seed('Active candidate')
        message = self.fixtures['sim-a-03']
        item = proposal('二手车分项', 'used-vehicle component')

        def replies():
            with self.db.transaction() as connection:
                connection.execute("UPDATE tickets SET status='completed' WHERE id=?", (closed,))
            yield {'action': 'attach', 'ticket_id': closed}
            self.assertEqual(self.count('ticket_evidence', message['id']), 0)
            yield {'action': 'attach', 'ticket_id': remaining}

        result, sent = self.route(message, [item], replies())
        self.assertEqual(result['status'], 'waiting_review')
        self.assertIn(closed, sent[0][1]['attach_candidate_ids'])
        self.assertEqual(sent[1][1]['attach_candidate_ids'], [remaining])
        self.assertIn('no longer appendable', sent[1][1]['validation_feedback'])
        self.assertEqual([row[0] for row in self.db.all('SELECT ticket_id FROM ticket_evidence WHERE message_id=?',
                                                       (message['id'],))], [remaining])

    def test_timeout_recovers_remaining_proposal_and_handoff_receipt(self):
        message = self.fixtures['sim-a-09']
        mid = message['id']
        items = [proposal('预算赤字', 'budget deficit'), proposal('财政收支', 'cash receipts and outlays')]
        result, sent = self.route(message, items, iter([{'action': 'new'}] + [TimeoutError('The read operation timed out')] * 4))
        self.assertEqual((result['status'], result['failure_kind']), ('model_failed', 'transport_timeout'))
        self.assertEqual(stage_row(self.db, mid, 'route')['status'], 'failed')
        review_pending(self.db, self.fake)
        original_link = dict(self.db.one('SELECT * FROM ticket_evidence WHERE message_id=?', (mid,)))
        self.assertEqual(self.count('ticket_evidence', mid), 1)
        self.assertEqual(self.events(mid), [])
        self.assertEqual(self.count('handoff_receipts', mid), 0)
        self.assertIsNone(create_handoff(self.db, message))
        called = []
        original_plan = ModelAdapter.plan_proposal

        def plan(model, item, msg, context):
            called.append(item['name'])
            return original_plan(model, item, msg, context)

        with patch('sys.argv', ['sa1', '--db', str(self.path), 'recover']), \
                patch.object(ModelAdapter, 'plan_proposal', new=plan), \
                patch.object(ModelAdapter, 'tag', side_effect=AssertionError('tagger rerun')), redirect_stdout(StringIO()):
            self.assertEqual(cli.main(), 0)
        self.assertEqual(called, ['财政收支'])
        self.assertEqual(dict(self.db.one('SELECT * FROM ticket_evidence WHERE message_id=? AND ticket_id=?',
                                          (mid, original_link['ticket_id']))), original_link)
        self.assertEqual(self.count('ticket_evidence', mid), 2)
        self.assertEqual(stage_row(self.db, mid, 'route')['status'], 'completed')
        self.assertEqual(self.events(mid), [])
        self.assertIsNone(refresh_handoff(self.db, mid))
        review_pending(self.db, self.fake)
        handoff = refresh_handoff(self.db, mid)
        event = handoff['event_id']
        self.assertEqual(self.events(mid), [(event, 1, 'ready')])
        self.assertEqual(self.count('handoff_receipts', mid), 0)
        self.assertEqual(create_handoff(self.db, {**message, 'revision': 1}), handoff)
        self.assertEqual(refresh_handoff(self.db, mid), handoff)
        self.assertEqual(dict(self.db.all('SELECT stage,status FROM stage_ledger WHERE message_id=?', (mid,))),
                         dict.fromkeys(('intake', 'tagger', 'manifest', 'route', 'worker', 'commit', 'handoff'), 'completed'))
        self.assertEqual([receive_handoff(self.db, event)['idempotent'] for _ in range(2)], [False, True])
        self.assertEqual(self.events(mid), [(event, 1, 'ready')])
        self.assertEqual(tuple(self.db.one('SELECT event_id,revision,result FROM handoff_receipts WHERE message_id=?', (mid,))),
                         (event, 1, 'accepted'))
        set_stage(self.db, mid, 'route', 'failed', error='eligibility changed')
        with self.assertRaisesRegex(ValueError, 'handoff is not ready'):
            receive_handoff(self.db, event)
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertEqual(self.events(mid), [(event, 1, 'needs_review')])
        self.assertEqual(self.count('handoff_receipts', mid), 1)

    def test_partial_semantic_route_blocks_ready_even_after_worker_approval(self):
        message = self.fixtures['sim-a-03']
        mid = message['id']
        items = [proposal('二手车分项', 'used-vehicle component'), proposal('第二项', message['title'])]
        invalid = {'action': 'attach', 'ticket_id': 'invalid'}
        result, _ = self.route(message, items, iter([{'action': 'new'}, invalid, invalid]))
        self.assertEqual(result['failure_kind'], 'routing_semantic')
        self.assertEqual(self.count('ticket_evidence', mid), 1)
        review_pending(self.db, self.fake)
        self.assertEqual(self.count('message_tags', mid), 1)
        self.assertEqual(stage_row(self.db, mid, 'worker')['status'], 'completed')
        self.assertEqual(stage_row(self.db, mid, 'route')['status'], 'failed')
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertEqual(self.events(mid), [])
        self.assertEqual(self.count('handoff_receipts', mid), 0)

    def test_legacy_negative_keeps_existing_tag_but_open_ticket_blocks_delivery(self):
        mid = 'building'
        title = 'One building changed price'
        with self.db.transaction() as c:
            c.execute("INSERT INTO tags(name,kind,created_by,created_at) VALUES('building','theme','seed','now')")
        payload = {'tags': [proposal('building', title)],
                   'proposals': [proposal('住房分项贡献', title), proposal('区域价格指数', title)]}
        with patch.object(self.fake, 'tag', return_value=ModelResult(payload, 'fake', 'test', '', 0)):
            ingest_message(self.db, {'id': mid, 'title': title}, self.fake)
        tickets = dict(self.db.all('SELECT proposed_name,id FROM tickets'))
        decision = {'decision': 'approve', 'research_body': 'Evidence supports the concept', 'one_liner': 'Definition',
                    'scope_hint': 'Fixture scope', 'external_citations': [
                        {'source_url': 'https://fixture.example/scope', 'quote': 'Definition'}],
                    'message_assessments': [{'message_id': mid, 'applicability': 'unresolved', 'reason': 'Single building'}]}
        apply_worker_decision(self.db, tickets['住房分项贡献'], decision)
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tickets['区域价格指数'],))[0], 'queued')
        with patch('sys.argv', ['sa1', '--db', str(self.path), '--mode', 'live', 'recover']), \
                patch.object(ModelAdapter, '_request_once') as request, redirect_stdout(StringIO()):
            self.assertEqual(cli.main(), 0)
            request.assert_not_called()
        self.assertEqual(self.events(mid), [])
        self.assertEqual(self.db.one('SELECT status FROM messages WHERE id=?', (mid,))[0], 'waiting_review')
        self.assertEqual(self.count('handoff_receipts', mid), 0)
        with patch.object(self.fake, 'review', return_value=ModelResult(
                {'decision': 'reject', 'research_body': 'Out of scope'}, 'fake', 'test', '', 0)):
            review_pending(self.db, self.fake)
        self.assertEqual(stage_row(self.db, mid, 'worker')['status'], 'completed')
        handoff = refresh_handoff(self.db, mid)
        self.assertEqual([tag['tag_name'] for tag in handoff['tags']], ['building'])
        self.assertEqual(self.events(mid), [(handoff['event_id'], 1, 'ready')])
        self.assertEqual([receive_handoff(self.db, handoff['event_id'])['idempotent'] for _ in range(2)], [False, True])

    def test_batch_reports_routing_failures_and_terminal_negative(self):
        args = run_live.parser().parse_args(['--dry-run', '--historical-db', str(Path(self.tmp.name) / 'absent.sqlite')])
        args_config = {'api': 'openai-chat', 'llm_base_url': 'http://127.0.0.1:1/v1',
                       'tagging_prompt_path': str(run_live.DEFAULT_TAG_PROMPT), 'provider_model': 'mock',
                       'model': 'mock', 'reasoning_effort': 'low'}
        phases, _ = run_live.inputs(args)
        snapshots = [empty_snapshot(phase, [row['id'] for row in rows]) for phase, rows in phases.items()]

        def model_response(model, url, key, body):
            context = json.loads(body['messages'][1]['content'].split('\n', 1)[1])
            if 'proposal' in context:
                mid = context['message']['id']
                if mid == 'sim-a-09':
                    raise TimeoutError('The read operation timed out')
                reply = {'action': 'attach', 'ticket_id': 'invalid'} if mid == 'sim-a-03' else {'action': 'new'}
            else:
                reply = {'decision': 'approve', 'kind': context['ticket']['kind'], 'research_body': 'Mock evidence matched', 'one_liner': 'Fixture',
                         'scope_hint': 'Fixture only', 'aliases': [], 'external_citations': [
                             {'source_url': 'https://example.test/fixture', 'quote': 'Mock evidence'}]}
                if context['ticket']['proposed_name'] == 'sim-b-03':
                    reply['message_assessments'] = [{'message_id': 'sim-b-03', 'applicability': 'unresolved',
                                                     'reason': 'Awaiting message detail'}]
            return {'choices': [{'message': {'content': json.dumps(reply)}}]}, None, None

        tmp = Path(self.tmp.name) / 'batch'
        tmp.mkdir()
        with patch.dict(os.environ, {'LLM_API_KEY': 'mock-key', 'LLM_BASE_URL': args_config['llm_base_url']}, clear=True), \
                patch.object(ModelAdapter, 'tag', side_effect=lambda msg, *_: tag_result(proposal(msg['id'], msg['title']))), \
                patch.object(ModelAdapter, '_request_once', new=model_response), \
                patch('demo_superagent1.tools.deepseek_fetch', return_value={'content': 'Mock evidence'}):
            report, code = run_live.run_live(args, tmp, args_config, phases, None, snapshots, [], run_live.pricing({}), [])
        self.assertEqual(code, 0, args_config['errors'])
        self.assertEqual(args_config['provenance'], 'local_mock')
        self.assertEqual([s['metrics']['messages'] for s in snapshots], [6, 24, 36])
        self.assertEqual(sum(s['phase_metrics']['all_seven_completed'] for s in snapshots), 34)
        summary = {m['id']: m['issues'] for s in snapshots for m in s['messages'] if m['issues']}
        self.assertEqual({mid: [x['kind'] for x in issues] for mid, issues in summary.items()},
                         {'sim-a-03': ['routing_semantic'], 'sim-a-09': ['transport_timeout']})
        text = render(report, [])
        negative = next(m for s in snapshots for m in s['messages'] if m['id'] == 'sim-b-03')
        self.assertEqual((negative['status'], negative['tags']), ('needs_review', []))
        self.assertEqual(negative['stages']['worker']['status'], 'completed')
        for label in ('语义路由失败', '传输超时'):
            self.assertIn(f'{label}消息数：1', text)
        self.assertEqual(snapshots[-1]['metrics']['tickets'], 34)
        self.assertEqual(snapshots[-1]['metrics']['failed_tickets'], 0)
        self.assertEqual(report['replay.json']['receipt_count'], 33)
