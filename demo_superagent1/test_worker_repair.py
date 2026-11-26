from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_message, list_pending_tickets, review_pending
from scripts.run_live import estimate, preflight, pricing


class WorkerRepairTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Database(Path(tmp.name) / 'worker.sqlite')
        self.addCleanup(self.db.close)
        self.fake = ModelAdapter('fake')

    def queue(self, mid, name, title, quote=None, kind='theme'):
        proposal = {'name': name, 'kind': kind, 'quote': title if quote is None else quote}
        with patch.object(self.fake, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'fake', 'fake', '', 0)):
            ingest_message(self.db, {'id': mid, 'title': title}, self.fake)
        return next(ticket['id'] for ticket in list_pending_tickets(self.db) if ticket['proposed_name'] == name)

    @staticmethod
    def decision(**overrides):
        return {'decision': 'approve', 'kind': 'theme', 'aliases': [], 'research_body': 'Scope and applicability checked',
                'one_liner': 'Contribution to inflation', 'scope_hint': '命中住房分项对通胀的贡献，排除单个楼盘的价格变化。',
                **overrides}

    @staticmethod
    def reply(protocol, *, decision=None, tool=None, turn=1):
        if protocol == 'openai-responses':
            output = ([{'type': 'function_call', 'call_id': f'call-{turn}', 'name': tool[0], 'arguments': json.dumps(tool[1])}]
                      if tool else [{'type': 'message', 'content': [{'type': 'output_text', 'text': json.dumps(decision)}]}])
            usage = {'input_tokens': turn, 'output_tokens': 2}
            return {'output': output, 'usage': usage}, None, usage
        message = {'content': None, 'tool_calls': [{'id': f'call-{turn}', 'type': 'function',
                   'function': {'name': tool[0], 'arguments': json.dumps(tool[1])}}]} if tool else {'content': json.dumps(decision)}
        usage = {'prompt_tokens': turn, 'completion_tokens': 2}
        return {'choices': [{'message': message}], 'usage': usage}, None, usage

    def run_worker(self, replies, protocol='openai-chat', cap=None, retry_failed=False):
        sent = []
        env = {'LLM_API': protocol, 'LLM_BASE_URL': 'https://model.example.test/v1',
               'LLM_API_KEY': 'test-key', 'LLM_MODEL': 'mock'}
        if cap is not None:
            env['LLM_MAX_TOOL_TURNS'] = str(cap)
        def request(url, key, body):
            sent.append(json.loads(json.dumps(body)))
            return next(replies)
        with patch.dict(os.environ, env, clear=True), patch.object(ModelAdapter, '_request_once', side_effect=request), \
                patch('demo_superagent1.tools.execute_tool', side_effect=lambda name, args, *_: {'content': 'Independent definition', 'args': args}), \
                patch('demo_superagent1.tools.deepseek_fetch', return_value={'content': 'Independent definition'}):
            return review_pending(self.db, ModelAdapter('live'), retry_failed=retry_failed), sent

    def test_fiscal_kind_conflict_stops_before_repair_or_commit(self):
        audit = Path(__file__).resolve().parents[1] / 'artifacts/sa1-four-case-fixtures-20261120/fiscal-entity-audit.json'
        original, repaired = [row['response']['payload'] for row in json.loads(audit.read_text())['model_runs']]
        mid = original['citations'][0]['message_id']
        tid = self.queue(mid, '美国联邦财政', original['citations'][0]['quote'], kind='entity')
        protocol = 'openai-responses'
        results, sent = self.run_worker(iter(self.reply(protocol, decision=d) for d in (original, repaired)), protocol)
        self.assertEqual((results[0].get('status'), len(sent)), ('failed', 1))
        failure = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])
        self.assertEqual(failure['failure_kind'], 'kind_conflict')
        self.assertEqual((failure['ticket_kind'], failure['model_kind'], failure['original_research_body']),
                         ('entity', 'theme', original['research_body']))
        runs = self.db.all('SELECT role,response_json FROM model_runs WHERE role LIKE ?', (f'worker:{tid}%',))
        self.assertEqual([(run['role'], json.loads(run['response_json'])['payload']) for run in runs],
                         [(f'worker:{tid}', original)])
        for table in ('tags', 'message_tags', 'external_citations', 'worker_decisions', 'handoff_receipts'):
            self.assertEqual(self.db.one(f'SELECT count(*) FROM {table}')[0], 0, table)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 0)
        self.assertEqual(self.db.one('SELECT status FROM tag_proposals')[0], 'pending')
        valid = {**original, 'decision': 'approve', 'tag_name': '美国联邦财政', 'kind': 'entity',
                 'aliases': [], 'research_body': '联邦财政主体的预算消息。'}
        del valid['change']
        retried, sent = self.run_worker(iter([self.reply(protocol, decision=valid)]), protocol, retry_failed=True)
        self.assertEqual((retried[0]['tag_name'], len(sent)), ('美国联邦财政', 1))

    def test_a_repairs_scope_string_using_previous_research(self):
        tid = self.queue('housing', '住房分项贡献', 'Shelter contributed to inflation')
        citation = {'source_url': 'https://example.test/definition', 'quote': 'Independent definition', 'source_type': 'authority'}
        valid = self.decision(external_citations=[citation])
        bad = {**valid, 'scope_hint': {'include': 'shelter', 'exclude': 'individual buildings'}}
        reply = self.reply
        results, sent = self.run_worker(iter([
            reply('openai-chat', tool=('web_fetch', {'url': citation['source_url']})),
            reply('openai-chat', decision=bad), reply('openai-chat', decision=valid)]))
        self.assertEqual(results[0]['action'], 'new')
        self.assertIn('{"scope_hint":"命中住房分项对通胀的贡献，排除单个楼盘的价格变化。","aliases":[]}', sent[0]['messages'][0]['content'])
        context = json.loads(sent[-1]['messages'][1]['content'].split('\n', 1)[1])
        self.assertIn('scope_hint 期望非空字符串，实际为对象', json.dumps(context, ensure_ascii=False))
        self.assertIn(bad, context.values())
        self.assertIn('Independent definition', json.dumps(context, ensure_ascii=False))
        self.assertNotIn('tools', sent[-1])
        self.assertEqual(tuple(self.db.one('SELECT scope_hint,typeof(scope_hint) FROM tags')), (valid['scope_hint'], 'text'))
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')
        self.assertEqual(self.db.one('SELECT verified FROM external_citations')[0], 0)

    def test_a_two_invalid_responses_leave_next_ticket_runnable(self):
        bad_id = self.queue('bad', '住房分项贡献', 'Shelter contributed to inflation')
        good_id = self.queue('good', '另一主题', 'Separate event')
        bad = self.decision(scope_hint={'include': 'shelter'}, aliases=['住房贡献'])
        broken_repair = self.decision(scope_hint=['shelter'], aliases=['住房贡献'])
        good = self.decision(external_citations=[{'source_url': 'https://example.test/def', 'quote': 'Independent definition'}])
        results, sent = self.run_worker(iter(self.reply('openai-chat', decision=value) for value in (bad, broken_repair, good)))
        self.assertEqual([r['ticket_id'] for r in results], [bad_id, good_id])
        self.assertEqual(len(sent), 3)
        self.assertEqual(results[0]['status'], 'failed')
        self.assertEqual(results[1]['action'], 'new')
        failure = self.db.one('SELECT status,research_body,decision_json FROM tickets WHERE id=?', (bad_id,))
        self.assertEqual(failure['status'], 'failed')
        self.assertIn('scope_hint', failure['research_body'])
        runs = self.db.all('SELECT response_json,error FROM model_runs WHERE role LIKE ? ORDER BY created_at', (f'worker:{bad_id}%',))
        self.assertEqual([json.loads(row['response_json'])['payload'] for row in runs], [bad, broken_repair])
        self.assertTrue(all('scope_hint' in row['error'] for row in runs))
        self.assertEqual([tuple(r) for r in self.db.all('SELECT name,aliases_json FROM tags')], [('另一主题', '[]')])
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,tag_name FROM message_tags')], [('good', '另一主题')])
        self.assertIsNone(self.db.one('SELECT 1 FROM worker_decisions WHERE ticket_id=?', (bad_id,)))
        self.assertEqual(self.db.one("SELECT status FROM tag_proposals WHERE proposed_name='住房分项贡献'")[0], 'pending')

    def test_b_bilingual_merge_without_implicit_alias_and_forged_quote(self):
        self.db.conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                             ('住房分项贡献', 'theme', '["现有别名"]', 'definition', 'scope', 'active', 'seed', 'now', None))
        self.db.conn.commit()
        self.queue('en', 'Shelter contribution', 'Shelter contributed to CPI')
        self.queue('empty', 'Housing contribution', 'Housing contributed to CPI')
        forged = self.queue('forged', 'Shelter CPI effect', 'Core CPI rose', quote='Shelter contributed to CPI')
        citation = {'source_url': 'https://example.test/definition', 'quote': 'Independent definition'}
        merge = self.decision(decision='approve_with_changes', change='merge_to_existing', merge_to_existing='住房分项贡献',
                              external_citations=[citation], research_body='中文别名与目标概念同义。逐条核对贡献表述。')
        decisions = [{**merge, 'aliases': ['住房对通胀的贡献']}, merge, merge]
        results, sent = self.run_worker(iter(self.reply('openai-chat', decision=d) for d in decisions))
        self.assertEqual([r.get('action') for r in results[:2]], ['merge', 'merge'])
        self.assertEqual(results[2]['ticket_id'], forged)
        self.assertEqual(results[2]['error'], 'invalid original evidence quote')
        self.assertEqual(json.loads(self.db.one('SELECT aliases_json FROM tags')[0]), ['现有别名', '住房对通胀的贡献'])
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,quote FROM message_tags ORDER BY message_id')],
                         [('empty', 'Housing contributed to CPI'), ('en', 'Shelter contributed to CPI')])
        first = json.loads(sent[0]['messages'][1]['content'].split('\n', 1)[1])
        self.assertEqual(first['full_tag_index'][0]['name'], '住房分项贡献')
        self.assertEqual(first['evidence'][0]['message']['title'], 'Shelter contributed to CPI')
        self.assertEqual(first['evidence'][0]['quote'], 'Shelter contributed to CPI')

    def test_b_worker_applies_tag_only_to_messages_it_accepts(self):
        tid = self.queue('event', '住房分项贡献', 'Shelter contributed to CPI')
        self.assertEqual(self.queue('price', '住房分项贡献', 'One building changed price'), tid)
        decision = self.decision(
            message_assessments=[
                {'message_id': 'event', 'applicability': 'applies', 'reason': 'CPI contribution'},
                {'message_id': 'price', 'applicability': 'does_not_apply', 'reason': 'Single building'},
            ],
            external_citations=[{'source_url': 'https://example.test/definition', 'quote': 'Independent definition'}],
        )
        results, _ = self.run_worker(iter([self.reply('openai-chat', decision=decision)]))
        self.assertEqual(results[0]['action'], 'new')
        self.assertEqual([row[0] for row in self.db.all('SELECT message_id FROM message_tags')], ['event'])
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0]), decision)

    def check_six_tool_rounds(self, protocol):
        mid = protocol
        tid = self.queue(mid, protocol, 'Housing contributed to CPI')
        url = 'https://example.test/definition'
        tools = [('web_search', {'query': f'housing {i}'}) if i % 2 else ('web_fetch', {'url': url}) for i in range(1, 7)]
        decision = self.decision(external_citations=[{'source_url': url, 'quote': 'Independent definition'}])
        replies = [self.reply(protocol, tool=tool, turn=i) for i, tool in enumerate(tools, 1)]
        results, sent = self.run_worker(iter([*replies, self.reply(protocol, decision=decision, turn=7)]), protocol)
        self.assertEqual(results[0]['action'], 'new')
        self.assertEqual(len(sent), 7)
        for i, (_, args) in enumerate(tools, 1):
            response = sent[i]['input'][-1] if protocol == 'openai-responses' else sent[i]['messages'][-1]
            id_key, body_key = ('call_id', 'output') if protocol == 'openai-responses' else ('tool_call_id', 'content')
            self.assertEqual(response[id_key], f'call-{i}')
            self.assertEqual(json.loads(response[body_key]), {'content': 'Independent definition', 'args': args})
        run = self.db.one('SELECT response_json,usage_json FROM model_runs WHERE role=?', (f'worker:{tid}',))
        self.assertEqual([r['turn'] for r in json.loads(run['response_json'])['requests']], list(range(1, 8)))
        self.assertEqual(list(json.loads(run['usage_json']).values()), [28, 14] if protocol == 'openai-responses' else [14, 28])
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags WHERE message_id=?', (mid,))[0], protocol)

    def test_c_six_tool_rounds_chat(self):
        self.check_six_tool_rounds('openai-chat')

    def test_c_six_tool_rounds_responses(self):
        self.check_six_tool_rounds('openai-responses')

    def test_c_worker_reject_exits_without_repair(self):
        tid = self.queue('rejected', 'Housing contribution', 'Housing contributed to CPI')
        results, sent = self.run_worker(iter([self.reply('openai-chat', decision={'decision': 'reject', 'research_body': 'No independent evidence supports the proposed scope'})]))
        self.assertEqual(len(sent), 1)
        self.assertEqual(results[0]['action'], 'reject')
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])['decision'], 'reject')
        self.assertIsNone(self.db.one('SELECT 1 FROM message_tags'))

    def test_c_explicit_cap_records_operational_failure(self):
        tid = self.queue('cap', 'Housing contribution', 'Housing contributed to CPI')
        replies = [self.reply('openai-chat', tool=('web_search', {'query': 'housing'}), turn=i) for i in (1, 2)]
        results, sent = self.run_worker(iter(replies), cap=2)
        self.assertEqual(len(sent), 2)
        self.assertEqual(results[0]['status'], 'failed')
        audit = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])
        self.assertEqual(audit['failure_kind'], 'operational_limit')
        self.assertNotIn('decision', audit)
        self.assertIsNone(self.db.one('SELECT 1 FROM message_tags'))

    def test_c_preflight_and_estimate_default_to_no_cap(self):
        config, errors = preflight({})
        self.assertIsNone(config['llm_max_tool_turns'])
        plan = estimate({'cold': [{}]}, pricing({}), config)
        self.assertIsNone(plan['configured_worker_tool_call_cap'])
        self.assertEqual(plan['assumed_worker_requests_per_ticket'], 3)
        explicit, errors = preflight({'LLM_MAX_TOOL_TURNS': '12'})
        self.assertTrue(all('LLM_MAX_TOOL_TURNS' not in error for error in errors))
        self.assertEqual(explicit['llm_max_tool_turns'], 12)
