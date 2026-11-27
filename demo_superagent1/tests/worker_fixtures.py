"""Shared setup and model replies for Worker tests."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_message, list_pending_tickets, review_pending


class WorkerFixture:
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


class HousingWorkerFixture(WorkerFixture):
    @staticmethod
    def assessments(second='does_not_apply'):
        return [{'message_id': 'cpi', 'applicability': 'applies', 'reason': 'Shelter is a CPI component'},
                {'message_id': 'building', 'applicability': second, 'reason': 'Only one building'}]

    def valid(self, **overrides):
        return self.decision(tag_name='住房分项贡献', aliases=['住房贡献'],
                             citations=[{'message_id': 'cpi', 'quote': 'Shelter pushed CPI higher'}],
                             external_citations=[{'source_url': 'https://example.test/definition', 'quote': 'Independent definition'}],
                             **overrides)

    def queue_housing(self):
        tid = self.queue('cpi', '住房分项贡献', 'Shelter pushed CPI higher')
        self.assertEqual(self.queue('building', '住房分项贡献', 'One building changed price'), tid)
        return tid

    def counts(self):
        return [self.db.one(f'SELECT count(*) FROM {table}')[0]
                for table in ('tags', 'message_tags', 'worker_decisions', 'external_citations')]

    def chat(self, decision):
        return self.reply('openai-chat', decision=decision)
