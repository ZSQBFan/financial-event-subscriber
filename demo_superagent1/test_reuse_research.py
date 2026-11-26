import json
import unittest
from unittest.mock import patch

from .test_worker_repair import WorkerRepairTests as _Fixture


class ReuseResearchTests(unittest.TestCase):
    setUp = _Fixture.setUp
    queue = _Fixture.queue
    run_worker = _Fixture.run_worker
    reply = staticmethod(_Fixture.reply)

    def test_empty_history_can_research_a_synonym_without_creating_a_duplicate(self):
        with self.db.transaction() as c:
            c.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                      ('英伟达', 'entity', '["NVIDIA"]', 'fixture', 'fixture', 'active', 'seed', 't', None))
        self.queue('news', 'NVIDIA', 'NVIDIA reported earnings', kind='entity')
        queries = ['英伟达 通常指什么', '英伟达 NVIDIA 公司名称']
        replies = [self.reply('openai-chat', tool=('tag_history', {'tag_names': ['英伟达']})),
                   *(self.reply('openai-chat', tool=('web_search', {'query': q})) for q in queries),
                   self.reply('openai-chat', decision={'decision':'approve', 'tag_name':'英伟达', 'kind':'entity',
                              'aliases':[], 'research_body':'经比较，本夹具使用同一公司的两个名称。'})]
        outcomes, sent = self.run_worker(iter(replies))
        lookup = json.loads(sent[1]['messages'][-1]['content'])
        self.assertEqual((lookup['total'], lookup['messages']), (0, []))
        self.assertEqual(outcomes[0]['action'], 'attach')
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0], 1)
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags WHERE message_id=?', ('news',))[0], '英伟达')

    def test_history_and_combination_research_reach_worker(self):
        cases = [('美国联邦财政', '财政赤字'), ('美债中标收益率', 'TIPS 实际收益率')]
        for i, (base, addition) in enumerate(cases):
            mid = f'current{i}'
            tid = self.queue(mid, addition, f'Observed {addition}')
            with self.db.transaction() as c:
                for tag in (base, '共同主题'):
                    c.execute('INSERT OR IGNORE INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                              (tag, 'theme', '[]', 'definition', 'scope', 'active', 'seed', 't', None))
                for msg in (f'old{i}', f'other{i}'):
                    c.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) VALUES(?,?,?,?,?,?,?,?)',
                              (msg, 'A', 'news', msg, 'Historical report', '{}', msg, 't'))
                for msg, tag in [(mid, base), (f'old{i}', base), (f'old{i}', '共同主题'), (f'other{i}', base)]:
                    c.execute('INSERT INTO message_tags(message_id,tag_name,source,why,quote) VALUES(?,?,?,?,?)',
                              (msg, tag, 'seed', 'fixture', 'Observed'))
            protocol = ('openai-chat', 'openai-responses')[i]
            queries = [base + ' 共同主题', base + ' 共同主题 ' + addition]
            replies = [self.reply(protocol, tool=('tag_history', {'tag_names': [base, '共同主题']})),
                       *(self.reply(protocol, tool=('web_search', {'query': q}), turn=j) for j,q in enumerate(queries,2)),
                       self.reply(protocol, decision={'decision':'reject', 'research_body':'Fixture decision'}, turn=4)]
            outcomes, sent = self.run_worker(iter(replies), protocol=protocol)
            self.assertEqual(outcomes[0].get('action'), 'reject', outcomes)
            self.assertIn('tag_history', json.dumps(sent[0]['tools']))
            raw = self.db.one('SELECT response_json FROM model_runs WHERE role=?', ('worker:'+tid,))[0]
            calls = json.loads(raw)['tool_calls']
            result = calls[0]['result']
            self.assertEqual([x['message_id'] for x in result['messages']], [f'old{i}'])
            self.assertEqual([x['arguments']['query'] for x in calls[1:]], queries)
            self.assertIn(f'old{i}', json.dumps(sent[1]))
            self.assertIn('observed_tags', json.dumps(sent[0]))

# Reuse just the helpers, not the fixture test suite during discovery.
del _Fixture
