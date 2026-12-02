import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_message, list_pending_tickets, review_pending, receive_handoff, refresh_handoff


class WorkerMaterialTests(unittest.TestCase):
    material = {'source_url': 'https://example.test/fiscal', 'quote': 'Receipts are below outlays.'}
    env = {'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://model.example.test/v1',
           'LLM_MODEL': 'mock', 'LLM_API_KEY': 'mock-key'}

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Database(Path(temp.name) / 'materials.sqlite')
        self.addCleanup(self.db.close)

    def queue(self, existing=False):
        if existing:
            self.db.conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                                 ('Established', 'entity', '["Old"]', 'The entity', 'Only this entity', 'active', 'seed', 'now', None))
            self.db.conn.commit()
        tag = {'name': 'Established', 'kind': 'entity', 'quote': 'Established', 'why': 'present'}
        proposal = {'name': 'New concept', 'kind': 'theme', 'quote': 'deficit', 'why': 'discussed'}
        model = ModelAdapter('fake')
        payload = {'tags': [tag] if existing else [], 'proposals': [proposal]}
        with patch.object(model, 'tag', return_value=ModelResult(payload, 'fake', 'mock', '', 0)):
            ingest_message(self.db, {'id': 'm', 'title': 'Established reports a deficit'}, model)
        return list_pending_tickets(self.db)[0]['id']

    @staticmethod
    def approve(**extra):
        return {'decision': 'approve', 'kind': 'theme', 'aliases': [], 'one_liner': 'Receipts below outlays',
                'scope_hint': 'Fiscal deficits', 'research_body': 'The source defines a deficit as receipts below outlays.', **extra}

    def run_review(self, responses, **opts):
        sent = []
        responses = iter(responses)

        def request(url, key, body):
            sent.append(json.loads(json.dumps(body)))
            response = next(responses)
            if isinstance(response, Exception):
                raise response
            usage = {'prompt_tokens': 4, 'completion_tokens': 2}
            return {'choices': [{'message': {'content': json.dumps(response)}}]}, None, usage

        with patch.dict(os.environ, self.env, clear=True), patch.object(ModelAdapter, '_request_once', side_effect=request), \
                patch('demo_superagent1.tools.deepseek_fetch', return_value={'content': 'Unrelated website content'}) as fetch:
            outcomes = review_pending(self.db, ModelAdapter('live'), **opts)
        return outcomes[0], sent, fetch.call_count

    def runs(self, tid):
        return [(row['role'], json.loads(row['response_json'])) for row in self.db.all(
            'SELECT role,response_json FROM model_runs WHERE role LIKE ? ORDER BY created_at', (f'worker:{tid}%',))]

    def test_external_pair_is_stored_without_fetch_or_verbatim_gate(self):
        tid = self.queue()
        result, sent, fetches = self.run_review([self.approve(external_citations=[{**self.material, 'verified': -1}])])
        self.assertEqual((result.get('action'), len(sent), fetches), ('new', 1, 0))
        row = self.db.one('SELECT ticket_id,source_url,quote,verified FROM external_citations')
        self.assertEqual(tuple(row), (tid, self.material['source_url'], self.material['quote'], 0))

    def test_attach_existing_without_alias_write_needs_no_external_pair(self):
        self.queue(existing=True)
        self.db.conn.execute("UPDATE tickets SET kind='entity'")
        self.db.conn.commit()
        result, sent, fetches = self.run_review([self.approve(tag_name='Established', kind='entity', aliases=['Old'])])
        self.assertEqual((result.get('action'), len(sent), fetches), ('attach', 1, 0))
        row = self.db.one('SELECT aliases_json,one_liner,scope_hint FROM tags')
        self.assertEqual(tuple(row), ('["Old"]', 'The entity', 'Only this entity'))

    def test_extra_alias_requires_evidence_even_on_existing_target(self):
        tid = self.queue(existing=True)
        self.db.conn.execute("UPDATE tickets SET kind='entity'")
        self.db.conn.commit()
        result, sent, fetches = self.run_review([self.approve(tag_name='Established', kind='entity', aliases=['New alias']), {}])
        self.assertEqual((result.get('action'), len(sent), fetches), ('reject', 2, 0))
        self.assertEqual(self.db.one('SELECT aliases_json FROM tags')[0], '["Old"]')
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')

    def test_missing_quote_is_supplemented_once_without_overwriting_decision(self):
        tid = self.queue()
        first = self.approve(aliases=['Budget gap'], external_citations=[{'source_url': self.material['source_url']}],
                             message_assessments=[{'message_id': 'm', 'applicability': 'applies', 'reason': 'original reason'}])
        supplement = {'external_citations': [{'quote': self.material['quote']}], 'research_support': 'It defines deficit.',
                      'decision': 'reject', 'aliases': ['Unrelated'], 'message_assessments': []}
        result, sent, fetches = self.run_review([first, supplement])
        self.assertEqual((result.get('action'), len(sent), fetches), ('new', 2, 0))
        runs = self.runs(tid)
        self.assertEqual([r[0] for r in runs], [f'worker:{tid}', f'worker:{tid}:citation-supplement'])
        self.assertIn('external_citations[0].quote', sent[-1]['messages'][1]['content'])
        self.assertEqual([r[1]['payload'] for r in runs], [first, supplement])
        final = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])
        self.assertEqual(final['message_assessments'], first['message_assessments'])
        self.assertEqual(final['aliases'], first['aliases'])
        self.assertIn('It defines deficit.', final['research_body'])
        self.assertEqual(final['external_citations'], [self.material])

    def test_missing_source_still_missing_closes_with_no_tag(self):
        tid = self.queue()
        result, sent, fetches = self.run_review([self.approve(external_citations=[{'quote': self.material['quote']}]), {}])
        self.assertEqual((result.get('action'), len(sent), fetches), ('reject', 2, 0))
        self.assertIn('external_citations[0].source_url', sent[-1]['messages'][1]['content'])
        row = self.db.one('SELECT status,research_body FROM tickets WHERE id=?', (tid,))
        self.assertEqual(row['status'], 'completed')
        self.assertIn('source_url', row['research_body'])
        self.assertEqual(self.db.one('SELECT status FROM tag_proposals')[0], 'rejected')
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_receipts')[0], 0)
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'needs_review')

    def test_evidence_insufficient_reject_preserves_other_tag_and_receipt(self):
        self.queue(existing=True)
        result, sent, fetches = self.run_review([{'decision': 'reject', 'research_body': 'No credible support for the separate concept'}])
        self.assertEqual((result.get('action'), len(sent), fetches), ('reject', 1, 0))
        event = self.db.one("SELECT event_id FROM handoffs WHERE status='ready'")[0]
        self.assertFalse(receive_handoff(self.db, event)['idempotent'])
        self.assertEqual(refresh_handoff(self.db, 'm')['event_id'], event)
        self.assertTrue(receive_handoff(self.db, event)['idempotent'])
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_receipts')[0], 1)
        self.assertEqual([r[0] for r in self.db.all('SELECT tag_name FROM message_tags')], ['Established'])

    def test_transport_retries_only_supplement_after_one_format_repair(self):
        tid = self.queue()
        first = self.approve(scope_hint={})
        fixed = {'patches': [{'path': '/scope_hint', 'value': self.approve()['scope_hint']}]}
        supplement = {'external_citations': [self.material], 'research_support': 'It defines fiscal deficit.'}
        result, sent, fetches = self.run_review([first, fixed, TimeoutError('read timeout'),
                                                ConnectionResetError('connection reset'), TimeoutError('read timeout'), supplement])
        self.assertEqual((result.get('action'), len(sent), fetches), ('new', 6, 0))
        self.assertEqual(sent[2:], [sent[2]] * 4)
        runs = self.runs(tid)
        self.assertEqual([r[0] for r in runs], [f'worker:{tid}', f'worker:{tid}:format-repair', f'worker:{tid}:citation-supplement'])
        self.assertEqual([len(run[1]['requests']) for run in runs], [1, 1, 4])
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)

    def test_exhaustion_can_resume_only_pending_supplement(self):
        tid = self.queue()
        failed, sent, _ = self.run_review([self.approve(), *[TimeoutError('read timeout') for _ in range(4)]])
        self.assertEqual((failed.get('failure_kind'), len(sent)), ('transport', 5))
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 0)
        supplement = {'external_citations': [self.material], 'research_support': 'It defines fiscal deficit.'}
        result, recovered, _ = self.run_review([supplement], retry_failed=True)
        self.assertEqual((result.get('action'), len(recovered)), ('new', 1))
        self.assertEqual([role.rsplit(':', 1)[-1] for role, _ in self.runs(tid)][1:], ['citation-supplement'] * 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)

    def test_historical_business_defer_is_readable_and_network_error_remains_failed(self):
        tid = self.queue(existing=True)
        with self.db.transaction() as conn:
            original = json.dumps({'decision': 'defer', 'research_body': 'Evidence insufficient',
                                   'defer_reason': 'worker deferred: Evidence insufficient'})
            conn.execute("UPDATE tickets SET status='failed', decision_json=? WHERE id=?", (original, tid))
        event = refresh_handoff(self.db, 'm')
        self.assertIsNotNone(event)
        self.assertEqual(event['status'], 'tagged')
        self.assertEqual(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0], original)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET decision_json=? WHERE id=?",
                         (json.dumps({'decision': 'defer', 'defer_reason': 'network read timeout'}), tid))
        self.assertIsNone(refresh_handoff(self.db, 'm'))
