from __future__ import annotations

from contextlib import redirect_stdout
from io import StringIO
import json
import os
import sys
import unittest
from unittest.mock import patch

from demo_superagent1 import cli
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import apply_worker_decision, receive_handoff, record_model, set_stage, stage_row
from demo_superagent1.tests.worker_fixtures import HousingWorkerFixture


class MultiFieldRepairTests(HousingWorkerFixture, unittest.TestCase):
    def test_regeneration_and_invalid_patch_share_worker_repair_budget(self):
        tid = self.queue_housing()
        first, second = self.assessments()
        valid = self.valid(message_assessments=[first, second])
        draft = {**valid, 'message_assessments': [first, {**second, 'applicability': 'maybe'}]}
        path = '/message_assessments/1/applicability'
        unauthorized = {'patches': [{'path': path, 'value': second['applicability']},
                                    {'path': '/research_body', 'value': 'Rewritten research'}]}
        authorized = {'patches': [{'path': path, 'value': second['applicability']}]}
        outcomes, sent = self.run_worker(iter(map(self.chat, ([], draft, unauthorized, authorized))))
        self.assertEqual(outcomes[0].get('action'), 'new', outcomes)
        self.assertEqual(len(sent), 4)
        contexts = [json.loads(request['messages'][1]['content'].split('\n', 1)[1]) for request in sent[1:]]
        self.assertEqual([c['repair_mode'] for c in contexts], ['regenerate', 'fields', 'fields'])
        self.assertEqual(contexts[-1]['original_decision'], draft)
        self.assertEqual(contexts[-1]['repair_fields'], [path])
        self.assertIn('/research_body', contexts[-1]['validation_feedback'][''])
        self.assertTrue(all('tools' not in request for request in sent[1:]))
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0]), valid)
        self.assertEqual(self.counts(), [1, 1, 1, 1])

    def test_invalid_action_and_scope_are_repaired_together(self):
        tid = self.queue('cpi', '住房分项贡献', 'Shelter pushed CPI higher')
        valid = self.valid()
        bad = {**valid, 'decision': 'approved', 'scope_hint': {'include': 'CPI'}}
        patches = {'patches': [{'path': '/' + key, 'value': valid[key]} for key in ('decision', 'scope_hint')]}
        outcomes, sent = self.run_worker(iter(map(self.chat, (bad, patches))))
        self.assertEqual(outcomes[0].get('action'), 'new', outcomes)
        self.assertEqual(len(sent), 2)
        self.assertNotIn('tools', sent[1])
        context = json.loads(sent[1]['messages'][1]['content'].split('\n', 1)[1])
        self.assertEqual(set(context['repair_fields']), {'/decision', '/scope_hint'})
        self.assertEqual(context['original_decision'], bad)
        self.assertIn('scope_hint 期望非空字符串，实际为对象', context['validation_feedback']['/scope_hint'])
        self.assertEqual(tuple(self.db.one('SELECT scope_hint,typeof(scope_hint) FROM tags')), (valid['scope_hint'], 'text'))
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')
        self.assertEqual(self.counts(), [1, 1, 1, 1])
        audit = json.loads(self.db.one('SELECT response_json FROM model_runs WHERE id=?', (outcomes[0]['model_run_id'],))[0])
        self.assertEqual(set(audit['repair']['fields']), {'/decision', '/scope_hint'})
        self.assertEqual(audit['payload'], patches)
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0]), valid)

    def test_final_action_can_add_only_newly_required_fields(self):
        self.queue('cpi', '住房分项贡献', 'Shelter pushed CPI higher')
        valid = self.valid()
        bad = {**valid, 'decision': 'approved', 'aliases': {'别名': '住房贡献'}}
        del bad['one_liner']
        refused = {'patches': [{'path': '/merge_to_existing', 'value': 'Extra field'}]}
        action = {'patches': [{'path': '/' + key, 'value': valid[key]} for key in ('decision', 'aliases')]}
        definition = {'patches': [{'path': '/one_liner', 'value': valid['one_liner']}]}
        outcomes, sent = self.run_worker(iter(map(self.chat, (bad, refused, action, definition))))
        self.assertEqual(outcomes[0]['action'], 'new')
        contexts = [json.loads(request['messages'][1]['content'].split('\n', 1)[1]) for request in sent[1:]]
        self.assertEqual(set(contexts[0]['repair_fields']), {'/decision', '/aliases'})
        self.assertIn('/merge_to_existing', contexts[1]['validation_feedback'][''])
        self.assertEqual(contexts[2]['repair_fields'], ['/one_liner'])

    def test_valid_decision_and_target_are_locked_and_queue_continues(self):
        for override, field in [({'decision': 'reject'}, 'decision'), ({'tag_name': 'Different target'}, 'tag_name')]:
            with self.subTest(field=field):
                mid, name = 'housing-' + field, '住房-' + field
                tid = self.queue(mid, name, 'Shelter pushed CPI higher')
                self.queue('next-' + field, '后续-' + field, 'Independent item')
                valid = {**self.valid(), 'tag_name': name, 'citations': []}
                bad = {**valid, 'scope_hint': {'include': 'CPI'}}
                fixed = {'patches': [{'path': '/' + field, 'value': override[field]}]}
                before = self.counts()

                def replies():
                    yield self.chat(bad)
                    for _ in range(3):
                        yield self.chat(fixed)
                        self.assertEqual(self.counts(), before)
                    yield self.chat({**valid, 'tag_name': '后续-' + field})

                outcomes, sent = self.run_worker(replies())
                self.assertEqual(len(sent), 5)
                self.assertEqual((outcomes[0]['status'], outcomes[1]['action']), ('failed', 'new'))
                self.assertIn('/' + field, outcomes[0]['error'])
                self.assertEqual(outcomes[0]['repair_fields'], ['/scope_hint'])
                self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'failed')

    def test_nested_repair_protects_valid_siblings(self):
        tid = self.queue_housing()
        first, second = self.assessments()
        valid = self.valid(message_assessments=[first, second])
        bad = {**valid, 'decision': 'approved', 'message_assessments': [first, {**second, 'applicability': 'maybe'}]}
        changed = {'patches': [{'path': '/message_assessments/1/reason', 'value': 'Guessed an alternative reason'}]}
        outcomes, _ = self.run_worker(iter(map(self.chat, [bad, *[changed] * 3])))
        self.assertEqual(outcomes[0]['status'], 'failed')
        self.assertIn('/message_assessments/1/reason', outcomes[0]['error'])
        self.assertEqual(self.counts(), [0, 0, 0, 0])
        corrected = {'patches': [{'path': '/decision', 'value': valid['decision']},
                                 {'path': '/message_assessments/1/applicability', 'value': second['applicability']}]}
        outcomes, _ = self.run_worker(iter(map(self.chat, (bad, corrected))), retry_failed=True)
        self.assertEqual(outcomes[0]['action'], 'new')
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')

    def test_duplicate_id_repair_only_changes_the_id(self):
        self.queue_housing()
        first, second = self.assessments()
        bad = self.valid(message_assessments=[first, {**second, 'message_id': first['message_id']}])
        for override in ({'applicability': 'applies'}, {'reason': 'Different reason'}):
            field, value = next(iter(override.items()))
            fixed = {'patches': [{'path': '/message_assessments/1/' + field, 'value': value}]}
            outcomes, _ = self.run_worker(iter(map(self.chat, [bad, *[fixed] * 3])), retry_failed=True)
            self.assertEqual(outcomes[0].get('status'), 'failed', outcomes)
            self.assertIn('/message_assessments/1/' + field, outcomes[0]['error'])
            self.assertEqual(self.counts(), [0, 0, 0, 0])
            self.assertIsNone(self.db.one("SELECT 1 FROM handoffs WHERE status='ready'"))
        fixed = {'patches': [{'path': '/message_assessments/1/message_id', 'value': second['message_id']}]}
        outcomes, _ = self.run_worker(iter(map(self.chat, (bad, fixed))), retry_failed=True)
        self.assertEqual(outcomes[0]['action'], 'new')
        self.assertEqual([r[0] for r in self.db.all('SELECT message_id FROM message_tags')], ['cpi'])
        self.assertEqual([r[0] for r in self.db.all("SELECT message_id FROM handoffs WHERE status='ready'")], ['cpi'])

    def test_corrected_nested_message_id_preserves_its_other_values(self):
        self.queue_housing()
        first, second = self.assessments()
        bad = self.valid(message_assessments=[{**second, 'message_id': 'foreign'}, first])
        changed = {'patches': [{'path': '/message_assessments/0/reason', 'value': 'Changed a valid value'}]}
        outcomes, _ = self.run_worker(iter(map(self.chat, [bad, *[changed] * 3])))
        self.assertEqual(outcomes[0]['status'], 'failed')
        self.assertIn('/message_assessments/0/reason', outcomes[0]['error'])
        corrected = {'patches': [{'path': '/message_assessments/0/message_id', 'value': second['message_id']}]}
        outcomes, _ = self.run_worker(iter(map(self.chat, (bad, corrected))), retry_failed=True)
        self.assertEqual(outcomes[0]['action'], 'new')


class MessageRecoveryTests(HousingWorkerFixture, unittest.TestCase):
    def snapshot(self, mid):
        return {'tags': [r[0] for r in self.db.all('SELECT tag_name FROM message_tags WHERE message_id=? ORDER BY tag_name', (mid,))],
                'events': [tuple(r) for r in self.db.all('SELECT event_id,revision,status FROM handoffs WHERE message_id=? ORDER BY revision', (mid,))],
                'receipts': self.db.one('SELECT count(*) FROM handoff_receipts WHERE message_id=?', (mid,))[0],
                'status': self.db.one('SELECT status FROM messages WHERE id=?', (mid,))[0]}

    def run_cli(self, *args, responses=()):
        env = {'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://model.example.test/v1',
               'LLM_API_KEY': 'test-key', 'LLM_MODEL': 'mock'}
        requests = []
        replies = iter(responses)

        def respond(url, key, body):
            requests.append(body)
            response = next(replies)
            if isinstance(response, Exception):
                raise response
            return self.chat(response)

        buffer = StringIO()
        with patch.object(sys, 'argv', ['sa1', '--db', self.db.path, '--mode', 'live', *args]), \
                patch.dict(os.environ, env, clear=True), patch.object(ModelAdapter, '_request_once', side_effect=respond), \
                redirect_stdout(buffer):
            code = cli.main()
        return code, json.loads(buffer.getvalue()), requests

    def historical_pending(self):
        tid = self.queue_housing()
        original = self.valid(message_assessments=self.assessments('unresolved'))
        outcomes, _ = self.run_worker(iter([self.chat(original)]))
        did = outcomes[0]['decision_id']
        old_reply = {'applicability': 'unresolved', 'reason': 'Still only one building'}
        rid = record_model(self.db, f'worker-message:{tid}:building',
                           ModelResult(old_reply, 'live', 'mock', 'Historical review prompt', 0))
        receive_handoff(self.db, self.snapshot('cpi')['events'][0][0])
        # Reconstruct the rows a pre-binary worker left after completing the ticket.
        with self.db.transaction() as c:
            raw = json.dumps(original)
            c.execute('UPDATE tickets SET decision_json=? WHERE id=?', (raw, tid))
            c.execute('UPDATE worker_decisions SET raw_json=? WHERE id=?', (raw, did))
            c.execute("DELETE FROM handoffs WHERE message_id='building'")
            c.execute("UPDATE messages SET status='waiting_review' WHERE id='building'")
            for stage in ('commit', 'handoff'):
                set_stage(self.db, 'building', stage, 'pending', commit=False)
            set_stage(self.db, 'building', 'worker', 'pending', result={'unresolved_tickets': [tid]}, commit=False)
            # A previous deployment may already have stored a message-level review.
            c.execute('''CREATE TABLE IF NOT EXISTS message_review_attempts (
                ticket_id TEXT, message_id TEXT, original_decision_id TEXT, attempt INTEGER,
                model_run_id TEXT, applicability TEXT, reason TEXT, error TEXT, created_at TEXT)''')
            c.execute('INSERT INTO message_review_attempts VALUES (?,?,?,?,?,?,?,?,?)',
                      (tid, 'building', did, 1, rid, 'unresolved', 'Still only one building', None, 'old-date'))
        return tid, original

    def historical_rows(self):
        return {table: [tuple(row) for row in self.db.all(f'SELECT * FROM {table} ORDER BY rowid')]
                for table in ('tickets', 'worker_decisions', 'model_runs', 'message_review_attempts', 'external_citations')}

    def test_recover_finalizes_historical_pending_without_rewriting_decisions_or_audit(self):
        tid, original = self.historical_pending()
        rows = self.historical_rows()
        sibling = self.snapshot('cpi')
        self.assertEqual(self.run_cli('review', '--retry-unresolved'), (0, [], []))
        previous = None
        for _ in range(2):
            code, recovered, requests = self.run_cli('recover')
            self.assertEqual((code, requests), (0, []))
            self.assertFalse(any(row and row.get('status') == 'message_review_pending' for row in recovered))
            self.assertEqual(stage_row(self.db, 'building', 'worker')['status'], 'completed')
            current = self.snapshot('building')
            self.assertEqual((current['status'], current['tags'], current['receipts']), ('needs_review', [], 0))
            event = current['events'][0][0]
            self.assertEqual(current['events'], [(event, 1, 'needs_review')])
            with self.assertRaisesRegex(ValueError, 'handoff is not ready'):
                receive_handoff(self.db, event)
            if previous is not None:
                self.assertEqual(previous, current)
            previous = current
        self.assertEqual(apply_worker_decision(self.db, tid, original), {'ticket_id': tid, 'idempotent': True})
        self.assertEqual(self.snapshot('cpi'), sibling)
        self.assertEqual(self.historical_rows(), rows)

    def test_retry_unresolved_keeps_ordinary_ticket_review(self):
        tid = self.queue('new', '新主题', 'Independent item')
        reject = self.decision(decision='reject', research_body='Out of scope')
        code, outcomes, requests = self.run_cli('review', '--retry-unresolved', responses=[reject])
        self.assertEqual((code, len(outcomes), len(requests)), (0, 1, 1))
        self.assertEqual((outcomes[0]['ticket_id'], outcomes[0]['action']), (tid, 'reject'))
        self.assertEqual(self.run_cli('review', '--retry-unresolved'), (0, [], []))
