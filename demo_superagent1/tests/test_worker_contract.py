from __future__ import annotations

import json
import unittest

from demo_superagent1.model import ModelResult
from demo_superagent1.pipeline import apply_worker_decision, stage_row
from demo_superagent1.tests.worker_fixtures import HousingWorkerFixture


class WorkerContractTests(HousingWorkerFixture, unittest.TestCase):
    def test_missing_assessments_are_repaired_before_any_write(self):
        tid = self.queue_housing()
        valid = self.valid(message_assessments=self.assessments())
        bad = self.valid()

        def replies():
            yield self.chat(bad)
            self.assertEqual(self.counts(), [0, 0, 0, 0])
            yield self.chat({'patches': [{'path': '/message_assessments', 'value': valid['message_assessments']}]})

        outcomes, sent = self.run_worker(replies())
        self.assertEqual(outcomes[0]['action'], 'new')
        self.assertEqual(len(sent), 2)
        self.assertNotIn('tools', sent[1])
        self.assertEqual(self.counts(), [1, 1, 1, 1])
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,tag_name FROM message_tags')], [('cpi', '住房分项贡献')])
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,status FROM handoffs ORDER BY message_id')],
                         [('building', 'needs_review'), ('cpi', 'ready')])
        self.assertEqual(apply_worker_decision(self.db, tid, valid), {'ticket_id': tid, 'idempotent': True})

    def test_duplicate_foreign_or_missing_assessment_fails_only_its_ticket(self):
        tid = self.queue_housing()
        self.queue('next', '后续工单', 'Independent item')
        first, second = self.assessments()
        bad = self.valid(message_assessments=[first, first, {**second, 'message_id': 'elsewhere'}])
        repaired = {'patches': [{'path': '/message_assessments/2/message_id', 'value': 'elsewhere'}]}
        following = {**self.valid(), 'tag_name': '后续工单', 'citations': []}
        outcomes, sent = self.run_worker(iter(map(self.chat, [bad, *[repaired] * 3, following])))
        self.assertEqual(len(sent), 5)
        self.assertEqual(outcomes[0]['status'], 'failed')
        self.assertIn('message_assessments', outcomes[0]['error'])
        failure = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])
        self.assertEqual(failure['failure_kind'], 'format')
        original_error = self.db.one('SELECT error FROM model_runs WHERE id=?', (failure['original_model_run_id'],))[0]
        for fragment in ('duplicate', 'elsewhere', 'building'):
            self.assertIn(fragment, original_error)
        self.assertEqual(outcomes[1]['action'], 'new')
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,tag_name FROM message_tags')], [('next', '后续工单')])
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions WHERE ticket_id=?', (tid,))[0], 0)

    def test_rename_and_merge_require_multi_message_assessments(self):
        self.queue_housing()
        rename = {**self.valid(), 'decision': 'approve_with_changes', 'change': 'rename', 'tag_name': '住房对通胀贡献'}
        outcomes, sent = self.run_worker(iter(map(self.chat, (rename, {'patches': [{'path': '/message_assessments', 'value': self.assessments()}]}))))
        self.assertEqual(len(sent), 2)
        self.assertEqual(outcomes[0]['tag_name'], '住房对通胀贡献')
        self.assertEqual(self.queue('rent', '租金推动通胀', 'Rent rose in the CPI'),
                         self.queue('lease', '租金推动通胀', 'One contract renewed'))
        merge = {**self.valid(), 'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                 'merge_to_existing': '住房对通胀贡献', 'citations': []}
        assessments = [{'message_id': 'rent', 'applicability': 'applies', 'reason': 'CPI rent component'},
                       {'message_id': 'lease', 'applicability': 'does_not_apply', 'reason': 'Single contract'}]
        outcomes, sent = self.run_worker(iter(map(self.chat, (merge, {'patches': [{'path': '/message_assessments', 'value': assessments}]}))))
        self.assertEqual(len(sent), 2)
        self.assertEqual(outcomes[0]['action'], 'merge')
        self.assertEqual([tuple(row) for row in self.db.all('SELECT message_id,tag_name FROM message_tags ORDER BY message_id')],
                         [('cpi', '住房对通胀贡献'), ('rent', '住房对通胀贡献')])

    def test_historical_decision_without_assessments_keeps_replay_semantics(self):
        tid = self.queue_housing()
        legacy = self.valid()
        apply_worker_decision(self.db, tid, legacy)
        original_rows = [tuple(row) for row in self.db.all('SELECT message_id,tag_name FROM message_tags ORDER BY message_id')]
        self.assertEqual(original_rows, [('building', '住房分项贡献'), ('cpi', '住房分项贡献')])
        live = ModelResult(legacy, 'live', 'mock', 'historical replay', 0)
        self.assertEqual(apply_worker_decision(self.db, tid, legacy, model_result=live), {'ticket_id': tid, 'idempotent': True})
        self.assertEqual([tuple(row) for row in self.db.all('SELECT message_id,tag_name FROM message_tags ORDER BY message_id')], original_rows)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)

    def test_valid_assessments_are_locked_while_filling_missing_message(self):
        self.queue_housing()
        first, second = self.assessments()
        bad = self.valid(message_assessments=[first])
        corrected = {'patches': [{'path': '/message_assessments/1', 'value': second}]}
        outcomes, sent = self.run_worker(iter(map(self.chat, (bad, corrected))))
        self.assertEqual(len(sent), 2)
        self.assertEqual(outcomes[0].get('action'), 'new')
        self.assertEqual([r[0] for r in self.db.all('SELECT message_id FROM message_tags')], ['cpi'])

    def test_valid_scope_repair_keeps_all_valid_fields(self):
        tid = self.queue_housing()
        valid = self.valid(message_assessments=self.assessments())
        bad = {**valid, 'scope_hint': {'include': 'CPI'}}
        fixed = {'patches': [{'path': '/scope_hint', 'value': valid['scope_hint']}]}
        outcomes, sent = self.run_worker(iter(map(self.chat, (bad, fixed))))
        self.assertEqual(outcomes[0]['action'], 'new')
        context = json.loads(sent[1]['messages'][1]['content'].split('\n', 1)[1])
        self.assertEqual(context['repair_mode'], 'fields')
        self.assertEqual(context['repair_fields'], ['/scope_hint'])
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0]), valid)

    def test_format_repair_cannot_rewrite_valid_fields(self):
        tid = self.queue_housing()
        for changed, value in [('decision', 'reject'), ('tag_name', '错误的目标'), ('aliases', []),
                               ('citations', []), ('external_citations', []),
                               ('message_assessments', list(reversed(self.assessments())))]:
            with self.subTest(field=changed):
                valid = self.valid(message_assessments=self.assessments())
                bad = {**valid, 'scope_hint': {'include': 'CPI'}}
                replacement = {**valid, changed: value}
                fixed = {'patches': [{'path': '/' + changed, 'value': value}]}
                outcomes, sent = self.run_worker(iter(map(self.chat, (bad, replacement, fixed, fixed))), retry_failed=True)
                self.assertEqual(len(sent), 4)
                self.assertEqual(outcomes[0]['status'], 'failed')
                self.assertIn('/' + changed, outcomes[0]['error'])
                failure = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (tid,))[0])
                self.assertEqual(failure['failure_kind'], 'format')
                audits = [json.loads(self.db.one('SELECT response_json FROM model_runs WHERE id=?', (failure[key],))[0])['payload']
                          for key in ('original_model_run_id', 'repair_model_run_id')]
                self.assertEqual(audits, [bad, fixed])
                repair_rows = self.db.all('SELECT error FROM model_runs WHERE role=? ORDER BY rowid DESC LIMIT 3',
                                          (f'worker:{tid}:format-repair',))
                self.assertIn('only a patches array', repair_rows[-1]['error'])
                self.assertEqual(self.counts(), [0, 0, 0, 0])

    def test_unparseable_first_response_allows_structured_regeneration(self):
        tid = self.queue_housing()
        malformed = ({'choices': [{'message': {'content': '{invalid'}}]}, None, None)
        valid = self.valid(message_assessments=self.assessments())
        outcomes, sent = self.run_worker(iter([malformed, self.chat(valid)]))
        self.assertEqual(outcomes[0]['action'], 'new')
        self.assertEqual(outcomes[0]['repair_mode'], 'regenerate')
        self.assertNotIn('tools', sent[1])
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (tid,))[0], 'completed')

    def test_legacy_worker_reply_is_normalized_when_written(self):
        tid = self.queue_housing()
        legacy = self.valid(message_assessments=self.assessments('unresolved'))
        outcomes, sent = self.run_worker(iter([self.chat(legacy)]))
        self.assertEqual(outcomes[0]['action'], 'new')
        self.assertEqual(len(sent), 1)
        prompt = sent[0]['messages'][0]['content']
        self.assertIn('applies', prompt)
        self.assertIn('does_not_apply', prompt)
        self.assertNotIn('unresolved', prompt)
        audit = self.db.one('SELECT response_json FROM model_runs WHERE id=?', (outcomes[0]['model_run_id'],))
        self.assertEqual(json.loads(audit[0])['payload'], legacy)
        expected = self.valid(message_assessments=self.assessments('does_not_apply'))
        for sql in ('SELECT decision_json FROM tickets WHERE id=?',
                    'SELECT raw_json FROM worker_decisions WHERE ticket_id=?'):
            self.assertEqual(json.loads(self.db.one(sql, (tid,))[0]), expected)
        self.assertEqual([r[0] for r in self.db.all('SELECT message_id FROM message_tags')], ['cpi'])
        self.assertEqual([tuple(r) for r in self.db.all('SELECT message_id,status FROM handoffs ORDER BY message_id')],
                         [('building', 'needs_review'), ('cpi', 'ready')])
        self.assertEqual(stage_row(self.db, 'building', 'worker')['status'], 'completed')
        self.assertEqual(apply_worker_decision(self.db, tid, legacy), {'ticket_id': tid, 'idempotent': True})
