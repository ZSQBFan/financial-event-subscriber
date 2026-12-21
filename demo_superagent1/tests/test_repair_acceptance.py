"""Business-entry acceptance checks; all model traffic ends at a local interceptor."""
from copy import deepcopy
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_message, prepare_tagger, review_pending
from demo_superagent1.tests.citation_fixture import fixture_citation, mock_fetch_trace
from fes_shared.tests.wire import ConversationAssertions, PROTOCOLS, WireReplies


class SA1RepairAcceptanceTests(ConversationAssertions, unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {'LLM_API_KEY': 'fixture-key'}, clear=True))
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(self.directory / 'acceptance.sqlite')
        self.addCleanup(self.db.close)

    def model(self, api='openai-chat'):
        return ModelAdapter('live', model='acceptance', api=api,
                            base_url='http://127.0.0.1:9/v1', max_output_tokens=256)

    def seed_object(self):
        from demo_superagent1.objects import ensure_object, load_object_index
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         ('Copper', 'object', '[]', 'Copper', 'Copper', 'active', 'fixture', now(), None))
            ensure_object(conn, 'Copper')
        return load_object_index(self.db)

    def assert_tag_fields(self, expected, actual):
        self.assertIsNotNone(actual)
        self.assertEqual(expected['proposals'], actual['proposals'])
        self.assertEqual(len(expected['tags']), len(actual['tags']))
        for wanted, received in zip(expected['tags'], actual['tags']):
            for field, value in wanted.items():
                self.assertEqual(value, received[field])

    def seed_ticket(self, mid='worker'):
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'CDU deliveries'}
        model = ModelAdapter('fake')
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)):
            ingest_message(self.db, {'id': mid, 'title': proposal['quote']}, model)
        return proposal

    def fresh_worker_database(self, label):
        self.db = Database(self.directory / (label + '.sqlite'))
        self.addCleanup(self.db.close)
        self.seed_ticket()

    def test_tagger_three_protocols_keep_A_B_answers_and_their_feedback(self):
        index = self.seed_object()
        for api in PROTOCOLS:
            with self.subTest(api=api):
                a = {'tags': [{'object_id': index[0]['id'], 'quote': 'invalid quote A'}], 'proposals': []}
                b = {'patches': [{'path': '/tags/0/quote', 'value': 'Copper rose', 'op': 'add'}]}
                c = {'patches': [{'path': '/tags/0/quote', 'value': 'Copper rose'}]}
                wire = WireReplies(api, [a, b, c])
                with patch('urllib.request.urlopen', side_effect=wire):
                    result = prepare_tagger(self.model(api), {'id': 'tagger', 'title': 'Copper rose'}, index)
                self.assert_continuous_wire(wire, error_a='/tags/0/quote', error_b='/patches/0/op')
                self.assertEqual('Copper rose', result.attempts[-1][1]['tags'][0]['quote'])

    def test_tagger_accepts_complete_draft_equivalent_to_authorized_patch(self):
        index = self.seed_object()
        a = {'tags': [{'object_id': index[0]['id'], 'quote': 'invalid quote A'}], 'proposals': []}
        fixed = deepcopy(a)
        fixed['tags'][0]['quote'] = 'Copper rose'
        wire = WireReplies('openai-chat', [a, fixed, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire):
            result = prepare_tagger(self.model(), {'id': 'full', 'title': 'Copper rose'}, index)
        self.assertEqual(2, len(wire.bodies), 'Equivalent full drafts should succeed on the first repair')
        self.assert_tag_fields(fixed, result.attempts[-1][1])

    def test_tagger_blocks_full_draft_deletion_and_reports_exact_path(self):
        index = self.seed_object()
        a = {'tags': [{'object_id': index[0]['id'], 'quote': 'bad quote'}], 'proposals': []}
        deleted = {'tags': [], 'proposals': []}
        fixed = deepcopy(a)
        fixed['tags'][0]['quote'] = 'Copper rose'
        wire = WireReplies('openai-chat', [a, deleted, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire):
            result = prepare_tagger(self.model(), {'id': 'delete', 'title': 'Copper rose'}, index)
        third = json.dumps(wire.bodies[2], ensure_ascii=False)
        self.assertIn('/tags/0', third)
        self.assertRegex(third, '删除|delet')
        self.assert_tag_fields(fixed, result.attempts[-1][1])

    def test_tagger_blocks_unreported_object_id_change_and_preserves_original(self):
        index = self.seed_object()
        a = {'tags': [{'object_id': index[0]['id'], 'quote': 'bad quote'}], 'proposals': []}
        outside = deepcopy(a)
        outside['tags'][0].update(object_id='unexpected-id', quote='Copper rose')
        fixed = deepcopy(a)
        fixed['tags'][0]['quote'] = 'Copper rose'
        wire = WireReplies('openai-chat', [a, outside, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire):
            result = prepare_tagger(self.model(), {'id': 'outside', 'title': 'Copper rose'}, index)
        self.assertIn('/tags/0/object_id', json.dumps(wire.bodies[2], ensure_ascii=False))
        self.assert_tag_fields(fixed, result.attempts[-1][1])

    def test_router_three_protocols_repair_only_reported_ticket_id(self):
        proposal = self.seed_ticket('seed')
        for api in PROTOCOLS:
            with self.subTest(api=api):
                a = {'action': 'attach', 'ticket_id': 'ghost-A', 'reason': 'keep this reason'}
                b = {'patches': [{'path': '/ticket_id', 'value': 'ghost-B'}]}
                c = {'patches': [{'path': '/ticket_id', 'value': self.db.one('SELECT id FROM tickets ORDER BY created_at')[0]}]}
                wire = WireReplies(api, [a, b, c])
                model = self.model(api)
                with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
                     patch('urllib.request.urlopen', side_effect=wire):
                    ingest_message(self.db, {'id': 'route-' + api, 'title': proposal['quote']}, model)
                self.assert_continuous_wire(wire, error_a='ghost-A', error_b='ghost-B')
                self.assertIsNotNone(self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', ('route-' + api,)))

    def test_router_accepts_full_draft_that_only_repairs_ticket_id(self):
        proposal = self.seed_ticket('seed')
        tid = self.db.one('SELECT id FROM tickets')[0]
        a = {'action': 'attach', 'ticket_id': 'ghost-A', 'reason': 'preserve this reason'}
        fixed = {**a, 'ticket_id': tid}
        wire = WireReplies('openai-chat', [a, fixed])
        model = self.model()
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch('urllib.request.urlopen', side_effect=wire):
            ingest_message(self.db, {'id': 'router-full', 'title': proposal['quote']}, model)
        self.assertEqual(2, len(wire.bodies))
        self.assertIsNotNone(self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', ('router-full',)))

    def test_router_blocks_deleting_unreported_reason_and_reports_exact_path(self):
        proposal = self.seed_ticket('seed')
        tid = self.db.one('SELECT id FROM tickets')[0]
        a = {'action': 'attach', 'ticket_id': 'ghost-A', 'reason': 'preserve this reason'}
        deleted = {'action': 'attach', 'ticket_id': tid}
        fixed = {**a, 'ticket_id': tid}
        wire = WireReplies('openai-chat', [a, deleted, fixed])
        model = self.model()
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch('urllib.request.urlopen', side_effect=wire):
            ingest_message(self.db, {'id': 'router-delete', 'title': proposal['quote']}, model)
        self.assertEqual(3, len(wire.bodies))
        self.assertIn('/reason', json.dumps(wire.bodies[2], ensure_ascii=False))
        self.assertRegex(json.dumps(wire.bodies[2], ensure_ascii=False), '删除|delet')
        self.assertIsNotNone(self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', ('router-delete',)))

    def test_router_blocks_rewriting_valid_action_to_avoid_ticket_error(self):
        proposal = self.seed_ticket('seed')
        tid = self.db.one('SELECT id FROM tickets')[0]
        a = {'action': 'attach', 'ticket_id': 'ghost-A', 'reason': 'preserve this reason'}
        outside = {**a, 'action': 'new'}
        fixed = {**a, 'ticket_id': tid}
        wire = WireReplies('openai-chat', [a, outside, fixed])
        model = self.model()
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch('urllib.request.urlopen', side_effect=wire):
            ingest_message(self.db, {'id': 'router-outside', 'title': proposal['quote']}, model)
        self.assertEqual(3, len(wire.bodies))
        self.assertIn('/action', json.dumps(wire.bodies[2], ensure_ascii=False))
        self.assertIsNotNone(self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', ('router-outside',)))

    def test_worker_three_protocols_keep_A_B_answers_and_their_feedback(self):
        a = {'decision': 'approve', 'research_body': 'CDU delivery definition.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]}
        b = {'patches': [{'path': '/kind', 'value': 'object', 'op': 'add'}]}
        c = {'patches': [{'path': '/kind', 'value': 'object'}]}
        for api in PROTOCOLS:
            with self.subTest(api=api):
                self.fresh_worker_database(api)
                wire = WireReplies(api, [a, b, c])
                with patch('urllib.request.urlopen', side_effect=wire), mock_fetch_trace():
                    result = review_pending(self.db, self.model(api))
                self.assert_continuous_wire(wire, error_a='/kind', error_b='/patches/0/op')
                self.assertEqual('new', result[0]['action'])

    def test_worker_complete_draft_repair_preserves_other_valid_fields(self):
        self.seed_ticket()
        a = {'decision': 'approve', 'research_body': 'Preserve this researched definition.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]}
        fixed = {**deepcopy(a), 'kind': 'object'}
        wire = WireReplies('openai-chat', [a, fixed, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire), mock_fetch_trace():
            result = review_pending(self.db, self.model())
        self.assertEqual('new', result[0]['action'])
        self.assertEqual(2, len(wire.bodies))
        stored = json.loads(self.db.one('SELECT decision_json FROM tickets')[0])
        self.assertEqual(fixed, stored)

    def test_worker_full_draft_reports_deleted_valid_field_before_accepting_repair(self):
        self.seed_ticket()
        a = {'decision': 'approve', 'research_body': 'Preserve this researched definition.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]}
        deleted = {**deepcopy(a), 'kind': 'object'}
        del deleted['research_body']
        fixed = {**deepcopy(a), 'kind': 'object'}
        wire = WireReplies('openai-chat', [a, deleted, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire), mock_fetch_trace():
            result = review_pending(self.db, self.model())
        self.assertIn('/research_body', json.dumps(wire.bodies[2], ensure_ascii=False))
        self.assertRegex(json.dumps(wire.bodies[2], ensure_ascii=False), '删除|delet')
        self.assertEqual('new', result[0]['action'])
        self.assertEqual(fixed, json.loads(self.db.one('SELECT decision_json FROM tickets')[0]))

    def test_worker_blocks_unreported_research_change_while_repairing_kind(self):
        self.seed_ticket()
        a = {'decision': 'approve', 'research_body': 'Preserve this researched definition.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]}
        outside = {**deepcopy(a), 'kind': 'object', 'research_body': 'unreported overwrite'}
        fixed = {**deepcopy(a), 'kind': 'object'}
        wire = WireReplies('openai-chat', [a, outside, fixed, fixed])
        with patch('urllib.request.urlopen', side_effect=wire), mock_fetch_trace():
            result = review_pending(self.db, self.model())
        self.assertEqual(3, len(wire.bodies))
        self.assertIn('/research_body', json.dumps(wire.bodies[2], ensure_ascii=False))
        self.assertEqual('new', result[0]['action'])
        self.assertEqual(fixed, json.loads(self.db.one('SELECT decision_json FROM tickets')[0]))

    def test_tagger_malformed_A_regenerates_B_then_field_repairs_C_in_same_conversation(self):
        index = self.seed_object()
        a = '{malformed-raw-A'
        b = {'tags': [{'object_id': index[0]['id'], 'quote': 'invalid quote B'}], 'proposals': []}
        c = {'patches': [{'path': '/tags/0/quote', 'value': 'Copper rose'}]}
        for api in PROTOCOLS:
            with self.subTest(api=api):
                wire = WireReplies(api, [a, b, c])
                with patch('urllib.request.urlopen', side_effect=wire):
                    result = prepare_tagger(self.model(api), {'id': 'syntax', 'title': 'Copper rose'}, index)
                self.assert_continuous_wire(wire, error_a='JSON', error_b='/tags/0/quote')
                self.assertEqual('Copper rose', result.attempts[-1][1]['tags'][0]['quote'])

    def test_reusing_router_adapter_keeps_another_proposal_out_of_new_task(self):
        proposal = self.seed_ticket('seed')
        tid = self.db.one('SELECT id FROM tickets')[0]
        model = self.model()
        a = {'action': 'attach', 'ticket_id': 'OLD-TASK-RESPONSE', 'reason': 'old'}
        fixed = {**a, 'ticket_id': tid}
        first = WireReplies('openai-chat', [a, fixed])
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch('urllib.request.urlopen', side_effect=first):
            ingest_message(self.db, {'id': 'route-old', 'title': proposal['quote'], 'body': 'OLD-TASK-SECRET'}, model)
        fresh = WireReplies('openai-chat', [{'action': 'attach', 'ticket_id': tid}])
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch('urllib.request.urlopen', side_effect=fresh):
            ingest_message(self.db, {'id': 'route-new', 'title': proposal['quote']}, model)
        self.assertNotIn('OLD-TASK-RESPONSE', json.dumps(fresh.bodies))
        self.assertNotIn('OLD-TASK-SECRET', json.dumps(fresh.bodies))
        self.assertEqual(['system', 'user'], [row['role'] for row in fresh.bodies[0]['messages']])

    def test_reusing_tagger_adapter_does_not_leak_previous_task_conversation(self):
        index = self.seed_object()
        a = {'tags': [{'object_id': index[0]['id'], 'quote': 'old-task-answer'}], 'proposals': []}
        fixed = {'tags': [{'object_id': index[0]['id'], 'quote': 'Copper rose'}], 'proposals': []}
        model = self.model()
        old_wire = WireReplies('openai-chat', [a, {'patches': [{'path': '/tags/0/quote', 'value': 'Copper rose'}]}])
        with patch('urllib.request.urlopen', side_effect=old_wire):
            prepare_tagger(model, {'id': 'task-old', 'title': 'Copper rose', 'body': 'OLD-TASK-SECRET'}, index)
        fresh_wire = WireReplies('openai-chat', [fixed])
        with patch('urllib.request.urlopen', side_effect=fresh_wire):
            prepare_tagger(model, {'id': 'task-new', 'title': 'Copper rose'}, index)
        fresh = json.dumps(fresh_wire.bodies)
        self.assertNotIn('OLD-TASK-SECRET', fresh)
        self.assertNotIn('old-task-answer', fresh)
        self.assertEqual(['system', 'user'], [row['role'] for row in fresh_wire.bodies[0]['messages']])
