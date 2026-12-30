"""Durability contracts for raw attempts before business result commits."""
from __future__ import annotations

import base64
import io
import json
import os
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPResponse, IncompleteRead
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.flow.intake import ingest_message, prepare_tagger
from fes_shared.llm.client import ModelClient


class ModelAuditTests(unittest.TestCase):
    def setUp(self):
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(self.tmp) / 'business.sqlite3'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.enterContext(patch.dict(os.environ, {
            'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://fixture.test/v1',
            'LLM_MODEL': 'fixture', 'LLM_API_KEY': 'fixture-secret-key',
        }, clear=True))

    @staticmethod
    def response(text='{"ok":true}', usage=None):
        body = json.dumps({'model': 'reported', 'choices': [{'message': {'content': text}}],
                           'usage': usage or {'total_tokens': 7}}).encode()
        stream = io.BytesIO(body)
        stream.headers = {'Content-Type': 'application/json'}
        stream.status = 200
        return stream, body

    def events(self):
        with closing(sqlite3.connect(str(self.path) + '.model-audit.sqlite3')) as conn:
            return [(kind, json.loads(payload)) for kind, payload in conn.execute(
                'SELECT kind,payload_json FROM model_audit_events ORDER BY sequence')]

    def test_attempt_is_durable_even_without_record_model_and_business_rollback(self):
        model = ModelAdapter('live')
        # Compatibility with the old adapter lets the assertion demonstrate the
        # actual missing durability rather than failing on an absent method.
        if hasattr(model, 'bind_audit'):
            model.bind_audit(self.path)
        response, body = self.response()
        with patch('urllib.request.urlopen', return_value=response):
            with self.db.transaction():
                self.db.conn.execute("INSERT INTO tags(name,kind,created_by,created_at) VALUES('rolled-back','object','test','now')")
                result = model.request('Return JSON', {'message': {'id': 'm1'}}, stage='tagger')
                self.db.conn.rollback()
        self.assertEqual(result.payload, {'ok': True})
        self.assertTrue(Path(str(self.path) + '.model-audit.sqlite3').exists(),
                        'raw HTTP attempts must survive before record_model/business commit')
        events = self.events()
        self.assertEqual([kind for kind, _ in events],
                         ['request_started', 'attempt_started', 'attempt_finished', 'request_finished'])
        finished = events[2][1]
        self.assertEqual(finished['response'], json.loads(body))
        self.assertEqual(finished['usage'], {'total_tokens': 7})
        self.assertEqual(finished['http_status'], 200)
        self.assertEqual(events[0][1]['association']['message_id'], 'm1')
        self.assertEqual(events[0][1]['stage'], 'tagger')
        self.assertIn('audit_request_id', result.params)
        self.assertEqual(result.requests[0]['audit_request_id'], result.params['audit_request_id'])
        self.assertEqual(self.db.one('SELECT count(*) FROM model_runs')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM session_archives')[0], 0)

    def test_retry_errors_wire_and_business_association_remain_auditable(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        failure = HTTPError('https://fixture.test', 503, 'busy',
                            {'Authorization': 'Never capture headers'},
                            io.BytesIO(b'{"error":"fixture-secret-key busy","usage":{"total_tokens":3}}'))
        response, _ = self.response('malformed fixture-secret-key')
        with patch('urllib.request.urlopen', side_effect=[failure, TimeoutError('network fixture-secret-key'), response]):
            result = model.request('Return JSON', {'message': {'id': 'm2'}}, stage='tagger')
        self.assertTrue(result.error.startswith('invalid model JSON:'))
        run_id = record_model(self.db, 'superagent-1:m2:attempt-1', result)
        events = self.events()
        finishes = [event for kind, event in events if kind == 'attempt_finished']
        self.assertEqual([event['http_status'] for event in finishes], [503, None, 200])
        self.assertEqual([event['usage'] for event in finishes], [{'total_tokens': 3}, None, {'total_tokens': 7}])
        self.assertEqual([event['attempt'] for event in finishes], [1, 2, 3])
        self.assertEqual(events[-1][0], 'model_run_linked')
        self.assertEqual(events[-2][1]['usage'], {'total_tokens': 10})
        self.assertIn('invalid model JSON:', events[-2][1]['error'])
        self.assertEqual(events[-1][1]['model_run_id'], run_id)
        start = next(event for kind, event in events if kind == 'request_started'
                     and event['request_id'] == events[-1][1]['request_id'])
        self.assertEqual((start['association']['message_id'], start['stage']), ('m2', 'tagger'))
        serialized = json.dumps(events)
        decoded = ''.join(base64.b64decode(row['wire_body_base64']).decode()
                          for row in finishes if row['wire_body_base64'])
        self.assertNotIn('fixture-secret-key', serialized + decoded)
        self.assertNotIn('Never capture headers', serialized + decoded)

    def test_audit_write_failure_stops_before_send_or_retry(self):
        from fes_shared.llm.client import _wire_capture
        for fail_kind, expected_calls in [('attempt_started', 0), ('attempt_finished', 1)]:
            with self.subTest(fail_kind=fail_kind):
                model = ModelAdapter('live')
                model.bind_audit(self.path)
                sink = model._audit

                def fail(event):
                    if event['kind'] == fail_kind:
                        raise sqlite3.OperationalError('fixture-secret-key disk failure')
                    sink(event)

                model._audit = fail
                with patch('urllib.request.urlopen', return_value=self.response()[0]) as http:
                    with self.assertRaisesRegex(RuntimeError, 'model audit write failed') as error:
                        model.request('Return JSON', {})
                self.assertEqual(http.call_count, expected_calls)
                self.assertNotIn('fixture-secret-key', str(error.exception))
                self.assertIsNone(_wire_capture.get(), 'failed append must not leak capture into later requests')

    def test_intake_binds_before_send_and_discarded_snapshot_keeps_attempts(self):
        model = ModelAdapter('live')
        message = {'id': 'lifecycle', 'title': 'fixture'}
        text = '{"tags":[],"proposals":[]}'
        with patch('urllib.request.urlopen', side_effect=lambda *_a, **_k: self.response(text)[0]):
            ingest_message(self.db, message, model)
            retry_message = {'id': 'needs-retag', 'title': 'fixture'}
            prepared = prepare_tagger(model, retry_message, [])
            prepared.index_version = 'older-catalog-fingerprint'
            old_requests = {row[0].params['audit_request_id'] for row in prepared.attempts}
            ingest_message(self.db, retry_message, model, prepared=prepared)
        events = self.events()
        discarded = {event['request_id'] for kind, event in events if kind == 'snapshot_discarded'}
        self.assertEqual(discarded, old_requests)
        starts = {event['request_id']: event for kind, event in events if kind == 'request_started'}
        self.assertEqual({(starts[rid]['association']['message_id'], starts[rid]['stage'])
                          for rid in discarded}, {('needs-retag', 'tagger')})
        linked = {event['request_id'] for kind, event in events if kind == 'model_run_linked'}
        self.assertTrue(old_requests.isdisjoint(linked))
        self.assertEqual(len(old_requests), 1)
        self.assertEqual(len(linked), 2)
        self.assertEqual(len([1 for kind, _ in events if kind == 'attempt_finished']), 3)

    def test_shared_unbound_client_keeps_existing_result_shape(self):
        client = ModelClient({'api': 'openai-chat', 'base_url': 'https://fixture.test/v1',
                              'model': 'fixture', 'api_key': 'fixture-secret-key'})
        with patch('urllib.request.urlopen', return_value=self.response()[0]):
            result = client.request('Return JSON', {})
        self.assertNotIn('audit_request_id', result.params)
        self.assertNotIn('audit_request_id', result.requests[0])
        self.assertFalse(Path(str(self.path) + '.model-audit.sqlite3').exists())

    def test_audit_endpoint_keeps_port_but_omits_userinfo(self):
        model = ModelAdapter('live', base_url='https://user:password@fixture.test:8443/v1')
        model.bind_audit(self.path)
        with patch('urllib.request.urlopen', return_value=self.response()[0]):
            model.request('Return JSON', {})
        attempt = next(row for kind, row in self.events() if kind == 'attempt_started')
        self.assertEqual(attempt['endpoint'], 'https://fixture.test:8443/v1/chat/completions')
        self.assertNotIn('@', attempt['endpoint'])
        self.assertNotIn('password', attempt['endpoint'])

    def test_large_http_error_retains_complete_body_and_tail_usage(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        wire = json.dumps({'padding': 'x' * 70000, 'usage': {'total_tokens': 13}}).encode()
        failure = HTTPError('https://fixture.test', 400, 'invalid', {}, io.BytesIO(wire))
        with patch('urllib.request.urlopen', side_effect=failure):
            result = model.request('Return JSON', {})
        finished = next(row for kind, row in self.events() if kind == 'attempt_finished')
        self.assertEqual(result.usage, {'total_tokens': 13})
        self.assertEqual(base64.b64decode(finished['wire_body_base64']), wire)

    def test_interrupted_read_keeps_partial_bytes(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        partial = b'{"incomplete":"response'
        class Reply(io.BytesIO):
            headers = {'Content-Type': 'application/json'}
            status = 200

            def read(self, *_args):
                raise IncompleteRead(partial)
        with patch('urllib.request.urlopen', side_effect=lambda *_a, **_k: Reply()):
            result = model.request('Return JSON', {})
        self.assertTrue(result.requests[-1]['exhausted'])
        finishes = [row for kind, row in self.events() if kind == 'attempt_finished']
        self.assertEqual(len(finishes), 4)
        for row in finishes:
            self.assertEqual(base64.b64decode(row['wire_body_base64'] or ''), partial)

    def test_wire_credential_fields_are_redacted_as_well_as_parsed_response(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        response, _ = self.response()
        body = json.loads(response.getvalue())
        body['api_key'] = 'returned-other-secret'
        wire = json.dumps(body).encode()
        response = io.BytesIO(wire)
        response.headers = {'Content-Type': 'application/json'}
        with patch('urllib.request.urlopen', return_value=response):
            model.request('Return JSON', {})
        finish = next(row for kind, row in self.events() if kind == 'attempt_finished')
        self.assertNotIn('returned-other-secret', json.dumps(finish['response']))
        self.assertNotIn(b'returned-other-secret', base64.b64decode(finish['wire_body_base64']))

    def test_http_error_detail_and_incomplete_credential_value_are_redacted(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        wire = b'{"error":"invalid","api_key":"returned-other-secret"}'
        failure = HTTPError('https://fixture.test', 400, 'invalid', {}, io.BytesIO(wire))
        with patch('urllib.request.urlopen', side_effect=failure):
            model.request('Return JSON', {})
        events = self.events()
        self.assertNotIn('returned-other-secret', json.dumps(events))
        from fes_shared.llm.audit import redact_wire
        self.assertNotIn(b'returned-other-secret', redact_wire(b'{"api_key":"returned-other-secret'))

    def test_concurrent_threads_append_unique_events_and_sql_mutation_is_blocked(self):
        model = ModelAdapter('live')
        model.bind_audit(self.path)
        with patch('urllib.request.urlopen', side_effect=lambda *_a, **_k: self.response()[0]):
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda i: model.request('Return JSON', {'message': {'id': str(i)}}), range(16)))
        events = self.events()
        self.assertEqual(len(events), 64)
        self.assertEqual(len({result.params['audit_request_id'] for result in results}), 16)
        self.assertEqual({event['association']['message_id'] for kind, event in events if kind == 'request_started'},
                         {str(i) for i in range(16)})
        with closing(sqlite3.connect(str(self.path) + '.model-audit.sqlite3')) as conn:
            for statement in ('DELETE FROM model_audit_events', "UPDATE model_audit_events SET kind='lost'"):
                with self.assertRaisesRegex(sqlite3.IntegrityError, 'append-only'):
                    conn.execute(statement)
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'append-only'):
                conn.execute('''INSERT OR REPLACE INTO model_audit_events
                    SELECT sequence,event_id,request_id,'lost',payload_json,created_at
                    FROM model_audit_events LIMIT 1''')

    def test_stream_capture_and_followup_request_use_stable_parent_association(self):
        model = ModelAdapter('live', api='openai-responses')
        model.bind_audit(self.path)
        raw = {'status': 'completed', 'output': [{'type': 'message', 'content': [
            {'type': 'output_text', 'text': '{"ok":true}'}]}], 'usage': {'input_tokens': 2, 'output_tokens': 3}}
        wire = b'data: ' + json.dumps({'type': 'response.completed', 'response': raw}).encode() + b'\n\n'
        def respond(*_a, **_k):
            class Socket:
                def makefile(self, *_args):
                    return io.BytesIO(b'HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n'
                                      + f'Content-Length: {len(wire)}\r\n\r\n'.encode() + wire)
            response = HTTPResponse(Socket())
            response.begin()
            return response
        with patch('urllib.request.urlopen', side_effect=respond):
            initial = model.request('Return JSON', {'ticket': {'id': 'ticket-1'}}, stage='worker')
            followup = model.request('Correct JSON', {}, stage='worker', previous_result=initial)
        events = self.events()
        starts = [event for kind, event in events if kind == 'request_started']
        self.assertEqual(starts[1]['previous_request_id'], initial.params['audit_request_id'])
        finishes = [event for kind, event in events if kind == 'attempt_finished']
        self.assertEqual(base64.b64decode(finishes[0]['wire_body_base64']), wire)
        self.assertEqual(finishes[0]['usage'], raw['usage'])
        self.assertEqual(followup.payload, {'ok': True})


if __name__ == '__main__':
    unittest.main()
