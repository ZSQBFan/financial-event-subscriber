from __future__ import annotations

import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.model import ModelAdapter


class WireTests(unittest.TestCase):
    def test_responses_wire_contains_full_tag_index(self):
        seen = []
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                seen.append((self.path, body))
                text = json.dumps({'proposals': [], 'tags': [{'name': 'Acme', 'kind': 'entity', 'quote': 'Acme', 'why': 'explicit'}]})
                reply = {'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': text}]}], 'usage': {'input_tokens': 10, 'output_tokens': 20}}
                encoded = json.dumps(reply).encode()
                self.send_response(200); self.end_headers(); self.wfile.write(encoded)
            def log_message(self, *args): pass
        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
        try:
            with patch.dict(os.environ, {'LLM_BASE_URL': f'http://127.0.0.1:{server.server_port}/v1', 'LLM_API_KEY': 'test-only', 'LLM_MODEL': 'test-terra', 'LLM_API': 'openai-responses'}):
                result = ModelAdapter('live').tag({'id': 'wire', 'title': 'Acme'}, [{'name': 'Acme', 'kind': 'entity', 'aliases': ['ACME'], 'scope_hint': 'company timeline'}])
            self.assertIsNone(result.error)
            self.assertEqual(seen[0][0], '/v1/responses')
            self.assertIn('company timeline', json.dumps(seen[0][1]))
            self.assertEqual(result.payload['tags'][0]['name'], 'Acme')
            self.assertEqual(result.usage['output_tokens'], 20)
        finally:
            server.shutdown(); server.server_close(); thread.join()

    def test_streaming_responses_completion(self):
        seen = []
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                seen.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                reply = {'type':'response.completed','response':{'status':'completed','output':[{'type':'message','content':[{'type':'output_text','text':'{"ok": true}'}]}],'usage':{'input_tokens':4,'output_tokens':2}}}
                self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
                self.wfile.write(('event: response.completed\ndata: '+json.dumps(reply)+'\n\n').encode())
            def log_message(self,*args): pass
        server=HTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            with patch.dict(os.environ,{'LLM_BASE_URL':f'http://127.0.0.1:{server.server_port}/v1','LLM_MODEL':'test','LLM_API_KEY':'test','LLM_API':'openai-responses'}):
                result=ModelAdapter('live').request('Only JSON',{'task':'smoke'})
            self.assertIsNone(result.error)
            self.assertTrue(seen[0]['stream'])
            self.assertIn('json',seen[0]['input'][0]['content'].lower())
            self.assertEqual(result.payload,{'ok':True})
        finally: server.shutdown();server.server_close();thread.join()


class WorkflowTests(unittest.TestCase):
    def test_pending_waits_then_worker_updates_all_messages(self):
        from demo_superagent1.db import Database
        from demo_superagent1.pipeline import ingest_message, apply_worker_decision, list_pending_tickets
        with tempfile.TemporaryDirectory() as tmp:
            db = Database(Path(tmp) / 'test.sqlite')
            try:
                model = ModelAdapter('fake')
                first = ingest_message(db, {'id':'a', 'title':'Acme', 'body':'Acme invests'}, model)
                ingest_message(db, {'id':'b', 'title':'Acme', 'body':'Acme expands'}, model)
                self.assertEqual(first['status'], 'waiting_review')
                self.assertEqual(db.one('SELECT count(*) FROM handoffs')[0], 0)
                ticket = list_pending_tickets(db)[0]
                self.assertEqual(len(list_pending_tickets(db)), 1)
                self.assertTrue(db.one("SELECT 1 FROM query_audit WHERE operation='proposal_plan'"))
                apply_worker_decision(db, ticket['id'], {'decision':'approve', 'research_body':'supported', 'one_liner':'company', 'scope_hint':'Acme only',
                                                         'external_citations':[{'source_url':'https://fixture.example/acme', 'quote':'Acme definition'}]})
                self.assertEqual(db.one('SELECT count(*) FROM message_tags')[0], 2)
                self.assertEqual(db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 2)
            finally: db.close()


if __name__ == '__main__': unittest.main()
