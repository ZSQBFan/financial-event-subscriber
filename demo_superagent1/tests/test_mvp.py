from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import (apply_worker_decision, create_handoff, gate, ingest_message,
                                       list_pending_tickets, receive_handoff, refresh_handoff,
                                       review_pending, set_stage)
from demo_superagent1.testdata.sim_source_c import messages as source_c_messages


EXTERNAL = [{'source_url': 'https://fixture.example/concepts', 'quote': 'Synthetic fixture definition'}]


class MvpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.db = Database(Path(self.tmp.name) / 'x.sqlite')
        self.model = ModelAdapter('fake')
    def tearDown(self): self.db.close(); self.tmp.cleanup()
    def test_empty_index_proposes_and_worker_approve(self):
        out = ingest_message(self.db, {'id':'m1','title':'Acme event','body':'Acme reports cloud growth'}, self.model)
        self.assertEqual(out['status'], 'waiting_review')
        results = review_pending(self.db,self.model)
        self.assertEqual(results[0]['action'],'new')
        self.assertEqual(self.db.one("SELECT status FROM messages WHERE id='m1'")[0],'tagged')
    def test_seed_alias_and_restart_idempotency(self):
        self.db.conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',('Acme','entity',json.dumps(['ACME']),'company','company only','active','seed','now',None)); self.db.conn.commit()
        msg = {'id':'m2','title':'Acme cloud','body':'ACME revenue grew'}
        ingest_message(self.db,msg,self.model)
        self.assertIn('Acme',[r['tag_name'] for r in self.db.all("SELECT tag_name FROM message_tags WHERE message_id='m2'")])
        self.db.close(); self.db = Database(Path(self.tmp.name) / 'x.sqlite')
        self.assertEqual(ingest_message(self.db,msg,self.model)['status'],'already_processed')
    def test_gate_invalid_downgrade_does_not_validate_evidence(self):
        result, errors = gate({'title':'Acme','body':'growth'},{'tags':[{'name':'Missing','kind':'entity','quote':''}]},[])
        self.assertEqual(result,{'tags':[],'proposals':[]}); self.assertTrue(errors)
        result, errors = gate({'title':'Acme','body':'growth'},{'tags':[{'name':'Missing','kind':'entity','quote':'Acme'}]},[])
        self.assertEqual([p['name'] for p in result['proposals']],['Missing']); self.assertEqual(result['proposals'][0]['source'],'gate')
        result, errors = gate({'title':'Acme','body':'growth'},{'tags':[{'name':'Acme','kind':'entity','quote':'Acme'}]},[])
        self.assertEqual(result['proposals'][0]['source'],'gate')
        result, _ = gate({'title':'Acme','body':'growth'},{'proposals':[{'proposed_name':'Acme','kind':'entity','quote':'Acme growth'}]},[])
        self.assertEqual(result['proposals'], [])
        result, _ = gate({'title':'Acme','body':'growth'},{'proposals':[{'proposed_name':'Acme','kind':'entity','quote':''}]},[])
        self.assertFalse(result['proposals'])
    def test_gate_accepts_known_tag_with_literal_evidence_without_exact_alias(self):
        message = {'title': 'Pharmacy visit', 'body': 'Patients taking a GLP-1 agonist returned for follow-up.'}
        index = [{'name': 'GLP-1受体激动剂', 'kind': 'theme', 'aliases': ['GLP-1 receptor agonist']}]
        tag = {'name': 'GLP-1受体激动剂', 'kind': 'theme', 'quote': message['body'], 'why': 'Reports follow-up for the drug class.'}
        result, errors = gate(message, {'tags': [tag]}, index)
        self.assertEqual((result, errors), ({'tags': [tag], 'proposals': []}, []))

    def test_gate_rejects_nonliteral_proposal_evidence(self):
        message = {'title': 'Pharmacy visit', 'body': 'Patients returned for follow-up.'}
        proposal = {'proposed_name': 'GLP-1受体激动剂', 'kind': 'theme', 'quote': 'GLP-1 agonist'}
        result, errors = gate(message, {'proposals': [proposal]}, [])
        self.assertEqual(result['proposals'], [])
        self.assertTrue(errors)

    def test_worker_four_decisions_and_receipt(self):
        self.db.conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',('Existing','entity','[]','existing company','only company','active','seed','now',None));self.db.conn.commit()
        changes = [ {'decision':'approve'}, {'decision':'approve_with_changes','change':'rename','tag_name':'Renamed','aliases':['Thing11']},
                    {'decision':'approve_with_changes','change':'merge_to_existing','merge_to_existing':'Existing','aliases':['Thing12']}, {'decision':'reject'} ]
        for i, decision in enumerate(changes,10):
            msg = {'id':f'm{i}','title':f'Thing{i}','body':f'Thing{i} report'}
            ingest_message(self.db,msg,self.model); ticket = list_pending_tickets(self.db)[0]
            decision.update(research_body='fixture evidence and boundary checked',one_liner='company',scope_hint='only company', external_citations=EXTERNAL)
            apply_worker_decision(self.db,ticket['id'],decision)
            self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?',(ticket['id'],))[0],'completed')
            expected = None if decision['decision']=='reject' else decision.get('merge_to_existing') or decision.get('tag_name') or f'Thing{i}'
            got = self.db.one('SELECT tag_name FROM message_tags WHERE message_id=?',(msg['id'],))
            self.assertEqual(got[0] if got else None, expected)
        hand = self.db.one("SELECT event_id FROM handoffs WHERE message_id='m10'")
        self.assertFalse(receive_handoff(self.db,hand[0])['idempotent']); self.assertTrue(receive_handoff(self.db,hand[0])['idempotent'])
        with self.assertRaises(ValueError): receive_handoff(self.db,self.db.one("SELECT event_id FROM handoffs WHERE message_id='m13'")[0])
    def test_immutable_conflict(self):
        ingest_message(self.db,{'id':'same','title':'A','body':'B'},self.model)
        with self.assertRaises(ValueError): ingest_message(self.db,{'id':'same','title':'changed','body':'B'},self.model)
    def test_exactly_one_empty_output_retry(self):
        class Empty(ModelAdapter):
            def __init__(self): super().__init__('fake'); self.calls=0
            def tag(self,message,index,feedback=None):
                self.calls+=1; return ModelResult({'tags':[],'proposals':[]},'fake','empty','test',0)
        model = Empty(); result=ingest_message(self.db,{'id':'empty','title':'x'},model)
        self.assertEqual(model.calls,2);self.assertEqual(result['status'],'needs_review');self.assertFalse(list_pending_tickets(self.db))
    def test_invalid_worker_decision_leaves_no_half_approval(self):
        ingest_message(self.db,{'id':'reject-invalid','title':'Acme'},self.model);tid=list_pending_tickets(self.db)[0]['id']
        with self.assertRaises(ValueError): apply_worker_decision(self.db,tid,{'decision':'approve_with_changes','change':'merge_to_existing','merge_to_existing':'Missing','research_body':'test'})
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0],0)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0],0)
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?',(tid,))[0],'queued')
    def test_decision_commit_survives_handoff_failure(self):
        from demo_superagent1.pipeline import refresh_handoff
        ingest_message(self.db,{'id':'recover','title':'Acme'},self.model);tid=list_pending_tickets(self.db)[0]['id']
        decision={'decision':'approve','research_body':'test','one_liner':'company','scope_hint':'only company','external_citations':EXTERNAL}
        with patch('demo_superagent1.pipeline.refresh_handoff',side_effect=OSError('export boundary fault')):
            with self.assertRaises(OSError): apply_worker_decision(self.db,tid,decision)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0],1)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0],0)
        self.db.close();self.db=Database(Path(self.tmp.name)/'x.sqlite')
        refresh_handoff(self.db,'recover');refresh_handoff(self.db,'recover')
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0],1)
    def test_transaction_mid_write_failure_rolls_back_all_approval_rows(self):
        import sqlite3
        ingest_message(self.db,{'id':'rollback','title':'Acme'},self.model);tid=list_pending_tickets(self.db)[0]['id']
        self.db.conn.execute("CREATE TEMP TRIGGER inject_failure BEFORE INSERT ON worker_decisions BEGIN SELECT RAISE(FAIL,'injected decision commit failure'); END")
        with self.assertRaisesRegex(sqlite3.IntegrityError,'injected decision commit failure'):
            apply_worker_decision(self.db,tid,{'decision':'approve','research_body':'test','one_liner':'company','scope_hint':'only company','external_citations':EXTERNAL})
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0],0)
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0],0)
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?',(tid,))[0],'queued')
        self.assertEqual(self.db.one('SELECT status FROM tag_proposals')[0],'pending')
    def test_worker_reject_preserves_evidence_and_closes_review(self):
        ingest_message(self.db, {'id': 'rejected', 'title': 'Acme'}, self.model)
        with patch.object(self.model, 'review', return_value=ModelResult(
                {'decision': 'reject', 'research_body': 'Independent evidence does not establish the concept'},
                'fake', 'fake', 'test', 0)):
            result = review_pending(self.db, self.model)
        self.assertEqual(result[0]['action'], 'reject')
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 1)
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'completed')
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'needs_review')
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_receipts')[0], 0)
        self.assertEqual(review_pending(self.db, self.model, retry_failed=True), [])
    def test_worker_can_use_source_message_citation_without_mutating_original_evidence(self):
        msg={'id':'citation','title':'Acme','body':'Acme increases capacity, capacity expands'}
        ingest_message(self.db,msg,self.model);tid=list_pending_tickets(self.db)[0]['id']
        self.db.conn.execute("UPDATE ticket_evidence SET quote='capacity expands' WHERE ticket_id=?",(tid,));self.db.conn.commit()
        decision={'decision':'approve','research_body':'evidence checked','one_liner':'company','scope_hint':'company only','external_citations':EXTERNAL,'citations':[{'message_id':'citation','quote':msg['body']}]}
        apply_worker_decision(self.db,tid,decision)
        self.assertEqual(self.db.one('SELECT quote FROM message_tags')[0],'capacity expands')
        self.assertEqual(self.db.one('SELECT quote FROM ticket_evidence')[0],'capacity expands')
    def test_merge_does_not_implicitly_add_proposed_name_alias(self):
        self.db.conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',('Existing','entity','[]','existing','only exact concept','active','seed','now',None)); self.db.conn.commit()
        msg={'id':'alias-boundary','title':'Cooling liquid distribution unit','body':'Cooling liquid distribution unit is discussed'}
        ingest_message(self.db,msg,self.model); tid=list_pending_tickets(self.db)[0]['id']
        apply_worker_decision(self.db,tid,{'decision':'approve_with_changes','change':'merge_to_existing','merge_to_existing':'Existing','aliases':[],'research_body':'external definition confirms exact synonym','one_liner':'existing','scope_hint':'exact concept only','external_citations':EXTERNAL})
        self.assertEqual(json.loads(self.db.one("SELECT aliases_json FROM tags WHERE name='Existing'")[0]),[])
        self.assertNotIn('Cooling liquid distribution unit',json.loads(self.db.one("SELECT aliases_json FROM tags WHERE name='Existing'")[0]))

    def test_failed_ingest_resumes_tagger_stage(self):
        class Flaky(ModelAdapter):
            def __init__(self): super().__init__('fake'); self.calls=0
            def tag(self,message,index,feedback=None):
                self.calls += 1
                if self.calls == 1: return ModelResult(None,'fake','flaky','test',0,error='transient')
                return super().tag(message,index,feedback)
        model=Flaky(); msg={'id':'resume','title':'Acme event','body':'Acme reports growth'}
        self.assertEqual(ingest_message(self.db,msg,model)['status'],'model_failed')
        out=ingest_message(self.db,msg,model)
        self.assertEqual(out['status'],'waiting_review')
        self.assertEqual(model.calls,2)
        self.assertEqual(self.db.one("SELECT status FROM stage_ledger WHERE message_id='resume' AND stage='tagger'")[0],'completed')

    def test_route_invalid_attach_target_marks_route_failed(self):
        cases = [({'action': 'attach', 'ticket_id': 'missing'}, 'invalid attach target'),
                 ({'action': 'unexpected'}, 'invalid proposal plan')]
        for i, (plan, error) in enumerate(cases):
            with self.subTest(plan=plan):
                mid = f'invalid-route-{i}'
                with patch.object(self.model, 'plan_proposal', return_value=ModelResult(plan, 'fake', 'fake', 'test', 0)):
                    result = ingest_message(self.db, {'id': mid, 'title': 'Acme'}, self.model)
                self.assertEqual((result['message_id'], result['status'], result['failure_kind']),
                                 (mid, 'route_failed', 'routing_semantic'))
                self.assertTrue(result['error'].startswith(error))
                route = self.db.one("SELECT status,error FROM stage_ledger WHERE message_id=? AND stage='route'", (mid,))
                self.assertEqual(tuple(route), ('failed', result['error']))
                self.assertEqual(self.db.one('SELECT status FROM messages WHERE id=?', (mid,))[0], 'needs_review')
                self.assertIsNone(self.db.one("SELECT 1 FROM handoffs WHERE message_id=? AND status='ready'", (mid,)))

    def _replay_sim_c_11(self):
        message = next(m for m in source_c_messages() if m['message_id'] == 'sim-c-11')
        message = {**message, 'id': message['message_id'], 'revision': 1}
        price = {'name': 'Class III milk price', 'kind': 'asset', 'quote': 'Class III milk price'}
        benchmark = {'name': 'dairy pricing benchmark', 'kind': 'theme', 'quote': 'dairy pricing benchmark'}
        with patch.object(self.model, 'tag', return_value=ModelResult({'proposals': [price]}, 'fake', 'fake', 'test', 0)):
            ingest_message(self.db, {'id': 'milk-prior', 'title': price['name']}, self.model)
        ticket = list_pending_tickets(self.db)[0]
        original_plan = self.model.plan_proposal

        def replay_plan(proposal, msg, pending):
            if proposal['name'] == benchmark['name']:
                return ModelResult({'action': 'attach', 'ticket_id': ticket['id']}, 'fake', 'fake', 'test', 0)
            return original_plan(proposal, msg, pending)

        with patch.object(self.model, 'tag', return_value=ModelResult({'proposals': [price, benchmark]}, 'fake', 'fake', 'test', 0)), \
                patch.object(self.model, 'plan_proposal', side_effect=replay_plan):
            try:
                result = ingest_message(self.db, message, self.model)
            except ValueError as exc:
                # Let the baseline reach its later worker refresh even when ingest raises.
                result = {'status': 'raised', 'error': str(exc)}
        review_pending(self.db, self.model)
        return message, ticket, result

    def test_handoff_not_ready_when_route_incomplete(self):
        message, ticket, result = self._replay_sim_c_11()
        mid = message['id']
        self.assertEqual(self.db.one('SELECT status FROM tickets WHERE id=?', (ticket['id'],))[0], 'completed')
        self.assertIsNotNone(self.db.one('SELECT 1 FROM message_tags WHERE message_id=?', (mid,)))
        self.assertIsNone(self.db.one("SELECT 1 FROM handoffs WHERE message_id=? AND status='ready'", (mid,)))
        self.assertEqual(result['status'], 'route_failed')
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertIsNone(create_handoff(self.db, message))
        self.assertEqual(self.db.one('SELECT status FROM messages WHERE id=?', (mid,))[0], 'needs_review')

    def test_failed_route_retry_reuses_completed_evidence(self):
        message, ticket, _ = self._replay_sim_c_11()
        mid = message['id']
        self.assertEqual(ingest_message(self.db, message, self.model)['status'], 'waiting_review')
        review_pending(self.db, self.model)
        rows = self.db.all('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (mid,))
        self.assertEqual(len(rows), 2)
        self.assertIn(ticket['id'], {row['ticket_id'] for row in rows})
        self.assertEqual(self.db.one('SELECT status FROM handoffs WHERE message_id=?', (mid,))[0], 'ready')

    def test_ready_only_when_all_stages_completed(self):
        mid = 'all-stages'
        ingest_message(self.db, {'id': mid, 'title': 'Acme'}, self.model)
        review_pending(self.db, self.model)
        stages = self.db.all('SELECT stage,status FROM stage_ledger WHERE message_id=?', (mid,))
        self.assertEqual(dict(stages), dict.fromkeys(('intake', 'tagger', 'manifest', 'route', 'worker', 'commit', 'handoff'), 'completed'))
        handoff = self.db.one('SELECT event_id,status FROM handoffs WHERE message_id=?', (mid,))
        self.assertEqual(handoff['status'], 'ready')
        self.assertEqual(receive_handoff(self.db, handoff['event_id'])['result'], 'accepted')

    def test_completed_route_without_all_proposal_evidence_is_not_ready(self):
        mid = 'partial-evidence'
        message = {'id': mid, 'title': 'Acme Beta', 'revision': 1}
        ingest_message(self.db, message, self.model)
        review_pending(self.db, self.model)
        with self.db.transaction() as conn:
            conn.execute("DELETE FROM external_citations WHERE ticket_id IN (SELECT id FROM tickets WHERE proposed_name='Beta')")
            conn.execute("DELETE FROM worker_decisions WHERE ticket_id IN (SELECT id FROM tickets WHERE proposed_name='Beta')")
            conn.execute("DELETE FROM tickets WHERE proposed_name='Beta'")
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence WHERE message_id=?', (mid,))[0], 1)
        self.assertIsNone(create_handoff(self.db, message))
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertIsNone(self.db.one("SELECT 1 FROM handoffs WHERE message_id=? AND status='ready'", (mid,)))

    def test_refresh_blocks_failed_stage_even_with_completed_tickets(self):
        mid = 'failed-stage'
        ingest_message(self.db, {'id': mid, 'title': 'Acme'}, self.model)
        review_pending(self.db, self.model)
        set_stage(self.db, mid, 'worker', 'failed', error='test failure')
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertIsNone(self.db.one("SELECT 1 FROM handoffs WHERE message_id=? AND status='ready'", (mid,)))

    def test_receive_handoff_rejects_unresolved(self):
        ingest_message(self.db, {'id': 'unresolved-payload', 'title': 'Acme'}, self.model)
        review_pending(self.db, self.model)
        handoff = self.db.one('SELECT event_id,payload_json FROM handoffs')
        payload = json.loads(handoff['payload_json'])
        payload['unresolved'] = [{'ticket_id': 'unresolved-ticket'}]
        with self.db.transaction() as conn:
            conn.execute('UPDATE handoffs SET payload_json=? WHERE event_id=?', (json.dumps(payload), handoff['event_id']))
        with self.assertRaisesRegex(ValueError, 'handoff is not ready'):
            receive_handoff(self.db, handoff['event_id'])
        self.assertIsNone(self.db.one('SELECT 1 FROM handoff_receipts'))

    def test_receive_handoff_rejects_incomplete_route_even_after_receipt(self):
        mid = 'old-ready'
        ingest_message(self.db, {'id': mid, 'title': 'Acme'}, self.model)
        review_pending(self.db, self.model)
        event_id = self.db.one('SELECT event_id FROM handoffs')[0]
        receive_handoff(self.db, event_id)
        set_stage(self.db, mid, 'route', 'running')
        with self.assertRaisesRegex(ValueError, 'handoff is not ready'):
            receive_handoff(self.db, event_id)

    def test_refresh_handoff_idempotent(self):
        mid = 'refresh-idempotent'
        ingest_message(self.db, {'id': mid, 'title': 'Acme'}, self.model)
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertIsNone(refresh_handoff(self.db, mid))
        self.assertIsNone(self.db.one('SELECT 1 FROM handoffs WHERE message_id=?', (mid,)))
        review_pending(self.db, self.model)
        original = json.loads(self.db.one('SELECT payload_json FROM handoffs WHERE message_id=?', (mid,))[0])
        self.assertEqual(refresh_handoff(self.db, mid), original)
        self.assertEqual(refresh_handoff(self.db, mid), original)
        self.assertEqual(self.db.one('SELECT revision FROM messages WHERE id=?', (mid,))[0], original['revision'])
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs WHERE message_id=?', (mid,))[0], 1)

    def test_handoff_contains_fingerprints_and_payload_bound_event(self):
        msg={'id':'handoff-fields','title':'Acme event','body':'Acme reports growth'}
        ingest_message(self.db,msg,self.model); review_pending(self.db,self.model)
        hand=json.loads(self.db.one("SELECT payload_json FROM handoffs WHERE message_id='handoff-fields'")[0])
        for key in ('schema_version','manifest_ref','input_fingerprint','result_fingerprint','covered_evidence','covered_tag_revision','unresolved','failure_reason','supersedes'):
            self.assertIn(key,hand)
        from demo_superagent1.db import stable_id
        self.assertEqual(hand['event_id'], stable_id('event', hand['message_id'], hand['revision'], hand['payload_hash']))

    def test_external_definition_citations_are_separate_from_message_quotes(self):
        msg={'id':'external-definition','title':'Acme','body':'Acme reports growth'}
        ingest_message(self.db,msg,self.model); tid=list_pending_tickets(self.db)[0]['id']
        decision={'decision':'approve','research_body':'definition researched outside trigger message','one_liner':'company','scope_hint':'company only',
                  'external_citations':[{'source_url':'https://example.test/acme','quote':'Acme is a company','source_type':'authority'}]}
        apply_worker_decision(self.db,tid,decision)
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0],1)
        self.assertEqual(self.db.one('SELECT quote FROM ticket_evidence')[0],'Acme')

    def test_message_session_is_archived_after_processing(self):
        ingest_message(self.db,{'id':'archive-session','title':'Acme event','body':'Acme reports growth'},self.model)
        self.assertEqual(self.db.one("SELECT count(*) FROM session_archives WHERE message_id='archive-session'")[0],1)


class ReviewToolTests(unittest.TestCase):
    env = {'LLM_API': 'openai-chat', 'LLM_BASE_URL': 'https://model.example.test/v1',
           'LLM_API_KEY': 'llm-key', 'LLM_MODEL': 'test-model', 'DEEPSEEK_API_KEY': 'search-key'}
    ticket = {'proposed_name': 'Acme', 'kind': 'entity'}
    url = 'https://example.test/acme'

    @staticmethod
    def response(data, stream=False):
        if stream:
            event = {'type': 'response.completed', 'response': data}
            response = io.BytesIO(b'data: ' + json.dumps(event).encode() + b'\n\n')
            response.headers = {'Content-Type': 'text/event-stream'}
        else:
            response = io.BytesIO(json.dumps(data).encode())
            response.headers = {}
        return response

    @staticmethod
    def chat_call(call_id, name, arguments):
        return {'id': call_id, 'type': 'function', 'function': {'name': name, 'arguments': arguments}}

    def test_review_with_tools_fake(self):
        with patch.dict(os.environ, self.env), patch('urllib.request.urlopen') as http:
            model = ModelAdapter('fake')
            result = model.review(self.ticket, [], [])
            self.assertEqual(result.payload, {'decision': 'approve', 'tag_name': 'Acme', 'kind': 'entity',
                'aliases': [], 'one_liner': 'fixture definition', 'scope_hint': '命中原词；不命中其他概念',
                'research_body': 'Synthetic entry supplies the definition for this deterministic offline fixture.', 'citations': [],
                'external_citations': [{'source_url': 'https://fixture.example/concepts',
                                        'quote': 'Synthetic glossary entry: Acme', 'source_type': 'fixture'}]})
            self.assertIsNone(result.error)
            self.assertIsNone(result.tool_calls)
            model.request('Only JSON', {}, tools=[{}])
            http.assert_not_called()

    def test_review_with_tools_live_mock(self):
        search = {'results': [{'url': self.url, 'summary': 'Search summary'}]}
        page = {'title': 'Acme', 'content': 'a' * 550}
        failure = {'error': 'fetch timed out'}
        calls = [self.chat_call('s1', 'web_search', '{"query":"Acme"}'),
                 self.chat_call('f1', 'web_fetch', json.dumps({'url': self.url})),
                 self.chat_call('f2', 'web_fetch', '{"url":"https://example.test/error"}')]
        assistant = {'role': 'assistant', 'content': None, 'reasoning_content': 'Need research', 'tool_calls': calls}
        citation = {'source_url': self.url, 'quote': 'Manual quote', 'source_type': 'authority'}
        decision = {'decision': 'approve', 'kind': 'entity', 'research_body': 'researched', 'one_liner': 'company',
                    'scope_hint': 'company only', 'aliases': [], 'citations': [], 'external_citations': [citation]}
        replies = [self.response({'choices': [{'message': assistant}], 'usage': {'prompt_tokens': 5, 'completion_tokens': 4}}),
                   self.response({'choices': [{'message': {'content': json.dumps(decision)}}],
                                  'usage': {'prompt_tokens': 3, 'completion_tokens': 2}}),
                   self.response({'title': 'Acme', 'content': 'Definition: Manual quote.'})]
        def execute(name, args, base_url, api_key):
            if name == 'web_search':
                return search
            if args['url'] == self.url:
                return page
            return failure

        with closing(Database(':memory:')) as db:
            ingest_message(db, {'id': 'tools', 'title': 'Acme'}, ModelAdapter('fake'))
            tid = list_pending_tickets(db)[0]['id']
            with patch.dict(os.environ, self.env), patch('urllib.request.urlopen', side_effect=replies) as http, \
                    patch('demo_superagent1.tools.execute_tool', side_effect=execute) as tool:
                model = ModelAdapter('live')
                with patch.object(model, 'review', wraps=model.review) as review:
                    self.assertEqual(review_pending(db, model)[0]['action'], 'new')
                    review.assert_called_once()
            tool.assert_any_call('web_search', {'query': 'Acme'}, 'https://api.deepseek.com', 'search-key')
            self.assertEqual(tool.call_count, 3)
            self.assertEqual(http.call_count, 2)
            first, followup = [json.loads(call.args[0].data) for call in http.call_args_list]
            self.assertEqual(first['reasoning_effort'], 'low')
            self.assertEqual([item['function']['name'] for item in first['tools']], ['web_search', 'web_fetch', 'tag_history'])
            self.assertEqual(first['tool_choice'], 'auto')
            self.assertEqual(followup['messages'][:3], first['messages'] + [assistant])
            self.assertEqual(followup['messages'][3:], [
                {'role': 'tool', 'tool_call_id': call['id'], 'content': json.dumps(data, ensure_ascii=False)}
                for call, data in zip(calls, [search, page, failure])])
            rows = db.all('SELECT source_type,source_url,quote,verified FROM external_citations WHERE ticket_id=?', (tid,))
            self.assertEqual([tuple(row) for row in rows], [('authority', self.url, 'Manual quote', 0)])
            run = db.one('SELECT response_json,usage_json FROM model_runs WHERE role=?', (f'worker:{tid}',))
            saved = json.loads(run['response_json'])
            self.assertEqual(json.loads(run['usage_json']), {'prompt_tokens': 8, 'completion_tokens': 6})
            self.assertEqual([r['usage']['prompt_tokens'] for r in saved['requests']], [5, 3])
            self.assertEqual([entry['result'] for entry in saved['tool_calls']], [search, page, failure])
            self.assertEqual(saved['payload'], decision)
            self.assertEqual(db.one('SELECT citations_json FROM worker_decisions WHERE ticket_id=?', (tid,))[0], '[]')

    def test_responses_stream_returns_missing_deepseek_key_to_model(self):
        call = {'type': 'function_call', 'id': 'fc_item', 'call_id': 'call_s1', 'name': 'web_search', 'arguments': '{"query":"Acme"}'}
        reasoning = {'type': 'reasoning', 'id': 'rs_1', 'summary': []}
        final = {'type': 'message', 'content': [{'type': 'output_text', 'text': '{"decision":"reject"}'}]}
        model_replies = iter([self.response({'output': [reasoning, call]}, stream=True),
                              self.response({'output': [final]}, stream=True)])
        env = {**self.env, 'LLM_API': 'openai-responses'}
        del env['DEEPSEEK_API_KEY']
        model_url = env['LLM_BASE_URL'] + '/responses'

        def urlopen(request, timeout):
            if request.full_url == model_url:
                return next(model_replies)
            return self.response({'results': []})

        with patch.dict(os.environ, env, clear=True), patch('urllib.request.urlopen', side_effect=urlopen) as http:
            result = ModelAdapter('live').review(self.ticket, [], [])
        requests = [mock_call.args[0] for mock_call in http.call_args_list]
        self.assertEqual([request.full_url for request in requests], [model_url, model_url])
        self.assertIsNone(result.error)
        self.assertEqual(result.payload, {'decision': 'reject'})
        tool_error = {'error': 'missing DeepSeek API key'}
        self.assertEqual(result.tool_calls, [{'name': 'web_search', 'arguments': {'query': 'Acme'}, 'result': tool_error}])
        first, followup = [json.loads(request.data) for request in requests]
        self.assertEqual(first['tools'][0]['name'], 'web_search')
        self.assertNotIn('function', first['tools'][0])
        self.assertEqual(followup['input'], first['input'] + [reasoning, call,
            {'type': 'function_call_output', 'call_id': 'call_s1', 'output': json.dumps(tool_error)}])

    def test_tool_turn_limit(self):
        call = self.chat_call('call_1', 'web_search', '{}')
        reply = {'choices': [{'message': {'role': 'assistant', 'content': None, 'tool_calls': [call]}}]}
        with patch.dict(os.environ, {**self.env, 'LLM_MAX_TOOL_TURNS': '5'}), \
                patch('urllib.request.urlopen', side_effect=lambda *_a, **_kw: self.response(reply)) as http:
            result = ModelAdapter('live').review(self.ticket, [], [])
        self.assertEqual(result.error, 'worker operational limit: LLM_MAX_TOOL_TURNS reached')
        self.assertIsNone(result.payload)
        self.assertEqual(http.call_count, 5)
        self.assertEqual(len(result.tool_calls), 5)
        self.assertTrue(all('error' in entry['result'] for entry in result.tool_calls))

    def test_tool_exception_is_returned_to_model(self):
        call = self.chat_call('call_error', 'web_search', '{"query":"Acme"}')
        replies = [self.response({'choices': [{'message': {'tool_calls': [call]}}]}),
                   self.response({'choices': [{'message': {'content': '{"decision":"reject"}'}}]})]
        with patch.dict(os.environ, self.env), patch('urllib.request.urlopen', side_effect=replies) as http, \
                patch('demo_superagent1.tools.execute_tool', side_effect=OSError('transport failed')):
            result = ModelAdapter('live').review(self.ticket, [], [])
        self.assertIsNone(result.error)
        self.assertEqual(result.payload, {'decision': 'reject'})
        returned = json.loads(http.call_args.args[0].data)['messages'][-1]
        self.assertEqual(returned['tool_call_id'], 'call_error')
        self.assertEqual(json.loads(returned['content']), result.tool_calls[0]['result'])
        self.assertIn('error', result.tool_calls[0]['result'])

    def test_invalid_arguments_are_returned_to_model(self):
        call = self.chat_call('call_bad', 'web_search', '[]')
        replies = [self.response({'choices': [{'message': {'role': 'assistant', 'tool_calls': [call]}}]}),
                   self.response({'choices': [{'message': {'content': '{"decision":"reject"}'}}]})]
        with patch.dict(os.environ, self.env), patch('urllib.request.urlopen', side_effect=replies) as http, \
                patch('demo_superagent1.tools.execute_tool') as tool:
            result = ModelAdapter('live').review(self.ticket, [], [])
        tool.assert_not_called()
        self.assertEqual(result.payload, {'decision': 'reject'})
        returned = json.loads(http.call_args.args[0].data)['messages'][-1]
        self.assertEqual(json.loads(returned['content']), result.tool_calls[0]['result'])
        self.assertIn('error', result.tool_calls[0]['result'])


if __name__ == '__main__': unittest.main()
