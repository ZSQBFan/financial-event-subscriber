"""Offline CW wire checks through the persisted catalog reader and model seam."""
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
import tempfile
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.flow import dual_review
from demo_superagent1.flow.cw_routing import route_cw_research
from demo_superagent1.flow.dual_scheduler import CW_ROUTER_QUEUE, CW_WORKER_QUEUE, DualTicketStore
from demo_superagent1.flow.dual_worker import DualWorkerContractError, TicketContext
from demo_superagent1.flow.model_wait import run_inline
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object
from demo_superagent1.prompts import cw_prompt


CLAIM = {
    'ticket_id': 'cw-1', 'ticket_type': 'TAGGER_CW', 'parent_ticket_id': None,
    'message_id': 'm1', 'path_id': 'p1', 'catalog_snapshot_id': 'snap-1',
    'catalog_fingerprint': 'fp-1', 'context_policy': 'cw_catalog_only',
    'origin': 'tagger', 'worker_role': 'CW',
}
REQUEST = {
    'operation': 'create', 'object_ref': 'new:cold-plate', 'name': '冷板',
    'message_id': 'm1', 'path_id': 'p1', 'source': 'm1', 'quote': '冷板',
    'reason': '正文明确提及',
}
MESSAGE = {'id': 'm1', 'title': '冷板', 'body': '冷板需要耐压测试。'}
VALID = {
    'decision': 'create', 'object_ref': 'new:cold-plate', 'name': '冷板',
    'one_liner': '液冷换热部件', 'scope_hint': '冷板本体', 'reason': '正文支持新对象',
}


def result(payload, error=None):
    return ModelResult(deepcopy(payload), 'fake', 'fixture', '{}', 0, error=error,
                       params={'stage': 'worker'})


class SequenceModel:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.projections = []
        self.evidence = []
        self.reader_modes = []

    def review_cw(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        tools = args[3]
        self.projections.append(tools.context())
        self.reader_modes.append(tools.db.one('PRAGMA query_only')[0])
        self.evidence.append(tools.invoke('get_cw_ticket_evidence', {'ticket_id': 'cw-1'}))
        return self.responses.pop(0)


class DualCwReviewStepsTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Database(Path(folder.name) / 'cw.sqlite')
        self.addCleanup(self.db.close)
        self.claim = self.prepare(self.db)

    def prepare(self, db):
        db.conn.execute('INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)',
                        ('m1', 'news', 'article', MESSAGE['title'], MESSAGE['body'],
                         json.dumps(MESSAGE), 'hash', 'pending', 1, now()))
        db.conn.commit()
        self.store = DualTicketStore(db)
        self.store.enqueue(TicketContext.from_mapping(CLAIM), request=REQUEST)
        route_claim = self.store.claim('cw-1', CW_ROUTER_QUEUE)
        route = run_inline(route_cw_research(db, route_claim, REQUEST, MESSAGE,
                                             ModelAdapter('fake'), candidates=[]))
        self.assertTrue(self.store.finish_route('cw-1', route_claim['claim_token'], route))
        return self.store.claim('cw-1', CW_WORKER_QUEUE)

    def run_cw(self, model):
        return run_inline(dual_review.cw_review_steps(self.db, model, self.claim, MESSAGE))

    def worker_runs(self):
        return [dict(row) for row in self.db.all(
            "SELECT * FROM model_runs WHERE role='dual-cw-worker:cw-1' ORDER BY rowid")]

    def assert_no_provisional_or_catalog_write(self):
        self.assertEqual(self.store.get('cw-1')['state'], 'RUNNING_CW')
        self.assertIsNone(self.store.get('cw-1')['result'])
        for table in ('tags', 'object_nodes', 'object_edges', 'message_tag_paths',
                      'message_tags', 'handoffs', 'handoff_delivery'):
            self.assertEqual(self.db.one(f'SELECT count(*) FROM {table}')[0], 0, table)

    def test_valid_four_argument_stub_returns_finishable_envelope(self):
        class FourArgumentModel:
            def review_cw(self, ticket, request, message, tools):
                return result(VALID)

        envelope = self.run_cw(FourArgumentModel())
        self.assertEqual(envelope['cw_output'], VALID)
        self.assertNotIn('provisional_snapshot', envelope)
        self.assertEqual(envelope['catalog_context']['object_index'], [])
        self.assertEqual(envelope['catalog_context']['allowed_root_ids'], [])
        self.assertEqual(envelope['model_run_id'], self.worker_runs()[0]['id'])
        self.assertEqual(envelope['route_model_run_id'], self.claim['route']['model_run_id'])
        self.assertTrue(self.store.finish_cw('cw-1', self.claim['claim_token'], envelope))
        self.assertEqual(self.store.get('cw-1')['state'], 'PROVISIONAL_SNAPSHOT')

    def test_empty_reason_gets_one_revision_with_feedback_and_run_audits(self):
        first = result({**VALID, 'reason': ''})
        model = SequenceModel(first, result(VALID))
        envelope = self.run_cw(model)
        self.assertEqual(envelope['cw_output'], VALID)
        self.assertEqual(len(model.calls[0][0]), 4)
        self.assertEqual(model.calls[0][1], {})
        self.assertIs(model.calls[1][1]['previous_result'], first)
        self.assertIn('/reason', model.calls[1][1]['validation_feedback'])
        runs = self.worker_runs()
        self.assertEqual(len(runs), 2)
        repair = json.loads(runs[1]['response_json'])['repair']
        self.assertEqual(repair['original_model_run_id'], runs[0]['id'])
        self.assertEqual(repair['attempt'], 1)
        self.assertEqual(repair['validation_feedback'], model.calls[1][1]['validation_feedback'])
        audits = self.db.all("SELECT * FROM query_audit WHERE operation='get_cw_ticket_evidence'")
        self.assertEqual(len(audits), 2)

    def test_empty_edge_reason_patch_preserves_placement_and_audit(self):
        first = {**VALID, 'placement': {'parent_ids': ['root']}, 'edge_reviews': [{
            'child_id': 'target', 'parent_id': 'root', 'relation_type': 'scope_inclusion',
            'fully_covered': True, 'exclusion_conflict': False, 'reason': ''}]}
        model = SequenceModel(result(first), result({'patches': [{
            'path': '/edge_reviews/0/reason', 'value': 'The complete parent scope covers the child.'}]}))

        envelope = self.run_cw(model)

        self.assertEqual(set(model.calls[1][1]['validation_feedback']), {'/edge_reviews/0/reason'})
        output = envelope['cw_output']
        self.assertEqual(output['placement'], first['placement'])
        self.assertEqual(output['reason'], VALID['reason'])
        self.assertEqual(output['edge_reviews'][0]['parent_id'], 'root')
        self.assertEqual(model.projections[0], model.projections[1])
        audit = json.loads(self.worker_runs()[1]['response_json'])['repair']
        self.assertEqual(audit['fields'], ['/edge_reviews/0/reason'])

    def test_empty_top_reason_patch_preserves_all_definition_fields(self):
        model = SequenceModel(result({**VALID, 'reason': None}), result({'patches': [{
            'path': '/reason', 'value': VALID['reason']}]}))

        envelope = self.run_cw(model)

        self.assertEqual(envelope['cw_output'], VALID)
        self.assertIn('null', model.calls[1][1]['validation_feedback']['/reason'])

    def test_invalid_used_root_id_gets_precise_feedback_and_empty_list_repairs(self):
        self.db.conn.execute(
            "INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
            "VALUES ('冷却系统','object','冷却设施','冷却系统范围','fixture',?)", (now(),))
        ensure_object(self.db.conn, '冷却系统')
        self.db.conn.commit()
        malformed = {**VALID, 'used_root_ids': ['not-a-root']}
        repaired = {**VALID, 'used_root_ids': []}
        model = SequenceModel(result(malformed), result(repaired))

        envelope = self.run_cw(model)

        self.assertEqual(envelope['cw_output'], repaired)
        self.assertEqual(len(model.calls), 2)
        feedback = model.calls[1][1]['validation_feedback']
        self.assertEqual(set(feedback), {'/used_root_ids'})
        for detail in ('not-a-root', 'allowed_root_ids', '[]'):
            self.assertIn(detail, feedback['/used_root_ids'])
        self.assertEqual(model.projections[0]['allowed_root_ids'], [
            next(row['id'] for row in model.projections[0]['object_index'] if row['name'] == '冷却系统')
        ])

    def test_nested_create_is_explicitly_repaired_into_flat_fields(self):
        malformed = {'decision': 'create', 'reason': '正文支持新对象', 'create': VALID}
        model = SequenceModel(result(malformed), result(VALID))
        envelope = self.run_cw(model)
        self.assertEqual(envelope['cw_output'], VALID)
        self.assertIn('/create', model.calls[1][1]['validation_feedback'])
        self.assertIn('/name', model.calls[1][1]['validation_feedback'])
        self.assertNotIn('create', envelope['cw_output'])

    def test_revision_cannot_erase_an_unresolved_edge_candidate(self):
        candidate = {'child_id': 'target', 'parent_id': 'root', 'reason': 'Review the parent scope.'}
        model = SequenceModel(result({**VALID, 'edge_candidates': [candidate]}), result(VALID))

        with self.assertRaises(DualWorkerContractError) as raised:
            self.run_cw(model)

        self.assertIn('/edge_candidates', raised.exception.feedback)
        self.assertEqual(len(model.calls), 2)
        self.assert_no_provisional_or_catalog_write()

    def test_explicit_request_edge_requires_a_disposition_in_production_review(self):
        self.claim['request'] = {'operation': 'add_parent', 'object_ref': 'obj-child', 'parent_ref': 'root'}
        payload = {'decision': 'reuse', 'object_id': 'obj-child', 'reason': 'Reuse the existing child.'}
        model = SequenceModel(result(payload), result(payload))

        with self.assertRaises(DualWorkerContractError) as raised:
            self.run_cw(model)

        self.assertIn('/edge_candidates', raised.exception.feedback)
        self.assertEqual(len(model.calls), 2)

    def test_resolved_revision_persists_its_canonical_edge_candidates(self):
        candidate = {'child_id': 'target', 'parent_id': 'root', 'reason': 'Review the parent scope.'}
        check = {**candidate, 'coverage_acknowledged': True, 'edge_built': False,
                 'contradiction_check': {'scope_supported': True, 'relation_supported': False,
                                         'exclusion_conflict': False, 'result': 'no_edge'}}
        model = SequenceModel(result({**VALID, 'edge_candidates': [candidate]}),
                              result({**VALID, 'edge_checks': [check]}))

        envelope = self.run_cw(model)

        self.assertEqual(envelope['edge_candidates'], [{'child_id': 'new:cold-plate', 'parent_id': 'root'}])
        self.assertEqual(envelope['cw_output']['edge_checks'], [check])
        self.assertTrue(self.store.finish_cw('cw-1', self.claim['claim_token'], envelope))
        self.assertEqual(self.store.get('cw-1')['result']['edge_candidates'], envelope['edge_candidates'])

    def test_revision_can_correct_target_identity_without_a_stale_candidate(self):
        self.db.conn.execute(
            "INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
            "VALUES ('冷却部件','object','冷却回路的部件','冷却回路部件范围','fixture',?)", (now(),))
        correct_id = ensure_object(self.db.conn, '冷却部件')
        self.db.conn.commit()
        first = {'decision': 'reuse', 'object_ref': REQUEST['object_ref'], 'object_id': 'obj-wrong',
                 'reason': '', 'placement': {'parent_ids': ['root']},
                 'edge_reviews': [{'child_id': 'target', 'parent_id': 'root',
                                    'relation_type': 'scope_inclusion', 'fully_covered': True,
                                    'exclusion_conflict': False, 'reason': 'The proposed parent covers the target.'}]}
        check = {'child_id': 'target', 'parent_id': 'root', 'coverage_acknowledged': True,
                 'edge_built': False, 'reason': 'No permanent relationship.',
                 'contradiction_check': {'scope_supported': True, 'relation_supported': False,
                                         'exclusion_conflict': False, 'result': 'no_edge'}}
        second = {'decision': 'reuse', 'object_ref': REQUEST['object_ref'], 'object_id': correct_id,
                  'reason': 'Use the correct formal object.', 'edge_checks': [check]}
        model = SequenceModel(result(first), result(second))

        envelope = self.run_cw(model)

        self.assertEqual(envelope['cw_output']['object_id'], correct_id)
        self.assertEqual(envelope['edge_candidates'], [{'child_id': REQUEST['object_ref'], 'parent_id': 'root'}])

    def test_compact_edge_reason_patch_keeps_one_canonical_persisted_verdict(self):
        self.db.conn.execute(
            "INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
            "VALUES ('液冷部件','object','液冷回路的部件','仅回路部件，排除机房设施','fixture',?)", (now(),))
        parent = ensure_object(self.db.conn, '液冷部件')
        self.db.conn.commit()
        decision = {'child_id': 'target', 'parent_id': parent, 'action': 'add',
                    'relation': 'scope_inclusion', 'reason': ''}
        first = {**VALID, 'edge_decisions': [decision]}
        first.pop('object_ref')
        reason = '父级包含液冷回路内换热部件且排除机房设施，冷板是回路部件。'
        model = SequenceModel(result(first), result({'patches': [{'path': '/edge_decisions/0/reason',
                                                                 'value': reason}]}))
        envelope = self.run_cw(model)
        self.assertEqual(set(model.calls[1][1]['validation_feedback']), {'/edge_decisions/0/reason'})
        self.assertEqual(envelope['cw_output'], {**VALID, 'edge_decisions': [
            {**decision, 'child_id': REQUEST['object_ref'], 'reason': reason}]})
        self.assertTrue(self.store.finish_cw('cw-1', self.claim['claim_token'], envelope))
        self.assertEqual(self.store.get('cw-1')['result']['cw_output'], envelope['cw_output'])

    def test_create_reference_mismatch_is_repaired_once(self):
        model = SequenceModel(result({**VALID, 'object_ref': 'new:other'}), result(VALID))
        envelope = self.run_cw(model)
        self.assertEqual(envelope['cw_output']['object_ref'], REQUEST['object_ref'])
        self.assertIn('/object_ref', model.calls[1][1]['validation_feedback'])

    def test_second_invalid_result_fails_before_provisional_and_records_both_runs(self):
        model = SequenceModel(result({**VALID, 'reason': ''}), result({**VALID, 'reason': ''}))
        with self.assertRaises(DualWorkerContractError) as raised:
            self.run_cw(model)
        self.assertIn('/reason', raised.exception.feedback)
        self.assertEqual(len(model.calls), 2)
        self.assertEqual(len(self.worker_runs()), 2)
        self.assert_no_provisional_or_catalog_write()

    def test_external_citation_field_stays_invalid_and_never_persists(self):
        malformed = {**VALID, 'external_citations': []}
        model = SequenceModel(result(malformed), result(malformed))
        with self.assertRaises(DualWorkerContractError) as raised:
            self.run_cw(model)
        self.assertIn('/external_citations', raised.exception.feedback)
        self.assertEqual(len(self.worker_runs()), 2)
        self.assert_no_provisional_or_catalog_write()

    def test_transport_error_is_recorded_without_revision(self):
        model = SequenceModel(result(None, error='transport failed'))
        with self.assertRaisesRegex(ValueError, 'transport failed'):
            self.run_cw(model)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(len(self.worker_runs()), 1)
        self.assert_no_provisional_or_catalog_write()

    def test_json_parse_error_gets_one_revision_and_preserves_raw_response(self):
        raw_text = '{"decision":"create"} trailing fixture text'
        raw = {'choices': [{'message': {'role': 'assistant', 'content': raw_text}}]}
        malformed = ModelResult(None, 'live', 'fixture', '{}', 0,
                                error='invalid model JSON: Extra data: line 1 column 23 (char 22)',
                                raw=raw, conversation={'messages': []})
        model = SequenceModel(malformed, result(VALID))

        envelope = self.run_cw(model)

        self.assertEqual(envelope['cw_output'], VALID)
        self.assertEqual(len(model.calls), 2)
        self.assertIs(model.calls[1][1]['previous_result'], malformed)
        self.assertIn('Extra data', model.calls[1][1]['validation_feedback'][''])
        runs = self.worker_runs()
        self.assertEqual(len(runs), 2)
        first_response = json.loads(runs[0]['response_json'])
        self.assertEqual(first_response['raw'], raw)
        self.assertEqual(first_response['result_error'], malformed.error)
        repair = json.loads(runs[1]['response_json'])['repair']
        self.assertEqual(repair['original_model_run_id'], runs[0]['id'])
        self.assertEqual(repair['attempt'], 1)
        self.assertIn('Extra data', repair['validation_feedback'][''])

    def assert_frozen_revision(self, journal):
        self.db.conn.execute(f'PRAGMA journal_mode={journal}')
        self.db.conn.execute("INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
                             "VALUES ('Existing','object','definition','排除耐压测试','fixture',?)", (now(),))
        ensure_object(self.db.conn, 'Existing')
        self.db.conn.commit()
        model = SequenceModel(result({**VALID, 'reason': ''}), result(VALID))
        steps = dual_review.cw_review_steps(self.db, model, self.claim, MESSAGE)
        self.addCleanup(steps.close)
        first = next(steps)()
        second_call = steps.send(first)
        self.assertFalse(self.db.conn.in_transaction)
        self.db.conn.execute("INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at) "
                             "VALUES ('Other','object','definition','scope','fixture',?)", (now(),))
        ensure_object(self.db.conn, 'Other')
        self.db.conn.execute("UPDATE tags SET scope_hint='排除冷板' WHERE name='Existing'")
        self.db.conn.execute("UPDATE messages SET body=body || ' 主库新增文本' WHERE id='m1'")
        self.db.conn.commit()
        second = second_call()
        with self.assertRaises(StopIteration) as finished:
            steps.send(second)
        envelope = finished.exception.value
        self.assertEqual(envelope['cw_output'], VALID)
        self.assertEqual(model.projections[0], model.projections[1])
        self.assertEqual(envelope['catalog_context'], model.projections[0])
        self.assertEqual(envelope['catalog_snapshot_id'], self.claim['catalog_snapshot_id'])
        self.assertEqual(envelope['catalog_fingerprint'], self.claim['catalog_fingerprint'])
        self.assertEqual(model.projections[0]['object_index'][0]['scope_hint'], '排除耐压测试')
        self.assertEqual(len(model.projections[1]['object_index']), 1)
        self.assertEqual(model.evidence[0], model.evidence[1])
        self.assertEqual(model.evidence[1]['message']['body'], MESSAGE['body'])
        self.assertEqual(model.reader_modes, [1, 1])
        first_reader, second_reader = [call[0][3].db for call in model.calls]
        self.assertIsNot(first_reader.conn, second_reader.conn)
        self.assertEqual(first_reader.path, second_reader.path)
        self.assertNotEqual(Path(first_reader.path), Path(self.db.path))
        self.assertFalse(Path(first_reader.path).parent.exists())
        self.assertEqual(len(model.calls), 2)
        runs = self.worker_runs()
        self.assertEqual(envelope['model_run_ids'], [row['id'] for row in runs])
        self.assertEqual(json.loads(runs[1]['response_json'])['repair']['original_model_run_id'], runs[0]['id'])
        audits = self.db.all("SELECT output_json FROM query_audit WHERE operation='get_cw_ticket_evidence'")
        self.assertEqual([json.loads(row['output_json']) for row in audits], model.evidence)
        self.assertIsNone(self.store.get('cw-1')['result'])

    def test_catalog_drift_keeps_the_same_snapshot_for_revision(self):
        self.assert_frozen_revision('DELETE')

    def test_wal_database_supports_the_same_frozen_repair(self):
        self.assert_frozen_revision('WAL')

    def test_claim_copies_once_and_allows_live_writes_during_model_calls(self):
        for journal in ('DELETE', 'WAL'):
            with self.subTest(journal=journal):
                self.db.conn.execute(f'PRAGMA journal_mode={journal}')
                entered, release = Event(), Event()

                class PausedModel(SequenceModel):
                    def review_cw(self, *args, **kwargs):
                        response = super().review_cw(*args, **kwargs)
                        if len(self.calls) == 1:
                            entered.set()
                            if not release.wait(5):
                                raise AssertionError('test did not release the paused model')
                        return response

                model = PausedModel(result({**VALID, 'reason': ''}), result(VALID))
                steps = dual_review.cw_review_steps(self.db, model, self.claim, MESSAGE)
                self.addCleanup(steps.close)
                copy_snapshot = dual_review._copy_cw_snapshot
                with patch.object(dual_review, '_copy_cw_snapshot', wraps=copy_snapshot) as copy:
                    first_call = next(steps)
                    with ThreadPoolExecutor(max_workers=1) as first_pool:
                        future = first_pool.submit(first_call)
                        try:
                            self.assertTrue(entered.wait(5))
                            self.assertFalse(self.db.conn.in_transaction)
                            with closing(sqlite3.connect(self.db.path, timeout=0.1)) as writer:
                                writer.execute("UPDATE messages SET body=body || ' changed' WHERE id='m1'")
                                writer.commit()
                        finally:
                            release.set()
                        first = future.result(timeout=5)
                    second_call = steps.send(first)
                    with ThreadPoolExecutor(max_workers=1) as second_pool:
                        second = second_pool.submit(second_call).result(timeout=5)
                    with self.assertRaises(StopIteration) as finished:
                        steps.send(second)
                    self.assertEqual(copy.call_count, 1)
                self.assertEqual(model.projections[0], model.projections[1])
                self.assertEqual(model.evidence[0], model.evidence[1])
                self.assertEqual(len(finished.exception.value['model_run_ids']), 2)
                self.assertFalse(Path(model.calls[0][0][3].db.path).parent.exists())

    def test_snapshot_connections_close_before_model_dispatch(self):
        opened = []
        connect = sqlite3.connect

        def track(*args, **kwargs):
            connection = connect(*args, **kwargs)
            opened.append(connection)
            return connection

        steps = dual_review.cw_review_steps(self.db, SequenceModel(result(VALID)), self.claim, MESSAGE)
        self.addCleanup(steps.close)
        with patch.object(dual_review.sqlite3, 'connect', side_effect=track):
            next(steps)
        self.assertEqual(len(opened), 2)
        for connection in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                connection.execute('SELECT 1')

    def test_snapshot_directory_is_removed_on_model_exception(self):
        model = SequenceModel()
        with self.assertRaises(IndexError):
            self.run_cw(model)
        self.assertFalse(Path(model.calls[0][0][3].db.path).parent.exists())

    def test_snapshot_directory_is_removed_when_revision_generator_is_closed(self):
        model = SequenceModel(result({**VALID, 'reason': ''}), result(VALID))
        steps = dual_review.cw_review_steps(self.db, model, self.claim, MESSAGE)
        first = next(steps)()
        steps.send(first)
        directory = Path(model.calls[0][0][3].db.path).parent
        self.assertTrue(directory.exists())
        steps.close()
        self.assertFalse(directory.exists())

    def test_non_evidence_revision_explicitly_requires_complete_cw_decision(self):
        adapter = ModelAdapter('live', model='fixture')
        reader = dual_review.CWReadTools(self.db, current_ticket_id='cw-1', audit=lambda *_: None)
        previous = result({**VALID, 'used_root_ids': ['invalid']})
        with patch.object(adapter, 'request', return_value=result(VALID)) as request:
            adapter.review_cw(CLAIM, REQUEST, MESSAGE, reader, previous_result=previous,
                              validation_feedback={'/used_root_ids': 'Choose a frozen root.'})
        context = request.call_args.args[1]
        self.assertEqual(context.get('repair_kind'), 'rewrite')
        self.assertIn('完整', context['revision_instructions'])
        self.assertNotIn('allowed_paths', context)

    def test_model_adapter_receives_feedback_and_retains_cw_only_tools(self):
        adapter = ModelAdapter('live', model='fixture')
        reader = dual_review.CWReadTools(self.db, current_ticket_id='cw-1', audit=lambda *_: None)
        previous = result({**VALID, 'reason': ''})
        feedback = {'/reason': 'Expected non-empty text.'}
        with patch.object(adapter, 'request', return_value=result(VALID)) as request:
            adapter.review_cw(CLAIM, REQUEST, MESSAGE, reader, previous_result=previous,
                              validation_feedback=feedback)
        context = request.call_args.args[1]
        self.assertEqual(context['validation_feedback'], feedback)
        self.assertEqual(context['allowed_paths'], ['/reason'])
        self.assertEqual(context['draft'], previous.payload)
        self.assertEqual(context['repair_kind'], 'fields')
        self.assertIs(request.call_args.kwargs['previous_result'], previous)
        self.assertTrue(request.call_args.kwargs['allow_continuation_tools'])
        self.assertEqual([tool['function']['name'] for tool in request.call_args.kwargs['tools']],
                         ['get_parent_aw_detail', 'get_cw_ticket_evidence', 'get_cw_related_message_chain'])
        self.assertEqual(context['request'], REQUEST)

    def test_prompt_has_flat_create_example_and_nonempty_reason_guidance(self):
        prompt = cw_prompt()
        self.assertIn('validation_feedback', prompt)
        self.assertIn('必填字符串必须非空', prompt)
        self.assertIn('"decision":"create","name":', prompt)
        self.assertIn('`create` 不是顶层字段', prompt)
        self.assertIn('catalog_context.allowed_root_ids', prompt)
        self.assertIn('本轮没有核验、比较或排除目录根时必须输出 []', prompt)


if __name__ == '__main__':
    unittest.main()
