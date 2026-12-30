"""Compact AW wire through the durable production entry."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_review import aw_review_steps
from demo_superagent1.flow.dual_worker import (DualWorkerContractError, build_aw_article_context,
                                               catalog_request_fingerprint, validate_aw_output, validate_cw_output)
from demo_superagent1.model import ModelResult
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import load_paths

from .test_dual_pipeline_integration import TypedPipelineModel
from .test_dual_aw_validation_repair import AW_TICKET, MESSAGE, _drive, _result, _SequenceModel


class CompactAwArticleAssessmentTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(directory / 'source.sqlite')
        self.addCleanup(self.db.close)
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES('Known object','object','[]','Definition','Scope',"
                         "'active','fixture','now',NULL)")
            conn.execute("INSERT INTO tags VALUES('Other object','object','[]','Definition','Scope',"
                         "'active','fixture','now',NULL)")
            self.object_id = ensure_object(conn, 'Known object')
            self.terminal_id = ensure_object(conn, 'Other object')
        self.message = {'id': 'compact-message', 'title': 'Known object',
                        'body': 'Known object is discussed. New prefix is explicitly named.'}

    def review(self, payload, *, has_other_object=False, unresolved_prefix=False):
        class CompactModel(TypedPipelineModel):
            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                self.assert_no_saved_path(message['id'])
                self.aw_calls.append(ticket_context.ticket_id)
                return ModelResult(payload, 'fake', 'fixture', 'aw prompt', 0)

            def review_cw(self, ticket, request, message, catalog_context, previous_result=None, **kwargs):
                output = {'decision': 'create', 'object_ref': request['object_ref'], 'name': request['name'],
                          'one_liner': 'A source object.', 'scope_hint': 'Only the named prefix.',
                          'reason': 'Frozen CW evidence resolves the prefix.'}
                return ModelResult(output, 'fake', 'fixture', 'cw prompt', 0)

        model = CompactModel(self.db, self.object_id)
        if has_other_object:
            self.message['body'] += ' Other object is not.'
            model.path['nodes'].append({'object_id': self.terminal_id, 'name': 'Other object',
                                        'quote': 'Other object'})
        if unresolved_prefix:
            model.path['nodes'].insert(0, {'name': 'New prefix', 'quote': 'New prefix', 'scope_hint': 'Named prefix.'})
        enqueue(self.db, self.message)
        report = run_pipeline(self.db, model, lambda payload: {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=0.001)

        row = self.db.one("""SELECT ticket_id,state,path_id,result_json FROM dual_tickets
            WHERE ticket_type='TAGGER_AW' AND COALESCE(json_extract(request_json, '$.path.nodes[0].name'),
                json_extract(request_json, '$.checkpoint.path.nodes[0].name'))=?""",
                          ('New prefix' if unresolved_prefix else 'Known object',))
        self.assertIsNotNone(row, report)
        self.assertEqual(row['state'], 'COMMITTED', (report, dict(row)))
        self.assertEqual(model.aw_calls.count(row['ticket_id']), 1, model.aw_calls)
        recorded, = self.db.all('SELECT response_json FROM model_runs WHERE role = ?',
                                ('dual-aw:' + row['ticket_id'],))
        self.assertEqual(json.loads(recorded['response_json'])['payload'], payload)
        self.frozen_path_id = row['path_id']
        return json.loads(row['result_json'])['aw_output']

    def test_production_accepts_one_article_verdict_and_keeps_its_evidence(self):
        assessment = {'applicability': 'applies', 'reason': 'Explicit coverage.', 'quote': 'Known object'}
        persisted = self.review({'article_assessment': assessment})
        self.assertEqual(persisted, {'decision': 'approve', 'message_assessments': [
            {'message_id': self.message['id'], **assessment}]})
        self.assertEqual([[self.object_id]], [[node['object_id'] for node in path['nodes']]
                                              for path in load_paths(self.db, self.message['id'])])

    def test_terminal_rejection_binds_edits_and_preserves_the_supported_prefix(self):
        assessment = {'applicability': 'does_not_apply', 'reason': 'Not an independent finding.',
                      'quote': 'Other object is not.'}
        adjustment = {'paths': [[0]], 'quote': 'Known object', 'reason': 'Keep the supported prefix.'}
        prefix = {'position': 0, 'action': 'reuse', 'object_id': self.object_id}

        persisted = self.review({'article_assessment': assessment, 'path_review': [prefix],
                                 'path_adjustments': [adjustment]}, has_other_object=True)

        self.assertEqual(persisted['message_assessments'], [{'message_id': self.message['id'], **assessment}])
        self.assertEqual(persisted['path_review'], [{'path_id': self.frozen_path_id, **prefix}])
        self.assertEqual(persisted['path_adjustments'], [
            {'path_id': self.frozen_path_id, 'source': self.message['id'], **adjustment}])
        self.assertEqual([[self.object_id]], [[node['object_id'] for node in path['nodes']]
                                              for path in load_paths(self.db, self.message['id'])])

    def test_whole_rejection_does_not_keep_paths(self):
        assessment = {'applicability': 'reject', 'reason': 'The whole path is inapplicable.',
                      'quote': 'Other object is not.'}

        persisted = self.review({'article_assessment': assessment}, has_other_object=True)

        self.assertEqual(persisted, {'decision': 'reject', 'message_assessments': [
            {**assessment, 'message_id': self.message['id'], 'applicability': 'does_not_apply'}]})
        self.assertEqual(load_paths(self.db, self.message['id']), [])

    def test_whole_rejection_does_not_require_rejudging_provisional_prefix(self):
        assessment = {'applicability': 'reject', 'reason': 'No path should be assigned.'}
        self.review({'article_assessment': assessment}, unresolved_prefix=True)

        self.assertEqual(load_paths(self.db, self.message['id']), [])
        self.assertIsNone(self.db.one("SELECT name FROM tags WHERE name='New prefix'"))

    def test_production_uses_frozen_cw_create_without_repeating_prefix_in_model_wire(self):
        assessment = {'applicability': 'applies', 'reason': 'The original terminal is supported.',
                      'quote': 'Known object is discussed.'}
        persisted = self.review({'article_assessment': assessment}, unresolved_prefix=True)

        self.assertEqual(persisted['path_review'][0]['quote'], 'New prefix')
        self.assertEqual(persisted['path_review'][0]['reason'], 'Frozen CW evidence resolves the prefix.')
        self.assertEqual([['New prefix', 'Known object']], [[node['name'] for node in path['nodes']]
                                                          for path in load_paths(self.db, self.message['id'])])


class AwArticleAssessmentWireTests(unittest.TestCase):
    assessment = {'applicability': 'applies', 'reason': '正文讨论冷板。', 'quote': '冷板'}

    def validate(self, payload):
        return validate_aw_output(payload, AW_TICKET, message=MESSAGE)

    def test_atomic_catalog_request_uses_frozen_identifiers(self):
        request = {'operation': 'create', 'object_ref': 'new:cooling', 'name': '冷板',
                   'quote': '冷板', 'reason': '原文有依据且目录未收录。'}
        result = self.validate({'article_assessment': self.assessment, 'catalog_requests': [request]})
        self.assertEqual(result['catalog_requests'], [
            {**request, 'message_id': 'm-repair', 'source': 'm-repair', 'path_id': 'p-repair'}])
        self.assertNotIn('source', request)

    def test_explicit_wrong_scope_fails_even_when_other_ids_are_implied(self):
        request = {'operation': 'create', 'object_ref': 'new:cooling', 'name': '冷板',
                   'quote': '冷板', 'reason': '正文有依据。', 'message_id': 'foreign-message'}
        with self.assertRaises(DualWorkerContractError) as failure:
            self.validate({'article_assessment': self.assessment, 'catalog_requests': [request],
                           'path_review': [{'position': 0, 'action': 'reject', 'path_id': 'foreign-path',
                                            'source': 'foreign-message', 'quote': '冷板', 'reason': '不适用。'}]})
        self.assertEqual(set(failure.exception.feedback), {
            '/path_review/0/path_id', '/path_review/0/source', '/catalog_requests/0/message_id'})

    def test_mixed_protocol_fails_closed(self):
        with self.assertRaises(DualWorkerContractError) as failure:
            self.validate({'article_assessment': self.assessment, 'decision': 'approve'})
        self.assertIn('/article_assessment', failure.exception.feedback)

    def test_compact_whole_rejection_does_not_request_new_catalog_work(self):
        request = {'operation': 'create', 'object_ref': 'new:cooling', 'name': '冷板',
                   'quote': '冷板', 'reason': '另行收录。'}
        with self.assertRaises(DualWorkerContractError) as failure:
            self.validate({'article_assessment': {**self.assessment, 'applicability': 'reject'},
                           'catalog_requests': [request]})
        self.assertIn('/catalog_requests', failure.exception.feedback)

    def test_old_explicit_whole_rejection_cannot_approve_the_same_terminal(self):
        with self.assertRaises(DualWorkerContractError) as failure:
            self.validate({'decision': 'reject', 'message_assessments': [
                {**self.assessment, 'message_id': 'm-repair'}]})
        self.assertIn('/message_assessments/0/applicability', failure.exception.feedback)

    def test_evidence_patch_receives_original_compact_wire_pointer(self):
        draft = {'article_assessment': {**self.assessment, 'reason': ''}}
        pointer = '/article_assessment/reason'
        model = _SequenceModel(_result(draft), _result(
            {'patches': [{'path': pointer, 'value': self.assessment['reason']}]}))
        records = []
        steps = aw_review_steps(model, AW_TICKET, MESSAGE, {}, None,
                                record_result=lambda result, repair=None: records.append(repair) or str(len(records)),
                                reserve_call=lambda: None)
        output, model_runs = _drive(steps)
        repair_context = model.calls[1][2]
        self.assertEqual(repair_context['allowed_paths'], [pointer])
        self.assertEqual(repair_context['draft'], draft)
        self.assertEqual(repair_context['repair_kind'], 'fields')
        self.assertEqual(output['message_assessments'], [{**self.assessment, 'message_id': 'm-repair'}])
        self.assertEqual(model_runs, ['1', '2'])

    def provisional_context(self, *, sibling=False):
        path = {'path_id': AW_TICKET['path_id'], 'nodes': [
            {'name': '冷板', 'object_ref': 'new:cooling', 'quote': '冷板'},
            {'name': '耐压测试', 'object_id': 'obj-terminal', 'quote': '耐压测试'},
        ]}

        def row(ref, cw_output):
            request = {'operation': 'create', 'object_ref': ref, 'path_id': AW_TICKET['path_id'],
                       'name': '冷板', 'message_id': MESSAGE['id'], 'source': MESSAGE['id'],
                       'quote': '冷板', 'reason': '单独描述冷板。'}
            return {'ticket_id': f'cw-{ref}', 'ticket_type': 'AW_CHILD_CW',
                    'parent_ticket_id': AW_TICKET['ticket_id'], 'state': 'PROVISIONAL_SNAPSHOT',
                    'message_id': MESSAGE['id'], 'path_id': AW_TICKET['path_id'], 'request': request,
                    'request_fingerprint': catalog_request_fingerprint(request),
                    'result': {'cw_output': {**cw_output, 'object_ref': ref}}}

        create = {'decision': 'create', 'name': '冷板', 'scope_hint': '仅指冷板',
                  'one_liner': '设备部件。', 'aliases': [], 'reason': '目录没有正式对象。'}
        if sibling:
            dependencies = [row('new:other', create), row('new:cooling', {
                'decision': 'reuse_provisional', 'target_ref': 'new:other', 'reason': '同一个冷板。'})]
        else:
            dependencies = [row('new:cooling', create)]
        return build_aw_article_context(path, dependencies)

    def formal_reuse_context(self):
        context = self.provisional_context()
        dep, = context['provisional_catalog_snapshot']['dependencies']
        dep['cw_output'] = {'decision': 'reuse', 'object_ref': 'new:cooling', 'object_id': 'obj-prefix',
                            'reason': '冷板已经登记。', 'edge_decisions': [], 'used_root_ids': []}
        return context

    def test_cw_resolved_prefix_is_bound_without_a_second_catalog_judgment(self):
        context = self.formal_reuse_context()
        for rows in ([], [{'position': 0, 'action': 'new', 'ref': 'new:cooling'}],
                     [{'position': 0, 'action': 'reuse', 'object_id': 'obj-prefix'}]):
            with self.subTest(rows=rows):
                result = validate_aw_output({'article_assessment': self.assessment, 'path_review': rows},
                                            AW_TICKET, message=MESSAGE, article_context=context)
                self.assertEqual(result['path_review'], [{'action': 'reuse', 'position': 0,
                    'object_id': 'obj-prefix', 'reason': '冷板已经登记。', 'path_id': AW_TICKET['path_id']}])

    def test_exact_reuse_evidence_is_checked_not_treated_as_replacement(self):
        context = self.formal_reuse_context()
        prefix = {'position': 0, 'action': 'reuse', 'object_id': 'obj-prefix', 'quote': '冷板',
                  'reason': '原文明确提到冷板。'}
        for formal in (False, True):
            if formal:
                context['path']['nodes'][0].update(object_id='obj-prefix', object_ref='obj-prefix')
            def validate(row):
                return validate_aw_output({'article_assessment': self.assessment, 'path_review': [row]},
                                          AW_TICKET, message=MESSAGE, article_context=context)
            result = validate(prefix)
            self.assertEqual(result['path_review'][0]['reason'], prefix['reason'])
            self.assertNotIn('quote', result['path_review'][0])
            self.assertEqual(prefix['quote'], '冷板')
            for override in ({'source': 'wrong'}, {'quote': '耐压测试'}, {'quote': '伪造'}, {'reason': ''}):
                with self.assertRaises(DualWorkerContractError):
                    validate({**prefix, **override})

    def test_frozen_reuse_needs_unique_exact_source_and_never_overrides_rejection(self):
        for override in ({'state': 'FAILED'}, {'path_id': 'other'}, {'request_fingerprint': 'stale'},
                         {'parent_ticket_id': 'foreign'}, {'message_id': 'other'}, {'cw_output': {}}, {}):
            context = self.formal_reuse_context()
            deps = context['provisional_catalog_snapshot']['dependencies']
            deps[0].update(override)
            if not override:
                deps.append(deps[0])
            with self.assertRaises(DualWorkerContractError):
                validate_aw_output({'article_assessment': self.assessment}, AW_TICKET,
                                   message=MESSAGE, article_context=context)
        row = {'position': 0, 'action': 'reject', 'reason': '仅背景', 'quote': '冷板'}
        result = validate_aw_output({'article_assessment': self.assessment, 'path_review': [row]},
                                    AW_TICKET, message=MESSAGE, article_context=self.formal_reuse_context())
        self.assertEqual(result['path_review'][0]['action'], 'reject')

    def test_cw_must_resolve_duplicate_create_while_its_revision_is_available(self):
        prior = [{'object_ref': 'new:earlier', 'name': 'Cold plate'}]
        request = {'operation': 'create', 'object_ref': 'new:later'}
        candidate = {'decision': 'create', 'name': 'cold PLATE', 'scope_hint': '器件',
                     'one_liner': '冷板', 'reason': '正文支持', 'edge_decisions': []}
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(candidate, request=request, provisional_creates=prior)
        self.assertIn('new:earlier', failure.exception.feedback['/name'])
        corrected = {'decision': 'reuse_provisional', 'target_ref': 'new:earlier', 'reason': '同一器件'}
        self.assertEqual(validate_cw_output(corrected, request=request, provisional_creates=prior)['decision'],
                         'reuse_provisional')
        distinct = validate_cw_output({**candidate, 'name': 'Cold plate test'}, request=request,
                                      provisional_creates=prior)
        self.assertEqual(distinct['decision'], 'create')

    def test_sibling_reuse_retains_source_ref_without_resubmitting_request(self):
        context = self.provisional_context(sibling=True)
        prefix = {'action': 'new', 'ref': 'new:cooling', 'position': 0, 'quote': '冷板',
                  'reason': '保留消息提及的冷板。'}
        result = validate_aw_output({'article_assessment': self.assessment, 'path_review': [prefix]},
                                    AW_TICKET, message=MESSAGE, article_context=context)
        self.assertEqual(result['path_review'][0]['ref'], 'new:cooling')
        self.assertNotIn('catalog_requests', result)

    def test_display_window_is_not_a_limit_on_previous_verified_bindings(self):
        from copy import deepcopy
        context = self.provisional_context(sibling=True)
        deps = context['provisional_catalog_snapshot']['dependencies']
        for index in range(8):
            other = deepcopy(deps[0])
            other['ticket_id'] = f'other-{index}'
            other['request']['object_ref'] = other['cw_output']['object_ref'] = f'new:other-{index}'
            other['request_fingerprint'] = catalog_request_fingerprint(other['request'])
            deps.insert(1, other)
        result = validate_aw_output({'article_assessment': self.assessment}, AW_TICKET,
                                    message=MESSAGE, article_context=context)
        self.assertEqual(result['path_review'][0]['ref'], 'new:cooling')

    def test_clean_frozen_create_auto_binds_omitted_prefix(self):
        context = self.provisional_context()
        result = validate_aw_output({'article_assessment': self.assessment}, AW_TICKET,
                                    message=MESSAGE, article_context=context)
        self.assertEqual(result['path_review'], [{
            'path_id': AW_TICKET['path_id'], 'source': MESSAGE['id'], 'position': 0, 'ref': 'new:cooling',
            'action': 'new', 'quote': '冷板', 'reason': '目录没有正式对象。'}])

    def test_matching_quote_does_not_replace_exact_frozen_ref(self):
        context = self.provisional_context()
        context['path']['nodes'][0]['object_ref'] = 'new:different-object'
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_aw_output({'article_assessment': self.assessment}, AW_TICKET,
                               message=MESSAGE, article_context=context)
        self.assertIn('/path_review/0', failure.exception.feedback)

    def test_explicit_prefix_rejection_is_not_overridden_by_frozen_cw_create(self):
        context = self.provisional_context()
        prefix = {'action': 'reject', 'position': 0, 'quote': '冷板', 'reason': '只作背景。'}
        result = validate_aw_output({'article_assessment': self.assessment, 'path_review': [prefix]},
                                    AW_TICKET, message=MESSAGE, article_context=context)
        self.assertEqual(result['path_review'], [
            {**prefix, 'path_id': AW_TICKET['path_id'], 'source': MESSAGE['id']}])

    def test_same_id_reuse_cannot_repeat_evidence_the_gate_would_reject(self):
        context = self.provisional_context()
        context['path']['nodes'][0]['object_id'] = 'obj-prefix'
        prefix = {'action': 'reuse', 'position': 0, 'object_id': 'obj-prefix', 'quote': '冷板'}
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_aw_output({'article_assessment': self.assessment, 'path_review': [prefix]},
                               AW_TICKET, message=MESSAGE, article_context=context)
        self.assertIn('/path_review/0', failure.exception.feedback)  # Force rewrite, not value substitution.
        self.assertIn('/path_review/0/quote', failure.exception.feedback)

    def test_invalid_catalog_request_shape_remains_eligible_for_rewrite(self):
        with self.assertRaises(DualWorkerContractError) as failure:
            self.validate({'article_assessment': self.assessment, 'catalog_requests': None})
        self.assertIn('/catalog_requests', failure.exception.feedback)

    def test_bad_prefix_position_remains_eligible_for_rewrite(self):
        context = self.provisional_context()
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_aw_output({'article_assessment': self.assessment, 'path_review': [
                {'action': 'reuse', 'position': 99, 'object_id': 'obj-terminal'}]},
                AW_TICKET, message=MESSAGE, article_context=context)
        self.assertIn('/path_review/0/position', failure.exception.feedback)
