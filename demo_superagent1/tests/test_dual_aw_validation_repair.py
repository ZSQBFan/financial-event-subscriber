import unittest

from demo_superagent1.flow import dual_worker, dual_review
from demo_superagent1.flow.path_review import article_structure_errors
from demo_superagent1.db import Database, now
from demo_superagent1.objects import ensure_object
from demo_superagent1.model import ModelResult


AW_TICKET = {
    'ticket_id': 'aw-repair', 'ticket_type': 'TAGGER_AW', 'parent_ticket_id': None,
    'message_id': 'm-repair', 'path_id': 'p-repair',
    'catalog_snapshot_id': 'snapshot-repair', 'catalog_fingerprint': 'catalog-repair',
    'context_policy': 'aw_path_only', 'origin': 'tagger', 'worker_role': 'AW',
}
MESSAGE = {'id': 'm-repair', 'title': '冷板', 'body': '冷板需要耐压测试。'}
ARTICLE_CONTEXT = {'path': {'path_id': 'p-repair', 'nodes': [{'name': '冷板'}, {'name': '耐压测试'}]},
                   'sibling_paths': []}
PROVISIONAL_CONTEXT = {
    **ARTICLE_CONTEXT,
    'provisional_catalog_snapshot': {
        'snapshot_id': 'snapshot-repair',
        'catalog_fingerprint': 'catalog-repair',
        'dependencies': [{
            'request': {'object_ref': 'new:cooling', 'operation': 'reuse'},
            'cw_output': {'object_ref': 'new:cooling', 'object_id': 'obj-formal', 'decision': 'reuse'},
        }],
    },
}
VALID = {
    'decision': 'approve', 'message_assessments': [], 'path_review': [],
    'path_adjustments': [], 'extra_nodes': [], 'catalog_requests': [],
}


class _SequenceModel:
    def __init__(self, *results):
        self.results = list(results)
        self.calls = []

    def review_aw(self, ticket, message, article_context, previous_result=None):
        self.calls.append((ticket, message, article_context, previous_result))
        return self.results.pop(0)


def _result(payload, error=None):
    return ModelResult(payload, 'fake', 'fixture', '{}', 0, error=error, params={'stage': 'worker'})


def _drive(steps):
    request = next(steps)
    while True:
        try:
            response = request()
            request = steps.send(response)
        except StopIteration as done:
            return done.value


class DualAwValidationRepairTests(unittest.TestCase):
    def test_field_patch_to_rewrite_uses_merged_draft_and_expires_old_permissions(self):
        row = dict(message_id=MESSAGE['id'], applicability='applies', reason='')
        initial = {**VALID, 'message_assessments': [row]}
        fixed = {**initial, 'message_assessments': [{**row, 'reason': '正文已说明。'}]}
        model = _SequenceModel(_result(initial), _result({'patches': [
            {'path': '/message_assessments/0/reason', 'value': '正文已说明。'}]}), _result(fixed))
        checked = []

        def structure(output):
            checked.append(output)
            if len(checked) == 1:
                raise dual_worker.DualWorkerContractError({'/path_adjustments/0/paths': '遗漏位置1'})

        _drive(self.steps(model, AW_TICKET, MESSAGE, ARTICLE_CONTEXT, None,
                          record_result=lambda *a, **kw: 'id', structural_validate=structure))
        first, second = (call[2] for call in model.calls[1:])
        self.assertEqual(first['repair_kind'], 'fields')
        self.assertEqual(second['repair_kind'], 'rewrite')
        self.assertNotIn('allowed_paths', second)
        self.assertEqual(second['draft'], fixed)
        self.assertIn('完整', second['revision_instructions'])

    def steps(self, *args, **kwargs):
        return dual_review.aw_review_steps(*args, **kwargs, reserve_call=lambda: None)

    def test_temporary_reuse_is_repaired_with_formal_id_and_feedback(self):
        malformed = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse', 'object_id': 'new:cooling',
        }]}
        repaired = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse', 'object_id': 'obj-formal',
        }]}
        model = _SequenceModel(_result(malformed), _result(repaired))
        records = []

        def record(result, repair=None):
            records.append((result, repair))
            return f'run-{len(records)}'

        steps = self.steps(
            model, AW_TICKET, MESSAGE, PROVISIONAL_CONTEXT, None, record_result=record)
        output, run_ids = _drive(steps)

        self.assertEqual(output, repaired)
        self.assertEqual(run_ids, ['run-1', 'run-2'])
        self.assertEqual(len(records), 2)
        self.assertIsNone(records[0][1])
        self.assertEqual(records[1][1]['attempt'], 1)
        self.assertEqual(records[1][1]['original_model_run_id'], 'run-1')
        self.assertEqual(records[1][1]['validation_feedback']['/path_review/0/object_id'],
                         'Reuse requires a formal object ID and no temporary reference.')
        self.assertIsNone(model.calls[0][3])
        self.assertIs(model.calls[1][3], records[0][0])
        self.assertEqual(model.calls[1][2]['validation_feedback'], {
            '/path_review/0/object_id': 'Reuse requires a formal object ID and no temporary reference.'})
        self.assertEqual(model.calls[1][2]['repair_kind'], 'rewrite')
        self.assertIn('完整', model.calls[1][2]['revision_instructions'])
        self.assertEqual(model.calls[1][2]['provisional_catalog_snapshot'],
                         PROVISIONAL_CONTEXT['provisional_catalog_snapshot'])

    def test_provisional_object_ref_reuse_gets_reason_only_field_repair(self):
        context = {
            **PROVISIONAL_CONTEXT,
            'path': {'path_id': 'p-repair', 'nodes': [{
                'name': '冷板', 'object_ref': 'new:cooling', 'quote': '冷板',
            }, {'name': '耐压测试', 'quote': '耐压测试'}]},
        }
        malformed = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse',
            'object_id': 'obj-formal',
        }]}
        repaired = {'patches': [{
            'path': '/path_review/0/reason', 'value': '冷板与正式对象定义一致，按原文保留该前缀。',
        }]}
        model = _SequenceModel(_result(malformed), _result(repaired))
        records = []
        steps = self.steps(
            model, AW_TICKET, MESSAGE, context, None,
            record_result=lambda result, repair=None: records.append((result, repair)) or f'run-{len(records)}')

        output, run_ids = _drive(steps)

        self.assertEqual(run_ids, ['run-1', 'run-2'])
        self.assertEqual(output['path_review'][0]['reason'], '冷板与正式对象定义一致，按原文保留该前缀。')
        self.assertEqual(records[1][1]['mode'], 'fields')
        self.assertEqual(records[1][1]['fields'], ['/path_review/0/reason'])
        self.assertEqual(model.calls[1][2]['repair_kind'], 'fields')
        self.assertEqual(model.calls[1][2]['allowed_paths'], ['/path_review/0/reason'])

    def test_missing_operation_field_is_repaired(self):
        malformed = {**VALID, 'catalog_requests': [{
            'operation': 'create', 'object_ref': 'new:cooling', 'message_id': 'm-repair',
            'path_id': 'p-repair', 'source': 'm-repair', 'quote': '冷板', 'reason': 'new object',
        }]}
        model = _SequenceModel(_result(malformed), _result(VALID))
        records = []
        steps = self.steps(
            model, AW_TICKET, MESSAGE, ARTICLE_CONTEXT, None,
            record_result=lambda result, repair=None: records.append(repair) or f'run-{len(records)}')

        output, _ = _drive(steps)

        self.assertEqual(output, VALID)
        self.assertEqual(records[1]['validation_feedback']['/catalog_requests/0/name'],
                         'Expected non-empty text.')

    def test_two_repairs_are_the_bound_and_third_invalid_result_fails(self):
        malformed = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse', 'object_id': 'new:cooling',
        }]}
        model = _SequenceModel(_result(malformed), _result(malformed), _result(malformed))
        records = []
        steps = self.steps(
            model, AW_TICKET, MESSAGE, ARTICLE_CONTEXT, None,
            record_result=lambda result, repair=None: records.append(repair) or f'run-{len(records)}')

        request = next(steps)
        first = request()
        request = steps.send(first)
        second = request()
        request = steps.send(second)
        third = request()
        with self.assertRaises(dual_worker.DualWorkerContractError) as raised:
            steps.send(third)

        self.assertIn('/path_review/0/object_id', raised.exception.feedback)
        self.assertEqual(len(records), 3)
        self.assertEqual([row['attempt'] for row in records[1:]], [1, 2])
        self.assertEqual(len(model.calls), 3)

    def test_resumed_aw_uses_current_run_as_repair_origin(self):
        malformed = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse', 'object_id': 'new:cooling',
        }]}
        repaired = {**VALID, 'path_review': [{
            'path_id': 'p-repair', 'position': 0, 'action': 'reuse', 'object_id': 'obj-formal',
        }]}
        model = _SequenceModel(_result(malformed), _result(repaired))
        records = []
        steps = self.steps(
            model, AW_TICKET, MESSAGE, PROVISIONAL_CONTEXT, None,
            initial_model_run_ids=('run-before-catalog-resume',),
            record_result=lambda result, repair=None: records.append(repair) or f'run-{len(records)}')

        output, run_ids = _drive(steps)

        self.assertEqual(output, repaired)
        self.assertEqual(run_ids, ['run-before-catalog-resume', 'run-1', 'run-2'])
        self.assertEqual(records[1]['original_model_run_id'], 'run-1')

    def test_transport_error_does_not_trigger_format_retry(self):
        model = _SequenceModel(_result(None, error='transport failed'), _result(VALID))
        records = []
        steps = self.steps(
            model, AW_TICKET, MESSAGE, ARTICLE_CONTEXT, None,
            record_result=lambda result, repair=None: records.append(repair) or f'run-{len(records)}')

        request = next(steps)
        first = request()
        with self.assertRaises(ValueError) as raised:
            steps.send(first)

        self.assertEqual(str(raised.exception), 'transport failed')
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(len(records), 1)

    def test_article_structure_callback_rejects_incomplete_adjustment_coverage(self):
        db = Database(':memory:')
        self.addCleanup(db.close)
        with db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES('设备','object','[]','设备','设备','active','fixture',?,NULL)", (now(),))
            ensure_object(conn, '设备')
        evidence = [{'message_id': 'm-repair', 'message': MESSAGE,
                     'candidate': {'path': {'path_id': 'p-repair', 'nodes': [
                         {'name': '设备', 'object_id': 'obj-device', 'quote': '冷板'},
                         {'name': '冷板', 'quote': '冷板'},
                         {'name': '耐压测试', 'quote': '耐压测试'},
                     ]}}}]
        decision = {**VALID, 'tag_name': '耐压测试', 'path_adjustments': [{
            'path_id': 'p-repair', 'source': 'm-repair', 'quote': '冷板需要耐压测试。',
            'reason': '拆分并列对象', 'paths': [[0, 1]],
        }]}
        errors = article_structure_errors(db, evidence, decision)
        self.assertIn('/path_adjustments/0/paths', errors)


if __name__ == '__main__':
    unittest.main()
