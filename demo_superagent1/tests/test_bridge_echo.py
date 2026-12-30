from copy import deepcopy
import unittest

from demo_superagent1.flow.dual_worker import (
    DualWorkerContractError, build_aw_article_context, catalog_request_fingerprint, validate_aw_output,
)

from .test_dual_aw_binding import MESSAGE, TICKET


QUOTE = '歧管'
REF = 'new:manifold'
FORMAL_ID = 'obj-manifold'
NODE = {'name': QUOTE, 'object_ref': REF, 'quote': QUOTE}
PREFIX_PATH = (NODE, {'object_id': 'terminal', 'quote': 'CDU'})
ASSESSMENT = {'applicability': 'applies', 'quote': QUOTE, 'reason': '原文说明有歧管。'}
ECHO = {'position': 0, 'action': 'reuse', 'object_id': FORMAL_ID, 'quote': QUOTE,
        'reason': '复述目录已核实的原节点。'}


def frozen_dependency(**cw):
    request = {'operation': 'create', 'object_ref': REF, 'name': QUOTE, 'message_id': 'm1',
               'path_id': 'p1', 'source': 'm1', 'quote': QUOTE, 'reason': '原文有据。'}
    return {'ticket_id': 'cw-ticket', 'ticket_type': 'TAGGER_CW', 'parent_ticket_id': None,
            'message_id': 'm1', 'path_id': 'p1', 'state': 'PROVISIONAL_SNAPSHOT',
            'request': request, 'request_fingerprint': catalog_request_fingerprint(request),
            'result': {'cw_output': {'decision': 'reuse', 'object_id': FORMAL_ID, 'object_ref': REF,
                                     'reason': '目录已有同一对象。', **cw}}}


def frozen_create():
    dep = frozen_dependency(decision='create', name=QUOTE, one_liner='分流用部件', scope_hint='分配冷却液')
    del dep['result']['cw_output']['object_id']
    return dep


def validate(payload, *, nodes=(NODE,), deps=None):
    context = build_aw_article_context({'path_id': 'p1', 'nodes': list(nodes)},
                                       [frozen_dependency()] if deps is None else deps)
    return validate_aw_output(payload, TICKET, message=MESSAGE, article_context=context)


class FrozenBridgeEchoTests(unittest.TestCase):
    def test_verified_terminal_echo_keeps_applies_and_original_reply(self):
        payload = {'article_assessment': ASSESSMENT, 'path_review': [ECHO]}
        raw = deepcopy(payload)

        result = validate(payload)

        self.assertEqual(result['path_review'], [])
        self.assertEqual(result['message_assessments'], [{**ASSESSMENT, 'message_id': 'm1'}])
        self.assertEqual(payload, raw)

    def test_terminal_echo_leaves_other_diagnostic_indices_aligned_with_reply(self):
        payload = {'article_assessment': ASSESSMENT, 'path_review': [ECHO, 'invalid row']}

        with self.assertRaises(DualWorkerContractError) as failure:
            validate(payload)

        self.assertEqual(failure.exception.feedback, {'/path_review/1': 'Expected an object.'})

    def test_verified_pending_prefix_echo_keeps_original_reference_and_reply(self):
        prefix = {**ECHO, 'object_id': REF}
        payload = {'article_assessment': {**ASSESSMENT, 'quote': 'CDU'}, 'path_review': [prefix]}
        raw = deepcopy(payload)

        result = validate(payload, nodes=PREFIX_PATH, deps=[frozen_create()])

        self.assertEqual(result['path_review'], [{
            'position': 0, 'action': 'new', 'ref': REF, 'quote': QUOTE, 'reason': prefix['reason'],
            'path_id': 'p1', 'source': 'm1',
        }])
        self.assertNotIn('catalog_requests', result)
        self.assertEqual(payload, raw)

    def test_terminal_echo_requires_exact_current_evidence_and_applies(self):
        bad_rows = ({'object_id': 'different-object'}, {'quote': 'CDU'}, {'quote': '伪证'}, {'source': 'other'},
                    {'path_id': 'other'}, {'reason': ''}, {'ref': REF}, {'unsupported': True})
        for changes in bad_rows:
            with self.subTest(changes=changes), self.assertRaises(DualWorkerContractError):
                validate({'article_assessment': ASSESSMENT, 'path_review': [{**ECHO, **changes}]})
        for changes in ({'applicability': 'does_not_apply'}, {'applicability': 'unresolved'},
                        {'applicability': 'reject'}, {'quote': 'CDU'}):
            with self.subTest(changes=changes), self.assertRaises(DualWorkerContractError):
                validate({'article_assessment': {**ASSESSMENT, **changes}, 'path_review': [ECHO]})

    def test_duplicate_or_foreign_frozen_bindings_do_not_swallow_wire_conflicts(self):
        for nodes, dependency, object_id, expected in (
                ((NODE,), frozen_dependency, FORMAL_ID, '/path_review/0/position'),
                (PREFIX_PATH, frozen_create, REF, '/path_review/0/object_id')):
            echo = {**ECHO, 'object_id': object_id}
            payload = {'article_assessment': ASSESSMENT, 'path_review': [echo]}
            for deps in ([dependency(), dependency()], [{**dependency(), 'path_id': 'other'}],
                         [{**dependency(), 'state': 'FAILED'}], [{**dependency(), 'request_fingerprint': 'stale'}]):
                with self.subTest(nodes=nodes, deps=deps), self.assertRaises(DualWorkerContractError) as failure:
                    validate(payload, nodes=nodes, deps=deps)
                self.assertIn(expected, failure.exception.feedback)
            with self.assertRaises(DualWorkerContractError) as failure:
                validate({**payload, 'path_review': [echo, {**echo, 'action': 'reject'}]},
                         nodes=nodes, deps=[dependency()])
            self.assertIn(expected, failure.exception.feedback)

    def test_prefix_echo_does_not_replace_a_different_ref_or_mask_bad_evidence(self):
        prefix = {**ECHO, 'object_id': REF}
        for changes in ({'object_id': 'new:other-ref'}, {'quote': 'CDU'}, {'quote': '伪证'}, {'source': 'other'},
                        {'path_id': 'other'}, {'ref': REF}, {'reason': ''}):
            with self.subTest(changes=changes), self.assertRaises(DualWorkerContractError):
                validate({'article_assessment': ASSESSMENT, 'path_review': [{**prefix, **changes}]},
                         nodes=PREFIX_PATH, deps=[frozen_create()])

    def test_legacy_wire_is_not_normalized(self):
        for nodes, dep, object_id in (((NODE,), frozen_dependency(), FORMAL_ID),
                                      (PREFIX_PATH, frozen_create(), REF)):
            with self.subTest(nodes=nodes), self.assertRaises(DualWorkerContractError):
                validate({'decision': 'approve', 'path_review': [{**ECHO, 'object_id': object_id,
                                                                'path_id': 'p1', 'source': 'm1'}]},
                         nodes=nodes, deps=[dep])
