"""Regression tests for CW edge repair on a frozen review snapshot."""
import json
import unittest

from demo_superagent1.flow.dual_worker import DualWorkerContractError
from demo_superagent1.tests import test_dual_cw_review as cw


def add(parent):
    return {'child_id': 'target', 'parent_id': parent, 'action': 'add',
            'relation': 'scope_inclusion', 'reason': '父级声明包含冷板。'}


class DeliveryCWRepairTests(unittest.TestCase):
    def setUp(self):
        self.fixture = cw.DualCwReviewStepsTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def review(self, original, revision):
        model = cw.SequenceModel(cw.result(original), cw.result(revision))
        return self.fixture.run_cw(model)

    def test_invalid_endpoint_does_not_poison_corrected_verdict(self):
        original = dict(cw.VALID, edge_decisions=[add('new:unavailable')])
        revised = dict(cw.VALID, edge_decisions=[])
        envelope = self.review(original, revised)
        self.assertEqual(revised, envelope['cw_output'])
        self.assertEqual([], envelope['edge_candidates'])
        first, second = self.fixture.worker_runs()
        self.assertEqual(original, json.loads(first['response_json'])['payload'])
        feedback = json.loads(second['response_json'])['repair']['validation_feedback']
        self.assertIn('/edge_decisions/0/parent_id', feedback)

    def test_invalid_endpoint_does_not_erase_valid_prior_pair(self):
        original = dict(cw.VALID, edge_decisions=[add('new:unavailable'), add('new:local')], new_nodes=[
            {'ref': 'new:local', 'name': '换热器', 'one_liner': '换热器', 'scope_hint': '含冷板'}])
        with self.assertRaises(DualWorkerContractError) as error:
            self.review(original, dict(cw.VALID, edge_decisions=[]))
        self.assertIn('new:local', error.exception.feedback['/edge_decisions'])
        self.assertNotIn('new:unavailable', error.exception.feedback['/edge_decisions'])

    def test_bad_endpoint_is_never_accepted_as_a_write(self):
        bad = dict(cw.VALID, edge_decisions=[add('new:unavailable')])
        with self.assertRaises(DualWorkerContractError) as error:
            self.review(bad, bad)
        self.assertIn('/edge_decisions/0/parent_id', error.exception.feedback)
        self.assertEqual(2, len(self.fixture.worker_runs()))
        self.fixture.assert_no_provisional_or_catalog_write()

    def test_invalid_endpoint_does_not_remove_atomic_request_obligation(self):
        self.fixture.claim['request'] = dict(cw.REQUEST, operation='add_parent', parent_ref='unavailable')
        with self.assertRaises(DualWorkerContractError) as error:
            self.review(dict(cw.VALID, edge_decisions=[add('unavailable')]),
                        dict(cw.VALID, edge_decisions=[]))
        self.assertIn('unavailable', error.exception.feedback['/edge_decisions'])

    def test_edge_only_reply_is_not_a_complete_object_verdict(self):
        with self.assertRaises(DualWorkerContractError) as error:
            self.review(dict(cw.VALID, edge_decisions=[add('new:unavailable')]), {'edge_decisions': []})
        self.assertIn('/decision', error.exception.feedback)
        self.assertIn('/reason', error.exception.feedback)
