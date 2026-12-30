"""First CW review reports catalog name collisions within the wire repair budget."""
import json
import unittest

from demo_superagent1.db import now
from demo_superagent1.flow.dual_provisional import validate_create_names
from demo_superagent1.flow.dual_worker import DualWorkerContractError
from demo_superagent1.objects import ensure_object
from demo_superagent1.tests import test_dual_cw_review as review
from demo_superagent1.tests import test_dual_final_gate as gate
from demo_superagent1.tests import test_dual_provisional_reuse as siblings


class FirstAliasTests(unittest.TestCase):
    def test_formal_alias_conflict_is_revised_before_finishing_cw(self):
        case = review.DualCwReviewStepsTests()
        self.addCleanup(case.doCleanups)
        case.setUp()
        case.db.conn.execute(
            'INSERT INTO tags(name,kind,aliases_json,one_liner,scope_hint,created_by,created_at) '
            'VALUES (?,?,?,?,?,?,?)',
            ('冷板换热器', 'object', json.dumps(['Cold Plate']), '正式对象', '仅换热器', 'fixture', now()))
        oid = ensure_object(case.db.conn, '冷板换热器')
        case.db.conn.commit()
        draft = {**review.VALID, 'aliases': [' cold plate ', '液冷冷板'], 'edge_decisions': []}
        corrected = {**draft, 'aliases': ['液冷冷板']}
        model = review.SequenceModel(review.result(draft), review.result(corrected))

        envelope = case.run_cw(model)

        self.assertEqual(envelope['cw_output'], corrected)
        self.assertEqual(len(model.calls), 2)
        self.assertEqual(len(case.worker_runs()), 2)
        feedback = model.calls[1][1]['validation_feedback']['/aliases/0']
        for text in ('Cold Plate', '冷板换热器', oid, 'reuse', '不同对象'):
            self.assertIn(text, feedback)
        self.assertEqual(json.loads(case.db.one('SELECT aliases_json FROM tags')[0]), ['Cold Plate'])

    def sibling_contexts(self):
        case = gate.FinalGateTests()
        self.addCleanup(case.doCleanups)
        prefix, terminal = siblings._setup_siblings(case)
        return prefix, terminal, case.cw[0]['catalog_context'], case.cw[1]['catalog_context']

    def test_alias_conflict_identifies_the_verified_preceding_create_alias(self):
        prefix, terminal, _, context = self.sibling_contexts()
        draft = {'decision': 'create', 'object_ref': terminal, 'name': '灾害再保',
                 'aliases': [' catastrophe REINSURANCE ']}
        with self.assertRaises(DualWorkerContractError) as error:
            validate_create_names(draft, context)
        feedback = error.exception.feedback['/aliases/0']
        for text in ('Catastrophe reinsurance', '巨灾再保险', prefix, 'reuse_provisional', '不同对象'):
            self.assertIn(text, feedback)
        self.assertNotIn('aliases', context['provisional_creates'][0])

    def test_later_create_name_is_not_rewritten_to_fit_earlier_alias(self):
        _, terminal, _, context = self.sibling_contexts()
        draft = {'decision': 'create', 'object_ref': terminal, 'name': ' catastrophe REINSURANCE '}
        self.assertIsNone(validate_create_names(draft, context))
        self.assertEqual(draft['name'], ' catastrophe REINSURANCE ')

    def test_prior_alias_is_checked_independently_of_preview_window(self):
        prefix, terminal, _, context = self.sibling_contexts()
        draft = {'decision': 'create', 'object_ref': terminal, 'name': '灾害再保',
                 'aliases': ['Catastrophe reinsurance']}
        with self.assertRaises(DualWorkerContractError) as error:
            validate_create_names(draft, {**context, 'provisional_creates': []})
        feedback = error.exception.feedback['/aliases/0']
        self.assertIn(prefix, feedback)
        self.assertNotIn('reuse_provisional', feedback)
