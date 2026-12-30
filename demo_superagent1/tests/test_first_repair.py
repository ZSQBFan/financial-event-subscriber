import json
import unittest

from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_worker import DualWorkerContractError, validate_cw_output
from demo_superagent1.tests import test_dual_name_conflict_rebase as rebase
from demo_superagent1.tests.paths_acceptance_fixture import TypedPathsAcceptanceModel, article, path, proposed


class FirstPassRepairTests(unittest.TestCase):
    def test_family_owner_can_correct_alias_and_keep_both_objects_in_first_run(self):
        fixture = rebase.NameConflictRebaseTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        message = article('family', 'Series', 'Model A')
        enqueue(fixture.db, message)

        def review(ticket, request, message, tools):
            name = request['name']
            response = dict(decision='create', name=name, one_liner=name, scope_hint=name,
                            edge_decisions=[], used_root_ids=[], reason='Each is independently supported.')
            if name == 'Series' and 'catalog_conflict_rebase' not in request:
                response['aliases'] = ['Model A']
            return response

        def approve(*args):
            return {'article_assessment': {'applicability': 'applies', 'reason': 'Both supported.'}}

        model = TypedPathsAcceptanceModel({'family': [path(proposed('Series'), proposed('Model A'))]},
                                          cw=review, aw=approve)
        result = run_pipeline(fixture.db, model, lambda event: {'event_id': event['event_id']}, poll_interval=.001)
        self.assertEqual([req['name'] for _, req, _ in model.catalog_reviews], ['Series', 'Model A', 'Series'])
        self.assertEqual((result['delivered'], result['dual_ticket_failed_rows']), (1, 0))
        self.assertEqual(dict(fixture.db.all('SELECT name,aliases_json FROM tags')),
                         {'Series': '[]', 'Model A': '[]'})
        self.assertEqual(fixture.db.all('PRAGMA foreign_key_check'), [])

    def test_mixed_root_feedback_identifies_offending_id_and_preserves_valid_selection(self):
        draft = dict(decision='reuse', object_id='device', reason='设备已有定义',
                     used_root_ids=['company', 'device', 'arch'], edge_decisions=[])
        with self.assertRaises(DualWorkerContractError) as failure:
            validate_cw_output(draft, allowed_root_ids=['company', 'arch', 'unrelated'])
        feedback = failure.exception.feedback['/used_root_ids']
        self.assertIn('device', feedback)
        self.assertIn('["company", "arch"]', feedback)
        self.assertNotIn('unrelated', feedback)
        self.assertEqual(draft['used_root_ids'], ['company', 'device', 'arch'])

    def test_older_alias_owner_not_newer_canonical_name_revises(self):
        fixture = rebase.NameConflictRebaseTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        claim = fixture._ready_final_gate()
        first, second = fixture.store.catalog_dependencies(claim['ticket_id'])
        with fixture.db.transaction(immediate=True) as conn:
            for ticket, name, aliases in [(first, 'Family', [' Model A ']), (second, 'model a', [])]:
                output = dict(decision='create', name=name, aliases=aliases, object_ref='new:'+name)
                conn.execute('UPDATE dual_tickets SET result_json=? WHERE ticket_id=?',
                             (json.dumps(dict(ticket['result'], cw_output=output)), ticket['ticket_id']))
        self.assertTrue(fixture.store.requeue_catalog_name_conflict(claim['ticket_id'], claim['claim_token']))
        producer = fixture.store.get(first['ticket_id'])
        self.assertEqual(producer['state'], 'READY')
        self.assertEqual(fixture.store.get(second['ticket_id'])['state'], 'PROVISIONAL_SNAPSHOT')
        feedback = producer['continuation']['catalog_conflict_rebase']
        self.assertEqual(feedback['sibling_outputs'][0]['cw_output']['name'], 'model a')
        self.assertEqual(feedback['previous_output']['aliases'], [' Model A '])
