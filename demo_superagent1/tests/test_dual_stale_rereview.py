"""Focused stale catalog re-review contracts for the typed durable scheduler."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from demo_superagent1.db import Database
from demo_superagent1.flow import dual_scheduler as scheduler
from demo_superagent1.flow.ledger import record_model
from demo_superagent1.model import ModelResult
from demo_superagent1.objects import ensure_object, load_object_index
from demo_superagent1.tests.test_dual_scheduler import context


class StaleCatalogRereviewTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name, 'source.sqlite')
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.store = scheduler.DualTicketStore(self.db)
        self.seed('Affected')
        self.seed('Unchanged')

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            return ensure_object(conn, name)

    @staticmethod
    def route_record(store, ticket_id, action='new', target=None):
        source = store.get(ticket_id)
        candidates = [row['ticket_id'] for row in store.cw_candidates(ticket_id)]
        run_id = record_model(store.db, f"cw-research-route:{source['ticket_type']}:{ticket_id}",
                              ModelResult({'action': action, 'ticket_id': target}, 'fake', 'fixture',
                                          'fixture', 0))
        return {'source_ticket_id': ticket_id, 'parent_ticket_id': source['parent_ticket_id'],
                'ticket_type': source['ticket_type'], 'action': action, 'ticket_id': target,
                'model_run_id': run_id, 'candidate_ticket_ids': candidates}

    def _catalog_context(self):
        objects = load_object_index(self.db)
        return {
            'snapshot_id': 'snapshot',
            'catalog_fingerprint': 'fingerprint',
            'object_index': objects,
            'edges': [{'child_id': row['id'], 'parent_id': parent}
                      for row in objects for parent in row['parents']],
        }

    def _ready_final_gate(self):
        targets = [self.db.one('SELECT id FROM object_nodes WHERE tag_name=?', (name,))[0]
                   for name in ('Affected', 'Unchanged')]
        snapshot = self._catalog_context()
        children = [(context('cw-a', kind='TAGGER_CW'),
                     {'object_ref': targets[0], 'name': 'Affected'}, 'request-a'),
                    (context('cw-b', kind='TAGGER_CW'),
                     {'object_ref': targets[1], 'name': 'Unchanged'}, 'request-b')]
        self.store.enqueue_catalog_batch(context('aw'), children)
        for ticket_id, target in zip(('cw-a', 'cw-b'), targets):
            router = self.store.claim(ticket_id, scheduler.CW_ROUTER_QUEUE)
            self.assertTrue(self.store.finish_route(ticket_id, router['claim_token'],
                                                    self.route_record(self.store, ticket_id)))
            worker = self.store.claim(ticket_id, scheduler.CW_WORKER_QUEUE)
            output = {'decision': 'merge', 'object_ref': target, 'target_id': target,
                      'reason': 'fixture'}
            envelope = {
                'cw_output': output,
                'model_run_id': f'worker-{ticket_id}',
                'route_model_run_id': 'route',
                'catalog_snapshot_id': 'snapshot',
                'catalog_fingerprint': 'fingerprint',
                'catalog_context': snapshot,
                'provisional_snapshot': {'catalog_context': snapshot, 'cw_output': output},
            }
            self.assertTrue(self.store.finish_cw(ticket_id, worker['claim_token'], envelope))
        aw = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(aw['claim_from'], 'RESUME_AW')
        self.assertTrue(self.store.finish_aw(aw['ticket_id'], aw['claim_token'],
                                             {'decision': 'approve', 'catalog_requests': []}))
        gate = self.store.claim('aw', scheduler.AW_QUEUE)
        self.assertEqual(gate['claim_from'], 'READY_FOR_FINAL_GATE')
        return gate, targets

    def test_requeues_same_aw_and_only_affected_cw(self):
        gate, targets = self._ready_final_gate()
        with self.db.transaction(immediate=True) as conn:
            conn.execute("UPDATE tags SET scope_hint='changed' WHERE name='Affected'")

        self.assertTrue(self.store.requeue_catalog_drift(gate['ticket_id'], gate['claim_token']))
        self.assertEqual(self.store.get('aw')['state'], 'WAITING_CATALOG')
        self.assertEqual(self.store.get('cw-a')['state'], 'READY')
        self.assertEqual(self.store.get('cw-b')['state'], 'PROVISIONAL_SNAPSHOT')
        self.assertEqual(self.store.get('aw')['ticket_id'], gate['ticket_id'])
        self.assertEqual(self.store.get('cw-a')['ticket_id'], 'cw-a')
        self.assertEqual(self.store.get('cw-b')['ticket_id'], 'cw-b')

    def test_bounded_rereview_fails_closed_after_marker(self):
        gate, _ = self._ready_final_gate()
        provisional = self.store.get('cw-a')['result']
        for count in range(2):
            with self.db.transaction(immediate=True) as conn:
                conn.execute("UPDATE tags SET scope_hint=? WHERE name='Affected'", (f'changed-{count}',))
            self.assertTrue(self.store.requeue_catalog_drift(gate['ticket_id'], gate['claim_token']))
            with self.db.transaction(immediate=True) as conn:
                conn.execute("UPDATE dual_tickets SET state='RUNNING_FINAL_GATE',claim_from='READY_FOR_FINAL_GATE',claim_token=? "
                             "WHERE ticket_id=?", (gate['claim_token'], gate['ticket_id']))
                conn.execute("UPDATE dual_tickets SET state='PROVISIONAL_SNAPSHOT',result_json=? "
                             "WHERE ticket_id='cw-a'", (json.dumps(provisional),))
        with self.db.transaction(immediate=True) as conn:
            conn.execute("UPDATE tags SET scope_hint='changed-final' WHERE name='Affected'")
        self.assertFalse(self.store.requeue_catalog_drift(gate['ticket_id'], gate['claim_token']))
        self.assertEqual(self.store.get('aw')['state'], 'RUNNING_FINAL_GATE')

    def test_committed_ticket_cannot_be_rereviewed(self):
        gate, _ = self._ready_final_gate()
        self.assertTrue(self.store.finish_final_gate(gate['ticket_id'], gate['claim_token'],
                                                     committed=True, result={'decision': 'approve'}))
        self.assertFalse(self.store.requeue_catalog_drift(gate['ticket_id'], gate['claim_token']))
        self.assertEqual(self.store.get('aw')['state'], 'COMMITTED')


if __name__ == '__main__':
    unittest.main()
