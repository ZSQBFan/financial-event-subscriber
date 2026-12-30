"""Regression tests for typed-aware legacy route recovery."""
from contextlib import closing
import json
import unittest

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.flow import chains
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.ledger import set_stage


class TypedRouteRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(Database(':memory:')))

    def add_message(self, mid):
        message = {'id': mid, 'title': mid, 'body': f'{mid} body'}
        with self.db.transaction() as conn:
            conn.execute(
                'INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (mid, 'fixture', 'event', mid, message['body'], json.dumps(message), content_hash(message), now()),
            )
        return message

    def set_tagger(self, mid, proposals, **extra):
        result = {'tags': [], 'paths': [], 'proposals': proposals, **extra}
        set_stage(self.db, mid, 'tagger', 'completed', result=result)

    def set_route(self, mid, *, typed_paths, legacy_proposal_keys):
        set_stage(self.db, mid, 'route', 'completed', result={
            'proposal_count': len(legacy_proposal_keys),
            'typed_paths': typed_paths,
            'legacy_proposal_keys': legacy_proposal_keys,
        })

    def test_typed_object_checkpoint_does_not_restore_legacy_route(self):
        self.add_message('typed')
        proposal = {'name': 'Chip', 'kind': 'object', 'quote': 'Chip', 'scope_hint': 'hardware'}
        set_stage(self.db, 'typed', 'tagger', 'completed', result={
            'tags': [], 'paths': [{'path_id': 'path-1'}], 'proposals': [proposal],
        })
        set_stage(self.db, 'typed', 'route', 'completed', result={
            'proposal_count': 0,
            'typed_paths': [{'path_id': 'path-1', 'ticket_id': 'aw-1'}],
            'legacy_proposal_keys': [],
        })

        chains.recover(self.db)

        self.assertEqual(self.db.one('SELECT count(*) FROM proposal_routes')[0], 0)

    def test_typed_checkpoint_restores_only_route_result_legacy_keys(self):
        self.add_message('mixed')
        object_item = {'name': 'Chip', 'kind': 'object', 'quote': 'Chip', 'scope_hint': 'hardware'}
        legacy_item = {'name': 'Industry', 'kind': 'theme', 'quote': 'industry', 'scope_hint': 'sector'}
        other_item = {'name': 'Ignored', 'kind': 'theme', 'quote': 'ignored', 'scope_hint': 'sector'}
        self.set_tagger('mixed', [object_item, legacy_item, other_item])
        self.set_route('mixed', typed_paths=[{'path_id': 'path-1', 'ticket_id': 'aw-1'}],
                       legacy_proposal_keys=[['Industry', 'theme', 'industry', None]])

        chains.recover(self.db)

        rows = self.db.all('SELECT item_json FROM proposal_routes WHERE mid=?', ('mixed',))
        self.assertEqual([json.loads(row['item_json']) for row in rows], [legacy_item])

    def test_existing_dual_ticket_marks_incomplete_checkpoint_without_object_work(self):
        self.add_message('typed-row')
        DualTicketStore(self.db)
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO dual_tickets
                (ticket_id,ticket_type,message_id,path_id,catalog_snapshot_id,catalog_fingerprint,
                 context_policy,origin,worker_role,state)
                VALUES(?,?,?,?,?,?,?,?,?,?)''',
                         ('aw-typed-row', 'TAGGER_AW', 'typed-row', 'path-1', 'snapshot', 'fingerprint',
                          'aw_path_only', 'tagger', 'AW', 'READY'))
        object_item = {'name': 'Chip', 'kind': 'object', 'quote': 'Chip', 'scope_hint': 'hardware'}
        legacy_item = {'name': 'Industry', 'kind': 'theme', 'quote': 'industry', 'scope_hint': 'sector'}
        self.set_tagger('typed-row', [object_item, legacy_item])

        chains.recover(self.db)

        rows = self.db.all('SELECT item_json FROM proposal_routes WHERE mid=?', ('typed-row',))
        self.assertEqual([json.loads(row['item_json']) for row in rows], [legacy_item])

    def test_incomplete_route_marker_excludes_object_but_keeps_legacy_kind(self):
        self.add_message('incomplete')
        object_item = {'name': 'Chip', 'kind': 'object', 'quote': 'Chip', 'scope_hint': 'hardware'}
        legacy_item = {'name': 'Industry', 'kind': 'theme', 'quote': 'industry', 'scope_hint': 'sector'}
        self.set_tagger('incomplete', [object_item, legacy_item])
        set_stage(self.db, 'incomplete', 'route', 'completed', result={
            'typed_paths': [{'path_id': 'path-1', 'ticket_id': 'aw-1'}],
        })

        chains.recover(self.db)

        rows = self.db.all('SELECT item_json FROM proposal_routes WHERE mid=?', ('incomplete',))
        self.assertEqual([json.loads(row['item_json']) for row in rows], [legacy_item])

    def test_unmarked_checkpoint_restores_all_proposals(self):
        self.add_message('legacy')
        object_item = {'name': 'Chip', 'kind': 'object', 'quote': 'Chip', 'scope_hint': 'hardware'}
        theme_item = {'name': 'Industry', 'kind': 'theme', 'quote': 'industry', 'scope_hint': 'sector'}
        self.set_tagger('legacy', [object_item, theme_item])

        chains.recover(self.db)

        rows = self.db.all('SELECT item_json FROM proposal_routes WHERE mid=? ORDER BY position', ('legacy',))
        self.assertEqual([json.loads(row['item_json']) for row in rows], [object_item, theme_item])

    def test_repeated_recovery_is_idempotent(self):
        self.add_message('repeat')
        item = {'name': 'Industry', 'kind': 'theme', 'quote': 'industry', 'scope_hint': 'sector'}
        self.set_tagger('repeat', [item])

        chains.recover(self.db)
        first = [tuple(row) for row in self.db.all(
            'SELECT tid,mid,pid,item_json,position,state,chain_id FROM proposal_routes')]
        chains.recover(self.db)
        second = [tuple(row) for row in self.db.all(
            'SELECT tid,mid,pid,item_json,position,state,chain_id FROM proposal_routes')]

        self.assertEqual(second, first)


if __name__ == '__main__':
    unittest.main()
