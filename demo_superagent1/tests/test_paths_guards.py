"""Path review decisions participate in catalogue freshness checks."""
import json
from types import SimpleNamespace

from demo_superagent1.db import content_hash, now
from demo_superagent1.flow.review import _snapshot
from demo_superagent1.flow.review_changes import inspection_targets
from demo_superagent1.flow.review_scope import catalog_unchanged
from demo_superagent1.objects import load_object_index
from demo_superagent1.tests.review_tree_fixture import TreeCase


class PathReviewGuardTests(TreeCase):
    def setUp(self):
        super().setUp()
        ticket = self.seed_ticket('path-guard', 'Path guard object')
        self.ticket_id = ticket['id']
        snapshot = _snapshot(self.db, self.ticket_id)
        self.detail, self.index = snapshot.detail, snapshot.index

    def seed_ticket(self, mid, name):
        message = {'id': mid, 'title': name, 'body': name}
        candidate = {'name': name, 'kind': 'object', 'quote': name, 'scope_hint': name,
                     'suggested_parent_ids': [self.ids['NVIDIA']]}
        stamp = now()
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (mid, 'fixture', 'event', name, name, json.dumps(message), content_hash(message), stamp))
            conn.execute('''INSERT INTO tag_proposals(id,proposed_name,kind,why,quote,source,status,raw_json,created_at)
                            VALUES(?,?,?,?,?,?,?,?,?)''',
                         (f'proposal-{mid}', name, 'object', 'Fixture proposal evidence.', name, 'fixture',
                          'pending', json.dumps(candidate), stamp))
            conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at)
                            VALUES(?,'tag_review','queued',?,?,?,?,?,?)''',
                         (f'ticket-{mid}', f'Review {name}', f'Is {name} a distinct object?', name,
                          'object', stamp, stamp))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         (f'ticket-{mid}', mid, f'proposal-{mid}', name, 'Fixture proposal evidence.', stamp))
        return dict(self.db.one('SELECT * FROM tickets WHERE id=?', (f'ticket-{mid}',)))

    def decision(self, *, path_review=None, placement=None):
        return {
            'decision': 'approve', 'kind': 'object', 'tag_name': 'Blackwell', 'aliases': [],
            'one_liner': 'GPU', 'scope_hint': 'GPU', 'research_body': 'New GPU',
            'path_review': path_review or [], 'placement': placement or {'parent_ids': [self.ids['NVIDIA']]},
        }

    def test_reused_path_ancestor_is_a_snapshot_dependency(self):
        decision = self.decision(path_review=[{
            'path_id': 'path-a', 'position': 0, 'action': 'reuse', 'reason': 'Known scope',
            'object_id': self.ids['Hopper'],
        }])

        node_ids, _ = self.index.candidate_nodes(decision, 'Blackwell')

        self.assertIn(self.ids['Hopper'], node_ids)

    def test_changed_reused_path_ancestor_scope_invalidates_snapshot(self):
        decision = self.decision(path_review=[{
            'path_id': 'path-a', 'position': 0, 'action': 'reuse', 'reason': 'Known scope',
            'object_id': self.ids['Hopper'],
        }])
        before = _snapshot(self.db, self.ticket_id)
        old = SimpleNamespace(detail=before.detail, index=before.index, tags=before.tags, related_evidence=[])

        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Changed Hopper scope' WHERE name='Hopper'")
        after = _snapshot(self.db, self.ticket_id)
        new = SimpleNamespace(detail=after.detail, index=after.index, tags=after.tags, related_evidence=[])

        self.assertFalse(catalog_unchanged(old, new, decision))

    def test_inspected_rejected_ticket_exposes_its_approved_path_prefix(self):
        reviewer = self.seed_ticket('path-reviewer', 'Next GPU')
        self.db.conn.execute('INSERT INTO ticket_inspections VALUES(?,?)', (reviewer['id'], self.ticket_id))
        self.db.conn.execute("UPDATE tickets SET status='completed' WHERE id=?", (self.ticket_id,))
        decision_id = 'decision-prefix-only'
        self.db.conn.execute(
            'INSERT INTO worker_decisions VALUES(?,?,?,?,?,?,?,?,?,?)',
            (decision_id, self.ticket_id, 'reject', 'reject', None, 'Blackwell', 'Terminal was rejected', '[]',
             '{"decision":"reject"}', 'now'),
        )
        self.db.conn.execute(
            'INSERT INTO message_tag_paths VALUES(?,?,?,?,?,?,?)',
            ('path-prefix-only', 'path-guard', 'Approved ancestor', 'worker', None, decision_id, 'now'),
        )
        self.db.conn.execute(
            'INSERT INTO message_tag_path_nodes VALUES(?,?,?,?,?,?)',
            ('path-prefix-only', 0, self.ids['Hopper'], 'Hopper', 'Hopper', 'GPU architecture'),
        )
        self.db.conn.commit()

        targets = inspection_targets(self.db, reviewer['id'], load_object_index(self.db))

        self.assertEqual([row['object']['name'] for row in targets.values()], ['Hopper'])

    def test_new_path_ancestor_name_is_a_canonical_collision_dependency(self):
        decision = self.decision(path_review=[{
            'path_id': 'path-a', 'position': 0, 'action': 'new', 'reason': 'Broader scope',
            'name': 'Data center accelerators', 'one_liner': 'Accelerators', 'scope_hint': 'Data center accelerators',
        }])

        _, names = self.index.candidate_nodes(decision, 'Blackwell')

        self.assertIn('data center accelerators', names)

    def test_concurrent_alias_for_new_path_ancestor_invalidates_snapshot(self):
        old_index = self.index
        old_tags = self.load_tags()
        decision = self.decision(path_review=[{
            'path_id': 'path-a', 'position': 0, 'action': 'new', 'reason': 'Broader scope',
            'name': 'Data center accelerators', 'one_liner': 'Accelerators', 'scope_hint': 'Data center accelerators',
        }])
        old = SimpleNamespace(detail=self.detail, index=old_index, tags=old_tags, related_evidence=[])

        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", ('[\"Data center accelerators\"]',))
        current = _snapshot(self.db, self.ticket_id)
        new = SimpleNamespace(detail=current.detail, index=current.index, tags=current.tags, related_evidence=[])

        self.assertFalse(catalog_unchanged(old, new, decision))

    def load_tags(self):
        import json

        return {row['name']: {**dict(row), 'aliases': json.loads(row['aliases_json'])}
                for row in self.db.all('SELECT * FROM tags ORDER BY name')}
