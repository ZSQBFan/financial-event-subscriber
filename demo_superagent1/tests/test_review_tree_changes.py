"""Deterministic interleavings between Worker snapshot and guarded commit."""
import json
from unittest.mock import patch

from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.model import ModelAdapter
from demo_superagent1.objects import apply_placement, ensure_object, query_messages
from demo_superagent1.tests.review_tree_fixture import TreeCase
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result


class ReviewTreeChanges(TreeCase):
    def start(self, name='Blackwell', parent='NVIDIA'):
        self.name = name
        ticket = self.propose('news', name, parent)
        self.model = ModelAdapter('live')
        self.coordinator = ReviewCoordinator(self.db, self.model)
        self.claim = self.coordinator.claim(ticket)
        self.approval = {
            'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
            'one_liner': name, 'scope_hint': name, 'research_body': 'New component',
            'placement': {'parent_ids': [self.ids[parent]]},
            'external_citations': [fixture_citation('device', name)],
        }
        response = live_review_result(self.approval, 'live', 'fixture', '', 0)
        with patch.object(self.model, 'request', return_value=response) as initial:
            self.review = self.coordinator.prepare_serial(self.claim)
        initial.assert_called_once()
        self.assertIsNone(self.db.one('SELECT 1 FROM worker_decisions'))

    def add_object(self, name, parent):
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO tags(name,kind,one_liner,scope_hint,created_by,created_at)
                            VALUES (?, 'object', ?, ?, 'fixture', 'now')''', (name, name, name))
            node = ensure_object(conn, name)
            apply_placement(conn, node, {'parent_ids': [self.ids[parent]]}, 'other')
        return node

    def finish(self, *, expected, changed=None, revision=None, target=None):
        reply = {'action': 'keep', 'reason': 'No change to the proposed scope'}
        if revision:
            reply = {'action': 'revise', 'reason': 'Resolve collision', 'decision': revision}
        response = live_review_result(reply, 'live', 'fixture', '', 0)
        with patch.object(self.model, 'request', side_effect=[response]) as followup:
            result = self.coordinator.commit(self.claim, self.review)
        self.assertEqual(result['conflicts'], expected, result)
        self.assertEqual(result['re_reviews'], expected)
        self.assertEqual(followup.call_count, expected)
        if expected:
            changes = followup.call_args.args[1]['changes']
            self.assertIn(changed, [(row['after'] or row['before'])['name'] for row in changes['catalog']])
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM review_claims')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)
        self.assertEqual([tuple(row) for row in self.db.all('SELECT message_id,tag_name,quote FROM message_tags')],
                         [('news', target or self.name, self.name)])
        handoff, = self.db.all('SELECT status,payload_json FROM handoffs')
        self.assertEqual(handoff['status'], 'ready')
        payload = json.loads(handoff['payload_json'])
        self.assertEqual([tag['tag_name'] for tag in payload['tags']], [target or self.name])

    def test_unrelated_definition_change(self):
        self.start()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Reactor output' WHERE name='Nuclear'")
        self.finish(expected=0, changed='Nuclear')

    def test_unrelated_alias_added(self):
        self.start()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", (json.dumps(['Atomic power']),))
        self.finish(expected=0, changed='Nuclear')

    def test_other_tree_adds_candidate_as_alias(self):
        self.start('Atlas')
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET aliases_json=? WHERE name='Nuclear'", (json.dumps(['Atlas']),))
        revised = dict(self.approval, decision='approve_with_changes', change='rename', tag_name='Atlas GPU')
        self.finish(expected=1, changed='Nuclear', revision=revised, target='Atlas GPU')
        self.assertIsNone(self.db.one("SELECT 1 FROM tags WHERE name='Atlas'"))

    def test_other_tree_takes_candidate_name(self):
        self.start('Atlas')
        existing = self.add_object('Atlas', 'Power')
        revised = dict(self.approval, decision='approve_with_changes', change='rename', tag_name='Atlas GPU')
        self.finish(expected=1, changed='Atlas', revision=revised, target='Atlas GPU')
        self.assertEqual(query_messages(self.db, existing), [])
        self.assertEqual([r['id'] for r in query_messages(self.db, self.ids['NVIDIA'], True)], ['news'])

    def test_sibling_definition_changes(self):
        self.start()
        with self.db.transaction() as conn:
            conn.execute("UPDATE tags SET scope_hint='Hopper series and successors' WHERE name='Hopper'")
        self.finish(expected=1, changed='Hopper')

    def test_second_parent_path_overlaps(self):
        self.start('Plate X', 'Accelerator Cold Plates')
        self.add_object('Immersion Cooling', 'Cooling')
        self.finish(expected=1, changed='Immersion Cooling')
        for root in ('Semiconductors', 'Cooling'):
            self.assertEqual([r['id'] for r in query_messages(self.db, self.ids[root], True)], ['news'])

    def test_move_ancestor_to_different_tree(self):
        self.start('Cold Plate', 'Hopper')
        with self.db.transaction() as conn:
            apply_placement(conn, self.ids['NVIDIA'], {'parent_ids': [self.ids['Cooling']]}, 'move')
        self.finish(expected=1, changed='NVIDIA')
        self.assertEqual(query_messages(self.db, self.ids['Semiconductors'], True), [])
        self.assertEqual([r['id'] for r in query_messages(self.db, self.ids['Cooling'], True)], ['news'])

    def test_unrelated_addition_control(self):
        self.start()
        self.add_object('Wind', 'Power')
        self.finish(expected=0)
