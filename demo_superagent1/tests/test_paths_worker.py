import json
import unittest

from demo_superagent1.db import Database, now
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.flow.worker import apply_worker_decision, WorkerFormatError
from demo_superagent1.objects import ensure_object


class PathsWorkerTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.mid = 'article'
        self.message = {'id': self.mid, 'title': 'NVIDIA architecture Hopper', 'body': ''}
        self.parent = self.seed('NVIDIA')
        self.leaf = self.seed('Hopper')
        self.path = {'path_id': 'path_article', 'why': 'Architecture report', 'nodes': [
            {'object_id': self.parent, 'name': 'NVIDIA', 'quote': 'NVIDIA'},
            {'name': 'NVIDIA architecture', 'scope_hint': 'NVIDIA architectures', 'quote': 'NVIDIA architecture'},
            {'object_id': self.leaf, 'name': 'Hopper', 'quote': 'Hopper'}]}
        self.candidate = {'name': 'Hopper', 'kind': 'object', 'quote': 'Hopper',
                          'why': 'Architecture report', 'path': self.path}
        stamp = now()
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at) VALUES(?,?,?,?,?,?,?,?)',
                         (self.mid, 'test', 'news', self.message['title'], '', json.dumps(self.message), 'hash', stamp))
            conn.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                         ('proposal', 'Hopper', 'object', 'Architecture report', 'Hopper', 'tagger', 'pending', json.dumps(self.candidate), stamp))
            conn.execute('INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at) VALUES(?,?,?,?,?,?,?,?,?)',
                         ('ticket', 'tag_review', 'queued', 'Review Hopper', 'Review path', 'Hopper', 'object', stamp, stamp))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         ('ticket', self.mid, 'proposal', 'Hopper', 'Architecture report', stamp))
        set_stage(self.db, self.mid, 'tagger', 'completed', result={'proposals': [self.candidate]})

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', now(), None))
            return ensure_object(conn, name)

    def decision(self):
        return {'decision': 'approve', 'kind': 'object', 'tag_name': 'Hopper', 'aliases': [],
                'research_body': 'Research supports each original node; directory relation is separate.',
                'external_citations': [{'source_url': 'https://example.test/architecture', 'quote': 'NVIDIA architecture includes Hopper'}],
                'path_review': [
                    {'path_id': 'path_article', 'position': 0, 'action': 'reuse', 'object_id': self.parent, 'reason': 'The company is discussed.'},
                    {'path_id': 'path_article', 'position': 1, 'action': 'new', 'ref': 'new:architecture',
                     'name': 'NVIDIA architecture', 'one_liner': 'NVIDIA architectures',
                     'scope_hint': 'NVIDIA architectures', 'reason': 'Architectures are independently trackable.'}]}

    def test_approved_prefixes_and_existing_terminal_are_saved_without_implied_directory_edges(self):
        apply_worker_decision(self.db, 'ticket', self.decision())
        self.assertEqual(['Hopper', 'NVIDIA', 'NVIDIA architecture'],
                         [r[0] for r in self.db.all('SELECT tag_name FROM message_tags ORDER BY tag_name')])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM object_edges')[0])
        from demo_superagent1.paths import load_paths
        self.assertEqual(['NVIDIA', 'NVIDIA architecture', 'Hopper'],
                         [n['name'] for n in load_paths(self.db, self.mid)[0]['nodes']])

    def test_path_review_can_commit_without_external_citations_when_local_evidence_suffices(self):
        decision = self.decision()
        decision['external_citations'] = []
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(0, self.db.one('SELECT count(*) FROM external_citations')[0])
        self.assertEqual(1, self.db.one('SELECT count(*) FROM message_tag_paths')[0])

    def test_same_new_prefix_in_independent_paths_creates_one_object(self):
        other = json.loads(json.dumps(self.path))
        other['path_id'] = 'path_other'
        candidate = {**self.candidate, 'path': other}
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                         ('proposal_other', 'Hopper', 'object', other['why'], 'Hopper', 'tagger', 'pending', json.dumps(candidate), now()))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         ('ticket', self.mid, 'proposal_other', 'Hopper', other['why'], now()))
        set_stage(self.db, self.mid, 'tagger', 'completed', result={'proposals': [self.candidate, candidate]})
        decision = self.decision()
        decision['path_review'].extend([{**row, 'path_id': 'path_other', **({'ref': 'new:other'} if row['action'] == 'new' else {})}
                                        for row in list(decision['path_review'])])
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(1, self.db.one("SELECT count(*) FROM tags WHERE name='NVIDIA architecture'")[0])
        self.assertEqual(2, self.db.one('SELECT count(*) FROM message_tag_paths')[0])

    def test_rejected_terminal_parent_ids_is_ambiguous_and_rolls_back(self):
        top = self.seed('Semiconductors')
        decision = self.decision()
        decision['decision'] = 'reject'
        decision['placement'] = {'parent_ids': [top]}
        with self.assertRaisesRegex(ValueError, 'parent_ids'):
            apply_worker_decision(self.db, 'ticket', decision)
        self.assertIsNone(self.db.one("SELECT name FROM tags WHERE name='NVIDIA architecture'"))
        self.assertEqual(0, self.db.one('SELECT count(*) FROM worker_decisions')[0])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM object_edges')[0])

    def test_reject_one_prefix_keeps_other_nodes_and_records_rejection(self):
        decision = self.decision()
        decision['path_review'][1] = {'path_id': self.path['path_id'], 'position': 1,
                                      'action': 'reject', 'source': self.mid, 'quote': self.message['title'],
                                      'reason': 'Architecture here describes Hopper, not a separate subject.'}
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(['Hopper', 'NVIDIA'], [r[0] for r in self.db.all('SELECT tag_name FROM message_tags ORDER BY tag_name')])
        stored = json.loads(self.db.one('SELECT raw_json FROM worker_decisions')[0])
        self.assertEqual('reject', stored['path_review'][1]['action'])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM object_edges')[0])

    def test_rejected_terminal_retains_valid_prefixes(self):
        decision = self.decision()
        decision['decision'] = 'reject'
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(['NVIDIA', 'NVIDIA architecture'], [r[0] for r in self.db.all('SELECT tag_name FROM message_tags ORDER BY tag_name')])
        self.assertEqual('rejected', self.db.one('SELECT status FROM tag_proposals')[0])

    def test_reused_terminal_accepts_explicit_prefix_and_directory_only_parent(self):
        decision = self.decision()
        decision['placement'] = {
            'parent_ids': ['new:architecture'],
            'new_nodes': [{'ref': 'new:portfolio', 'name': 'NVIDIA products', 'one_liner': 'Product portfolio',
                           'scope_hint': 'All NVIDIA products', 'parent_ids': [self.parent]}],
            'reparent': [{'child_id': 'new:architecture', 'remove_parent_ids': [], 'add_parent_ids': ['new:portfolio']}]}
        apply_worker_decision(self.db, 'ticket', decision)
        directory = self.db.one("SELECT id FROM object_nodes WHERE tag_name='NVIDIA products'")[0]
        self.assertIsNone(self.db.one("SELECT tag_name FROM message_tags WHERE tag_name='NVIDIA products'"))
        self.assertEqual([directory], [r[0] for r in self.db.all("SELECT parent_id FROM object_edges WHERE child_id=(SELECT id FROM object_nodes WHERE tag_name='NVIDIA architecture')")])
        self.assertIsNotNone(self.db.one("SELECT created_by_decision_id FROM object_nodes WHERE tag_name='NVIDIA architecture'")[0])
        self.assertTrue(apply_worker_decision(self.db, 'ticket', decision)['idempotent'])

    def test_missing_prefix_verdict_has_repair_pointer(self):
        decision = self.decision()
        decision['path_review'].pop()
        with self.assertRaises(WorkerFormatError) as caught:
            apply_worker_decision(self.db, 'ticket', decision)
        self.assertIn('/path_review', caught.exception.feedback)
        self.assertEqual(0, self.db.one('SELECT count(*) FROM message_tags')[0])

    def test_directory_cycle_rolls_back_new_prefix_decision_and_paths(self):
        decision = self.decision()
        decision['placement'] = {'parent_ids': ['new:architecture'],
                                 'reparent': [{'child_id': 'new:architecture', 'add_parent_ids': [self.leaf]}]}
        with self.assertRaisesRegex(ValueError, 'cycle'):
            apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(2, self.db.one('SELECT count(*) FROM tags')[0])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM worker_decisions')[0])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM message_tag_paths')[0])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM message_tags')[0])

    def test_new_prefix_can_use_local_evidence_when_terminal_is_reused(self):
        decision = self.decision()
        del decision['external_citations']
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(3, self.db.one('SELECT count(*) FROM tags')[0])
        self.assertEqual(1, self.db.one('SELECT count(*) FROM message_tag_paths')[0])

    def test_malformed_path_and_placement_fields_return_repair_pointers(self):
        cases = [
            ('/path_review', {'path_review': None}),
            ('/path_review/0/name', {'row': 0, 'name': 'unexpected'}),
            ('/path_review/1/object_id', {'row': 1, 'object_id': self.parent}),
            ('/path_review/1/name', {'row': 1, 'action': 'reject'}),
            ('/placement', {'placement': []}),
            ('/placement/parent_ids', {'placement': {'parent_ids': 'bad'}}),
            ('/placement/reparent/0/child_id', {'placement': {'reparent': [{}]}}),
            ('/placement/new_nodes/0/ref', {'placement': {'new_nodes': [{'ref': 'new:architecture'}]}}),
        ]
        for expected, patch in cases:
            with self.subTest(expected=expected, patch=patch):
                decision = self.decision()
                patch = dict(patch)
                if 'row' in patch:
                    decision['path_review'][patch.pop('row')].update(patch)
                else:
                    decision.update(patch)
                with self.assertRaises(WorkerFormatError) as caught:
                    apply_worker_decision(self.db, 'ticket', decision)
                self.assertIn(expected, caught.exception.feedback)
                self.assertEqual(0, self.db.one('SELECT count(*) FROM worker_decisions')[0])

    def test_path_changes_handles_null_review(self):
        from demo_superagent1.flow.path_review import path_changes
        self.assertFalse(path_changes({'path_review': None}))

    def test_complete_prompt_example_executes_with_two_new_prefix_refs(self):
        from pathlib import Path
        from demo_superagent1.paths import load_paths
        prompt = (Path(__file__).parents[1] / 'prompts' / 'worker-review-output.txt').read_text()
        decision = json.loads(prompt.split('```json\n', 1)[1].split('\n```', 1)[0])
        from ..flow.edge_review import edge_errors
        self.assertEqual(edge_errors(decision, require=True), {})
        collection = self.seed('馆藏')
        viola = self.seed('中提琴')
        for edge in decision['edge_reviews']:
            if edge['parent_id'] == 'obj_collection':
                edge['parent_id'] = collection
            if edge['child_id'] == 'obj_viola':
                edge['child_id'] = viola
        decision['path_review'][0]['object_id'] = collection
        decision['placement']['reparent'][0]['add_parent_ids'] = [collection]
        decision['placement']['reparent'][2].update(child_id=viola, remove_parent_ids=[collection])
        decision['external_citations'] = [{'source_url': 'https://fixture.example/museum-instruments',
                                           'quote': 'Fixture material covers bowed string instruments.'}]
        self.path = {'path_id': 'path_17', 'why': 'Instrument collection report', 'nodes': [
            {'object_id': collection, 'name': '馆藏', 'quote': '馆藏'},
            {'name': '乐器', 'scope_hint': '馆藏乐器及其各方面动态。', 'quote': '乐器'},
            {'name': '弦乐器', 'scope_hint': '馆藏弦乐器及其各方面动态。', 'quote': '弦乐器'},
            {'name': '小提琴', 'scope_hint': decision['scope_hint'], 'quote': '小提琴'}]}
        self.candidate = {'name': '小提琴', 'kind': 'object', 'quote': '小提琴',
                          'why': self.path['why'], 'path': self.path}
        self.message['title'] = '馆藏 乐器 弦乐器 小提琴'
        with self.db.transaction() as conn:
            conn.execute('UPDATE messages SET title=?,raw_json=?', (self.message['title'], json.dumps(self.message)))
            conn.execute('UPDATE tag_proposals SET proposed_name=?,quote=?,raw_json=?',
                         ('小提琴', '小提琴', json.dumps(self.candidate)))
            conn.execute('UPDATE tickets SET proposed_name=?', ('小提琴',))
            conn.execute('UPDATE ticket_evidence SET quote=?', ('小提琴',))
            conn.execute('INSERT INTO object_edges VALUES(?,?,?)', (viola, collection, 'fixture'))
        set_stage(self.db, self.mid, 'tagger', 'completed', result={'proposals': [self.candidate]})
        apply_worker_decision(self.db, 'ticket', decision)
        nodes = load_paths(self.db, self.mid)[0]['nodes']
        self.assertEqual(['馆藏', '乐器', '弦乐器', '小提琴'],
                          [node['name'] for node in nodes])
        bowed = self.db.one("SELECT id FROM object_nodes WHERE tag_name='弓弦乐器'")[0]
        for child, parent in ((nodes[1]['object_id'], collection),
                              (nodes[2]['object_id'], nodes[1]['object_id']),
                              (bowed, nodes[2]['object_id']), (nodes[3]['object_id'], bowed), (viola, bowed)):
            self.assertEqual([parent], [row[0] for row in self.db.all(
                'SELECT parent_id FROM object_edges WHERE child_id=?', (child,))])
        self.assertIsNone(self.db.one("SELECT tag_name FROM message_tags WHERE tag_name='弓弦乐器'"))

    def test_rejected_terminal_can_be_resolved_without_external_citations(self):
        decision = self.decision()
        decision['decision'] = 'reject'
        del decision['external_citations']
        apply_worker_decision(self.db, 'ticket', decision)
        self.assertEqual(1, self.db.one('SELECT count(*) FROM worker_decisions')[0])

    def test_replacement_retains_approved_prefix_materials_and_explicit_placement(self):
        decision = self.decision()
        decision['decision'] = 'reject'
        decision['placement'] = {'reparent': [{'child_id': 'new:architecture',
                                               'add_parent_ids': [self.parent]}]}
        apply_worker_decision(self.db, 'ticket', decision, rejection_resolution={
            'action': 'existing', 'tag_name': 'Hopper', 'reason': 'Existing scope applies.'})
        self.assertEqual(1, self.db.one('SELECT count(*) FROM external_citations')[0])
        self.assertEqual([self.parent], [row[0] for row in self.db.all(
            "SELECT parent_id FROM object_edges WHERE child_id=(SELECT id FROM object_nodes WHERE tag_name='NVIDIA architecture')")])


if __name__ == '__main__':
    unittest.main()
