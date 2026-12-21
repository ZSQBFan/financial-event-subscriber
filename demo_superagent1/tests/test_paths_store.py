import tempfile
import unittest
from pathlib import Path

from demo_superagent1.db import Database
from demo_superagent1.objects import ensure_object
from demo_superagent1.tests.test_object_store import add_message, add_tag


class PathsStoreTest(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        with self.db.transaction() as conn:
            add_message(conn, 'm', 'A B C D', 'A B C D')
            self.ids = {}
            for name in ('A', 'B', 'C', 'D'):
                add_tag(conn, name)
                self.ids[name] = ensure_object(conn, name)

    def path(self, *names, path_id='path_fixture'):
        return {'path_id': path_id, 'why': 'Original discussion', 'nodes': [
            {'object_id': self.ids[name], 'name': name, 'quote': name} for name in names]}

    def test_paths_round_trip_and_direct_union_are_idempotent(self):
        from demo_superagent1.paths import save_path, load_paths

        path = self.path('A', 'C')
        with self.db.transaction() as conn:
            save_path(conn, 'm', path, source='tagger')
            save_path(conn, 'm', path, source='tagger')
            save_path(conn, 'm', self.path('B', 'C', path_id='path_other'), source='worker')
        self.assertEqual(load_paths(self.db, 'm'), [path, self.path('B', 'C', path_id='path_other')])
        self.assertEqual({r['tag_name'] for r in self.db.all('SELECT * FROM message_tags')}, {'A', 'B', 'C'})
        self.assertEqual(self.db.all('SELECT * FROM object_edges'), [])
        self.assertIsNotNone(self.db.one("SELECT 1 FROM handoff_refresh_queue WHERE message_id='m'"))

    def test_queries_match_an_ordered_subsequence_within_one_path(self):
        from demo_superagent1.paths import save_path, query_path_messages

        with self.db.transaction() as conn:
            save_path(conn, 'm', self.path('A', 'B', 'C'), source='worker')
            save_path(conn, 'm', self.path('D', 'C', path_id='second'), source='worker')
        query = lambda *names, **kw: [r['id'] for r in query_path_messages(
            self.db, [self.ids[n] for n in names], **kw)]
        self.assertEqual(query('A', 'C'), ['m'])
        self.assertEqual(query('B', 'C'), ['m'])
        self.assertEqual(query('B', 'C', start=True), [])
        self.assertEqual(query('A', 'C', start=True), ['m'])
        self.assertEqual(query('C'), ['m'])
        self.assertEqual(query('C', 'A'), [])
        self.assertEqual(query('A', 'D'), [])
        with self.assertRaises(ValueError):
            query_path_messages(self.db, [])
        with self.assertRaisesRegex(ValueError, 'Unknown object'):
            query_path_messages(self.db, [self.ids['A'], 'missing'])

    def test_explicit_replacement_recomputes_union_and_preserves_delivery(self):
        from demo_superagent1.paths import save_path, replace_path, load_paths

        old = self.path('A', 'C')
        new = self.path('B', 'C')
        with self.db.transaction() as conn:
            save_path(conn, 'm', old, source='tagger')
            save_path(conn, 'm', self.path('A', path_id='other'), source='worker')
            conn.execute("INSERT INTO handoffs(message_id,revision,event_id,payload_json,status,created_at) "
                         "VALUES ('m',1,'event','original payload','ready','now')")
        with self.db.transaction() as conn:
            with self.assertRaisesRegex(ValueError, 'Conflicting content'):
                save_path(conn, 'm', new, source='worker')
            replace_path(conn, 'm', new, source='worker')
        self.assertEqual(load_paths(self.db, 'm'), [self.path('A', path_id='other'), new])
        self.assertEqual({r[0] for r in self.db.all('SELECT tag_name FROM message_tags')}, {'A', 'B', 'C'})
        with self.db.transaction() as conn:
            replace_path(conn, 'm', self.path('D'), source='worker')
        self.assertEqual({r[0] for r in self.db.all('SELECT tag_name FROM message_tags')}, {'A', 'D'})
        self.assertEqual(self.db.one('SELECT payload_json FROM handoffs')[0], 'original payload')
        self.assertIsNotNone(self.db.one("SELECT 1 FROM handoff_refresh_queue WHERE message_id='m'"))

    def test_invalid_path_input_never_leaves_partial_state(self):
        from demo_superagent1.paths import save_path, load_paths, replace_path

        valid = self.path('A')
        with self.db.transaction() as conn:
            save_path(conn, 'm', valid, source='tagger')
            baseline = [tuple(r) for r in self.db.all('SELECT * FROM message_tags')]
            invalid = [self.path('A', 'A'), {'why': 'why', 'nodes': []}, self.path('B', 'C')]
            invalid[-1]['nodes'][-1]['quote'] = 'Invented words'
            unknown = self.path('B')
            unknown['nodes'][0]['object_id'] = 'missing'
            invalid.append(unknown)
            mismatch = self.path('B')
            mismatch['nodes'][0]['name'] = 'A'
            invalid.append(mismatch)
            for path in invalid:
                with self.subTest(path=path), self.assertRaises(ValueError):
                    save_path(conn, 'm', path, source='worker')
                self.assertEqual(load_paths(self.db, 'm'), [valid])
                self.assertEqual([tuple(r) for r in self.db.all('SELECT * FROM message_tags')], baseline)
            invalid[-1]['nodes'][0]['quote'] = 'Invented'
            with self.assertRaises(ValueError):
                replace_path(conn, 'm', invalid[-1], source='worker')
            self.assertEqual(load_paths(self.db, 'm'), [valid])

    def test_outer_rollback_and_reopen_preserve_atomic_paths(self):
        from demo_superagent1.paths import save_path, load_paths

        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / 'paths.sqlite'
            db = Database(database_path)
            try:
                with db.transaction() as conn:
                    add_message(conn, 'm', 'A', 'A')
                    add_tag(conn, 'A')
                    identity = ensure_object(conn, 'A')
                path = {'why': 'Original discussion', 'nodes': [
                    {'object_id': identity, 'name': 'A', 'quote': 'A'}]}
                with self.assertRaisesRegex(RuntimeError, 'rollback'), db.transaction() as conn:
                    save_path(conn, 'm', path, source='worker')
                    raise RuntimeError('rollback')
                self.assertEqual(load_paths(db, 'm'), [])
                self.assertEqual(db.all('SELECT * FROM message_tags'), [])
                with db.transaction() as conn:
                    generated = save_path(conn, 'm', path, source='worker')
            finally:
                db.close()
            db = Database(database_path)
            try:
                with db.transaction() as conn:
                    self.assertEqual(save_path(conn, 'm', path, source='worker'), generated)
                self.assertEqual(load_paths(db, 'm'), [dict(path, path_id=generated)])
            finally:
                db.close()


if __name__ == '__main__':
    unittest.main()
