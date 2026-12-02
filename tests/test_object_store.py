import sqlite3
import tempfile
import unittest
from pathlib import Path

from demo_superagent1.db import Database


def add_tag(conn, name, kind='object'):
    conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                 (name, kind, '["Alias"]', 'Description', 'Scope', 'active', 'seed', 'now', None))


def add_message(conn, message_id, title='Original title', body='Original body'):
    conn.execute('INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)',
                 (message_id, 'fixture', 'news', title, body, '{}', message_id, 'pending', 1, 'now'))


def attach(conn, message_id, name):
    conn.execute('INSERT INTO message_tags VALUES (?,?,?,?,?,?,?)',
                 (message_id, name, 'fixture', 'why', 'Original title', None, None))


class ObjectStoreTest(unittest.TestCase):
    def test_object_index_exposes_stable_ids_and_metadata_after_reopening(self):
        from demo_superagent1 import objects

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'objects.sqlite'
            db = Database(path)
            try:
                with db.transaction() as conn:
                    add_tag(conn, 'Liquid-cooled CDU')
                    add_tag(conn, 'Legacy', 'entity')
                    obj = objects.ensure_object(conn, 'Liquid-cooled CDU')
                    self.assertEqual(objects.ensure_object(conn, 'Liquid-cooled CDU'), obj)
                    with self.assertRaises(ValueError):
                        objects.ensure_object(conn, 'Legacy')
                with self.assertRaisesRegex(RuntimeError, 'rollback'), db.transaction() as conn:
                    add_tag(conn, 'Rolled back')
                    objects.ensure_object(conn, 'Rolled back')
                    raise RuntimeError('rollback')
            finally:
                db.close()
            reopened = Database(path)
            try:
                self.assertEqual(objects.load_object_index(reopened), [{
                    'id': obj, 'name': 'Liquid-cooled CDU', 'aliases': ['Alias'],
                    'scope_hint': 'Scope', 'one_liner': 'Description',
                    'assignable': True, 'parents': [], 'has_children': False,
                }])
            finally:
                reopened.close()

    def test_local_reparenting_keeps_other_parents_and_deduplicates_messages(self):
        from demo_superagent1 import objects

        db = Database(':memory:')
        self.addCleanup(db.close)
        with db.transaction() as conn:
            ids = {}
            for name in ('Vendor', 'Other grouping', 'New product', 'Old product'):
                add_tag(conn, name)
                ids[name] = objects.ensure_object(conn, name)
            root, other, new, old = (ids[name] for name in ('Vendor', 'Other grouping', 'New product', 'Old product'))
            objects.apply_placement(conn, old, {'parent_ids': [root, other]}, 'first-review')
            objects.apply_placement(conn, other, {'parent_ids': [root]}, 'other-review')
            add_message(conn, 'shared')
            add_message(conn, 'direct')
            attach(conn, 'shared', 'Old product')
            attach(conn, 'shared', 'New product')
            attach(conn, 'direct', 'Vendor')
            change = {
                'parent_ids': ['new:group'],
                'new_nodes': [{'ref': 'new:group', 'name': 'Data center chips', 'scope_hint': 'Data center silicon',
                               'parent_ids': [root]}],
                'reparent': [{'child_id': old, 'remove_parent_ids': [root], 'add_parent_ids': ['new:group']}],
            }
            objects.apply_placement(conn, new, change, 'regroup-review')
            objects.apply_placement(conn, new, change, 'regroup-review')
            index = {obj['name']: obj for obj in objects.load_object_index(db)}
            group = index['Data center chips']
            self.assertFalse(group['assignable'])
            self.assertTrue(group['has_children'])
            self.assertEqual(group['parents'], [root])
            self.assertEqual(index['Old product']['id'], old)
            self.assertCountEqual(index['Old product']['parents'], [other, group['id']])
            self.assertEqual(index['New product']['parents'], [group['id']])
            self.assertEqual([msg['id'] for msg in objects.query_messages(db, root)], ['direct'])
            self.assertCountEqual([msg['id'] for msg in objects.query_messages(db, root, True)], ['direct', 'shared'])
            self.assertEqual([msg['id'] for msg in objects.query_messages(db, group['id'], True)], ['shared'])
            self.assertEqual(db.one('SELECT COUNT(*) FROM message_tags')[0], 3)

    def test_placement_rejects_an_unknown_id_or_cycle_and_rolls_back_groups(self):
        from demo_superagent1 import objects

        db = Database(':memory:')
        self.addCleanup(db.close)
        with db.transaction() as conn:
            add_tag(conn, 'Root')
            add_tag(conn, 'Child')
            root = objects.ensure_object(conn, 'Root')
            child = objects.ensure_object(conn, 'Child')
            objects.apply_placement(conn, child, {'parent_ids': [root]}, 'first-review')
            baseline = objects.load_object_index(db)
            for parent, reason in ((child, 'cycle'), ('missing', 'Unknown object')):
                change = {'parent_ids': ['new:group'], 'new_nodes': [
                    {'ref': 'new:group', 'name': 'Transient group', 'parent_ids': [parent]},
                ]}
                with self.assertRaisesRegex(ValueError, reason):
                    objects.apply_placement(conn, root, change, 'failed-review')
                self.assertEqual(objects.load_object_index(db), baseline)
            objects.apply_placement(conn, child, {'parent_ids': []}, 'root-review')
            self.assertFalse(next(obj for obj in objects.load_object_index(db) if obj['id'] == root)['has_children'])

    def test_existing_observation_rows_survive_reopen(self):
        from demo_superagent1 import objects

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'historical.sqlite'
            db = Database(path)
            with db.transaction() as conn:
                add_tag(conn, 'Yield')
                identity = objects.ensure_object(conn, 'Yield')
                add_message(conn, 'm1', 'Yield fell', 'The yield fell five basis points.')
                attach(conn, 'm1', 'Yield')
                conn.execute('CREATE TABLE object_observations(id INTEGER PRIMARY KEY, message_id TEXT, status TEXT)')
                conn.execute('INSERT INTO object_observations VALUES (1, ?, ?)', ('m1', 'fell'))
            db.close()
            db = Database(path)
            self.addCleanup(db.close)
            self.assertEqual([tuple(row) for row in db.all('SELECT * FROM object_observations')], [(1, 'm1', 'fell')])
            self.assertEqual([row['body'] for row in objects.query_messages(db, identity)],
                             ['The yield fell five basis points.'])

    def test_existing_tag_rows_and_direct_assignments_survive_upgrade(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'legacy.sqlite'
            conn = sqlite3.connect(path)
            conn.executescript('''
                PRAGMA foreign_keys = ON;
                CREATE TABLE messages (
                    id TEXT PRIMARY KEY, origin TEXT NOT NULL, etype TEXT NOT NULL,
                    title TEXT NOT NULL, body TEXT NOT NULL, raw_json TEXT NOT NULL,
                    content_hash TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                    revision INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
                );
                CREATE TABLE tags (
                    name TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('entity','theme','asset')),
                    aliases_json TEXT NOT NULL DEFAULT '[]', one_liner TEXT NOT NULL DEFAULT '',
                    scope_hint TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active',
                    created_by TEXT NOT NULL, created_at TEXT NOT NULL, source_proposal_id TEXT
                );
                CREATE INDEX fixture_tags_kind ON tags(kind);
                CREATE TABLE message_tags (
                    message_id TEXT NOT NULL REFERENCES messages(id), tag_name TEXT NOT NULL REFERENCES tags(name),
                    source TEXT NOT NULL, why TEXT NOT NULL, quote TEXT NOT NULL,
                    proposal_id TEXT, decision_id TEXT, PRIMARY KEY(message_id, tag_name)
                );
            ''')
            add_tag(conn, 'Legacy', 'entity')
            add_message(conn, 'legacy-message')
            attach(conn, 'legacy-message', 'Legacy')
            conn.commit()
            conn.close()

            db = Database(path)
            self.addCleanup(db.close)
            with db.transaction() as conn:
                add_tag(conn, 'New object')
            self.assertEqual(tuple(db.one('SELECT * FROM tags WHERE name=?', ('Legacy',))),
                             ('Legacy', 'entity', '["Alias"]', 'Description', 'Scope', 'active', 'seed', 'now', None))
            self.assertEqual(db.one('SELECT tag_name FROM message_tags')[0], 'Legacy')
            self.assertIsNotNone(db.one("SELECT name FROM sqlite_master WHERE name='fixture_tags_kind'"))
            self.assertEqual(db.all('PRAGMA foreign_key_check'), [])
            with self.assertRaises(sqlite3.IntegrityError), db.transaction() as conn:
                attach(conn, 'legacy-message', 'Missing')


if __name__ == '__main__':
    unittest.main()
