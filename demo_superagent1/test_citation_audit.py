from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from demo_superagent1.db import Database, SCHEMA
from demo_superagent1.model import ModelAdapter
from demo_superagent1.pipeline import ingest_message, list_pending_tickets


class CitationAuditTests(unittest.TestCase):
    url = 'https://example.com/acme'

    def test_additive_migration_preserves_legacy_citation(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'legacy.sqlite'
            with closing(sqlite3.connect(path)) as conn:
                conn.executescript(SCHEMA)
                conn.execute('DROP TABLE external_citations')
                conn.execute('CREATE TABLE external_citations(id TEXT PRIMARY KEY,ticket_id TEXT,source_url TEXT,quote TEXT,source_type TEXT,created_at TEXT)')
                conn.execute('INSERT INTO external_citations VALUES (?,?,?,?,?,?)', ('x','t',self.url,'Acme','authority','now'))
                conn.commit()
            for _ in range(2):
                with closing(Database(path)) as db:
                    row = dict(db.one('SELECT * FROM external_citations'))
                    self.assertEqual((row['quote'], row.get('verified'), row.get('fetch_status'), row.get('verified_at')),
                                     ('Acme', 0, None, None))
                    self.assertIn('verified_at', row)

    def test_resubmission_keeps_legacy_verification_metadata(self):
        from demo_superagent1.citation_audit import store_citations
        from demo_superagent1.db import stable_id

        with closing(Database(':memory:')) as db:
            ingest_message(db, {'id': 'legacy', 'title': 'Acme'}, ModelAdapter('fake'))
            tid = list_pending_tickets(db)[0]['id']
            citation_id = stable_id('external-citation', tid, self.url, 'Acme')
            with db.transaction() as conn:
                conn.execute('''INSERT INTO external_citations
                    (id,ticket_id,source_url,quote,created_at,verified,fetch_status,verified_at)
                    VALUES (?,?,?,?,?,1,'HTTP 200','audit-time')''',
                             (citation_id, tid, self.url, 'Acme', 'original-time'))
                store_citations(conn, tid, [{'source_url': self.url, 'quote': 'Acme'}])
            self.assertEqual([tuple(r) for r in db.all(
                'SELECT id,created_at,verified,fetch_status,verified_at FROM external_citations')],
                [(citation_id, 'original-time', 1, 'HTTP 200', 'audit-time')])

    def test_existing_tag_only_completes_skipped_worker_stage(self):
        with closing(Database(':memory:')) as db:
            model = ModelAdapter('fake')
            db.conn.execute("INSERT INTO tags VALUES ('Acme','entity','[]','','','active','seed','now',NULL)")
            db.conn.commit()
            ingest_message(db, {'id':'direct','title':'Acme','body':'Acme'}, model)
            self.assertEqual(db.one("SELECT count(*) FROM stage_ledger WHERE message_id='direct' AND status='completed'")[0], 7)
