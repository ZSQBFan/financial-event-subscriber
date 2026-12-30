from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from demo_superagent1.cli import main
from demo_superagent1.db import Database
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import save_path
from demo_superagent1.tests.paths_acceptance_fixture import TypedPathsAcceptanceModel, existing, path
from demo_superagent1.tests.test_object_store import add_message, add_tag
from scripts.sa1_replay import main as replay_main


class PathsCliTest(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.directory / 'source.sqlite'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        with self.db.transaction() as conn:
            self.ids = {}
            for name in ('A', 'B', 'C', 'D', 'Unused'):
                add_tag(conn, name)
                self.ids[name] = ensure_object(conn, name)
            add_message(conn, 'm1', 'A B C D', 'Original A B C D')
            add_message(conn, 'empty')
            save_path(conn, 'm1', self.tag_path('p1', 'A', 'B', 'C'), source='fixture')

    def tag_path(self, path_id, *names):
        return {'path_id': path_id, 'why': 'Article evidence', 'nodes': [
            {'object_id': self.ids[name], 'name': name, 'quote': name} for name in names]}

    def cli(self, *args):
        text = StringIO()
        with patch('sys.argv', ['sa1', '--db', str(self.path), *args]), \
                redirect_stdout(text), redirect_stderr(StringIO()):
            code = main()
        return code, json.loads(text.getvalue())

    def test_message_paths_returns_original_order_and_evidence(self):
        code, output = self.cli('message-paths', 'm1')
        self.assertEqual(code, 0)
        self.assertEqual(output, {'message_id': 'm1', 'tag_paths': [self.tag_path('p1', 'A', 'B', 'C')]})

    def test_message_paths_distinguishes_missing_message_from_empty_paths(self):
        self.assertEqual(self.cli('message-paths', 'empty'), (0, {'message_id': 'empty', 'tag_paths': []}))
        code, output = self.cli('message-paths', 'missing')
        self.assertEqual(code, 1)
        self.assertIn('missing', output['error'])

    def test_path_history_matches_order_on_one_path_and_deduplicates(self):
        with self.db.transaction() as conn:
            save_path(conn, 'm1', self.tag_path('p2', 'A', 'D', 'C'), source='fixture')
            add_message(conn, 'cross', 'A B C D', 'Original A B C D')
            save_path(conn, 'cross', self.tag_path('p3', 'A', 'B'), source='fixture')
            save_path(conn, 'cross', self.tag_path('p4', 'D', 'C'), source='fixture')
        code, output = self.cli('path-history', self.ids['A'], self.ids['C'])
        self.assertEqual(code, 0)
        self.assertEqual(output['object_ids'], [self.ids['A'], self.ids['C']])
        self.assertFalse(output['start'])
        self.assertEqual([(row['id'], row['body']) for row in output['messages']], [('m1', 'Original A B C D')])
        self.assertEqual(self.cli('path-history', self.ids['C'], self.ids['A'])[1]['messages'], [])

    def test_path_history_start_requires_first_id_to_be_path_start(self):
        code, output = self.cli('path-history', self.ids['A'], self.ids['C'], '--start')
        self.assertEqual(code, 0)
        self.assertTrue(output['start'])
        self.assertEqual([row['id'] for row in output['messages']], ['m1'])
        self.assertEqual(self.cli('path-history', self.ids['B'], self.ids['C'], '--start')[1]['messages'], [])

    def test_path_history_rejects_each_unknown_id_and_accepts_unused_object(self):
        self.assertEqual(self.cli('path-history', self.ids['Unused'])[1]['messages'], [])
        for object_ids in [('missing',), (self.ids['A'], 'missing')]:
            with self.subTest(object_ids=object_ids):
                code, output = self.cli('path-history', *object_ids)
                self.assertEqual(code, 1)
                self.assertIn('missing', output['error'])


class PathsReplaySummaryTest(unittest.TestCase):
    def test_replay_manifest_counts_paths_and_directory_shape_preserving_existing_fields(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            messages, catalogue, output = (directory / name for name in ('messages.jsonl', 'catalogue.json', 'run'))
            rows = [dict(id='m1', origin='fixture', title='A B C', body='A B C'),
                    dict(id='m2', origin='fixture', title='D', body='D')]
            messages.write_text(''.join(json.dumps(row) + '\n' for row in rows), encoding='utf-8')
            catalogue.write_text(json.dumps([
                dict(name='A', scope='A'), dict(name='B', scope='B', parents=['A']),
                dict(name='C', scope='C', parents=['B']), dict(name='D', scope='D'),
                dict(name='Unused', scope='Unused')]), encoding='utf-8')
            with closing(Database(':memory:')) as db:
                from scripts.sa1_replay import seed_catalogue

                seed_catalogue(db, catalogue.read_text(encoding='utf-8'))
                ids = {row['tag_name']: row['id'] for row in db.all('SELECT * FROM object_nodes')}
            model = TypedPathsAcceptanceModel({
                'm1': [path(*(existing(ids[name], name) for name in ('A', 'B', 'C')))],
                'm2': [path(existing(ids['D'], 'D'))],
            })
            argv = ['sa1_replay', 'replay', '--messages', str(messages), '--catalogue', str(catalogue),
                    '--output', str(output), '--taggers', '1', '--reviewers', '1']
            with patch('sys.argv', argv), patch('scripts.sa1_replay.ModelAdapter', return_value=model), \
                    redirect_stdout(StringIO()):
                self.assertEqual(replay_main(), 0)
            summary = json.loads((output / 'run-manifest.json').read_text(encoding='utf-8'))
            with closing(Database(output / 'sa1.sqlite')) as db:
                self.assertEqual(db.one("SELECT count(*) FROM dual_tickets WHERE "
                                        "ticket_type='TAGGER_AW' AND state='COMMITTED'")[0], 2)
                self.assertEqual(db.one('SELECT count(*) FROM tickets')[0], 0)
                self.assertEqual(db.one('SELECT count(*) FROM message_tag_paths')[0], 2)
            expected = dict(tag_path_count=2, multi_node_tag_path_count=1, isolated_object_count=2,
                            intermediate_object_count=1, object_edge_count=2)
            self.assertEqual({key: summary[key] for key in expected}, expected)
            self.assertEqual(summary['formally_tagged'], 2)
            self.assertEqual(summary['message_count'], 2)
            self.assertEqual(summary['status'], 'finished')
            self.assertEqual(len(summary['batches']), 1)

    def test_replay_reports_typed_review_failure_in_exit_status_and_manifest(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            messages, output = directory / 'messages.jsonl', directory / 'run'
            messages.write_text(json.dumps(dict(id='m1', origin='fixture', title='A', body='A')) + '\n',
                                encoding='utf-8')
            model = TypedPathsAcceptanceModel({'m1': [path(dict(name='A', quote='A', scope_hint='A'))]},
                                               cw=lambda _ticket, request, *_: {'decision': 'reject',
                                                                       'object_ref': request['object_ref'],
                                                                       'reason': 'Fixture rejection.'})
            argv = ['sa1_replay', 'replay', '--messages', str(messages), '--output', str(output)]
            with patch('sys.argv', argv), patch('scripts.sa1_replay.ModelAdapter', return_value=model), \
                    redirect_stdout(StringIO()):
                code = replay_main()
            summary = json.loads((output / 'run-manifest.json').read_text(encoding='utf-8'))
            self.assertGreater(summary['batches'][0]['pipeline']['dual_ticket_failed_rows'], 0)
            with closing(Database(output / 'sa1.sqlite')) as db:
                failure = db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW' AND state='FAILED'")
                self.assertIn('unresolved terminal object', json.loads(failure[0])['error'])
            self.assertEqual(summary['tag_path_count'], 0)
            self.assertEqual((code, summary['status']), (1, 'pipeline_errors'))


if __name__ == '__main__':
    unittest.main()
