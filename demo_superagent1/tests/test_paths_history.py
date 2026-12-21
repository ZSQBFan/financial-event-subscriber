"""Exercise directory growth after the first article has already been delivered."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow.handoff import refresh_handoff
from demo_superagent1.objects import query_messages
from demo_superagent1.paths import load_paths, query_path_messages
from demo_superagent1.tests.paths_acceptance_fixture import (
    PathsAcceptanceModel, article, existing, proposed, path,
)


class PublishedPathHistory(unittest.TestCase):
    def test_grow_catalogue_over_published_leaf_then_reuse_two_distinct_partial_paths(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        db = Database(directory / 'source.sqlite')
        self.addCleanup(db.close)
        emitted = []

        def deliver(payload):
            emitted.append(payload)
            return sqlite_delivery(directory / 'sink.sqlite', payload)

        def review(ticket, evidence, index):
            candidate = evidence[0]['candidate']['path']
            reply = dict(decision='approve', kind='object', aliases=[], tag_name='Hopper',
                         research_body='The vendor portfolio includes this architecture.',
                         external_citations=[dict(source_url='https://fixture.example/scope',
                                                  quote='Hopper belongs to this architecture family.')],
                         one_liner='Hopper', scope_hint='Hopper', path_review=[])
            for position, node in enumerate(candidate['nodes'][:-1]):
                row = dict(path_id=candidate['path_id'], position=position, reason='Explicit article topic')
                if 'object_id' in node:
                    row.update(action='reuse', object_id=node['object_id'])
                else:
                    row.update(action='new', name=node['name'], one_liner=node['name'],
                               scope_hint=node['name'], ref='new:vendor')
                reply['path_review'].append(row)
            if evidence[0]['message_id'] == 'later':
                reply['placement'] = dict(parent_ids=['new:arch'], new_nodes=[dict(
                    ref='new:arch', name='GPU architecture', one_liner='Architecture family',
                    scope_hint='GPU architectures by NVIDIA', parent_ids=['new:vendor'])])
            return reply

        def run(mid, text, paths):
            model = PathsAcceptanceModel({mid: paths}, review=review)
            enqueue(db, article(mid, text))
            result = run_pipeline(db, model, deliver, poll_interval=.01)
            self.assertEqual(result['delivered'], 1, result)
            self.assertEqual(len(model.reviews), len(paths))
            self.assertEqual(run_pipeline(db, model, deliver, poll_interval=.01)['delivered'], 0)

        run('first', 'Hopper', [path(proposed('Hopper'))])
        leaf = load_paths(db, 'first')[0]['nodes'][0]['object_id']
        run('later', 'NVIDIA supports Hopper', [path(proposed('NVIDIA'), existing(leaf, 'Hopper'))])
        ids = {r['tag_name']: r['id'] for r in db.all('SELECT * FROM object_nodes')}
        self.assertEqual({tuple(row) for row in db.all('SELECT parent_id,child_id FROM object_edges')},
                         {(ids['NVIDIA'], ids['GPU architecture']), (ids['GPU architecture'], leaf)})
        self.assertEqual(refresh_handoff(db, 'first'), emitted[0])
        self.assertEqual(query_messages(db, ids['GPU architecture']), [])
        self.assertEqual({r['id'] for r in query_messages(db, ids['GPU architecture'], True)}, {'first', 'later'})
        self.assertEqual(query_path_messages(db, [ids['NVIDIA'], ids['GPU architecture']]), [])
        run('two', 'NVIDIA supports Hopper. GPU architecture includes Hopper.', [
            path(existing(ids['NVIDIA'], 'NVIDIA'), existing(leaf, 'supports Hopper')),
            path(existing(ids['GPU architecture'], 'GPU architecture'), existing(leaf, 'includes Hopper'))])
        self.assertEqual({p['nodes'][-1]['quote'] for p in emitted[-1]['tag_paths']},
                         {'supports Hopper', 'includes Hopper'})
        self.assertEqual(len(emitted[-1]['tags']), 3)
        self.assertEqual(query_path_messages(db, [ids['NVIDIA'], ids['GPU architecture']]), [])
        self.assertEqual(len(emitted), 3)
        self.assertEqual(db.all('PRAGMA foreign_key_check'), [])
