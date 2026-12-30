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
    TypedPathsAcceptanceModel, approve_article, article, existing, proposed, path, seed_object,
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

        def review_aw(ticket, message, context):
            reply = approve_article(message)
            if message['id'] == 'later' and 'provisional_catalog_snapshot' not in context:
                reply['catalog_requests'] = [dict(
                    operation='insert_intermediate', object_ref='new:arch', child_ref=leaf,
                    parent_ref=vendor, path_id=ticket.path_id, message_id=message['id'], source=message['id'],
                    quote='NVIDIA supports Hopper', reason='Research the intermediate architecture parent.')]
            return reply

        def review_cw(ticket, request, message, context):
            if message['id'] == 'first':
                self.assertEqual(request['name'], 'Hopper')
                return dict(decision='create', object_ref=request['object_ref'], name='Hopper',
                            one_liner='Hopper architecture', scope_hint='NVIDIA Hopper architecture',
                            reason='Approve the original leaf before later directory growth.')
            self.assertEqual(request['operation'], 'insert_intermediate')
            self.assertEqual(ticket.ticket_type, 'AW_CHILD_CW')
            architecture = dict(name='GPU architecture', one_liner='Architecture family',
                                scope_hint='GPU architectures by NVIDIA')
            return dict(decision='create', object_ref='new:arch', **architecture,
                        reason='Hopper belongs to the NVIDIA GPU architecture portfolio.',
                        placement=dict(new_nodes=[dict(ref='new:arch', parent_ids=[vendor], **architecture)],
                                       reparent=[dict(child_id=leaf, add_parent_ids=['new:arch'])]),
                        edge_reviews=[dict(child_id=child, parent_id=parent, relation_type='composition',
                                           fully_covered=True, exclusion_conflict=False,
                                           reason='The parent scope fully covers the child architecture.')
                                      for child, parent in (('new:arch', vendor), (leaf, 'new:arch'))])

        def run(mid, text, paths, *, resumed=0):
            model = TypedPathsAcceptanceModel({mid: paths}, aw=review_aw, cw=review_cw)
            enqueue(db, article(mid, text))
            result = run_pipeline(db, model, deliver, poll_interval=.01)
            self.assertEqual(result['delivered'], 1, (result, [dict(row) for row in db.all(
                'SELECT ticket_type,state,result_json FROM dual_tickets WHERE message_id=?', (mid,))]))
            self.assertEqual(len(model.article_reviews), len(paths) + resumed)
            self.assertEqual(run_pipeline(db, model, deliver, poll_interval=.01)['delivered'], 0)
            return model

        vendor = seed_object(db, 'NVIDIA')
        run('first', 'Hopper', [path(proposed('Hopper'))])
        leaf = load_paths(db, 'first')[0]['nodes'][0]['object_id']
        original = load_paths(db, 'first')
        later = run('later', 'NVIDIA supports Hopper', [path(existing(vendor, 'NVIDIA'), existing(leaf, 'Hopper'))],
                    resumed=1)
        parent, child = later.article_reviews[0][0], later.catalog_reviews[0][0]
        self.assertEqual((child.parent_ticket_id, child.path_id), (parent.ticket_id, parent.path_id))
        ids = {r['tag_name']: r['id'] for r in db.all('SELECT * FROM object_nodes')}
        self.assertEqual({tuple(row) for row in db.all('SELECT parent_id,child_id FROM object_edges')},
                         {(ids['NVIDIA'], ids['GPU architecture']), (ids['GPU architecture'], leaf)})
        self.assertEqual(refresh_handoff(db, 'first'), emitted[0])
        self.assertEqual(load_paths(db, 'first'), original)
        self.assertEqual([node['object_id'] for node in load_paths(db, 'later')[0]['nodes']], [vendor, leaf])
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
