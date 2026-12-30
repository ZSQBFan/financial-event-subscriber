"""An AW may echo a path node already resolved by the Tagger's CW."""
import json
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, article, path, proposed, seed_object,
)


class SameRequestTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(Database(directory / 'source.sqlite')))
        self.sink = directory / 'sink.sqlite'

    def replay(self, aw, *, nodes=('recent loss events',), cw=None):
        def create(ticket, request, message, tools):
            return dict(decision='create', name='近期损失事件', reason='Explicit source mention.',
                        object_ref=request['object_ref'], one_liner='Recent losses.', scope_hint='Loss events only.')

        enqueue(self.db, article('m', *nodes))
        model = TypedPathsAcceptanceModel({'m': [path(*map(proposed, nodes))]}, aw=aw, cw=cw or create)
        stats = run_pipeline(self.db, model, lambda p: sqlite_delivery(self.sink, p), poll_interval=.001)
        return model, stats

    @staticmethod
    def echo(context):
        node = context['path']['nodes'][0]
        return {'article_assessment': {'applicability': 'applies', 'reason': 'The terminal is explicit.'},
                'catalog_requests': [dict(operation='create', object_ref=node['object_ref'],
                                          name='近期损失事件', quote=node['quote'], reason='AW confirms the node.')]}

    def test_terminal_repeats_cw_canonical_name_without_another_child(self):
        model, stats = self.replay(lambda t, m, ctx: self.echo(ctx))
        self.assertEqual((len(model.catalog_routes), len(model.catalog_reviews), len(model.article_reviews)),
                         (1, 1, 1))
        self.assertEqual(stats['delivered'], 1)
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags')[0], '近期损失事件')
        saved = self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0]
        self.assertFalse(json.loads(saved)['aw_output'].get('catalog_requests'))
        raw = self.db.one("SELECT response_json FROM model_runs WHERE role LIKE 'dual-aw:%'")[0]
        self.assertEqual(json.loads(raw)['payload']['catalog_requests'][0]['reason'], 'AW confirms the node.')

    def test_prefix_create_repeats_frozen_reuse_with_explicit_path_binding(self):
        target = seed_object(self.db, 'FERC orders')

        def cw(ticket, request, *args):
            if request['name'] == '监管令':
                return dict(decision='reuse', object_ref=request['object_ref'], object_id=target,
                            reason='Existing order covers this name.')
            return dict(decision='create', name=request['name'], object_ref=request['object_ref'],
                        one_liner='Transmission.', scope_hint='Transmission.', reason='Distinct service.')

        def aw(ticket, message, context):
            payload = self.echo(context)
            request = payload['catalog_requests'][0]
            request['name'] = '监管令'
            payload['path_review'] = [dict(position=0, action='new', ref=request['object_ref'], quote=request['quote'],
                                           reason='Use the reviewed mapping.')]
            return payload

        model, stats = self.replay(aw, nodes=('监管令', '新输电服务'), cw=cw)
        self.assertEqual((len(model.catalog_routes), len(model.article_reviews), stats['delivered']), (2, 1, 1))
        self.assertCountEqual([r[0] for r in self.db.all('SELECT tag_name FROM message_tags')],
                              ['FERC orders', '新输电服务'])

    def test_conflicting_name_on_bound_ref_requires_correction_not_another_create(self):
        def aw(ticket, message, context):
            payload = self.echo(context)
            payload['catalog_requests'][0]['name'] = 'Different event'
            if '/catalog_requests' in context.get('validation_feedback', {}):
                del payload['catalog_requests']
            return payload

        model, stats = self.replay(aw)
        self.assertEqual((len(model.catalog_routes), len(model.article_reviews), stats['delivered']), (1, 2, 1))
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags')[0], '近期损失事件')

    def test_same_name_different_evidence_cannot_be_silently_considered_settled(self):
        def aw(ticket, message, context):
            payload = self.echo(context)
            payload['catalog_requests'][0].update(name='recent loss events', quote='events')
            return payload

        model, stats = self.replay(aw)
        self.assertEqual((len(model.catalog_reviews), stats['delivered']), (1, 0))
        self.assertIn('recent loss events', model.article_reviews[-1][-1]['validation_feedback']['/catalog_requests'])
        self.assertFalse(self.db.all('SELECT * FROM object_nodes'))

    def test_path_row_error_does_not_hide_a_conflicting_request(self):
        def aw(ticket, message, context):
            payload = self.echo(context)
            if not context.get('validation_feedback'):
                payload['catalog_requests'][0]['quote'] = 'events'
                payload['path_review'] = [dict(position=8, action='reject', quote='events', reason='越界')]
            return payload

        model, stats = self.replay(aw)
        self.assertEqual((len(model.catalog_routes), len(model.article_reviews), stats['delivered']), (1, 2, 1))
        feedback = model.article_reviews[1][-1]['validation_feedback']
        self.assertLessEqual({'/path_review/0/position', '/catalog_requests'}, feedback.keys())

    def test_echo_does_not_hide_a_distinct_catalog_request(self):
        target = seed_object(self.db, 'Separate')

        def aw(ticket, message, context):
            payload = self.echo(context)
            if len(context['provisional_catalog_snapshot']['dependencies']) == 1:
                payload['catalog_requests'].append(dict(operation='reuse', object_ref='new:additional',
                    target_ref=target, quote='recent loss events', reason='Verify a separate object.'))
            return payload

        def cw(ticket, request, *args):
            if request['operation'] == 'reuse':
                return dict(decision='reuse', object_ref=request['object_ref'], object_id=target,
                            reason='The existing object covers this.')
            return dict(decision='create', name='近期损失事件', reason='Explicit source mention.',
                        object_ref=request['object_ref'], one_liner='Recent losses.', scope_hint='Loss events only.')

        model, stats = self.replay(aw, cw=cw)
        self.assertEqual([r['operation'] for _, r, _ in model.catalog_reviews], ['create', 'reuse'])
        self.assertEqual((len(model.article_reviews), stats['delivered']), (2, 1))
