"""Production-path regression for a Tagger CW create already resolved as reuse."""
import json
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import (
    TypedPathsAcceptanceModel, article, path, proposed, seed_object,
)


class BridgeCPITests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.enterContext(closing(Database(directory / 'source.sqlite')))
        self.cpi = seed_object(self.db, 'Headline CPI series')

    def replay(self, *, target=None, extra_target=None, quote=None):
        def cw(ticket, request, *_):
            if request['operation'] == 'reuse' or request['name'] == 'Headline CPI':
                return dict(decision='reuse', object_ref=request['object_ref'],
                            object_id=request.get('target_ref', self.cpi), reason='Reviewed against the catalog.')
            return dict(decision='create', object_ref=request['object_ref'], name=request['name'],
                        one_liner='Core measure.', scope_hint='Core only.', reason='Distinct from headline.')

        def aw(ticket, message, context):
            node = context['path']['nodes'][0]
            payload = {
                'article_assessment': {'applicability': 'applies', 'reason': 'Core CPI is explicit.'},
                'path_review': [dict(position=0, action='new', ref=node['object_ref'], quote=node['quote'],
                                     reason='Use the frozen mapping for the original prefix.')],
                'path_adjustments': [dict(paths=[[0], [1]], quote=node['quote'], reason='Parallel measures.')],
            }
            dependencies = context['provisional_catalog_snapshot']['dependencies']
            if not any(dep['ticket_type'] == 'AW_CHILD_CW' for dep in dependencies):
                payload['catalog_requests'] = [dict(operation='reuse', object_ref=node['object_ref'],
                                                    target_ref=target or self.cpi, quote=quote or node['quote'],
                                                    reason='Reuse the reviewed headline measure.')]
                if extra_target is not None:
                    payload['catalog_requests'].append(dict(operation='reuse', object_ref='new:separate',
                                                            target_ref=extra_target, quote='Core CPI',
                                                            reason='Review a separate catalog intent.'))
            return payload

        enqueue(self.db, article('cpi', 'Headline CPI', 'Core CPI'))
        model = TypedPathsAcceptanceModel({'cpi': [path(proposed('Headline CPI'), proposed('Core CPI'))]},
                                          aw=aw, cw=cw)
        stats = run_pipeline(self.db, model, lambda event: {'event_id': event['event_id']}, poll_interval=.001)
        return model, stats

    def test_reuses_frozen_prefix_without_second_cw_or_aw_round(self):
        model, stats = self.replay()
        self.assertEqual([r['operation'] for _, r, _ in model.catalog_reviews], ['create', 'create'])
        self.assertEqual((stats['delivered'], len(model.article_reviews)), (1, 1))
        self.assertEqual(self.db.one('SELECT reserved FROM dual_aw_calls')[0], 1)
        self.assertCountEqual([[node['name'] for node in path['nodes']] for path in load_paths(self.db, 'cpi')],
                              [['Headline CPI series'], ['Core CPI']])
        raw = self.db.one("SELECT response_json FROM model_runs WHERE role LIKE 'dual-aw:%'")[0]
        self.assertEqual(json.loads(raw)['payload']['catalog_requests'][0]['target_ref'], self.cpi)
        stored = self.db.one("SELECT result_json FROM dual_tickets WHERE worker_role='AW'")[0]
        self.assertFalse(json.loads(stored)['aw_output'].get('catalog_requests'))

    def test_other_target_is_not_silently_treated_as_frozen_reuse(self):
        other = seed_object(self.db, 'Other measure')
        model, stats = self.replay(target=other)
        self.assertEqual([r['target_ref'] for _, r, _ in model.catalog_reviews if r['operation'] == 'reuse'],
                         [other])
        self.assertEqual(stats['delivered'], 0)

    def test_other_exact_excerpt_is_not_silently_treated_as_frozen_reuse(self):
        model, stats = self.replay(quote='Headline')
        self.assertEqual([r['quote'] for _, r, _ in model.catalog_reviews if r['operation'] == 'reuse'],
                         ['Headline'])
        self.assertEqual(stats['delivered'], 0)

    def test_frozen_reuse_does_not_hide_new_catalog_intent(self):
        other = seed_object(self.db, 'Other measure')
        model, stats = self.replay(extra_target=other)
        self.assertEqual([(r['object_ref'], r['target_ref']) for _, r, _ in model.catalog_reviews
                          if r['operation'] == 'reuse'], [('new:separate', other)])
        self.assertEqual((stats['delivered'], len(model.article_reviews)), (1, 2))
