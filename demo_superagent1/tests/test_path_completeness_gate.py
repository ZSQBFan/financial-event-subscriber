"""Missing article objects reach independent AW review through production intake."""
import json
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from demo_superagent1.db import Database, content_hash
from demo_superagent1.durable_pipeline import enqueue, run_pipeline
from demo_superagent1.flow.dual_intake import build_typed_path_work
from demo_superagent1.flow.dual_scheduler import DualTicketStore
from demo_superagent1.flow.intake import _enqueue_typed_paths
from demo_superagent1.flow.ledger import audit
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.object_tagging import gate_objects
from demo_superagent1.objects import ensure_object, load_object_index
from demo_superagent1.paths import load_paths


class PathCompletenessGateTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(directory / 'source.sqlite')
        self.addCleanup(self.db.close)
        self.objects = {}
        with self.db.transaction() as conn:
            for name, aliases in [('英伟达', []), ('英伟达 GPU 架构', ['GPU 架构']),
                                  ('Hopper 架构', [])]:
                conn.execute("INSERT INTO tags VALUES(?,'object',?,?,?,'active','fixture','now',NULL)",
                             (name, json.dumps(aliases), name, name))
                self.objects[name] = ensure_object(conn, name)

    def enqueue_paths(self, text, selected, *, isolation=None):
        message = {'id': 'm', 'title': '', 'body': text}
        index = load_object_index(self.db)
        nodes = [{'object_id': self.objects[name], 'quote': quote} for name, quote in selected]
        gated, errors = gate_objects(message, {'paths': [{'why': '原文支持这些对象', 'nodes': nodes}]}, index)
        self.assertEqual(errors, [])
        store = DualTicketStore(self.db)
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO messages VALUES(?,?,?,?,?,?,?,?,?,?)',
                         ('m', 'test', 'article', '', text, json.dumps(message), content_hash(message),
                          'pending', 1, 'now'))
            if isolation is not None:
                audit(self.db, 'm', 'tagger_path_isolation', {}, isolation, commit=False)
            _enqueue_typed_paths(self.db, message, gated, store, conn)
        tickets = self.db.all("SELECT * FROM dual_tickets WHERE ticket_type='TAGGER_AW' ORDER BY rowid")
        checkpoints = [json.loads(ticket['request_json']) for ticket in tickets]
        return message, gated, tickets, checkpoints

    def test_missing_device_subject_gets_an_aw_ticket_before_any_tag_is_saved(self):
        message, gated, tickets, checkpoints = self.enqueue_paths(
            '英伟达披露新一轮 GPU 架构的研发预算，未公布具体型号。', [('英伟达', '英伟达')])

        self.assertEqual(len(tickets), 2)
        original, recovered = checkpoints
        self.assertEqual(original['path']['nodes'][0]['object_id'], self.objects['英伟达'])
        self.assertEqual(recovered['path']['nodes'][0]['object_id'], self.objects['英伟达 GPU 架构'])
        self.assertEqual(recovered['path']['nodes'][0]['quote'], 'GPU 架构')
        self.assertEqual(len(gated['typed_paths']), 2)
        self.assertEqual(load_paths(self.db, message['id']), [])
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE worker_role='CW'")[0], 0)

    def test_missing_company_and_middle_level_each_receive_independent_review(self):
        _, _, tickets, checkpoints = self.enqueue_paths(
            '英伟达公布 GPU 架构维护安排，Hopper 架构延长支持周期。', [('Hopper 架构', 'Hopper 架构')])

        self.assertEqual(len(tickets), 3)
        self.assertCountEqual([row['path']['nodes'][0]['object_id'] for row in checkpoints],
                              list(self.objects.values()))
        for checkpoint in checkpoints[1:]:
            self.assertEqual(len(checkpoint['path']['nodes']), 1)
            self.assertEqual(checkpoint['path']['completeness_review'], {'source': 'catalog_mention'})
            self.assertEqual(checkpoint['path'], checkpoint['article_context']['path'])
            self.assertEqual(len(checkpoint['article_context']['sibling_paths']), 2)

    def test_explicit_path_isolation_is_not_reopened_by_source_mentions(self):
        with self.db.transaction() as conn:
            conn.execute("INSERT INTO tags VALUES('Other','object','[]','Other','Other','active','fixture','now',NULL)")
            other_id = ensure_object(conn, 'Other')
        isolation = {
            'reason': 'local_path_validation_repair_exhausted',
            'retained_path_indices': [1],
            'rejected_paths': [{'index': 0, 'path': {'nodes': [
                {'object_id': other_id, 'quote': 'fabricated'}]},
                'feedback': {'/paths/0/nodes/0/quote': 'Invalid quote.'}}],
        }
        _, _, tickets, checkpoints = self.enqueue_paths('英伟达提及 Other', [('英伟达', '英伟达')], isolation=isolation)
        self.assertEqual(len(tickets), 1)
        self.assertNotIn(other_id, [node['object_id'] for row in checkpoints for node in row['path']['nodes']])

    def map_work(self, text, selected, *, index=None, completeness_review=True):
        index = load_object_index(self.db) if index is None else index
        message = {'id': 'm', 'title': '', 'body': text}
        nodes = [{'object_id': self.objects[name], 'quote': quote} for name, quote in selected]
        gated, errors = gate_objects(message, {'paths': [{'why': '原文对象', 'nodes': nodes}]}, index)
        self.assertEqual(errors, [])
        original = deepcopy((message, gated, index))
        result = build_typed_path_work(message, gated, index, 'snapshot', 'fp',
                                       completeness_review=completeness_review)
        self.assertEqual((message, gated, index), original)
        return result

    def test_default_mapping_and_covered_nodes_keep_existing_identity(self):
        selected = [('英伟达', '英伟达')]
        baseline = self.map_work('英伟达 GPU 架构', selected, completeness_review=False)
        augmented = self.map_work('英伟达 GPU 架构', selected)
        repeated = self.map_work('英伟达 GPU 架构', selected)
        self.assertEqual(baseline['paths'], augmented['paths'][:1])
        self.assertEqual(augmented, repeated)
        covered = self.map_work('英伟达 GPU 架构', [*selected, ('英伟达 GPU 架构', 'GPU 架构')])
        self.assertEqual(len(covered['paths']), 1)

    def test_ambiguous_alias_inactive_objects_and_ascii_subwords_do_not_nominate(self):
        index = load_object_index(self.db)
        gpu = next(row for row in index if row['name'] == '英伟达 GPU 架构')
        other = {**gpu, 'id': 'another', 'name': '另一种 GPU 架构', 'aliases': ['GPU 架构']}
        ambiguous = self.map_work('英伟达 GPU 架构', [('英伟达', '英伟达')], index=[*index, other])
        # The full canonical phrase is unambiguous even when an alias collides.
        self.assertEqual(len(ambiguous['paths']), 2)
        alias_only = self.map_work('英伟达披露 GPU 架构', [('英伟达', '英伟达')], index=[*index, other])
        self.assertEqual(len(alias_only['paths']), 1)
        gpu.update(assignable=False)
        inactive = self.map_work('英伟达 GPU 架构', [('英伟达', '英伟达')], index=index)
        self.assertEqual(len(inactive['paths']), 1)
        gpu.update(assignable=True, aliases=['GPU'])
        subword = self.map_work('英伟达研究 GPUs 和 aGPUtest', [('英伟达', '英伟达')], index=index)
        self.assertEqual(len(subword['paths']), 1)

    def test_existing_named_proposal_and_unmentioned_catalog_nodes_are_not_duplicated(self):
        message = {'id': 'm', 'body': '英伟达披露 GPU 架构', 'title': ''}
        index = load_object_index(self.db)
        payload = {'paths': [{'why': '未知名称待核验', 'nodes': [
            {'object_id': self.objects['英伟达'], 'quote': '英伟达'},
            {'name': 'GPU 架构', 'scope_hint': '架构', 'quote': 'GPU 架构'}]}]}
        gated, errors = gate_objects(message, payload, index)
        self.assertEqual(errors, [])
        result = build_typed_path_work(message, gated, index, 's', 'fp', completeness_review=True)
        self.assertEqual(len(result['paths']), 1)
        self.assertEqual([row['request']['operation'] for row in result['paths'][0]['cw']], ['create'])

    def test_pipeline_awaits_candidate_aw_and_preserves_explicit_rejection(self):
        subject_id = self.objects['英伟达 GPU 架构']
        company_id = self.objects['英伟达']
        calls, delivered = [], []

        class CompletenessModel(ModelAdapter):
            def __init__(self):
                super().__init__('fake')

            def tag(self, message, index, feedback=None):
                gated, errors = gate_objects(message, {'paths': [{'why': '公司主体', 'nodes': [
                    {'object_id': company_id, 'quote': '英伟达'}]}]}, index)
                if errors:
                    raise AssertionError(errors)
                return ModelResult(gated, 'fake', 'fixture', 'tag prompt', 0)

            def review_aw(self, ticket_context, message, article_context, previous_result=None):
                identity = article_context['path']['nodes'][0]['object_id']
                calls.append((identity, article_context))
                applies = identity != subject_id
                return ModelResult({'decision': 'approve' if applies else 'reject', 'message_assessments': [
                    {'message_id': message['id'], 'applicability': 'applies' if applies else 'does_not_apply',
                     'quote': article_context['path']['nodes'][0]['quote'],
                     'reason': '原文支持公司，架构候选需独立判断。'}]}, 'fake', 'fixture', 'aw prompt', 0)

        message = {'id': 'pipeline', 'title': '英伟达披露 GPU 架构', 'body': '公司公告。'}
        enqueue(self.db, message)
        result = run_pipeline(self.db, CompletenessModel(),
                              lambda payload: delivered.append(payload) or {'event_id': payload['event_id']},
                              taggers=1, reviewers=1, poll_interval=.001)
        self.assertEqual(result['delivered'], 1, result)
        self.assertCountEqual([identity for identity, _ in calls], [company_id, subject_id])
        self.assertCountEqual([row['tag_name'] for row in delivered[0]['tags']], ['英伟达'])
        candidate = next(article for identity, article in calls if identity == subject_id)
        self.assertEqual(candidate['article_objects'][0]['id'], subject_id)
        self.assertEqual(self.db.one("SELECT count(*) FROM dual_tickets WHERE state='COMMITTED'")[0], 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_edges')[0], 0)


if __name__ == '__main__':
    unittest.main()
