"""Worker path preservation and conflict evidence at the real review boundary."""

import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.flow.review import review_batch
from demo_superagent1.flow.tickets import ticket_detail
from demo_superagent1.flow.worker import WorkerFormatError, apply_worker_decision
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.paths import load_paths
from demo_superagent1.tests.paths_acceptance_fixture import existing, path, seed_object
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket


class WorkerAncestorEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.mid = 'routing-fixture'
        self.message = {'id': self.mid, 'title': 'Hardware > Switches > Switch X',
                        'body': 'Switches is a publication credit. The report discusses Switch X network hardware.'}
        self.ids = {}
        parents = ()
        for name in ('Hardware', 'Network', 'Switches', 'Switch X'):
            self.ids[name] = seed_object(self.db, name, parents)
            parents = (self.ids[name],)
        # These four helper tests only need persisted Worker inputs, not synchronous intake.
        candidate = path(*(existing(self.ids[name], name) for name in ('Hardware', 'Switches', 'Switch X')))
        self.path_id = 'path-switches-evidence'
        candidate['path_id'] = self.path_id
        stamp = now()
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (self.mid, 'fixture', 'event', self.message['title'], self.message['body'],
                          json.dumps(self.message), content_hash(self.message), stamp))
            conn.execute('''INSERT INTO tag_proposals(id,proposed_name,kind,why,quote,source,status,raw_json,created_at)
                            VALUES(?,?,?,?,?,?,?,?,?)''',
                         ('proposal-switch-x', 'Switch X', 'object', candidate['why'], 'Switch X', 'fixture',
                          'pending', json.dumps({'name': 'Switch X', 'kind': 'object', 'source': 'model',
                                                 'quote': 'Switch X', 'scope_hint': 'Switch X network hardware',
                                                 'why': candidate['why'], 'path': candidate}), stamp))
            conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at)
                            VALUES(?,'tag_review','queued',?,?,?,?,?,?)''',
                         ('ticket-switch-x', 'Review Switch X', 'Is Switch X a distinct object?', 'Switch X',
                          'object', stamp, stamp))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         ('ticket-switch-x', self.mid, 'proposal-switch-x', 'Switch X', candidate['why'], stamp))
        self.tid = 'ticket-switch-x'
        self.decision = {'decision': 'approve', 'kind': 'object', 'tag_name': 'Switch X', 'aliases': [],
                         'research_body': 'Reuse the existing object for Switch X.'}

    def test_existing_evidenced_ancestors_survive_without_model_rows(self):
        apply_worker_decision(self.db, self.tid, self.decision)

        saved, = load_paths(self.db, self.mid)
        self.assertEqual([('Hardware', 'Hardware'), ('Switches', 'Switches'), ('Switch X', 'Switch X')],
                         [(node['name'], node['quote']) for node in saved['nodes']])
        self.assertEqual(3, self.db.one('SELECT count(*) FROM object_edges')[0])

    def test_valid_conflict_row_does_not_cover_a_second_removal(self):
        decision = {**self.decision, 'path_review': [
            dict(path_id=self.path_id, position=1, action='reject', source=self.mid,
                 quote='Switches is a publication credit.', reason='Publication credit, not a subject.'),
            dict(path_id=self.path_id, position=0, action='reject', reason='No supporting scope.'),
        ]}

        with self.assertRaises(WorkerFormatError) as rejected:
            apply_worker_decision(self.db, self.tid, decision)

        self.assertCountEqual(rejected.exception.feedback, ['/path_review/1/source', '/path_review/1/quote'])
        self.assertEqual(0, self.db.one('SELECT count(*) FROM worker_decisions')[0])

    def test_terminal_merge_to_a_default_ancestor_returns_repairable_duplicate_feedback(self):
        from demo_superagent1.flow.review import _requires_structural_worker_rewrite

        decision = {**self.decision, 'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                    'merge_to_existing': 'Hardware', 'external_citations': [
                        {'source_url': 'https://fixture.example/hardware', 'quote': 'Hardware specification.'}]}

        with self.assertRaises(WorkerFormatError) as rejected:
            apply_worker_decision(self.db, self.tid, decision)

        feedback = rejected.exception.feedback
        self.assertIn(self.path_id, feedback['/path_review'])
        evidence = ticket_detail(self.db, self.tid)['evidence']
        self.assertTrue(_requires_structural_worker_rewrite(decision, evidence, feedback))

    def test_existing_ancestor_replacement_needs_conflict_evidence_but_same_id_reuse_does_not(self):
        from demo_superagent1.flow.worker import validate_worker_decision

        original = dict(path_id=self.path_id, position=1)
        ticket = self.db.one('SELECT * FROM tickets WHERE id=?', (self.tid,))
        for change in (dict(action='reuse', object_id=self.ids['Network']),
                       dict(action='new', name='Routing products', one_liner='Product family', scope_hint='Routing')):
            with self.subTest(change=change):
                replacement = {**original, **change, 'reason': 'Switches is the credit, not a subject.'}
                decision = {**self.decision, 'path_review': [replacement]}
                with self.assertRaises(WorkerFormatError) as rejected:
                    validate_worker_decision(self.db, ticket, decision)
                self.assertCountEqual(rejected.exception.feedback, ['/path_review/0/source', '/path_review/0/quote'])
                replacement.update(source=self.mid, quote='Switches is a publication credit.')
                validate_worker_decision(self.db, ticket, decision)

        retained = {**self.decision, 'path_review': [dict(original, action='reuse', object_id=self.ids['Switches'])]}
        apply_worker_decision(self.db, self.tid, retained)
        saved, = load_paths(self.db, self.mid)
        self.assertEqual('Switches', saved['nodes'][1]['name'])


class LegacyWorkerAncestorReviewBatchTests(unittest.TestCase):
    """Keep the separate review_batch E2E separate from direct helper contracts."""

    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.mid = 'routing-fixture'
        self.message = {'id': self.mid, 'title': 'Hardware > Switches > Switch X',
                        'body': 'Switches is a publication credit. The report discusses Switch X network hardware.'}
        self.ids = {}
        parents = ()
        for name in ('Hardware', 'Network', 'Switches', 'Switch X'):
            self.ids[name] = seed_object(self.db, name, parents)
            parents = (self.ids[name],)
        candidate = path(*(existing(self.ids[name], name) for name in ('Hardware', 'Switches', 'Switch X')))
        candidate['path_id'] = 'path-switches-evidence'
        ticket = seed_legacy_ticket(self.db, self.message, {
            'name': 'Switch X', 'kind': 'object', 'source': 'model', 'quote': 'Switch X',
            'scope_hint': 'Switch X network hardware', 'why': candidate['why'], 'path': candidate,
        })
        self.assertEqual('queued', ticket['status'], ticket)
        self.tid = ticket['id']
        self.path_id = ticket_detail(self.db, self.tid)['evidence'][0]['candidate']['path']['path_id']

    def test_removal_requires_same_message_source_quote_and_reason_then_revalidates(self):
        reason = 'The article identifies Switches as a byline, not a subject.'
        quote = 'Switches is a publication credit.'
        decision = {'decision': 'approve', 'kind': 'object', 'tag_name': 'Switch X', 'aliases': [],
                    'research_body': 'Reuse the existing object for Switch X.'}
        responses = iter([
            {**decision, 'path_review': [dict(path_id=self.path_id, position=1, action='reject')]},
            {'patches': [dict(path='/path_review/0/source', value='unrelated-article'),
                         dict(path='/path_review/0/quote', value='No such quote'),
                         dict(path='/path_review/0/reason', value=reason)]},
            {'patches': [dict(path='/path_review/0/source', value=self.mid),
                         dict(path='/path_review/0/quote', value=quote)]},
        ])
        contexts = []

        def request(_prompt, context, **_kwargs):
            contexts.append(context)
            return ModelResult(next(responses), 'live', 'fixture', '', 0)

        model = ModelAdapter('live', taxonomy='hierarchical-full')
        with patch.object(model, 'request', side_effect=request):
            outcome, = review_batch(self.db, model, concurrency=1)

        self.assertEqual('attach', outcome.get('action'), (outcome, contexts))
        self.assertEqual(3, len(contexts))
        self.assertEqual(['fields', 'fields'], [ctx['repair_mode'] for ctx in contexts[1:]])
        self.assertCountEqual(contexts[1]['allowed_paths'],
                              ['/path_review/0/source', '/path_review/0/quote', '/path_review/0/reason'])
        self.assertCountEqual(contexts[2]['allowed_paths'], ['/path_review/0/source', '/path_review/0/quote'])
        saved, = load_paths(self.db, self.mid)
        self.assertEqual(['Hardware', 'Switch X'], [node['name'] for node in saved['nodes']])
        recorded = json.loads(self.db.one('SELECT raw_json FROM worker_decisions')[0])
        self.assertEqual([dict(path_id=self.path_id, position=1, action='reject', source=self.mid,
                               quote=quote, reason=reason)], recorded['path_review'])
