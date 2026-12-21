import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database
from demo_superagent1.flow.intake import ingest_message
from demo_superagent1.flow.review import review_batch
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import ensure_object
from demo_superagent1.paths import save_path
from demo_superagent1.prompts import load_prompt, worker_prompt
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result


class ProposedTag(ModelAdapter):
    def tag(self, message, index, feedback=None):
        result = super().tag(message, index, feedback)
        result.payload = {'tags': [], 'proposals': [
            {'name': 'CDU test docket', 'quote': 'CDU test', 'scope_hint': 'Track one test docket'}]}
        return result


class WorkerReplacementTests(unittest.TestCase):
    message = {'id': 'sample', 'title': 'Equipment docket', 'body': 'The supplier submitted a CDU test.'}
    reject = {'decision': 'reject', 'research_body': 'A single submission is not a separate object.'}
    applies = {'message_id': 'sample', 'quote': 'submitted a CDU test', 'reason': 'The equipment being tested is a CDU.',
               'applicability': 'applies'}
    none = {'message_id': 'sample', 'quote': 'submitted a CDU test', 'reason': 'The available directory scopes exclude equipment tests.',
            'applicability': 'does_not_apply'}

    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        ingest_message(self.db, self.message, ProposedTag())
        self.model = ModelAdapter('live')
        self.calls = []

    def seed(self, linked=False):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         ('CDU', 'object', '[]', 'CDU', 'CDU equipment and tests', 'active', 'fixture', 'now', None))
            identity = ensure_object(conn, 'CDU')
            if linked:
                save_path(conn, 'sample', {'why': 'fixture', 'nodes': [
                    {'object_id': identity, 'name': 'CDU', 'quote': 'CDU'}]}, source='superagent-1')

    def review(self, *payloads):
        def reply(prompt, context, **kwargs):
            i = len(self.calls)
            self.calls.append((prompt, context, kwargs))
            self.assertLess(i, len(payloads), f'Unexpected model stage: {kwargs}')
            return live_review_result(payloads[i], 'live', 'fixture', prompt, 0)
        with patch.object(self.model, 'request', side_effect=reply):
            outcome, = review_batch(self.db, self.model, concurrency=1)
        return outcome

    def decision(self):
        return json.loads(self.db.one('SELECT raw_json FROM worker_decisions')[0])

    def assert_stages(self, *stages):
        self.assertEqual(len(self.calls), 1 + len(stages))
        self.assertEqual([c[0] for c in self.calls], [worker_prompt({'kind': 'object'}),
            *(load_prompt(f'worker-replacement-{stage}') for stage in stages)])
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 1)

    def test_reuses_existing_object_without_merging_the_rejected_proposal(self):
        self.seed()
        self.review(self.reject, {'action': 'existing', 'tag_name': 'CDU', 'reason': 'Reuse the equipment object.',
                                  'message_assessments': [self.applies]})
        self.assert_stages('lookup')
        self.assertEqual(self.decision()['decision'], 'reject')
        self.assertEqual(self.decision()['rejection_resolution']['action'], 'existing')
        self.assertEqual(tuple(self.db.one('SELECT tag_name,quote FROM message_tags')), ('CDU', 'submitted a CDU test'))
        self.assertEqual(self.db.one('SELECT status FROM tag_proposals')[0], 'rejected')
        self.assertEqual(self.db.one("SELECT aliases_json FROM tags WHERE name='CDU'")[0], '[]')
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'ready')

    def test_researches_new_object_only_after_lookup_and_finishes_in_original_ticket(self):
        lookup = {'action': 'research', 'reason': 'No existing object covers equipment testing.'}
        new = {'action': 'new', 'tag_name': 'CDU equipment testing', 'one_liner': 'Repeatable tests of CDU equipment.',
               'scope_hint': 'Includes CDU equipment test submissions; excludes performance claims without measured results.',
               'reason': 'Equipment test submissions are trackable across multiple reports.',
               'external_citations': [fixture_citation('cdu', 'CDU testing framework')],
               'message_assessments': [self.applies]}
        self.review(self.reject, lookup, new)
        self.assert_stages('lookup', 'research')
        self.assertEqual(self.calls[2][1]['lookup_reason'], lookup['reason'])
        self.assertTrue(self.calls[2][2]['tools'])
        self.assertEqual(self.decision()['rejection_resolution']['action'], 'new')
        self.assertEqual(self.db.one('SELECT tag_name FROM message_tags')[0], 'CDU equipment testing')
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM object_nodes')[0], 1)

    def test_replacement_creation_can_use_message_and_catalog_without_external_citations(self):
        lookup = {'action': 'research', 'reason': 'No existing object covers equipment testing.'}
        new = {'action': 'new', 'tag_name': 'CDU equipment testing',
               'one_liner': 'Repeatable tests of CDU equipment.',
               'scope_hint': 'Includes CDU equipment test submissions.',
               'reason': 'The current message and directory support this bounded object.',
               'external_citations': [], 'message_assessments': [self.applies]}
        self.review(self.reject, lookup, new)
        self.assertEqual(self.decision()['rejection_resolution']['action'], 'new')
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 0)

    def test_resume_reuses_lookup_and_starts_at_research(self):
        resumed = {'action': 'none', 'reason': 'Research found no clearly bounded alternative.',
                   'message_assessments': [self.none]}
        lookup = {'action': 'research', 'reason': 'The directory has no matching objects.'}
        prompts = []

        def stop_at_research(prompt, context, **kwargs):
            prompts.append(prompt)
            if len(prompts) == 3:
                raise KeyboardInterrupt
            result = self.reject if len(prompts) == 1 else lookup
            return ModelResult(result, 'live', 'fixture', prompt, 0)

        with patch.object(self.model, 'request', side_effect=stop_at_research), self.assertRaises(KeyboardInterrupt):
            review_batch(self.db, self.model, concurrency=1)
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'running')
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 0)
        with patch.object(self.model, 'request', return_value=ModelResult(resumed, 'live', 'fixture', '', 0)) as request:
            review_batch(self.db, self.model, concurrency=1)
        request.assert_called_once()
        self.assertEqual(request.call_args.args[0], load_prompt('worker-replacement-research'))
        self.assertEqual(self.decision()['rejection_resolution'], resumed)

    def test_records_zero_tag_evidence_without_creating_a_tag_or_delivering(self):
        self.review(self.reject, {'action': 'none', 'reason': 'No justified replacement.',
                                  'message_assessments': [self.none]})
        self.assert_stages('lookup')
        self.assertEqual(self.decision()['rejection_resolution']['message_assessments'], [self.none])
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'needs_review')

    def test_replacement_lookup_and_research_see_source_path_and_approved_prefix(self):
        self.seed()
        identity = self.db.one('SELECT id FROM object_nodes')[0]
        path = {'path_id': 'path_docket', 'why': 'equipment testing', 'nodes': [
            {'name': 'CDU', 'object_id': identity, 'quote': 'CDU'},
            {'name': 'CDU test docket', 'quote': 'CDU test'}]}
        with self.db.transaction() as conn:
            conn.execute("UPDATE tag_proposals SET raw_json=json_set(raw_json,'$.path',json(?))",
                         (json.dumps(path),))
            conn.execute("UPDATE stage_ledger SET result_json=json_set(result_json,'$.proposals[0].path',json(?)) WHERE stage='tagger'",
                         (json.dumps(path),))
        reviews = [{'path_id': 'path_docket', 'position': 0, 'action': 'reuse',
                    'object_id': identity, 'reason': 'CDU is explicitly discussed.'}]
        self.review({**self.reject, 'path_review': reviews},
                    {'action': 'research', 'reason': 'Check if a testing series exists.'},
                    {'action': 'none', 'reason': 'Keep just the approved equipment prefix.',
                     'message_assessments': [self.none]})
        self.assert_stages('lookup', 'research')
        for _, context, _ in self.calls[1:]:
            self.assertEqual(context['messages'][0]['proposal']['path'], path)
            self.assertEqual(context['rejection']['path_review'], reviews)
        self.assertEqual([r[0] for r in self.db.all('SELECT tag_name FROM message_tags')], ['CDU'])
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'ready')

    def test_other_active_tag_allows_plain_reject_after_lookup(self):
        self.seed(linked=True)
        self.review(self.reject, {'action': 'none', 'reason': 'The existing attachment is sufficient.',
                                  'message_assessments': [self.none]})
        self.assert_stages('lookup')
        self.assertEqual(self.calls[1][1]['messages'][0]['observed_tags'], ['CDU'])
        self.assertEqual(self.decision()['decision'], 'reject')
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 1)
        self.assertEqual(self.db.one('SELECT status FROM handoffs')[0], 'ready')

    def test_research_requires_external_evidence_before_writing_a_new_object(self):
        incomplete = {'action': 'new', 'tag_name': 'CDU equipment testing', 'one_liner': 'Tests of CDU equipment.',
                      'scope_hint': 'Covers equipment testing initiatives.', 'reason': 'Track repeated tests.',
                      'message_assessments': [self.applies], 'external_citations': [{'source_url': 'https://example.test'}]}
        none = {'action': 'none', 'reason': 'Research did not substantiate a usable definition.',
                'message_assessments': [self.none]}
        self.review(self.reject, {'action': 'research', 'reason': 'No directory match.'}, incomplete, none)
        self.assert_stages('lookup', 'research', 'research')
        self.assertIn('/external_citations', self.calls[-1][1]['validation_feedback'])
        self.assertEqual(self.db.one('SELECT count(*) FROM tags')[0], 0)
        self.assertEqual(self.decision()['rejection_resolution'], none)

    def test_retries_bad_evidence_in_same_stage_without_injecting_research(self):
        bad = {'action': 'none', 'reason': 'No justified replacement.',
               'message_assessments': [{**self.none, 'quote': 'fabricated result'}]}
        self.review(self.reject, bad, {**bad, 'message_assessments': [self.none]})
        self.assert_stages('lookup', 'lookup')
        self.assertIn('/message_assessments/0/quote', self.calls[-1][1]['validation_feedback'])
        self.assertEqual(self.decision()['rejection_resolution']['message_assessments'], [self.none])
