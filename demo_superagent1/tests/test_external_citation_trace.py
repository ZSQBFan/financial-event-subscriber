"""Exercise live citation checks without network access."""
import json
import unittest
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.flow.review import review_batch
from demo_superagent1.flow.worker import WorkerFormatError, apply_worker_decision
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.review_tree_fixture import seed_legacy_ticket


URL = 'https://www.cmegroup.com/education/copper-spreads'
SOURCE_QUOTE = 'A calendar spread compares two delivery months.'


def fetched(url=URL, **result):
    return {'name': 'web_fetch', 'arguments': {'url': url}, 'result': {'content': SOURCE_QUOTE, **result}}


class ExternalCitationTraceTests(unittest.TestCase):
    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.message = {'id': 'citation-trace', 'title': 'Copper spread widened'}
        stamp = now()
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (self.message['id'], 'fixture', 'event', self.message['title'], '',
                          json.dumps(self.message), content_hash(self.message), stamp))
            conn.execute('''INSERT INTO tag_proposals(id,proposed_name,kind,why,quote,source,status,raw_json,created_at)
                            VALUES(?,?,?,?,?,?,?,?,?)''',
                         ('citation-proposal', 'Copper spread', 'object', 'A defined price relationship.',
                          self.message['title'], 'fixture', 'pending',
                          json.dumps({'scope_hint': 'Copper price spreads'}), stamp))
            conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,last_activity_at)
                            VALUES(?,'tag_review','queued',?,?,?,?,?,?)''',
                         ('citation-ticket', 'Review Copper spread', 'Is Copper spread an object?',
                          'Copper spread', 'object', stamp, stamp))
            conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                         ('citation-ticket', self.message['id'], 'citation-proposal', self.message['title'],
                          'A defined price relationship.', stamp))
        self.tid = 'citation-ticket'
        self.approval = {'decision': 'approve', 'kind': 'object', 'aliases': [],
                         'one_liner': 'Copper price spreads', 'scope_hint': 'Copper price spreads',
                         'research_body': 'A defined price relationship.',
                         'external_citations': [{'source_url': URL, 'quote': SOURCE_QUOTE}]}

    def reply(self, payload, *calls, mode='live'):
        return ModelResult(payload, mode, 'test-model', '', 0, tool_calls=list(calls))

    def test_exact_fetched_body_is_recorded_as_verified(self):
        result = self.reply(self.approval, fetched('https://WWW.CMEGROUP.COM:443/education/copper-spreads#source'))
        apply_worker_decision(self.db, self.tid, result.payload, result)
        row = self.db.one('SELECT verified,verified_at,source_url,quote FROM external_citations')
        self.assertEqual((row['verified'], row['source_url'], row['quote']), (1, URL, SOURCE_QUOTE))
        self.assertTrue(row['verified_at'])
        self.assertEqual(self.db.one('SELECT quote FROM message_tags')[0], self.message['title'])

    def test_search_only_citation_is_rejected_without_writes(self):
        result = self.reply(self.approval, {'name': 'web_search', 'arguments': {'query': 'copper'},
                                          'result': {'results': [{'url': URL, 'content': SOURCE_QUOTE}]}})
        with self.assertRaises(WorkerFormatError) as error:
            apply_worker_decision(self.db, self.tid, result.payload, result)
        self.assertIn('/external_citations/0/source_url', error.exception.feedback)
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 0)

    def test_exact_quote_matches_structured_redirect_target(self):
        result = self.reply(self.approval, fetched('https://www.cmegroup.com/education/start', final_url=URL))
        apply_worker_decision(self.db, self.tid, result.payload, result)
        self.assertEqual(self.db.one('SELECT verified FROM external_citations')[0], 1)

    def test_live_reserved_domains_are_rejected_even_with_matching_trace(self):
        for url in ('https://fixture.example/page', 'https://example.test/page', 'https://sub.example.com/page'):
            with self.subTest(url=url):
                result = self.reply({**self.approval, 'external_citations': [{'source_url': url, 'quote': SOURCE_QUOTE}]},
                                    fetched(url))
                with self.assertRaisesRegex(WorkerFormatError, 'source_url|资料 URL'):
                    apply_worker_decision(self.db, self.tid, result.payload, result)

    def test_simulated_fixture_is_explicitly_unverified(self):
        url = 'https://fixture.example/offline'
        result = self.reply({**self.approval, 'external_citations': [
            {'source_url': url, 'quote': SOURCE_QUOTE, 'source_type': 'fixture', 'verified': True}]},
            fetched(url), mode='fake')
        apply_worker_decision(self.db, self.tid, result.payload, result)
        self.assertEqual(tuple(self.db.one('SELECT verified,verified_at,fetch_status FROM external_citations')), (0, None, None))

    def test_failure_or_metadata_are_not_treated_as_fetched_body(self):
        for response in (fetched(error='unavailable'), fetched(status_code=404),
                         fetched(content='Different text.', title=SOURCE_QUOTE),
                         fetched('https://www.cmegroup.com/education/copper-spreads?different=1'),
                         fetched(content=SOURCE_QUOTE.lower())):
            with self.subTest(response=response):
                with self.assertRaises(WorkerFormatError):
                    result = self.reply(self.approval, response)
                    apply_worker_decision(self.db, self.tid, result.payload, result)

    def test_feedback_batches_external_and_message_errors(self):
        payload = {**self.approval, 'external_citations': [
            {'source_url': URL, 'quote': 'Fabricated.'},
            {'source_url': 'https://www.cmegroup.com/other', 'quote': SOURCE_QUOTE}],
            'citations': [{'message_id': self.message['id'], 'quote': SOURCE_QUOTE}]}
        result = self.reply(payload, fetched())
        with self.assertRaises(WorkerFormatError) as error:
            apply_worker_decision(self.db, self.tid, result.payload, result)
        self.assertEqual(set(error.exception.feedback), {
            '/external_citations/0/quote', '/external_citations/1/source_url', '/citations/0/quote'})

    def test_message_and_catalog_supported_creation_can_omit_external_sources(self):
        decision = {**self.approval, 'external_citations': []}
        result = self.reply(decision)
        outcome = apply_worker_decision(self.db, self.tid, result.payload, result)
        self.assertEqual(outcome['action'], 'new')
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 0)


class LegacyCitationReviewBatchTests(unittest.TestCase):
    """Citation repair and commit for tickets persisted by the legacy pipeline."""

    def setUp(self):
        self.db = Database(':memory:')
        self.addCleanup(self.db.close)
        self.message = {'id': 'citation-trace', 'title': 'Copper spread widened'}
        seed_legacy_ticket(self.db, self.message, {
            'name': 'Copper spread', 'kind': 'object', 'quote': self.message['title'],
            'scope_hint': 'Copper price spreads',
        })
        self.approval = {'decision': 'approve', 'kind': 'object', 'aliases': [],
                         'one_liner': 'Copper price spreads', 'scope_hint': 'Copper price spreads',
                         'research_body': 'A defined price relationship.',
                         'external_citations': [{'source_url': URL, 'quote': SOURCE_QUOTE}]}

    def reply(self, payload, *calls, mode='live'):
        return ModelResult(payload, mode, 'test-model', '', 0, tool_calls=list(calls))

    def test_supplement_fetch_survives_into_bounded_repair_and_commit(self):
        invalid_quote = 'A calendar spread compares delivery months.'
        supplement = {'external_citations': [{'source_url': URL, 'quote': invalid_quote}]}
        replies = iter([self.reply({**self.approval, 'external_citations': [
                            {'source_url': URL, 'quote': invalid_quote}]}),
                        self.reply(supplement, fetched()),
                        self.reply({'patches': [{'path': '/external_citations/0/quote', 'value': SOURCE_QUOTE}]})])
        contexts = []
        request_options = []

        def respond(prompt, context, **options):
            contexts.append(context)
            request_options.append(options)
            return next(replies)

        model = ModelAdapter('live')
        with patch.object(model, 'request', side_effect=respond):
            outcome, = review_batch(self.db, model, concurrency=1)
        self.assertEqual(outcome['action'], 'new', outcome)
        self.assertEqual(len(contexts), 3)
        self.assertEqual(list(contexts[2]['validation_feedback']), ['/external_citations/0/quote'])
        self.assertEqual(contexts[2]['previous_research'], [fetched()])
        self.assertEqual(contexts[2]['original_decision']['external_citations'], supplement['external_citations'])
        tool_names = [tool['function']['name'] for tool in request_options[2]['tools']]
        self.assertIn('web_fetch', tool_names)
        self.assertEqual(self.db.one('SELECT verified FROM external_citations')[0], 1)

    def test_supplement_fills_existing_quote_only_row(self):
        replies = [self.reply({**self.approval, 'external_citations': [{'quote': SOURCE_QUOTE}]}),
                   self.reply({'external_citations': self.approval['external_citations']}, fetched())]
        model = ModelAdapter('live')
        with patch.object(model, 'request', side_effect=replies) as request:
            try:
                outcome, = review_batch(self.db, model, concurrency=1)
            except RuntimeError as err:
                self.fail(f'A complete supplement should not require another model call: {err}')
        self.assertEqual(outcome['action'], 'new', outcome)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(self.db.one('SELECT verified FROM external_citations')[0], 1)

    def test_search_only_citation_is_replaced_by_supplemented_fetch_quote(self):
        bad_quote = 'A calendar spread compares delivery months.'
        first = self.reply({**self.approval, 'external_citations': [{'source_url': URL, 'quote': bad_quote}]},
                           {'name': 'web_search', 'arguments': {'query': 'copper spread'},
                            'result': {'results': [{'url': URL, 'content': SOURCE_QUOTE}]}})
        supplement = self.reply({'external_citations': self.approval['external_citations']}, fetched())
        model = ModelAdapter('live')
        with patch.object(model, 'request', side_effect=[first, supplement]) as request:
            outcome, = review_batch(self.db, model, concurrency=1)
        self.assertEqual(outcome['action'], 'new', outcome)
        self.assertEqual(request.call_count, 2)
        citation, = self.db.all('SELECT source_url,quote,verified,fetch_status FROM external_citations')
        self.assertEqual(tuple(citation), (URL, SOURCE_QUOTE, 1, 'web_fetch verified'))

    def test_invalid_citation_can_be_cleared_when_message_and_catalog_are_sufficient(self):
        first = self.reply({**self.approval, 'external_citations': [
            {'source_url': URL, 'quote': 'Only supported by a search snippet.'}]},
            {'name': 'web_search', 'arguments': {'query': 'copper spread'},
             'result': {'results': [{'url': URL, 'content': SOURCE_QUOTE}]}})
        supplement = self.reply({'external_citations': [],
                                  'research_support': 'The original decision is supported by the message and catalog.'})
        model = ModelAdapter('live')
        with patch.object(model, 'request', side_effect=[first, supplement]) as request:
            outcome, = review_batch(self.db, model, concurrency=1)
        self.assertEqual(outcome['action'], 'new', outcome)
        self.assertEqual(request.call_count, 2)
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 0)

    def test_replacement_repairs_with_retained_fetch_and_commits(self):
        replacement = {'action': 'new', 'tag_name': 'Copper futures curve', 'reason': 'Defined price relationship.',
                       'one_liner': 'Copper futures curve', 'scope_hint': 'Copper spreads',
                       'message_assessments': [{'message_id': self.message['id'], 'quote': self.message['title'],
                                                'reason': 'Discusses the spread.', 'applicability': 'applies'}],
                       'external_citations': self.approval['external_citations']}
        bad = {**replacement, 'external_citations': [{'source_url': URL, 'quote': 'Fabricated.'}]}
        replies = iter([self.reply({'decision': 'reject', 'research_body': 'Narrow the name.'}),
                        self.reply({'action': 'research', 'reason': 'Another concept fits.'}),
                        self.reply(bad, fetched()), self.reply(replacement)])
        contexts = []

        def respond(prompt, context, **options):
            contexts.append(context)
            return next(replies)

        model = ModelAdapter('live')
        with patch.object(model, 'request', side_effect=respond):
            outcome, = review_batch(self.db, model, concurrency=1)
        self.assertEqual(outcome['tag_name'], replacement['tag_name'], outcome)
        self.assertEqual(len(contexts), 4)
        self.assertEqual(list(contexts[-1]['validation_feedback']), ['/external_citations/0/quote'])
        self.assertEqual(contexts[-1]['previous_research'], [fetched()])
        self.assertEqual(self.db.one('SELECT verified FROM external_citations')[0], 1)
