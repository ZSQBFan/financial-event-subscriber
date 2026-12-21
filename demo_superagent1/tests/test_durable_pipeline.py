from __future__ import annotations

import io
import json
import threading
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1 import pipeline
from demo_superagent1.config import REPAIR_LIMIT
from demo_superagent1.flow import intake, routing, worker
from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import coordinator_lock, enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, fixture_fetches, live_review_result
from demo_superagent1.objects import apply_placement, ensure_object


class Interrupted(BaseException):
    pass


class ObjectFixtureModel(ModelAdapter):
    def __init__(self):
        super().__init__(taxonomy='hierarchical')

    def tag(self, message, index, feedback=None):
        result = super().tag(message, index, feedback)
        if not result.payload['tags']:
            name = message['title']
            result.payload['proposals'] = [{'name': name, 'quote': name, 'scope_hint': name}]
        return result


class DurablePipelineTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(TemporaryDirectory()))
        self.path = folder / 'source.sqlite'
        self.sink = folder / 'sink.sqlite'
        self.db = Database(self.path)
        self.addCleanup(self.db.close)
        self.first = {'id': 'first', 'title': 'Novel', 'body': 'Novel'}
        self.second = {'id': 'second', 'title': 'Novel', 'body': 'Novel'}

    def seed(self, name):
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', 'now', None))
            return ensure_object(conn, name)

    def test_running_router_does_not_hold_up_ready_delivery(self):
        self.seed('Seed')
        for mid in ('ready-first', 'ready-second'):
            pipeline.ingest_message(self.db, {'id': mid, 'title': 'Seed'}, ObjectFixtureModel())
        enqueue(self.db, self.first)
        routing = threading.Event()
        delivered = threading.Event()

        class Router(ObjectFixtureModel):
            def plan_proposal(self, proposal, message, context):
                routing.set()
                if not delivered.wait(2):
                    raise AssertionError('second ready delivery waited for the Router response')
                return super().plan_proposal(proposal, message, context)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                if not routing.wait(2):
                    raise AssertionError('Router did not start')
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        stats = run_pipeline(self.db, Router(), deliver, poll_interval=0.01)
        self.assertEqual(stats['delivered'], 3)

    def test_batch_drains_router_before_review_and_keeps_tagger_running(self):
        for message in (self.first, self.second):
            enqueue(self.db, message)
        router_started = threading.Event()
        later_tagging = threading.Event()
        path = self.path
        outer = self

        class Model(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second':
                    if not router_started.wait(5):
                        raise AssertionError('first Router did not start')
                    later_tagging.set()
                return super().tag(message, index, feedback)

            def plan_proposal(self, proposal, message, context):
                if message['id'] == 'first':
                    router_started.set()
                    if not later_tagging.wait(5):
                        raise AssertionError('Tagger was idle while Router waited')
                return super().plan_proposal(proposal, message, context)

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                with closing(Database(path)) as reader:
                    outer.assertEqual(reader.one("SELECT count(*) FROM pipeline_inbox WHERE status='completed'")[0], 2)
                return super().review(ticket, evidence, index, feedback, history_lookup)

        result = run_pipeline(self.db, Model(), partial(sqlite_delivery, self.sink),
                              taggers=1, reviewers=2, batch_ordered=True, poll_interval=0.01)
        self.assertEqual(result['delivered'], 2)
        self.assertEqual(result['re_reviews'], 0)
        self.assertEqual(self.db.one('SELECT count(DISTINCT group_id) FROM tickets')[0], 1)

    def test_watch_waits_for_all_proposals_before_reviewing_message(self):
        message = {**self.first, 'body': 'Novel and Other'}
        enqueue(self.db, message)
        self.seed('Seed')
        for mid in ('ready-first', 'ready-second'):
            pipeline.ingest_message(self.db, {'id': mid, 'title': 'Seed'}, ObjectFixtureModel())
        second_route = threading.Event()
        delivered = threading.Event()
        outer = self
        path = self.path

        class Model(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'].append({'name': 'Other', 'quote': 'Other', 'scope_hint': 'Other'})
                return result

            def plan_proposal(self, proposal, message, context):
                if proposal['name'] == 'Other':
                    second_route.set()
                    if not delivered.wait(5):
                        raise AssertionError('coordinator did not advance delivery')
                return super().plan_proposal(proposal, message, context)

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                with closing(Database(path)) as reader:
                    outer.assertEqual(reader.one("SELECT status FROM pipeline_inbox WHERE message_id='first'")[0],
                                      'completed')
                return super().review(ticket, evidence, index, feedback, history_lookup)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                outer.assertTrue(second_route.wait(5))
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        result = run_pipeline(self.db, Model(), deliver, taggers=1, reviewers=1, poll_interval=0.01)
        self.assertEqual(result['reviews'], 2)
        self.assertEqual(result['delivered'], 3)

    def test_retag_allows_coordinator_to_start_another_delivery(self):
        self.seed('Seed')
        for mid in ('ready-first', 'ready-second'):
            pipeline.ingest_message(self.db, {'id': mid, 'title': 'Seed'}, ObjectFixtureModel())
        enqueue(self.db, self.first)
        retagging = threading.Event()
        delivered = threading.Event()
        path = self.path

        class Retagger(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if not any(node['name'] == 'Novel' for node in index):
                    with closing(Database(path)) as db, db.transaction(immediate=True) as conn:
                        conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                     ('Novel', 'object', '[]', 'Novel', 'Novel', 'active', 'fixture', 'now', None))
                        ensure_object(conn, 'Novel')
                else:
                    retagging.set()
                    if not delivered.wait(2):
                        raise AssertionError('retag blocked the next delivery')
                return super().tag(message, index, feedback)

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                retagging.wait(2)
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        stats = run_pipeline(self.db, Retagger(), deliver, taggers=1, poll_interval=0.01)
        self.assertEqual(stats['delivered'], 3)
        self.assertTrue(retagging.is_set())
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)

    def test_worker_re_review_allows_coordinator_to_start_another_delivery(self):
        seed_id = self.seed('Seed')
        fixture = ObjectFixtureModel()
        for mid in ('ready-first', 'ready-second'):
            pipeline.ingest_message(self.db, {'id': mid, 'title': 'Seed'}, fixture)
        pipeline.ingest_message(self.db, self.first, fixture)
        pipeline.ingest_message(self.db, {'id': 'other', 'title': 'Different', 'body': 'Different'}, fixture)
        snapshots = threading.Barrier(2)
        seen, seen_lock = set(), threading.Lock()
        rereviewing = threading.Event()
        delivered = threading.Event()

        class Reviewer(ObjectFixtureModel):
            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                with seen_lock:
                    repeat = ticket['id'] in seen
                    seen.add(ticket['id'])
                if repeat:
                    rereviewing.set()
                    if not delivered.wait(2):
                        raise AssertionError('Worker re-review blocked the next delivery')
                else:
                    # Both snapshots precede either commit; either completion
                    # order must force exactly the other Worker to re-review.
                    snapshots.wait(2)
                result = super().review(ticket, evidence, index, feedback, history_lookup)
                result.payload['placement'] = {'parent_ids': [seed_id]}
                return result

        def deliver(payload):
            receipt = sqlite_delivery(self.sink, payload)
            if payload['message_id'] == 'ready-first':
                rereviewing.wait(2)
            if payload['message_id'] == 'ready-second':
                delivered.set()
            return receipt

        stats = run_pipeline(self.db, Reviewer(), deliver, reviewers=2, poll_interval=0.01)
        self.assertTrue(rereviewing.is_set())
        self.assertEqual(stats['re_reviews'], 1)
        self.assertEqual(stats['delivered'], 4)

    def test_unrelated_catalog_change_keeps_previous_worker_decision(self):
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        self.seed('Unchanged object')
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        claim = reviewer.claim(reviewer.candidates()[0])
        original = {
            'decision': 'approve', 'tag_name': 'Novel', 'kind': 'object', 'aliases': [],
            'one_liner': 'Original definition', 'scope_hint': 'Original scope',
            'research_body': 'Original research',
            'external_citations': [fixture_citation('novel', 'Novel')],
        }
        contexts = []

        def reply(prompt, context, tools=None, **options):
            contexts.append(context)
            response = original if len(contexts) == 1 else {'action': 'keep', 'reason': 'Independent object'}
            return live_review_result(response, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            review = reviewer.prepare_serial(claim)
            self.seed('Unrelated addition')
            outcome = reviewer.commit(claim, review)

        self.assertEqual(outcome['re_reviews'], 0)
        self.assertEqual(len(contexts), 1)
        self.assertTrue(outcome['catalog_addition_reused'])
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets')[0]), original)
        self.assertEqual(tuple(self.db.one('SELECT tag_name,quote FROM message_tags')), ('Novel', 'Novel'))

    def test_catalog_addition_checks_every_parent_path_and_existing_target(self):
        model = ModelAdapter('live')
        root = self.seed('Shared root')
        other = self.seed('Separate root')
        left = self.seed('Left branch')
        right = self.seed('Right branch')
        target = self.seed('Existing target')
        with self.db.transaction() as conn:
            for child, parents in ((left, [root]), (right, [other, root]), (target, [left])):
                apply_placement(conn, child, {'parent_ids': parents}, 'fixture')
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        reviewer = ReviewCoordinator(self.db, model)
        claim = reviewer.claim(reviewer.candidates()[0])
        decision = {**self.worker_approval(), 'decision': 'approve_with_changes',
                    'change': 'merge_to_existing', 'merge_to_existing': 'Existing target'}
        replies = [live_review_result(decision, 'live', 'fixture', '', 0),
                   ModelResult({'action': 'keep', 'reason': 'Distinct scopes'}, 'live', 'fixture', '', 0)]
        with patch.object(model, 'request', side_effect=replies) as request:
            review = reviewer.prepare_serial(claim)
            child = self.seed('New descendant')
            with self.db.transaction() as conn:
                apply_placement(conn, child, {'parent_ids': [right]}, 'fixture')
            outcome = reviewer.commit(claim, review)
        self.assertEqual(outcome['action'], 'merge')
        self.assertEqual(outcome['re_reviews'], 1)
        self.assertFalse(outcome['catalog_addition_reused'])
        self.assertEqual(request.call_count, 2)

    def test_tagger_http_slot_released_for_tool_wait_while_window_stays_full(self):
        tool_started = threading.Event()
        second_http_finished = threading.Event()
        served = []
        self.seed('Seed')
        for mid in ('first', 'second', 'third'):
            enqueue(self.db, {'id': mid, 'title': 'Seed'})

        class Tagger(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second' and not tool_started.wait(3):
                    raise AssertionError('first Tagger did not enter the tool')
                result = live.request('Tag', {'id': message['id']}, [tool], local_tool=local_tool, stage='tagger')
                if result.error:
                    raise AssertionError(result.error)
                return super().tag(message, index, feedback)

        tool = {'type': 'function', 'function': {'name': 'directory', 'description': 'test tool',
                                                 'parameters': {'type': 'object'}}}
        live = ModelAdapter('live', model='fixture', api='openai-responses', base_url='https://model.example.test')

        def local_tool(name, args):
            tool_started.set()
            if not second_http_finished.wait(3):
                raise AssertionError('the second Tagger could not acquire the HTTP slot during the tool wait')
            return {}

        def send(url, key, body, **options):
            mid = json.loads(body['input'][0]['content'].split('\n', 1)[1])['id']
            served.append(mid)
            if mid == 'first' and len(body['input']) == 1:
                return ({'output': [{'type': 'function_call', 'name': 'directory', 'call_id': 'call-1',
                                     'arguments': '{}'}]}, None, None)
            if mid == 'second':
                second_http_finished.set()
            return ({'output': [{'type': 'message', 'content': [{'type': 'output_text', 'text': '{}'}]}]}, None, None)

        with patch.dict('os.environ', {'LLM_API_KEY': 'fixture-key'}), patch.object(live, '_request_once', side_effect=send):
            stats = run_pipeline(self.db, Tagger(), partial(sqlite_delivery, self.sink), taggers=1)
        self.assertTrue(tool_started.is_set())
        self.assertEqual(stats['intake_window'], 2)
        self.assertEqual(stats['peak_intake_jobs'], 2)
        self.assertEqual(stats['delivered'], 3)
        self.assertLess(served.index('second'), len(served) - 1 - served[::-1].index('first'))

    def test_continuation_repairs_empty_revision_without_full_review(self):
        original = self.worker_approval()
        reason = 'The change is unrelated to the prior decision'
        draft = {'action': 'revise', 'reason': reason, 'decision': None}
        for response in ({'patches': [{'path': '/action', 'value': 'keep'}]}, {'action': 'keep', 'reason': reason}):
            with self.subTest(response=response):
                contexts, outcome, rows = self.run_continuation_repair([(draft, None), (response, None)])
                self.assertEqual(outcome['action'], 'new')
                self.assertEqual(len(contexts), 3)
                correction = contexts[-1]
                self.assertEqual(correction['repair_mode'], 'fields')
                self.assertEqual(correction['draft'], draft)
                # Repairs receive the immediately preceding ModelResult.  The
                # original decision remains in that result's conversation for
                # live transports and is not duplicated into the repair user
                # context.
                self.assertEqual(correction['_previous_result'].payload, draft)
                self.assertCountEqual(correction['allowed_paths'], ['/decision', '/action'])
                self.assertIn('收到 null', correction['validation_feedback']['/decision'])
                self.assertNotIn('full_tag_index', correction)
                saved = next(row for row in rows if row['role'].endswith(':incremental-repair'))
                audit = json.loads(saved['response_json'])['repair']
                self.assertEqual(audit['attempt'], 1)
                self.assertTrue(audit['original_model_run_id'])
                self.assertEqual(saved['usage_json'], '{"total_tokens": 10}')

    def test_continuation_regenerates_then_repairs_only_invalid_nested_fields(self):
        original = self.worker_approval()
        draft = {'action': 'revise', 'reason': 'Update wording', 'decision': {**original, 'kind': None}}
        contexts, outcome, rows = self.run_continuation_repair([
            (None, 'invalid model JSON: missing comma'), (draft, None),
            ({'patches': [{'path': '/decision/research_body', 'value': 'Unrelated replacement'}]}, None),
            ({'patches': [{'path': '/decision/kind', 'value': 'object'}]}, None),
        ])
        regenerate, first_patch, retry_patch = contexts[2:]
        self.assertEqual(regenerate['repair_mode'], 'regenerate')
        self.assertIn('missing comma', regenerate['validation_feedback'][''])
        self.assertIsNone(regenerate['draft'])
        self.assertEqual(first_patch['allowed_paths'], ['/decision/kind'])
        self.assertEqual(retry_patch['draft'], draft)
        self.assertEqual(retry_patch['allowed_paths'], ['/decision/kind'])
        self.assertIn('/patches/0/path', retry_patch['validation_feedback'][''])
        self.assertTrue(all('full_tag_index' not in context for context in contexts[1:]))
        checkpoint = json.loads(rows[-1]['response_json'])
        self.assertEqual(checkpoint['payload'], original)
        self.assertEqual(len(checkpoint['repair']['continuation']['repair_model_run_ids']), REPAIR_LIMIT)
        self.assertEqual(outcome['action'], 'new')

    def test_continuation_repair_budget_falls_back_to_full_review(self):
        original = self.worker_approval()
        invalid = {'action': 'revise', 'reason': 'No revised decision', 'decision': None}
        bad_patch = {'patches': [{'path': '/decision', 'value': None}]}
        contexts, outcome, rows = self.run_continuation_repair(
            [(invalid, None), *[(bad_patch, None)] * REPAIR_LIMIT, (original, None)])
        self.assertEqual(len(contexts), REPAIR_LIMIT + 3)
        self.assertTrue(all('full_tag_index' not in context for context in contexts[1:-1]))
        self.assertIn('full_tag_index', contexts[-1])
        checkpoint = json.loads(rows[-1]['response_json'])['repair']
        self.assertIn('repair budget exhausted', checkpoint['continuation']['fallback_reason'])
        self.assertEqual(len(checkpoint['continuation']['repair_model_run_ids']), REPAIR_LIMIT)
        self.assertEqual(outcome['action'], 'new')

    def test_continuation_rewrites_unknown_fields_with_original_draft(self):
        draft = {'action': 'keep', 'reason': '', 'extra_note': 'The new object is unrelated to Novel'}
        corrected = {'action': 'keep', 'reason': draft['extra_note']}
        contexts, outcome, rows = self.run_continuation_repair([(draft, None), (corrected, None)])
        repair = contexts[2]
        self.assertEqual(repair['repair_mode'], 'rewrite')
        self.assertEqual(repair['draft'], draft)
        self.assertIn('The new object is unrelated to Novel', repair['validation_feedback']['/extra_note'])
        self.assertNotIn('full_tag_index', repair)
        self.assertEqual(outcome['action'], 'new')

    def run_continuation_repair(self, responses):
        with DatabaseConnection(':memory:') as db:
            pipeline.ingest_message(db, self.first, ObjectFixtureModel())
            model = ModelAdapter('live')
            reviewer = ReviewCoordinator(db, model)
            claim = reviewer.claim(reviewer.candidates()[0])
            with db.transaction() as conn:
                conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                             ('Existing', 'object', '[]', '', '', 'active', 'fixture', 'now', None))
                ensure_object(conn, 'Existing')
            original = self.worker_approval()
            replies = iter([(original, None), *responses])
            contexts = []

            def reply(prompt, context, **options):
                captured = dict(context)
                captured['_previous_result'] = options.get('previous_result')
                contexts.append(captured)
                if len(contexts) == 1:
                    options['local_tool']('review_catalog', {'queries': ['Existing']})
                payload, error = next(replies)
                return live_review_result(payload, 'live', 'fixture', prompt, 0, usage={'total_tokens': 10}, error=error)

            with patch.object(model, 'request', side_effect=reply):
                review = reviewer.prepare_serial(claim)
                with db.transaction() as conn:
                    conn.execute("UPDATE tags SET scope_hint='Changed' WHERE name='Existing'")
                outcome = reviewer.commit(claim, review)
            rows = db.all("SELECT * FROM model_runs WHERE role LIKE 'worker:%' ORDER BY rowid")
            return contexts, outcome, rows

    def test_same_name_creation_requires_explicit_merge(self):
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        claim = reviewer.claim(reviewer.candidates()[0])
        original = self.worker_approval()
        revised = {**original, 'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                   'merge_to_existing': 'Novel', 'research_body': 'Confirmed equivalent scope'}
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            if len(contexts) == 2:
                self.assertEqual(options['local_tool']('review_catalog', {'queries': ['novel']})
                                 ['matches']['novel'][0]['scope_hint'], 'Novel')
                outcome = {'action': 'revise', 'decision': original, 'reason': 'Reused draft'}
            elif len(contexts) == 3:
                self.assertEqual(context['new_canonical_names'], ['Novel'])
                outcome = original
            else:
                outcome = original if len(contexts) == 1 else revised
            return live_review_result(outcome, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            review = reviewer.prepare_serial(claim)
            self.seed('Novel')
            outcome = reviewer.commit(claim, review)

        self.assertEqual(outcome['action'], 'merge')
        self.assertEqual(len(contexts), 4)
        self.assertIn('full_tag_index', contexts[2])
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)

    def test_conflict_after_citation_supplement_reuses_merged_candidate(self):
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        self.db.conn.execute('PRAGMA journal_mode=WAL')
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        claim = reviewer.claim(reviewer.candidates()[0])
        original = self.worker_approval()
        citations = original['external_citations']
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            if len(contexts) == 1:
                # Keep the citation claim nonempty but omit a successful fetch trace so
                # the review enters the citation supplement path.
                return ModelResult({**original, 'external_citations': citations}, 'live', 'fixture', prompt, 0)
            elif len(contexts) == 2:
                self.seed('Alias addition')
                with self.db.transaction() as conn:
                    conn.execute('UPDATE tags SET aliases_json=? WHERE name=?', ('["Novel"]', 'Alias addition'))
                result = {'external_citations': citations}
            else:
                result = {'action': 'keep', 'reason': 'Independent object'}
            return live_review_result(result, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            outcome = reviewer.commit(claim, reviewer.prepare_serial(claim))

        self.assertEqual(outcome['re_reviews'], 1)
        self.assertEqual(len(contexts), 3)
        self.assertEqual(contexts[2]['previous_decision'], original)
        self.assertEqual(self.db.one('SELECT count(*) FROM external_citations')[0], 1)
        rows = self.db.all("SELECT id,role,response_json FROM model_runs WHERE role LIKE 'worker:%'")
        supplement = next(row for row in rows if row['role'].endswith(':citation-supplement'))
        continuation = next(row for row in rows if row['role'].endswith(':incremental-review'))
        self.assertEqual(json.loads(continuation['response_json'])['repair']['previous_model_run_id'], supplement['id'])

    def test_full_review_reuses_research_from_incremental_attempt(self):
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        claim = reviewer.claim(reviewer.candidates()[0])
        research = {'name': 'web_search', 'arguments': {'query': 'Novel'}, 'result': {'results': ['Novel']}}
        self.seed('Existing')
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            if len(contexts) == 2:
                return ModelResult({'action': 'full_review', 'reason': 'Need full context'}, 'live', 'fixture', prompt,
                                   0, tool_calls=[research])
            if len(contexts) == 1:
                options['local_tool']('review_catalog', {'queries': ['Existing']})
            return live_review_result(self.worker_approval(), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            review = reviewer.prepare_serial(claim)
            with self.db.transaction() as conn:
                conn.execute("UPDATE tags SET scope_hint='Changed' WHERE name='Existing'")
            outcome = reviewer.commit(claim, review)

        self.assertEqual(outcome['action'], 'new')
        self.assertEqual(len(contexts), 3)
        self.assertEqual(contexts[2]['previous_research'], [*fixture_fetches(self.worker_approval()), research])

    def test_changed_related_ticket_is_read_again_before_commit(self):
        fixture = ObjectFixtureModel()
        pipeline.ingest_message(self.db, self.first, fixture)
        pipeline.ingest_message(self.db, {'id': 'other', 'title': 'Rival'}, fixture)
        self.db.conn.execute('PRAGMA journal_mode=WAL')
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        tickets = {ticket['proposed_name']: ticket for ticket in reviewer.candidates()}
        claim = reviewer.claim(tickets['Novel'])
        related = tickets['Rival']['id']
        merge = {**self.worker_approval(), 'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                 'merge_to_existing': 'Novel'}
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            if len(contexts) == 1:
                return live_review_result(self.worker_approval(), 'live', 'fixture', prompt, 0)
            self.assertEqual(context['related_ticket_ids'], [related])
            found = options['local_tool']('review_ticket', {'ticket_id': related})
            if len(contexts) == 2:
                self.assertEqual(found['research_body'], 'Original research')
                self.assertEqual(found['sources'][0]['quote'], 'Novel')
                with self.db.transaction() as conn:
                    conn.execute('UPDATE external_citations SET verified=1 WHERE ticket_id=?', (related,))
            else:
                self.assertEqual(context['changes']['changed_related_ticket_ids'], [related])
                self.assertEqual(found['sources'][0]['verified'], 1)
            return live_review_result({'action': 'revise', 'decision': merge, 'reason': 'Confirmed equivalent scope'},
                               'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            review = reviewer.prepare_serial(claim)
            worker.apply_worker_decision(self.db, related, self.worker_approval())
            outcome = reviewer.commit(claim, review)

        self.assertEqual(outcome['action'], 'merge')
        self.assertEqual(outcome['re_reviews'], 2)
        self.assertEqual(len(contexts), 3)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions WHERE ticket_id=?', (claim.ticket_id,))[0], 1)

    def test_re_review_reports_parent_edges_and_changed_tag_history(self):
        fixture = ObjectFixtureModel()
        pipeline.ingest_message(self.db, self.first, fixture)
        pipeline.ingest_message(self.db, {'id': 'other', 'title': 'Rival'}, fixture)
        parent_id = self.seed('Parent')
        child_id = self.seed('Existing child')
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        tickets = {ticket['proposed_name']: ticket for ticket in reviewer.candidates()}
        claim = reviewer.claim(tickets['Novel'])
        related = tickets['Rival']['id']
        original = self.worker_approval()
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            if len(contexts) == 1:
                self.assertEqual(options['history_lookup'](['Parent'])['total'], 0)
                options['local_tool']('review_catalog', {'queries': ['Parent', 'Existing child']})
                outcome = original
            else:
                changes = context['changes']
                child = next(item for item in changes['catalog'] if item['after']['id'] == child_id)
                self.assertEqual(child['before']['parents'], [])
                self.assertEqual(child['after']['parents'], [parent_id])
                self.assertEqual(child['originating_ticket_ids'], [related])
                history, = changes['tag_history']
                self.assertEqual(history['before']['total'], 0)
                self.assertEqual([row['message_id'] for row in history['after']['messages']], ['other'])
                outcome = {'action': 'keep', 'reason': 'The parent describes a separate dimension'}
            return live_review_result(outcome, 'live', 'fixture', prompt, 0)

        placed = {**original, 'tag_name': 'Rival', 'placement': {'reparent': [
            {'child_id': child_id, 'add_parent_ids': [parent_id]}]}}
        with patch.object(model, 'request', side_effect=reply):
            review = reviewer.prepare_serial(claim)
            worker.apply_worker_decision(self.db, related, placed)
            with self.db.transaction() as conn:
                conn.execute('''INSERT INTO message_tags
                             SELECT message_id, ?, source, why, quote, proposal_id, decision_id
                             FROM message_tags WHERE message_id=? AND tag_name=?''', ('Parent', 'other', 'Rival'))
            outcome = reviewer.commit(claim, review)

        self.assertEqual(outcome['action'], 'new')
        self.assertEqual(outcome['re_reviews'], 1)
        self.assertEqual(len(contexts), 2)

    def test_restart_uses_only_a_matching_continuation_checkpoint(self):
        for changes_after_stop in (False, True):
            with self.subTest(changes_after_stop=changes_after_stop):
                with DatabaseConnection(self.path.with_name(f'checkpoint-{changes_after_stop}.sqlite')) as db:
                    db.conn.execute('PRAGMA journal_mode=WAL')
                    pipeline.ingest_message(db, self.first, ObjectFixtureModel())
                    with db.transaction() as conn:
                        conn.execute('INSERT INTO tags VALUES (?,?,?,?,?,?,?,?,?)',
                                     ('Existing', 'object', '[]', '', '', 'active', 'fixture', 'now', None))
                        ensure_object(conn, 'Existing')
                    model = ModelAdapter('live')
                    reviewer = ReviewCoordinator(db, model)
                    claim = reviewer.claim(reviewer.candidates()[0])

                    def reply(prompt, context, **options):
                        if 'previous_decision' not in context:
                            options['local_tool']('review_catalog', {'queries': ['Existing']})
                        decision = ({'action': 'keep', 'reason': 'Independent object'}
                                    if 'previous_decision' in context else self.worker_approval())
                        return live_review_result(decision, 'live', 'fixture', prompt, 0)

                    def stop_after_checkpoint(db, tid, decision, **kwargs):
                        raise Interrupted

                    with patch.object(model, 'request', side_effect=reply):
                        review = reviewer.prepare_serial(claim)
                        with db.transaction() as conn:
                            conn.execute("UPDATE tags SET scope_hint='Changed' WHERE name='Existing'")
                        with patch('demo_superagent1.flow.review.apply_worker_decision', side_effect=stop_after_checkpoint):
                            with self.assertRaises(Interrupted):
                                reviewer.commit(claim, review)
                    if changes_after_stop:
                        with db.transaction() as conn:
                            conn.execute("UPDATE tags SET scope_hint='Changed while stopped' WHERE name='Existing'")
                    with DatabaseConnection(Path(db.path)) as reopened, patch.object(model, 'request', side_effect=reply) as llm:
                        output, = pipeline.review_pending(reopened, model, concurrency=1)
                    self.assertEqual(llm.call_count, int(changes_after_stop))
                    self.assertEqual(output['action'], 'new')
                    self.assertEqual(db.one('SELECT count(*) FROM worker_decisions')[0], 1)

    @staticmethod
    def worker_approval():
        return {
            'decision': 'approve', 'tag_name': 'Novel', 'kind': 'object', 'aliases': [],
            'one_liner': 'Original definition', 'scope_hint': 'Original scope',
            'research_body': 'Original research',
            'external_citations': [fixture_citation('novel', 'Novel')],
        }

    def test_new_group_member_during_review_keeps_separate_evidence(self):
        started = threading.Event()
        delivery_started = threading.Event()
        second_tagging = threading.Event()
        second_routing = threading.Event()
        second_route_committed = threading.Event()
        received = []
        failure = []
        outer = self

        class Reviewer(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'second':
                    outer.assertTrue(started.is_set())
                    outer.assertTrue(delivery_started.wait(5))
                    second_tagging.set()
                return super().tag(message, index, feedback)

            def plan_proposal(self, proposal, message, routing):
                if message['id'] == 'second':
                    outer.assertTrue(second_tagging.is_set())
                    second_routing.set()
                return super().plan_proposal(proposal, message, routing)

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                ids = tuple(row['message_id'] for row in evidence)
                received.append(ids)
                if ids == ('first',):
                    started.set()
                    outer.assertTrue(second_route_committed.wait(5))
                return super().review(ticket, evidence, index, feedback, history_lookup)

        persist_route = routing._persist_route

        def mark_route_committed(db, mid, *args, **kwargs):
            persist_route(db, mid, *args, **kwargs)
            if mid == 'second':
                second_route_committed.set()

        def producer():
            try:
                outer.assertTrue(started.wait(5))
                with DatabaseConnection(self.path) as producer_db:
                    enqueue(producer_db, self.second)
            except Exception as exc:
                failure.append(exc)

        self.seed('Seed')
        pipeline.ingest_message(self.db, {'id': 'ready', 'title': 'Seed', 'body': 'Seed'}, ObjectFixtureModel())

        def deliver(payload):
            if payload['message_id'] == 'ready':
                self.assertTrue(started.wait(5))
                delivery_started.set()
                self.assertTrue(second_routing.wait(5))
            return sqlite_delivery(self.sink, payload)

        enqueue(self.db, self.first)
        worker = threading.Thread(target=producer)
        worker.start()
        try:
            with patch.object(routing, '_persist_route', side_effect=mark_route_committed):
                outcome = run_pipeline(self.db, Reviewer(), deliver, poll_interval=0.01)
        finally:
            worker.join(6)
        self.assertEqual(failure, [])
        # Appending a successor and its empty research group does not change
        # the running head's evidence or research. Keep both verdicts separate.
        self.assertEqual(received, [('first',), ('second',)])
        self.assertEqual(outcome['review_conflicts'], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 2)
        self.assertEqual(self.db.one('SELECT count(DISTINCT group_id) FROM tickets')[0], 1)
        self.assertEqual((outcome['delivery_attempts'], outcome['delivered']), (3, 3))
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 3)

    def test_batch_ordered_preserves_evidence_and_leaves_later_arrivals_queued(self):
        # Same-scope proposals share research but receive separate verdicts.
        model = ObjectFixtureModel()
        with DatabaseConnection(self.path.with_name('batch.sqlite')) as batch:
            list(pipeline.ingest_batch(batch, [self.first, self.second], model, concurrency=2))
            pipeline.review_pending(batch, model, concurrency=2)
            expected = [tuple(row) for row in batch.all(
                'SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]

        later = {'id': 'later', 'title': 'Other', 'body': 'Other'}
        source = self.path

        class LateArrival(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    with DatabaseConnection(source) as producer:
                        enqueue(producer, later)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        deliver = partial(sqlite_delivery, self.sink)
        result = run_pipeline(self.db, LateArrival(), deliver, batch_ordered=True)
        actual = [tuple(row) for row in self.db.all('SELECT event_id, payload_json FROM handoffs ORDER BY message_id')]
        self.assertEqual(actual, expected)
        self.assertEqual((result['intake_completed'], result['reviews'], result['delivered']), (2, 2, 2))
        self.assertEqual(self.db.one("SELECT status FROM pipeline_inbox WHERE message_id='later'")[0], 'queued')
        self.assertEqual(run_pipeline(self.db, model, deliver, batch_ordered=True)['delivered'], 1)

    def test_lost_receipt_replays_send_but_consumes_once(self):
        self.assertTrue(enqueue(self.db, self.first)['inserted'])
        self.assertFalse(enqueue(self.db, self.first)['inserted'])
        delivery = partial(sqlite_delivery, self.sink)
        attempts = []

        def lose_receipt(payload):
            receipt = delivery(payload)
            attempts.append(receipt)
            if len(attempts) == 1:
                raise TimeoutError('simulated lost receipt')
            return receipt

        result = run_pipeline(self.db, ObjectFixtureModel(), lose_receipt)
        self.assertEqual([receipt['duplicate'] for receipt in attempts], [False, True])
        self.assertEqual(result['delivery_attempts'], 2)
        self.assertEqual(result['duplicate_receipts'], 1)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), delivery)['delivery_attempts'], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], 1)

    def test_restart_from_running_intake_keeps_tagger_checkpoint(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        model = ObjectFixtureModel()
        with patch.object(intake, '_route_proposal', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, model, deliver)
        self.assertEqual(self.db.one('SELECT status FROM pipeline_inbox')[0], 'running')
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'tagger')['status'], 'completed')
        self.reopen_source()
        with patch.object(model, 'tag', side_effect=AssertionError('already checkpointed')):
            self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 1)
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('completed', 2))
        self.assertEqual(self.db.one('SELECT count(*) FROM ticket_evidence')[0], 1)

    def test_restart_finishes_route_checkpoint_for_existing_tags(self):
        self.seed('Novel')
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = intake.set_stage

        def stop_after_route(db, mid, stage, status, **kwargs):
            original(db, mid, stage, status, **kwargs)
            if stage == 'route' and status == 'completed':
                raise Interrupted

        with patch.object(intake, 'set_stage', side_effect=stop_after_route):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.reopen_source()
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)
        self.assertEqual(pipeline.stage_row(self.db, 'first', 'worker')['status'], 'completed')
        self.assertEqual(self.db.one('SELECT count(*) FROM session_archives')[0], 1)

    def test_outbox_rechecks_ready_projection_before_sending(self):
        self.seed('Novel')
        pipeline.ingest_message(self.db, self.first, ObjectFixtureModel())
        pipeline.set_stage(self.db, 'first', 'route', 'failed')
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery') as deliver:
            result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            deliver.assert_not_called()
        self.assertEqual(result['delivery_attempts'], 0)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'revoked')

    def test_invalid_tagger_response_does_not_block_next_message(self):
        class BadFirst(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                if message['id'] == 'first':
                    return ModelResult({'tags': [], 'proposals': [
                        {'name': '', 'quote': 'not in source', 'scope_hint': 'Novel'},
                    ]}, 'fake', 'fixture', 'tag', 0)
                return super().tag(message, index, feedback)

        enqueue(self.db, self.first)
        enqueue(self.db, self.second)
        outcome = run_pipeline(self.db, BadFirst(), partial(sqlite_delivery, self.sink))
        self.assertEqual((outcome['intake_failed'], outcome['intake_completed'], outcome['delivered']), (1, 1, 1))
        self.assertEqual(self.db.one("SELECT status FROM messages WHERE id='first'")[0], 'needs_review')

    def test_restart_reclaims_running_review(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with patch.object(ModelAdapter, 'review', side_effect=Interrupted):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual(self.db.one('SELECT status FROM tickets')[0], 'running')
        self.assertEqual(self.db.one('SELECT count(*) FROM review_claims')[0], 1)
        self.reopen_source()
        report = run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual((report['reviews'], report['delivered']), (1, 1))
        self.assertEqual(self.db.one('SELECT count(*) FROM review_claims')[0], 0)

    def test_exhausted_review_delivers_other_approved_tag_only(self):
        class MixedReview(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'] = [
                    {'name': name, 'quote': name, 'scope_hint': name}
                    for name in ('Novel', 'Rival')
                ]
                return result

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                if ticket['proposed_name'] == 'Rival':
                    return ModelAdapter('live').request('Review', {})
                return super().review(ticket, evidence, index, feedback, history_lookup)

        model = MixedReview()
        message = {'id': 'mixed', 'title': 'Novel Rival', 'body': 'Novel Rival'}
        pipeline.ingest_message(self.db, message, model)
        self.assertEqual(self.db.one('SELECT status FROM messages')[0], 'waiting_review')
        seen = []

        def deliver(payload):
            seen.append(payload)
            return sqlite_delivery(self.sink, payload)

        class InterruptedResponse(io.BytesIO):
            headers = {'Content-Type': 'text/event-stream'}

        event = {'type': 'response.failed', 'response': {'status': 'failed', 'error': {
            'code': 'upstream_stream_incomplete', 'message': 'link dropped',
        }}}
        stream = f'data: {json.dumps(event)}\n\n'.encode()
        with patch.dict('os.environ', {'LLM_API': 'openai-responses', 'LLM_MODEL': 'fixture',
                                       'LLM_BASE_URL': 'https://model.example.test/v1', 'LLM_API_KEY': 'fixture-key'}), \
                patch('urllib.request.urlopen', side_effect=lambda *args, **kwargs: InterruptedResponse(stream)) as http:
            result = run_pipeline(self.db, model, deliver, reviewers=1, multiplier=1)
        self.assertEqual(http.call_count, 4)
        self.assertEqual((result['review_failed'], result['delivered']), (1, 1))
        failed = self.db.one("SELECT status,decision_json FROM tickets WHERE proposed_name='Rival'")
        self.assertEqual(failed['status'], 'failed')
        self.assertEqual(json.loads(failed['decision_json'])['failure_kind'], 'transport')
        self.assertEqual(pipeline.stage_row(self.db, 'mixed', 'worker')['status'], 'failed')
        self.assertEqual([tag['tag_name'] for tag in seen[0]['tags']], ['Novel'])
        self.assertEqual(seen[0]['unresolved'], [])
        self.assertEqual(run_pipeline(self.db, model, deliver)['delivered'], 0)

    def test_restart_refreshes_old_waiting_messages_without_retrying_failed_tickets(self):
        class CandidateReview(ObjectFixtureModel):
            def tag(self, message, index, feedback=None):
                result = super().tag(message, index, feedback)
                result.payload['proposals'] = [{'name': 'Rival', 'quote': 'Rival', 'scope_hint': 'Rival'}]
                return result

        model = CandidateReview()
        self.seed('Novel')
        pipeline.ingest_message(self.db, {'id': 'with-tag', 'title': 'Novel Rival', 'body': 'Novel Rival'}, model)
        pipeline.ingest_message(self.db, {'id': 'no-tag', 'title': 'Rival', 'body': 'Rival'}, model)
        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='failed', decision_json=?",
                         (json.dumps({'failure_kind': 'transport', 'error': 'upstream disconnected'}),))
            conn.execute('DELETE FROM handoff_refresh_queue')  # Old code already consumed these events.
        self.assertEqual([row[0] for row in self.db.all('SELECT status FROM messages')], ['waiting_review'] * 2)
        self.reopen_source()
        with patch.object(model, 'review', side_effect=AssertionError('terminal ticket was not reopened')):
            result = run_pipeline(self.db, model, partial(sqlite_delivery, self.sink))
        self.assertEqual((result['reviews'], result['delivered']), (0, 1))
        statuses = dict(self.db.all('SELECT id,status FROM messages'))
        self.assertEqual(statuses, {'with-tag': 'tagged', 'no-tag': 'needs_review'})
        self.assertEqual(self.db.one("SELECT count(*) FROM handoffs WHERE status='ready'")[0], 1)

    def test_delivery_retry_limit_and_explicit_resume(self):
        enqueue(self.db, self.first)
        with patch('demo_superagent1.durable_pipeline.sqlite_delivery', side_effect=TimeoutError('offline')) as deliver:
            first = run_pipeline(self.db, ObjectFixtureModel(), deliver, delivery_limit=2)
            self.assertEqual((first['delivery_attempts'], first['delivery_failed']), (2, 1))
            replay = run_pipeline(self.db, ObjectFixtureModel(), deliver)
            self.assertEqual(replay['delivery_attempts'], 0)
        recovered = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink), retry_failed=True)
        self.assertEqual((recovered['delivery_attempts'], recovered['delivered']), (1, 1))

    def test_restart_refreshes_handoff_after_review_commit(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        original = worker.refresh_handoff

        def interrupt_after_commit(db, mid):
            if db.one("SELECT 1 FROM tickets WHERE status='completed'"):
                raise Interrupted
            return original(db, mid)

        with patch.object(worker, 'refresh_handoff', side_effect=interrupt_after_commit):
            with self.assertRaises(Interrupted):
                run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM handoffs')[0], 0)
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), deliver)
        self.assertEqual((result['reviews'], result['delivered']), (0, 1))
        self.assertEqual(self.db.one('SELECT count(*) FROM handoff_refresh_queue')[0], 0)

    def test_restart_after_sink_commit_keeps_one_consumer_record(self):
        enqueue(self.db, self.first)

        def interrupt_after_send(payload):
            sqlite_delivery(self.sink, payload)
            raise Interrupted

        with self.assertRaises(Interrupted):
            run_pipeline(self.db, ObjectFixtureModel(), interrupt_after_send)
        self.assertEqual(self.db.one('SELECT status FROM handoff_delivery')[0], 'running')
        self.reopen_source()
        result = run_pipeline(self.db, ObjectFixtureModel(), partial(sqlite_delivery, self.sink))
        self.assertEqual((result['delivered'], result['duplicate_receipts']), (1, 1))
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM handoff_delivery')), ('delivered', 2))

    def test_lock_and_transaction_rollback_preserve_inbox(self):
        enqueue(self.db, self.first)
        deliver = partial(sqlite_delivery, self.sink)
        with coordinator_lock(self.path), self.assertRaisesRegex(ValueError, 'another scheduler'):
            run_pipeline(self.db, ObjectFixtureModel(), deliver)
        with self.assertRaisesRegex(ValueError, 'immutable message conflict'):
            enqueue(self.db, {**self.first, 'body': 'changed'})
        with self.assertRaisesRegex(ValueError, 'body must be a string'):
            enqueue(self.db, {**self.second, 'body': None})
        with self.assertRaises(Interrupted), self.db.transaction() as conn:
            conn.execute("UPDATE pipeline_inbox SET status='running'")
            raise Interrupted
        self.assertEqual(tuple(self.db.one('SELECT status,attempts FROM pipeline_inbox')), ('queued', 0))
        self.assertFalse(self.db.conn.in_transaction)
        self.assertEqual(run_pipeline(self.db, ObjectFixtureModel(), deliver)['delivered'], 1)

    def test_watch_processes_more_batches_than_worker_window(self):
        stop = threading.Event()
        batches = 8
        messages = [{**self.first, 'id': f'watch-{i}'} for i in range(batches)]
        for message in messages[:2]:
            enqueue(self.db, message)
        delivery = partial(sqlite_delivery, self.sink)
        delivered = []

        def replenish(payload):
            receipt = delivery(payload)
            delivered.append(payload['message_id'])
            with DatabaseConnection(self.path) as feeder:
                if len(delivered) + 2 <= batches:
                    enqueue(feeder, messages[len(delivered) + 1])
            if len(delivered) == batches:
                stop.set()
            return receipt

        # Timer is a watchdog for liveness, not a synchronization or speed assertion.
        timer = threading.Timer(5, stop.set)
        timer.start()
        try:
            report = run_pipeline(self.db, ObjectFixtureModel(), replenish, taggers=2, reviewers=2, watch=True, stop=stop)
        finally:
            timer.cancel()
        run_pipeline(self.db, ObjectFixtureModel(), delivery)
        self.assertEqual(len(delivered), batches)
        self.assertEqual(len(set(delivered)), batches)
        self.assertLessEqual(report['peak_intake_jobs'], 4)
        self.assertLessEqual(report['peak_review_jobs'], 4)
        self.assertEqual(self.db.one("SELECT count(*) FROM pipeline_inbox WHERE status='completed'")[0], batches)
        self.assertEqual(self.db.one("SELECT count(*) FROM handoff_delivery WHERE status='delivered'")[0], batches)

    def reopen_source(self):
        self.db.close()
        self.db = Database(self.path)
        self.addCleanup(self.db.close)


class DatabaseConnection:
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        self.db = Database(self.path)
        return self.db

    def __exit__(self, *exc):
        self.db.close()
