from __future__ import annotations

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database, content_hash, now
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.flow.ledger import set_stage
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result
from demo_superagent1.tests.paths_acceptance_fixture import approve_article
from demo_superagent1.pipeline import ingest_message, review_pending


class ObjectPipelineTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.db = Database(self.directory / 'source.sqlite')
        self.addCleanup(self.db.close)

    def seed(self, name, parents=()):
        from demo_superagent1.objects import apply_placement, ensure_object
        with self.db.transaction() as conn:
            conn.execute('INSERT INTO tags VALUES(?,?,?,?,?,?,?,?,?)',
                         (name, 'object', '[]', name, name, 'active', 'fixture', now(), None))
            identity = ensure_object(conn, name)
            if parents:
                apply_placement(conn, identity, {'parent_ids': list(parents)}, 'fixture')
        return identity

    def run_typed(self, message, model, *, deliver=None, batch_ordered=False):
        enqueue(self.db, message)
        return run_pipeline(self.db, model, deliver or (lambda payload: sqlite_delivery(
            self.directory / 'sink.sqlite', payload)), taggers=1, reviewers=1, poll_interval=.001,
                            batch_ordered=batch_ordered)

    def approve_known_paths(self, message, model, *, path_count):
        def approve(ticket, source, article_context, previous_result=None):
            return ModelResult(approve_article(source), 'fake', 'fixture', 'approval fixture', 0)

        with patch.object(model, 'review_aw', side_effect=approve) as review:
            report = self.run_typed(message, model)
        typed = [tuple(row) for row in self.db.all(
            'SELECT ticket_type,state,result_json FROM dual_tickets WHERE message_id=?', (message['id'],))]
        self.assertEqual(report['delivered'], 1, (report, typed))
        self.assertEqual([(kind, state) for kind, state, _ in typed], [('TAGGER_AW', 'COMMITTED')] * path_count)
        self.assertEqual(review.call_count, path_count)

    def resume_legacy_theme(self, message, proposal, model):
        # Recovery can still receive a persisted non-object proposal from an older checkpoint.
        # Raw Tagger proposals now describe only objects, so fixture the accepted input to Route.
        message = {'revision': 1, **message}
        fingerprint = content_hash(message)
        with self.db.transaction() as conn:
            conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                            VALUES(?,?,?,?,?,?,?,?)''',
                         (message['id'], 'fixture', 'event', message['title'], message.get('body', ''),
                          json.dumps(message), fingerprint, now()))
        set_stage(self.db, message['id'], 'tagger', 'completed', input_fingerprint=fingerprint,
                  result={'tags': [], 'proposals': [{'kind': 'theme', 'source': 'model', **proposal}]})
        return ingest_message(self.db, message, model)

    def test_live_prompt_batches_children_without_attaching_subtypes(self):
        nvidia = self.seed('NVIDIA')
        amd = self.seed('AMD')
        accelerators = self.seed('NVIDIA accelerators', [nvidia])
        self.seed('Blackwell', [accelerators])
        self.seed('AMD accelerators', [amd])
        model = ModelAdapter('live')
        message = {'id': 'wide', 'title': 'NVIDIA accelerators in demand', 'body': ''}

        def reply(prompt, context, tools=None, **options):
            self.assertEqual({amd, nvidia}, {tag['id'] for tag in context['root_objects']})
            self.assertNotIn('full_tag_index', context)
            self.assertNotIn('Blackwell', json.dumps(context))
            lookup = options['local_tool']
            groups = lookup('object_children', {'parent_ids': [amd, nvidia]})['children']
            self.assertEqual([accelerators], [tag['id'] for tag in groups[nvidia]])
            self.assertEqual(['Blackwell'], [tag['name'] for tag in lookup(
                'object_children', {'parent_ids': [accelerators]})['children'][accelerators]])
            self.assertEqual(['Blackwell'], [tag['name'] for tag in lookup(
                'object_lookup', {'queries': ['blackwell']})['matches']['blackwell']])
            return ModelResult({'paths': [{'why': 'Demand for NVIDIA accelerators', 'nodes': [
                {'object_id': nvidia, 'quote': 'NVIDIA'},
                {'object_id': accelerators, 'quote': 'NVIDIA accelerators'}]}]},
                               'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            self.approve_known_paths(message, model, path_count=1)
        self.assertEqual(['NVIDIA', 'NVIDIA accelerators'],
                         [row[0] for row in self.db.all('SELECT tag_name FROM message_tags ORDER BY tag_name')])
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)

    def test_tagger_regenerates_then_patches_object_id_in_original_context(self):
        copper = self.seed('Copper')
        zinc = self.seed('Zinc')
        model = ModelAdapter('live', taxonomy='hierarchical')
        message = {'id': 'repair', 'title': 'Copper rose; Zinc fell'}
        draft = {'tags': [
            {'object_id': copper, 'quote': 'Copper rose'},
            {'object_id': 'unknown', 'quote': 'Zinc fell',
             'observations': [{'status': 'fell', 'quote': 'Zinc fell'}]},
        ], 'proposals': []}
        responses = iter([
            ModelResult(None, 'live', 'fixture', 'initial', 0, error='invalid model JSON: fixture',
                        raw={'text': '{broken'}, tool_calls=[{'name': 'object_lookup', 'arguments': {'queries': ['Zinc']},
                                                             'result': {'matches': {'Zinc': [{'id': zinc}]}}}]),
            ModelResult(draft, 'live', 'fixture', 'regen', 0),
            ModelResult({'patches': [{'path': '/tags/1/object_id', 'value': zinc}]},
                        'live', 'fixture', 'patch', 0),
        ])
        requests = []
        model_results = []

        def reply(prompt, context, tools=None, **options):
            requests.append((context, tools))
            result = next(responses)
            model_results.append(result)
            return result

        with patch.object(model, 'request', side_effect=reply):
            self.approve_known_paths(message, model, path_count=2)
        self.assertEqual(len(requests), 3)
        initial_context, initial_tools = requests[0]
        self.assertEqual({key: initial_context['message'][key] for key in message}, message)
        self.assertEqual({row['name'] for row in initial_context['root_objects']}, {'Copper', 'Zinc'})
        self.assertIsNotNone(initial_tools)
        self.assertIn('Zinc', json.dumps(model_results[0].tool_calls, ensure_ascii=False))
        for context, tools in requests[1:]:
            self.assertIsNone(tools)
        self.assertEqual(requests[1][0]['repair_mode'], 'regenerate')
        self.assertEqual(requests[2][0]['repair_mode'], 'fields')
        self.assertIn('assignable', requests[2][0]['validation_feedback']['/tags/1/object_id'])
        self.assertEqual([tuple(row) for row in self.db.all('SELECT tag_name, quote FROM message_tags ORDER BY tag_name')],
                         [('Copper', 'Copper rose'), ('Zinc', 'Zinc fell')])
        runs = [json.loads(row['response_json']) for row in self.db.all(
            "SELECT response_json FROM model_runs WHERE role LIKE 'superagent-1:repair:attempt-%' ORDER BY rowid")]
        self.assertEqual(runs[0]['raw'], {'text': '{broken'})
        self.assertEqual(runs[1]['payload'], draft)
        self.assertEqual([row['repair']['mode'] for row in runs[1:]], ['regenerate', 'fields'])

    def test_tagger_points_to_the_extra_patch_field_in_next_request(self):
        zinc = self.seed('Zinc')
        model = ModelAdapter('live', taxonomy='hierarchical')
        replies = iter([
            {'tags': [{'object_id': zinc, 'quote': 'not verbatim'}]},
            {'patches': [{'path': '/tags/0/quote', 'value': 'Zinc fell', 'op': 'add'}]},
            {'patches': [{'path': '/tags/0/quote', 'value': 'Zinc fell'}]},
        ])
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            return ModelResult(next(replies), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            self.approve_known_paths({'id': 'patch', 'title': 'Zinc fell'}, model, path_count=1)
        self.assertIn('not verbatim', contexts[1]['validation_feedback']['/tags/0/quote'])
        self.assertIn('/patches/0/op', contexts[2]['validation_feedback'][''])
        self.assertEqual(['/tags/0/quote'], contexts[2]['allowed_paths'])
        self.assertEqual('Zinc fell', self.db.one('SELECT quote FROM message_tags')[0])

    def test_router_feedback_points_to_missing_ticket_and_available_choice(self):
        model = ModelAdapter('fake', taxonomy='hierarchical')
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'Delivery lead time'}
        self.resume_legacy_theme({'id': 'route-1', 'title': proposal['quote']}, proposal, model)
        ticket_id = self.db.one('SELECT id FROM tickets')[0]
        model.mode = 'live'
        responses = iter([{'action': 'inspect_detail'}, {'action': 'attach', 'ticket_id': ticket_id}])
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            return ModelResult(next(responses), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            self.resume_legacy_theme({'id': 'route-2', 'title': proposal['quote']}, proposal, model)
        feedback = contexts[1]['validation_feedback']
        self.assertIn('/ticket_id 缺失', feedback)
        self.assertIn(ticket_id, feedback)
        self.assertIn('new', feedback)
        self.assertTrue(contexts[1]['final_choice_required'])
        self.assertEqual(2, len(self.db.all('SELECT * FROM ticket_evidence')))

    def test_cw_router_keeps_research_choices_across_branches_without_article_inspection(self):
        from demo_superagent1.flow.cw_routing import CW_CATALOG_LOOKUP_TOOL, CW_SEARCH_TOOL

        first_parent = self.seed('US Treasuries')
        other_parent = self.seed('UK Gilts')
        model = ModelAdapter('live')
        proposal = {'name': 'Two-year yield', 'quote': 'Two-year yield', 'scope_hint': 'Two-year yield'}
        routes = {}
        parent_requests = {}

        def approve_catalog_only(ticket, request, message, context, previous_result=None, *, validation_feedback=None):
            edge_checks = []
            if request.get('operation') in ('add_parent', 'withdraw_parent', 'reparent', 'insert_intermediate'):
                child_id = request.get('object_ref')
                parent_id = request.get('parent_ref') or request.get('old_parent_ref')
                if child_id and parent_id:
                    edge_checks.append({
                        'child_id': child_id, 'parent_id': parent_id,
                        'coverage_acknowledged': False, 'edge_built': False,
                        'reason': 'The routing fixture rejects catalog mutation.',
                        'contradiction_check': {
                            'scope_supported': False, 'relation_supported': False,
                            'exclusion_conflict': False, 'result': 'no_edge',
                        },
                    })
            return ModelResult({'decision': 'reject', 'object_ref': request['object_ref'],
                                'reason': 'No catalog mutation in this routing test.',
                                'edge_checks': edge_checks},
                               'fake', 'fixture', 'CW fixture', 0)

        def reject_article(ticket, message, context, previous_result=None):
            dependencies = context['provisional_catalog_snapshot']['dependencies']
            self.assertEqual({row['request']['message_id'] for row in dependencies}, {message['id']})
            self.assertEqual({row['request']['path_id'] for row in dependencies}, {ticket.path_id})
            self.assertEqual({row['request']['parent_ref'] for row in dependencies if 'parent_ref' in row['request']},
                             {parent_requests[message['id']]})
            return ModelResult({'decision': 'reject'}, 'fake', 'fixture', 'AW fixture', 0)

        def route(mid, item, parent):
            parent_requests[mid] = parent
            tag = ModelResult({'proposals': [{**item, 'suggested_parent_ids': [parent]}]}, 'live', 'fixture', '', 0)

            def respond(prompt, context, **options):
                self.assertEqual({tool['function']['name'] for tool in options['tools']},
                                 {CW_SEARCH_TOOL, 'get_cw_ticket_evidence', CW_CATALOG_LOOKUP_TOOL})
                request = context['catalog_request']
                action = {'action': 'new'}
                if request['operation'] == 'create':
                    routes[mid] = context
                    self.assertEqual(context['legal_actions'], ['new'] if mid == 'first' else ['new', 'attach', 'group'])
                    for preview in context['pending_query_results']:
                        self.assertEqual(preview['ticket_type'], 'TAGGER_CW')
                        self.assertNotIn('detail', preview)
                        self.assertNotIn('parent_context', preview)
                        self.assertNotIn('message_id', preview['request'])
                    if mid != 'first':
                        first = routes['first']['ticket']['ticket_id']
                        matches = options['local_tool'](CW_SEARCH_TOOL, {'queries': ['Two-year yield']})['matches']
                        self.assertIn(first, [match['ticket_id'] for match in matches['Two-year yield']])
                        if mid == 'third':
                            action = {'action': 'group', 'ticket_id': first}
                return ModelResult(action, 'live', 'fixture', prompt, 0)

            with patch.object(model, 'tag', return_value=tag), patch.object(model, 'request', side_effect=respond), \
                 patch.object(model, 'review_cw', side_effect=approve_catalog_only), \
                 patch.object(model, 'review_aw', side_effect=reject_article):
                self.assertEqual(self.run_typed({'id': mid, 'title': item['quote']}, model)['delivered'], 0)
            aw = dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW' AND message_id=?",
                                 (mid,)))
            self.assertEqual('COMMITTED', aw['state'], aw)
            tid = routes[mid]['ticket']['ticket_id']
            persisted = self.db.one('SELECT route_json FROM dual_tickets WHERE ticket_id=?', (tid,))[0]
            return tid, json.loads(persisted)

        first, _ = route('first', proposal, first_parent)
        second, independent = route('second', proposal, other_parent)
        self.assertEqual(routes['second']['route_hint'], {'match': 'unique', 'candidate_ticket_ids': [first]})
        self.assertEqual((independent['action'], independent['ticket_id']), ('new', None))

        different = {'name': 'Two-year auction', 'quote': 'Two-year auction', 'scope_hint': 'Issuance'}
        _, grouped = route('third', different, other_parent)
        self.assertTrue({first, second} <= {row['ticket_id'] for row in routes['third']['pending_query_results']})
        self.assertNotIn('group_candidate_ids', routes['third'])
        self.assertEqual((grouped['action'], grouped['ticket_id']), ('group', first))
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        self.assertEqual(self.db.one('SELECT count(*) FROM message_tags')[0], 0)

    def test_legacy_candidate_projection_uses_completed_object_directory_and_distinguishes_missing_parents(self):
        from demo_superagent1.flow.routing import _ticket_candidates
        from demo_superagent1.objects import load_object_index

        market = self.seed('Copper market')
        metals = self.seed('Base metals')
        self.seed('Canonical copper contract', [market, metals])
        self.seed('top')
        self.seed('Renamed copper contract', [metals])
        self.seed('missing-object')
        cases = {
            'queued': ({}, None, 'no_parent_suggestion'),
            'running': ({'suggested_parent_ids': [market]}, None, 'tagger_suggested'),
            'unknown-parent': ({'suggested_parent_ids': ['missing']}, None, 'unknown'),
            'top': ({}, {}, 'confirmed_top_level'),
            'rejected': ({'suggested_parent_ids': [market]}, {'decision': 'reject'}, 'no_approved_object'),
            'renamed': ({'suggested_parent_ids': [market]},
                        {'decision': 'approve_with_changes', 'change': 'rename', 'tag_name': 'Renamed copper contract',
                         'placement': {'parent_ids': [metals]}}, 'worker_confirmed'),
            'merged': ({'suggested_parent_ids': [market]},
                       {'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                        'merge_to_existing': 'Canonical copper contract'}, 'worker_confirmed'),
            'missing-object': ({}, {}, 'unknown'),
        }
        # This projection is a read-only helper over historical legacy tickets.
        # Seed its SQL inputs, rather than routing new object work through legacy intake.
        tickets = {name: f'ticket-{name}' for name in cases}
        with self.db.transaction() as conn:
            for name, (tag_fields, decision_fields, _) in cases.items():
                mid, pid, tid = f'message-{name}', f'proposal-{name}', tickets[name]
                message = {'id': mid, 'title': name}
                stamp = now()
                decision = None if decision_fields is None else json.dumps({'decision': 'approve', **decision_fields})
                status = 'completed' if decision is not None else ('running' if name == 'running' else 'queued')
                conn.execute('''INSERT INTO messages(id,origin,etype,title,body,raw_json,content_hash,created_at)
                                VALUES(?,?,?,?,?,?,?,?)''',
                             (mid, 'fixture', 'event', name, '', json.dumps(message), content_hash(message), stamp))
                conn.execute('''INSERT INTO tickets(id,type,status,title,question,proposed_name,kind,created_at,
                                last_activity_at,decision_json) VALUES(?,'tag_review',?,?,?,?,'object',?,?,?)''',
                             (tid, status, f'Review {name}', f'What is {name}?', name, stamp, stamp, decision))
                conn.execute('INSERT INTO tag_proposals VALUES(?,?,?,?,?,?,?,?,?)',
                             (pid, name, 'object', 'Article evidence', name, 'model', 'pending',
                              json.dumps({'scope_hint': name, **tag_fields}), stamp))
                conn.execute('INSERT INTO ticket_evidence VALUES(?,?,?,?,?,?)',
                             (tid, mid, pid, name, 'Article evidence', stamp))
            conn.execute("UPDATE tags SET status='inactive' WHERE name='missing-object'")
        objects = {node['id']: node for node in load_object_index(self.db)}
        candidates, actions = _ticket_candidates(self.db, 'probe', {'kind': 'object', 'name': 'probe'}, 7,
                                                 objects=objects)
        self.assertEqual(set(actions['group']), set(tickets.values()))
        for name, expected in cases.items():
            with self.subTest(name=name):
                context = candidates[tickets[name]]['parent_context']
                self.assertEqual(context['status'], expected[2])
                self.assertEqual(context['source'], 'tagger' if expected[1] is None else 'worker')
        self.assertEqual(candidates[tickets['unknown-parent']]['parent_context']['parents'],
                         [{'id': 'missing', 'name': None}])
        self.assertEqual(candidates[tickets['renamed']]['parent_context']['parents'],
                         [{'id': metals, 'name': 'Base metals'}])
        self.assertCountEqual(candidates[tickets['merged']]['parent_context']['parents'],
                              [{'id': market, 'name': 'Copper market'}, {'id': metals, 'name': 'Base metals'}])

    def test_router_accepts_third_correction(self):
        proposal = {'name': 'OPEC+ supply policy', 'quote': 'OPEC+ extends curbs', 'scope_hint': 'Supply policy'}
        model = ModelAdapter('live')
        replies = iter([{'final_choice': 'new'}, {'/action': 'new'}, {'action': []}, {'action': 'new'}])
        with patch.object(model, 'plan_proposal', side_effect=lambda *_: ModelResult(next(replies), 'live', 'fixture', '', 0)) as plan:
            self.resume_legacy_theme({'id': 'opec', 'title': proposal['quote']}, proposal, model)
        self.assertEqual(4, plan.call_count)
        self.assertIn('"final_choice"', plan.call_args_list[1].args[2]['validation_feedback'])
        self.assertIn('"/action"', plan.call_args_list[2].args[2]['validation_feedback'])
        self.assertIn('{"action":"new"}', plan.call_args_list[2].args[2]['validation_feedback'])
        self.assertEqual('OPEC+ supply policy', self.db.one('SELECT proposed_name FROM tickets')[0])
        self.assertIn('/action', plan.call_args.args[2]['validation_feedback'])

    def test_router_exhausts_three_corrections_with_current_choices(self):
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'Delivery lead time'}
        model = ModelAdapter('live', taxonomy='hierarchical')
        first_plan = ModelResult({'action': 'inspect'}, 'live', 'fixture', '', 0)
        final_plan = ModelResult({'action': 'attach', 'ticket_id': None}, 'live', 'fixture', '', 0)
        with patch.object(model, 'plan_proposal', side_effect=[first_plan, final_plan, final_plan, final_plan]) as plan:
            self.resume_legacy_theme({'id': 'invalid-route', 'title': proposal['quote']}, proposal, model)
        feedback = plan.call_args_list[1].args[2]['validation_feedback']
        self.assertIn('/action', feedback)
        self.assertIn('"inspect"', feedback)
        self.assertIn('"new"', feedback)
        self.assertEqual(4, plan.call_count)
        self.assertFalse(self.db.all('SELECT * FROM tickets'))

    def test_worker_supplement_identifies_exact_citation_field(self):
        model = ModelAdapter('live', taxonomy='hierarchical')
        decision = {'external_citations': [{'source_url': 'https://example.test', 'quote': None}]}
        with patch.object(model, 'request') as request:
            model.supplement_review({}, [], [], decision, [], ['external_citations[0].quote'])
        feedback = request.call_args.args[1]['validation_feedback']
        self.assertIn('null', feedback['/external_citations/0/quote'])
        self.assertIn('同一资料', feedback['/external_citations/0/quote'])

    def test_worker_separates_missing_kind_and_invalid_patch_key(self):
        model = ModelAdapter('fake', taxonomy='hierarchical')
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'Delivery lead time'}
        self.resume_legacy_theme({'id': 'worker', 'title': proposal['quote']}, proposal, model)
        model.mode = 'live'
        contexts = []
        replies = iter([
            {'decision': 'approve', 'research_body': 'CDU lead time describes deliveries.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]},
            {'patches': [{'path': '/kind', 'value': None}]},
            {'patches': [{'path': '/kind', 'value': 'theme', 'op': 'add'}]},
            {'patches': [{'path': '/kind', 'value': 'theme'}]},
        ])

        def reply(prompt, context, **options):
            contexts.append(context)
            return live_review_result(next(replies), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            result = review_pending(self.db, model)
        self.assertEqual('new', result[0]['action'])
        self.assertIn('缺失', contexts[1]['validation_feedback']['/kind'])
        self.assertNotIn('null', contexts[1]['validation_feedback']['/kind'])
        self.assertIn('null', contexts[2]['validation_feedback']['/kind'])
        self.assertIn('/patches/0/op', contexts[3]['validation_feedback'][''])
        self.assertEqual(['/kind'], contexts[3]['allowed_paths'])

    def test_worker_rewrites_complete_decision_to_move_misplaced_scope(self):
        model = ModelAdapter('fake', taxonomy='hierarchical')
        message = {'id': 'rewrite', 'title': 'CPI shelter rose', 'body': 'The CPI shelter index excludes home sale prices.'}
        proposal = {'name': 'CPI shelter', 'quote': message['title'], 'scope_hint': 'CPI shelter'}
        self.resume_legacy_theme(message, proposal, model)
        model.mode = 'live'
        full = {'decision': 'approve', 'kind': 'theme', 'research_body': 'Distinct CPI index.',
                'aliases': [], 'one_liner': 'The shelter index',
                'scope_hint': 'Tracks CPI shelter',
                'citations': [{'message_id': 'rewrite', 'quote': message['title']}],
                'external_citations': [fixture_citation('cpi', 'The CPI shelter index excludes home sale prices.')]}
        original = {**full, 'extra_note': 'excludes home sale prices'}
        fixed = {**full, 'scope_hint': 'Tracks CPI shelter; excludes home sale prices'}
        contexts = []

        def reply(prompt, context, tools=None, **options):
            contexts.append((prompt, context, tools))
            if len(contexts) > 1:
                self.assertFalse(self.db.all('SELECT * FROM worker_decisions'))
            payload = [original, {'patches': [{'path': '/extra_note', 'value': None}]}, fixed][len(contexts) - 1]
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            result = review_pending(self.db, model, concurrency=1)
        self.assertEqual(result[0]['action'], 'new')
        self.assertEqual(result[0]['repair_mode'], 'rewrite')
        self.assertEqual(len(contexts), 3)
        for prompt, context, tools in contexts[1:]:
            self.assertIn('完整', prompt)
            self.assertEqual(context['original_decision'], original)
            self.assertIn('scope_hint', context['allowed_fields'])
            self.assertNotIn('extra_note', context['allowed_fields'])
            self.assertNotIn('allowed_paths', context)
            self.assertIsNone(tools)
        self.assertIn('/extra_note', contexts[1][1]['validation_feedback'])
        self.assertEqual(json.loads(self.db.one('SELECT decision_json FROM tickets')[0]), fixed)
        self.assertEqual(self.db.one('SELECT scope_hint FROM tags')[0], fixed['scope_hint'])

    def test_object_history_returns_original_text_without_state_contract(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from demo_superagent1.cli import main

        parent = self.seed('Copper market')
        spread = self.seed('Copper cash-futures spread', [parent])
        message = {'id': 'spread', 'title': 'Copper cash-futures spread',
                   'body': 'The local copper cash price moved further above the futures benchmark.'}
        model = ModelAdapter('fake', taxonomy='hierarchical')
        result = ModelResult({'tags': [{'object_id': spread, 'quote': message['body'],
                                        'observations': [{'status': 'widened', 'quote': message['body']}]}]},
                             'fake', 'fixture', '', 0)
        with patch.object(model, 'tag', return_value=result):
            self.approve_known_paths(message, model, path_count=1)
        text = StringIO()
        argv = ['sa1', '--db', str(self.directory / 'source.sqlite'), 'object-history', parent, '--include-descendants']
        with redirect_stdout(text), patch('sys.argv', argv):
            self.assertEqual(main(), 0)
        history = json.loads(text.getvalue())
        self.assertEqual(set(history), {'object_id', 'messages'})
        self.assertEqual([(row['id'], row['body']) for row in history['messages']], [('spread', message['body'])])
        self.assertIsNone(self.db.one("SELECT name FROM sqlite_master WHERE name='object_observations'"))
        checkpoint = self.db.one("SELECT result_json FROM stage_ledger WHERE message_id='spread' AND stage='tagger'")[0]
        self.assertNotIn('observations', json.loads(checkpoint)['proposals'][0]['path']['nodes'][0])

    def test_hierarchical_prompts_and_directory_tools_only_index_objects(self):
        from demo_superagent1.prompts import tagger_prompt, worker_prompt

        tagger = tagger_prompt()
        self.assertIn('铜现货-期货价差', tagger)
        self.assertNotIn('"observations"', tagger)
        self.assertNotIn('observations', worker_prompt({'kind': 'object'}))
        for taxonomy, expected in (('hierarchical', {'object_children', 'object_lookup'}),
                                   ('hierarchical-full', set())):
            with self.subTest(taxonomy=taxonomy):
                model = ModelAdapter('live', taxonomy=taxonomy)
                with patch.object(model, 'request') as request:
                    model.tag({'id': 'probe', 'body': 'Copper spread widened.'}, [])
                tools = request.call_args.kwargs['tools'] or []
                self.assertEqual(expected, {tool['function']['name'] for tool in tools})

    def test_review_uses_original_text_and_drops_legacy_state_fields(self):
        from demo_superagent1.objects import query_messages

        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({'proposals': [{
                    'name': 'CDU lead time', 'quote': message['title'],
                    'scope_hint': 'Delivery lead time of liquid cooling CDUs',
                    'observations': [{'status': 'rose', 'quote': message['title']}],
                }]}, 'fake', 'fixture', '', 0)

            def review_aw(self, ticket, message, context, previous_result=None):
                self_test.assertNotIn('observations', json.dumps(context['path']))
                self_test.assertEqual(message['body'], source['body'])
                decision = approve_article(message)
                decision['message_assessments'][0]['quote'] = source['title']
                return ModelResult(decision, 'fake', 'fixture', 'AW fixture', 0)

            def review_cw(self, ticket, request, message, context, previous_result=None):
                return ModelResult({'decision': 'create', 'object_ref': request['object_ref'],
                                    'name': request['name'], 'one_liner': 'CDU delivery lead time',
                                    'scope_hint': 'Delivery lead time of liquid cooling CDUs',
                                    'reason': 'The article identifies a distinct researched object.'},
                                   'fake', 'fixture', 'CW fixture', 0)

        self_test = self
        model = FixtureModel(taxonomy='hierarchical')
        source = {'id': 'start', 'title': 'CDU lead time rose', 'body': 'It rose by two weeks.'}
        with patch.object(model, 'review_aw', wraps=model.review_aw) as review:
            outcome = self.run_typed(source, model)
            self.assertEqual(outcome['delivered'], 1, outcome)
            row = dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW'"))
            self.assertEqual(row['state'], 'COMMITTED', row)
            self.assertNotIn('observations', json.loads(row['result_json'])['decision']['message_assessments'][0])
            self.assertEqual(self.run_typed(source, model)['delivered'], 0)
        self.assertEqual(review.call_count, 1)
        self.assertEqual(dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW'")), row)
        identity = self.db.one('SELECT id FROM object_nodes WHERE tag_name=?', ('CDU lead time',))[0]
        self.assertEqual([row['body'] for row in query_messages(self.db, identity)], [source['body']])

        # The typed contract rejects attempts to reintroduce the removed field;
        # it must not commit the injected observation to the object or article.
        injected = {**source, 'id': 'injected'}
        accepted = model.review_aw

        def stale_reply(ticket, message, context, previous_result=None):
            result = accepted(ticket, message, context, previous_result)
            result.payload['message_assessments'][0]['observations'] = [{'status': 'rose'}]
            return result

        with patch.object(model, 'review_aw', side_effect=stale_reply):
            report = self.run_typed(injected, model)
        self.assertEqual(report['delivered'], 0, report)
        failed = dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW' "
                                  "AND message_id='injected'"))
        self.assertEqual(failed['state'], 'FAILED', failed)
        self.assertIn('/message_assessments/0/observations', json.loads(failed['result_json'])['error'])
        self.assertEqual([row['id'] for row in query_messages(self.db, identity)], ['start'])

    def test_durable_review_adds_assignable_parent_and_keeps_direct_evidence(self):
        from demo_superagent1.objects import load_object_index, query_messages

        nvidia = self.seed('NVIDIA')
        blackwell = self.seed('Blackwell', [nvidia])
        catalog_group = 'new:dc'

        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({
                    'tags': [{'object_id': blackwell, 'quote': 'Blackwell'}],
                    'proposals': [{'name': 'NVIDIA ARM CPU', 'quote': 'NVIDIA ARM CPU',
                                   'scope_hint': 'NVIDIA ARM CPUs for data centers'}],
                }, 'fake', 'fixture', '', 0)

            def review_aw(self, ticket, message, context, previous_result=None):
                return ModelResult(approve_article(message), 'fake', 'fixture', 'AW fixture', 0)

            def review_cw(self, ticket, request, message, context, previous_result=None):
                placement = {
                    'parent_ids': [catalog_group],
                    'new_nodes': [{'ref': catalog_group, 'name': 'Data center products',
                                    'one_liner': 'NVIDIA data center product portfolio',
                                    'scope_hint': 'NVIDIA products for data center workloads', 'parent_ids': [nvidia]}],
                    'reparent': [{'child_id': blackwell, 'remove_parent_ids': [nvidia], 'add_parent_ids': [catalog_group]}],
                }
                payload = {
                    'decision': 'create', 'object_ref': request['object_ref'], 'name': request['name'],
                    'one_liner': 'NVIDIA data center processor',
                    'scope_hint': 'NVIDIA ARM CPUs for data center deployments', 'aliases': [],
                    'reason': 'The distinct CPU product needs a canonical object under the data center product group.',
                    'placement': placement,
                    'edge_reviews': [
                        {'child_id': child, 'parent_id': parent, 'relation_type': 'composition',
                         'fully_covered': True, 'exclusion_conflict': False, 'reason': reason}
                        for child, parent, reason in (
                            ('target', catalog_group, 'This CPU belongs to the data center portfolio.'),
                            (catalog_group, nvidia, 'The portfolio is a component of NVIDIA products.'),
                            (blackwell, catalog_group, 'Blackwell belongs to the data center portfolio.'))
                    ],
                    'withdrawn_edges': [{'child_id': blackwell, 'parent_id': nvidia,
                                         'reason': 'The direct parent is replaced by the narrower product group.'}],
                }
                return ModelResult(payload, 'fake', 'fixture', 'CW fixture', 0)

        model = FixtureModel(taxonomy='hierarchical')
        message = {'id': 'combined', 'title': 'NVIDIA ARM CPU and Blackwell roadmap'}
        deliveries = []

        def deliver(payload):
            deliveries.append(payload)
            return sqlite_delivery(self.directory / 'sink.sqlite', payload)

        query = 'SELECT ticket_id,ticket_type,state,result_json FROM dual_tickets ORDER BY rowid'
        stats = self.run_typed(message, model, deliver=deliver, batch_ordered=True)
        typed_tickets = [dict(row) for row in self.db.all(query)]
        self.assertEqual(1, stats['delivered'], (stats, typed_tickets))
        self.assertEqual(['Blackwell', 'NVIDIA', 'NVIDIA ARM CPU'],
                         sorted(tag['tag_name'] for tag in deliveries[0]['tags']))
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 0)
        aw = [json.loads(ticket['result_json']) for ticket in typed_tickets if ticket['ticket_type'] == 'TAGGER_AW']
        self.assertEqual({result['tag_name'] for result in aw}, {'Blackwell', 'NVIDIA', 'NVIDIA ARM CPU'})
        self.assertEqual([t['state'] for t in typed_tickets if t['ticket_type'] == 'TAGGER_AW'], ['COMMITTED'] * 3)
        self.assertNotIn('placement', next(r['decision'] for r in aw if r['tag_name'] == 'Blackwell'))
        self.assertEqual(self.run_typed(message, model, deliver=deliver, batch_ordered=True)['delivered'], 0)
        self.assertEqual(len(deliveries), 1)
        self.assertEqual([dict(row) for row in self.db.all(query)], typed_tickets)
        index = {row['name']: row for row in load_object_index(self.db)}
        group = index['Data center products']
        self.assertTrue(group['assignable'])
        self.assertEqual(1, self.db.one("SELECT count(*) FROM tags WHERE name='Data center products' AND kind='object'")[0])
        self.assertEqual([], query_messages(self.db, group['id']))
        self.assertEqual(index['Blackwell']['id'], blackwell)
        self.assertEqual(index['Blackwell']['parents'], [group['id']])
        self.assertEqual(index['NVIDIA ARM CPU']['parents'], [group['id']])
        self.assertEqual([row['id'] for row in query_messages(self.db, nvidia, True)], ['combined'])
        self.assertEqual([row['id'] for row in query_messages(self.db, nvidia)], ['combined'])
        self.assertEqual(self.db.one('SELECT quote FROM message_tags WHERE tag_name=?', ('Blackwell',))[0], 'Blackwell')

    def test_review_must_not_create_object_without_applicable_evidence(self):
        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({'proposals': [{
                    'name': 'CDU lead time', 'scope_hint': 'CDU delivery lead time',
                    'quote': message['title'],
                }]}, 'fake', 'fixture', '', 0)

            def review_aw(self, ticket, message, context, previous_result=None):
                self_test.assertEqual(context['provisional_catalog_snapshot']['dependencies'][0]['cw_output']['decision'],
                                      'create')
                return ModelResult({'decision': 'approve', 'message_assessments': [
                    {'message_id': message['id'], 'applicability': 'does_not_apply',
                     'reason': 'The exhibition article has no delivery evidence.'},
                ]}, 'fake', 'fixture', 'AW fixture', 0)

            def review_cw(self, ticket, request, message, context, previous_result=None):
                return ModelResult({'decision': 'create', 'object_ref': request['object_ref'],
                                    'name': request['name'], 'one_liner': 'CDU deliveries',
                                    'scope_hint': 'CDU delivery lead time', 'reason': 'A valid catalog-only candidate.'},
                                   'fake', 'fixture', 'CW fixture', 0)

        self_test = self
        model = FixtureModel(taxonomy='hierarchical')
        report = self.run_typed({'id': 'weak', 'title': 'CDU trade show opened'}, model)
        self.assertEqual(report['delivered'], 0, report)
        row = dict(self.db.one("SELECT state,result_json FROM dual_tickets WHERE ticket_type='TAGGER_AW'"))
        self.assertEqual(row['state'], 'COMMITTED', row)
        result = json.loads(row['result_json'])
        self.assertEqual(result['aw_output']['decision'], 'approve')
        self.assertEqual(result['decision']['decision'], 'reject')
        self.assertIsNone(result['tag_name'])
        self.assertEqual([], self.db.all('SELECT id FROM object_nodes'))
        self.assertEqual([], self.db.all('SELECT id FROM worker_decisions'))
        self.assertEqual([], self.db.all('SELECT tag_name FROM message_tags'))

    def test_invalid_quote_and_group_cannot_create_attachments(self):
        from demo_superagent1.object_tagging import gate_objects
        message = {'title': 'Copper futures rose', 'body': 'Copper mines expanded'}
        index = [
            {'id': 'copper', 'name': 'Copper', 'assignable': False},
            {'id': 'futures', 'name': 'Copper futures', 'assignable': True},
        ]
        gated, errors = gate_objects(message, {'tags': [
            {'object_id': 'copper', 'quote': 'Copper futures rose'},
            {'object_id': 'futures', 'quote': 'Copper futures rose'},
            {'object_id': 'futures', 'quote': 'Copper futures fell'},
        ]}, index)
        self.assertEqual(['Copper futures'], [tag['name'] for tag in gated['tags']])
        self.assertEqual(2, len(errors))
