from __future__ import annotations

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from demo_superagent1.db import Database, now
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result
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
            ingest_message(self.db, message, model)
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
            ingest_message(self.db, message, model)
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
        runs = [json.loads(row['response_json']) for row in self.db.all('SELECT response_json FROM model_runs')]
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
            ingest_message(self.db, {'id': 'patch', 'title': 'Zinc fell'}, model)
        self.assertIn('not verbatim', contexts[1]['validation_feedback']['/tags/0/quote'])
        self.assertIn('/patches/0/op', contexts[2]['validation_feedback'][''])
        self.assertEqual(['/tags/0/quote'], contexts[2]['allowed_paths'])
        self.assertEqual('Zinc fell', self.db.one('SELECT quote FROM message_tags')[0])

    def test_router_feedback_points_to_missing_ticket_and_available_choice(self):
        model = ModelAdapter('fake', taxonomy='hierarchical')
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'Delivery lead time'}
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)):
            ingest_message(self.db, {'id': 'route-1', 'title': proposal['quote']}, model)
        ticket_id = self.db.one('SELECT id FROM tickets')[0]
        model.mode = 'live'
        responses = iter([{'action': 'inspect_detail'}, {'action': 'attach', 'ticket_id': ticket_id}])
        contexts = []

        def reply(prompt, context, **options):
            contexts.append(context)
            return ModelResult(next(responses), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch.object(model, 'request', side_effect=reply):
            ingest_message(self.db, {'id': 'route-2', 'title': proposal['quote']}, model)
        feedback = contexts[1]['validation_feedback']
        self.assertIn('/ticket_id 缺失', feedback)
        self.assertIn(ticket_id, feedback)
        self.assertIn('new', feedback)
        self.assertTrue(contexts[1]['final_choice_required'])
        self.assertEqual(2, len(self.db.all('SELECT * FROM ticket_evidence')))

    def test_router_parent_context_keeps_agent_choices_across_branches(self):
        first_parent = self.seed('US Treasuries')
        other_parent = self.seed('UK Gilts')
        model = ModelAdapter('live')
        proposal = {'name': 'Two-year yield', 'quote': 'Two-year yield', 'scope_hint': 'Two-year yield'}
        contexts = []

        def ingest(mid, item, parent, replies):
            tag = ModelResult({'proposals': [{**item, 'suggested_parent_ids': [parent]}]}, 'live', 'fixture', '', 0)

            def respond(prompt, context, **options):
                contexts.append(context)
                self.assertIn('父级信息是判断线索', prompt)
                return ModelResult(next(replies), 'live', 'fixture', prompt, 0)

            with patch.object(model, 'tag', return_value=tag), patch.object(model, 'request', side_effect=respond):
                ingest_message(self.db, {'id': mid, 'title': item['quote']}, model)
            return self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (mid,))[0]

        first = ingest('first', proposal, first_parent, iter([{'action': 'new'}]))
        second = ingest('second', proposal, other_parent,
                        iter([{'action': 'inspect_detail', 'ticket_id': first}, {'action': 'new'}]))
        conflict = contexts[1]
        self.assertEqual(conflict['attach_candidate_ids'], [first])
        self.assertEqual(conflict['proposal']['parent_context'], {
            'source': 'tagger', 'status': 'tagger_suggested', 'parents': [{'id': other_parent, 'name': 'UK Gilts'}],
        })
        self.assertEqual(conflict['pending_query_results'][0]['parent_context'], {
            'source': 'tagger', 'status': 'tagger_suggested', 'parents': [{'id': first_parent, 'name': 'US Treasuries'}],
        })
        self.assertNotIn('detail', conflict['pending_query_results'][0])
        self.assertEqual(contexts[2]['pending_query_results'][0]['detail']['evidence'][0]['message']['id'], 'first')
        self.assertIsNone(self.db.one('SELECT group_id FROM tickets WHERE id=?', (second,))[0])

        different = {'name': 'Two-year auction', 'quote': 'Two-year auction', 'scope_hint': 'Issuance'}
        third = ingest('third', different, other_parent, iter([{'action': 'group', 'ticket_id': first}]))
        self.assertEqual(set(contexts[3]['group_candidate_ids']), {first, second})
        groups = [self.db.one('SELECT group_id FROM tickets WHERE id=?', (tid,))[0] for tid in (first, third)]
        self.assertIsNotNone(groups[0])
        self.assertEqual(groups[0], groups[1])

    def test_router_uses_completed_object_directory_and_distinguishes_missing_parents(self):
        from demo_superagent1.flow.routing import _ticket_candidates
        from demo_superagent1.objects import load_object_index
        from demo_superagent1.pipeline import apply_worker_decision, ticket_detail

        market = self.seed('Copper market')
        metals = self.seed('Base metals')
        self.seed('Canonical copper contract', [market, metals])
        model = ModelAdapter('fake')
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
        tickets = {}
        for name, (tag_fields, decision_fields, _) in cases.items():
            proposal = {'name': name, 'quote': name, 'scope_hint': name, **tag_fields}
            tag = ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)
            with patch.object(model, 'tag', return_value=tag):
                ingest_message(self.db, {'id': name, 'title': name}, model)
            tid = self.db.one('SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (name,))[0]
            tickets[name] = tid
            if decision_fields is not None:
                detail = ticket_detail(self.db, tid)
                decision = model.review(detail, detail['evidence'], []).payload
                if name == 'top':
                    decision.pop('tag_name')
                apply_worker_decision(self.db, tid, {**decision, **decision_fields})

        with self.db.transaction() as conn:
            conn.execute("UPDATE tickets SET status='running' WHERE id=?", (tickets['running'],))
            conn.execute("UPDATE tags SET status='inactive' WHERE name='missing-object'")
            # Older proposals can retain a suggestion that no longer resolves.
            conn.execute('UPDATE tag_proposals SET raw_json=? WHERE proposed_name=?',
                         (json.dumps({'scope_hint': 'unknown-parent', 'suggested_parent_ids': ['missing']}),
                          'unknown-parent'))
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
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)), \
             patch.object(model, 'plan_proposal', side_effect=lambda *_: ModelResult(next(replies), 'live', 'fixture', '', 0)) as plan:
            ingest_message(self.db, {'id': 'opec', 'title': proposal['quote']}, model)
        self.assertEqual(4, plan.call_count)
        self.assertIn('"final_choice"', plan.call_args_list[1].args[2]['validation_feedback'])
        self.assertIn('"/action"', plan.call_args_list[2].args[2]['validation_feedback'])
        self.assertIn('{"action":"new"}', plan.call_args_list[2].args[2]['validation_feedback'])
        self.assertEqual('OPEC+ supply policy', self.db.one('SELECT proposed_name FROM tickets')[0])
        self.assertIn('/action', plan.call_args.args[2]['validation_feedback'])

    def test_router_exhausts_three_corrections_with_current_choices(self):
        proposal = {'name': 'CDU lead time', 'quote': 'CDU lead time rose', 'scope_hint': 'Delivery lead time'}
        model = ModelAdapter('live', taxonomy='hierarchical')
        tag_result = ModelResult({'proposals': [proposal]}, 'live', 'fixture', '', 0)
        first_plan = ModelResult({'action': 'inspect'}, 'live', 'fixture', '', 0)
        final_plan = ModelResult({'action': 'attach', 'ticket_id': None}, 'live', 'fixture', '', 0)
        with patch.object(model, 'tag', return_value=tag_result), \
             patch.object(model, 'plan_proposal', side_effect=[first_plan, final_plan, final_plan, final_plan]) as plan:
            ingest_message(self.db, {'id': 'invalid-route', 'title': proposal['quote']}, model)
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
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)):
            ingest_message(self.db, {'id': 'worker', 'title': proposal['quote']}, model)
        model.mode = 'live'
        contexts = []
        replies = iter([
            {'decision': 'approve', 'research_body': 'CDU lead time describes deliveries.', 'aliases': [],
             'one_liner': 'Lead time of CDUs', 'scope_hint': 'CDU deliveries',
             'external_citations': [fixture_citation('definition', 'Delivery lead time')]},
            {'patches': [{'path': '/kind', 'value': None}]},
            {'patches': [{'path': '/kind', 'value': 'object', 'op': 'add'}]},
            {'patches': [{'path': '/kind', 'value': 'object'}]},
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
        with patch.object(model, 'tag', return_value=ModelResult({'proposals': [proposal]}, 'fake', 'fixture', '', 0)):
            ingest_message(self.db, message, model)
        model.mode = 'live'
        full = {'decision': 'approve', 'kind': 'object', 'research_body': 'Distinct CPI index.',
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
            intake = ingest_message(self.db, message, model)
        self.assertEqual(intake['status'], 'waiting_review')
        review_pending(self.db, model)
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
        from demo_superagent1.pipeline import apply_worker_decision, ticket_detail

        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({'proposals': [{
                    'name': 'CDU lead time', 'quote': message['title'],
                    'scope_hint': 'Delivery lead time of liquid cooling CDUs',
                    'observations': [{'status': 'rose', 'quote': message['title']}],
                }]}, 'fake', 'fixture', '', 0)

        model = FixtureModel(taxonomy='hierarchical')
        source = {'id': 'start', 'title': 'CDU lead time rose', 'body': 'It rose by two weeks.'}
        ingest_message(self.db, source, model)
        tid = self.db.one('SELECT id FROM tickets')[0]
        stage = self.db.one("SELECT result_json FROM stage_ledger WHERE message_id='start' AND stage='tagger'")
        saved = json.loads(stage[0])
        saved['proposals'][0]['observations'] = [{'status': 'rose'}]
        with self.db.transaction() as conn:
            conn.execute("UPDATE stage_ledger SET result_json=? WHERE message_id='start' AND stage='tagger'",
                         (json.dumps(saved),))
        detail = ticket_detail(self.db, tid)
        self.assertNotIn('observations', detail['evidence'][0]['candidate'])
        reply = model.review(detail, detail['evidence'], []).payload
        reply['message_assessments'] = [{'message_id': 'start', 'applicability': 'applies',
                                         'reason': 'The message discusses CDU lead time.',
                                         'quote': source['title'], 'observations': [{'status': 'rose'}]}]
        outcome = apply_worker_decision(self.db, tid, reply)
        self.assertEqual(outcome['action'], 'new')
        decision = json.loads(self.db.one('SELECT decision_json FROM tickets')[0])
        self.assertNotIn('observations', decision['message_assessments'][0])
        self.assertTrue(apply_worker_decision(self.db, tid, reply)['idempotent'])
        identity = self.db.one('SELECT id FROM object_nodes WHERE tag_name=?', ('CDU lead time',))[0]
        self.assertEqual([row['body'] for row in query_messages(self.db, identity)], [source['body']])

    def test_durable_review_adds_assignable_parent_and_keeps_direct_evidence(self):
        from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
        from demo_superagent1.objects import load_object_index, query_messages
        from demo_superagent1.pipeline import apply_worker_decision

        nvidia = self.seed('NVIDIA')
        blackwell = self.seed('Blackwell', [nvidia])

        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({
                    'tags': [{'object_id': blackwell, 'quote': 'Blackwell'}],
                    'proposals': [{'name': 'NVIDIA ARM CPU', 'quote': 'NVIDIA ARM CPU',
                                   'scope_hint': 'NVIDIA ARM CPUs for data centers'}],
                }, 'fake', 'fixture', '', 0)

            def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
                result = super().review(ticket, evidence, index, feedback, history_lookup)
                if ticket['proposed_name'] == 'Blackwell':
                    result.payload.update(tag_name='Blackwell', aliases=[])
                    return result
                result.payload['placement'] = {
                    'parent_ids': ['new:dc'],
                    'new_nodes': [{'ref': 'new:dc', 'name': 'Data center products',
                                   'one_liner': 'NVIDIA data center product portfolio',
                                   'scope_hint': 'NVIDIA products for data center workloads', 'parent_ids': [nvidia]}],
                    'reparent': [{'child_id': blackwell, 'remove_parent_ids': [nvidia], 'add_parent_ids': ['new:dc']}],
                }
                return result

        model = FixtureModel(taxonomy='hierarchical')
        enqueue(self.db, {'id': 'combined', 'title': 'NVIDIA ARM CPU and Blackwell roadmap'})
        deliveries = []

        def deliver(payload):
            deliveries.append(payload)
            return sqlite_delivery(self.directory / 'sink.sqlite', payload)

        stats = run_pipeline(self.db, model, deliver, taggers=1, reviewers=1, batch_ordered=True)
        self.assertEqual(1, stats['delivered'])
        self.assertEqual(['Blackwell', 'NVIDIA ARM CPU'], sorted(tag['tag_name'] for tag in deliveries[0]['tags']))
        tickets = self.db.all('SELECT id, proposed_name, status, decision_json FROM tickets')
        self.assertEqual({'Blackwell', 'NVIDIA ARM CPU'}, {ticket['proposed_name'] for ticket in tickets})
        for ticket in tickets:
            self.assertEqual('completed', ticket['status'])
            decision = json.loads(ticket['decision_json'])
            if ticket['proposed_name'] == 'Blackwell':
                self.assertNotIn('placement', decision)
            self.assertTrue(apply_worker_decision(self.db, ticket['id'], decision)['idempotent'])
        index = {row['name']: row for row in load_object_index(self.db)}
        group = index['Data center products']
        self.assertTrue(group['assignable'])
        self.assertEqual(1, self.db.one("SELECT count(*) FROM tags WHERE name='Data center products' AND kind='object'")[0])
        self.assertEqual([], query_messages(self.db, group['id']))
        self.assertEqual(index['Blackwell']['id'], blackwell)
        self.assertEqual(index['Blackwell']['parents'], [group['id']])
        self.assertEqual(index['NVIDIA ARM CPU']['parents'], [group['id']])
        self.assertEqual([row['id'] for row in query_messages(self.db, nvidia, True)], ['combined'])
        self.assertEqual(query_messages(self.db, nvidia), [])
        self.assertEqual(self.db.one('SELECT quote FROM message_tags WHERE tag_name=?', ('Blackwell',))[0], 'Blackwell')

    def test_review_must_not_create_object_without_applicable_evidence(self):
        from demo_superagent1.pipeline import apply_worker_decision

        class FixtureModel(ModelAdapter):
            def tag(self, message, index, feedback=None):
                return ModelResult({'proposals': [{
                    'name': 'CDU lead time', 'scope_hint': 'CDU delivery lead time',
                    'quote': message['title'],
                }]}, 'fake', 'fixture', '', 0)

        model = FixtureModel(taxonomy='hierarchical')
        ingest_message(self.db, {'id': 'weak', 'title': 'CDU trade show opened'}, model)
        ticket = self.db.one('SELECT id FROM tickets')
        decision = {
            'decision': 'approve', 'kind': 'object', 'research_body': 'The quote covers an exhibition.',
            'scope_hint': 'CDU delivery lead time', 'one_liner': 'Lead time of CDUs', 'aliases': [],
            'message_assessments': [{'message_id': 'weak', 'applicability': 'does_not_apply',
                                     'reason': 'No delivery detail'}],
            'external_citations': [{'source_url': 'https://example.test/definition', 'quote': 'Delivery lead time'}],
        }
        with self.assertRaisesRegex(ValueError, 'approval requires at least one applicable message'):
            apply_worker_decision(self.db, ticket['id'], decision)
        self.assertEqual([], self.db.all('SELECT id FROM object_nodes'))
        self.assertEqual([], self.db.all('SELECT id FROM worker_decisions'))
        self.assertEqual('pending', self.db.one('SELECT status FROM tag_proposals')[0])
        rejection = {'decision': 'reject', 'research_body': decision['research_body'],
                     'message_assessments': decision['message_assessments']}
        self.assertEqual('reject', apply_worker_decision(self.db, ticket['id'], rejection)['action'])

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
