"""Exercise the real review coordinator with deterministic, offline model replies."""
import json
from unittest.mock import patch

from demo_superagent1.flow.handoff import receive_handoff
from demo_superagent1.flow.review import ReviewCoordinator, review_batch
from demo_superagent1.flow.review_changes import catalog_lookup
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.objects import load_object_index, query_messages
from demo_superagent1.prompts import load_prompt
from demo_superagent1.tests.review_tree_fixture import TreeCase


class ReviewTreeWorkflows(TreeCase):
    def test_router_groups_running_review_without_combining_verdicts(self):
        first = self.propose('chip', 'Rubin')
        model = ModelAdapter('live')
        reviewer = ReviewCoordinator(self.db, model)
        stages = []

        def reply(prompt, context, **kwargs):
            if 'changes' in context:
                stages.append('continue')
                changes = context['changes']
                self.assertEqual(changes['ticket']['group_id'], {'before': None, 'after': second['group_id']})
                self.assertTrue(changes['group_research_changed'])
                self.assertEqual([e['message_id'] for e in context['evidence']], ['chip'])
                self.assertEqual(context['previous_decision']['tag_name'], 'Rubin')
                return ModelResult({'action': 'keep', 'reason': 'Only group membership changed.'},
                                   'live', 'fixture', prompt, 0)
            ticket = context['ticket']
            name = ticket['proposed_name']
            stages.append(name)
            if name == 'Rack manifold':
                self.assertEqual([r['id'] for r in ticket['prior_rounds']], [first['id']])
                self.assertEqual(ticket['group']['research_decision_id'], result['decision_id'])
                self.assertEqual([e['message_id'] for e in context['evidence']], ['rack'])
            decision = {'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
                        'one_liner': name, 'scope_hint': name, 'research_body': f'Research for {name}',
                        'placement': {'parent_ids': context['evidence'][0]['candidate']['suggested_parent_ids']},
                        'external_citations': [{'source_url': 'https://example.test/rack', 'quote': name}]}
            return ModelResult(decision, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = reviewer.claim(first)
            prepared = reviewer.prepare_serial(claim)
            self.assertIsNone(prepared.snapshot.detail['group_id'])
            route = ModelResult({'action': 'group', 'ticket_id': first['id']}, 'fake', 'fixture', '', 0)
            with patch.object(ModelAdapter, 'plan_proposal', return_value=route):
                second = self.propose('rack', 'Rack manifold', 'Liquid Cooling')
            self.assertIsNotNone(second['group_id'])
            result = reviewer.commit(claim, prepared)
            self.assertEqual((result['conflicts'], result['re_reviews']), (1, 1))
            followup = reviewer.claim(second)
            other = reviewer.commit(followup, reviewer.prepare_serial(followup))
            self.assertEqual(stages, ['Rubin', 'continue', 'Rack manifold'])

        self.assertNotEqual(result['decision_id'], other['decision_id'])
        links = self.db.all('SELECT message_id,tag_name,decision_id FROM message_tags ORDER BY message_id')
        self.assertEqual([tuple(r) for r in links], [('chip', 'Rubin', result['decision_id']),
                                                    ('rack', 'Rack manifold', other['decision_id'])])
        for root, mid in [('Semiconductors', 'chip'), ('Cooling', 'rack')]:
            self.assertEqual([r['id'] for r in query_messages(self.db, self.ids[root], True)], [mid])

    def test_rejected_proposal_reuses_existing_leaf_from_another_tree(self):
        quote = 'Nuclear power supplies the campus'
        before = load_object_index(self.db)
        ticket = self.propose('campus', 'Rubin supply memo', body=f'{quote} hosting Rubin racks.')
        model = ModelAdapter('live')

        def reply(prompt, context, **kwargs):
            if 'rejection' not in context:
                payload = {'decision': 'reject', 'research_body': 'A one-off memo is not an object.'}
            else:
                self.assertEqual(prompt, load_prompt('worker-replacement-lookup'))
                message, = context['messages']
                self.assertEqual(message['proposal']['suggested_parent_ids'], [self.ids['NVIDIA']])
                self.assertEqual(message['observed_tags'], [])
                self.assertNotIn('Nuclear', {row['name'] for row in context['full_tag_index']})
                matches = kwargs['local_tool']('review_catalog', {'queries': ['Nuclear']})['matches']
                target, = matches['Nuclear']
                self.assertEqual(target['parents'], [self.ids['Power']])
                payload = {'action': 'existing', 'tag_name': target['name'], 'reason': 'Reuse the power source.',
                           'message_assessments': [{'message_id': message['id'], 'quote': quote,
                                                    'applicability': 'applies', 'reason': 'Explicit source.'}]}
            return ModelResult(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply) as requests:
            outcome, = review_batch(self.db, model, concurrency=1)
            self.assertEqual(requests.call_count, 2)
        self.assertEqual(outcome['ticket_id'], ticket['id'])
        self.assertEqual(self.db.one('SELECT status FROM tag_proposals')[0], 'rejected')
        verdict, = self.db.all('SELECT raw_json FROM worker_decisions')
        resolution = json.loads(verdict['raw_json'])['rejection_resolution']
        self.assertEqual((resolution['action'], resolution['tag_name']), ('existing', 'Nuclear'))
        self.assertEqual(load_object_index(self.db), before)
        self.assertEqual(self.db.one('SELECT count(*) FROM tickets')[0], 1)
        handoff, = self.db.all('SELECT event_id,payload_json FROM handoffs')
        payload = json.loads(handoff['payload_json'])
        self.assertEqual([(t['tag_name'], t['quote']) for t in payload['tags']], [('Nuclear', quote)])
        decision, = payload['worker_decisions']
        self.assertEqual((decision['ticket_id'], decision['decision']), (ticket['id'], 'reject'))
        self.assertEqual(receive_handoff(self.db, handoff['event_id'])['result'], 'accepted')
        self.assertEqual([r['id'] for r in query_messages(self.db, self.ids['Energy'], True)], ['campus'])
        self.assertEqual(query_messages(self.db, self.ids['Semiconductors'], True), [])
