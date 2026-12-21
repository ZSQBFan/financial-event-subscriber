"""Worker checks actual outcomes of tickets whose details Router inspected."""
import json
from unittest.mock import patch

from demo_superagent1.flow.review import ReviewCoordinator
from demo_superagent1.model import ModelAdapter
from demo_superagent1.tests.citation_fixture import fixture_citation, live_review_result
from demo_superagent1.tests.review_tree_fixture import TreeCase


class InspectionReview(TreeCase):
    def link(self, first, second):
        self.db.conn.execute('INSERT INTO ticket_inspections VALUES(?,?)', (first['id'], second['id']))
        self.db.conn.commit()

    @staticmethod
    def approve(name):
        return {'decision': 'approve', 'kind': 'object', 'tag_name': name, 'aliases': [],
                'one_liner': name + ' definition', 'scope_hint': name + ' scope',
                'research_body': name + ' research',
                'external_citations': [fixture_citation('source', name)]}

    def test_late_linked_outcome_is_reviewed_even_across_unrelated_roots(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Beta thermal', 'Liquid Cooling')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            payload = ({'action': 'keep', 'reason': 'Related but different concepts.'}
                       if 'changes' in context else self.approve(context['ticket']['proposed_name']))
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claims = [coordinator.claim(ticket) for ticket in (first, second)]
            prepared = [coordinator.prepare_serial(claim) for claim in claims]
            coordinator.commit(claims[0], prepared[0])
            outcome = coordinator.commit(claims[1], prepared[1])
        self.assertEqual(len(contexts), 3, 'The late related object must receive one incremental review.')
        targets = contexts[-1]['changes']['inspection_targets']
        self.assertEqual(targets[0]['ticket_id'], first['id'])
        self.assertEqual(targets[0]['object']['name'], 'Alpha compute')
        self.assertEqual(targets[0]['object']['scope_hint'], 'Alpha compute scope')
        self.assertTrue(targets[0]['object']['id'])
        self.assertEqual(outcome['inspection_review_count'], 1)
        self.assertEqual(outcome['inspection_reuse_count'], 0)

    def test_resume_checks_late_targets_without_repeating_initial_research(self):
        self._check_resume_late_target()

    def test_resume_with_changed_observed_tree_includes_target_in_fresh_review(self):
        self._check_resume_late_target(same_tree=True)

    def _check_resume_late_target(self, *, same_tree=False):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Beta thermal', 'NVIDIA' if same_tree else 'Liquid Cooling')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            payload = ({'action': 'keep', 'reason': 'Different scopes.'} if 'changes' in context else
                       self.approve(context['ticket']['proposed_name']))
            if same_tree and 'changes' not in context and context['ticket']['id'] == first['id']:
                payload['placement'] = {'parent_ids': [self.ids['NVIDIA']]}
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = coordinator.claim(second)
            prepared = coordinator.prepare_serial(claim)
            with patch('demo_superagent1.flow.review.apply_worker_decision', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    coordinator.commit(claim, prepared)
            other = coordinator.claim(first)
            coordinator.commit(other, coordinator.prepare_serial(other))
            current = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (second['id'],)))
            resumed = coordinator.claim(current)
            resumed_review = coordinator.prepare_serial(resumed)
            coordinator.commit(resumed, resumed_review)
        self.assertEqual(len(contexts), 3)
        if same_tree:
            self.assertNotIn('changes', contexts[-1])
            self.assertEqual(contexts[-1]['inspection_targets'][0]['object']['name'], 'Alpha compute')
        else:
            self.assertIn('changes', contexts[-1], 'Resume must continue against new targets, retaining prior research.')
            self.assertEqual(contexts[-1]['changes']['inspection_targets'][0]['object']['name'], 'Alpha compute')

    def test_malformed_candidate_name_reaches_existing_format_repair(self):
        ticket = self.propose('one', 'Alpha compute')
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        valid = self.approve('Alpha compute')
        invalid = {**valid, 'tag_name': ['bad name']}
        with patch.object(model, 'review', return_value=live_review_result(invalid, 'live', 'fixture', '', 0)):
            claim = coordinator.claim(ticket)
            prepared = coordinator.prepare_serial(claim)
        fixed = live_review_result(valid, 'live', 'fixture', '', 0)
        with patch.object(model, 'repair_review', return_value=fixed) as repair:
            result = coordinator.commit(claim, prepared)
        self.assertEqual(result['action'], 'new')
        repair.assert_called_once()

    def test_nonobject_candidate_reaches_existing_format_repair(self):
        ticket = self.propose('one', 'Alpha compute')
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        with patch.object(model, 'review', return_value=live_review_result(['bad decision'], 'live', 'fixture', '', 0)):
            claim = coordinator.claim(ticket)
            prepared = coordinator.prepare_serial(claim)
        fixed = live_review_result(self.approve('Alpha compute'), 'live', 'fixture', '', 0)
        with patch.object(model, 'repair_review', return_value=fixed) as repair:
            result = coordinator.commit(claim, prepared)
        self.assertEqual(result['action'], 'new')
        repair.assert_called_once()

    def test_replacement_new_rechecks_late_target_and_keeps_original_rejection(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Rejected memo', 'Liquid Cooling')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        claim = coordinator.claim(second)
        phases = []

        def reply(prompt, context, **kwargs):
            if 'changes' in context:
                phases.append('continue')
                self.assertEqual(context['previous_decision']['tag_name'], 'Compute family')
                self.assertEqual(context['changes']['inspection_targets'][0]['object']['name'], 'Alpha compute')
                payload = {'action': 'revise', 'reason': 'Equivalent object; reuse explicit final target.',
                           'decision': {'decision': 'approve_with_changes', 'change': 'merge_to_existing',
                                        'merge_to_existing': 'Alpha compute', 'kind': 'object', 'aliases': [],
                                        'research_body': 'Equivalent object.',
                                        'message_assessments': [{'message_id': 'two', 'quote': 'Rejected memo',
                                                                 'applicability': 'applies', 'reason': 'Supported.'}]}}
            elif 'rejection' in context:
                phase = 'research' if 'lookup_reason' in context else 'lookup'
                phases.append(phase)
                if phase == 'lookup':
                    payload = {'action': 'research', 'reason': 'Find a broader object.'}
                else:
                    other = coordinator.claim(first)
                    coordinator.commit(other, coordinator.prepare_serial(other))
                    payload = {'action': 'new', 'tag_name': 'Compute family', 'one_liner': 'Compute family',
                               'scope_hint': 'Compute family scope', 'reason': 'Broader sustainable object.',
                               'external_citations': [fixture_citation('compute', 'Compute')],
                               'message_assessments': [{'message_id': 'two', 'quote': 'Rejected memo',
                                                        'applicability': 'applies', 'reason': 'Supported.'}]}
            elif context['ticket']['id'] == first['id']:
                payload = self.approve('Alpha compute')
            else:
                phases.append('reject')
                payload = {'decision': 'reject', 'research_body': 'Memo is not an object.'}
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            outcome = coordinator.commit(claim, coordinator.prepare_serial(claim))
        self.assertEqual(phases, ['reject', 'lookup', 'research', 'continue'])
        self.assertEqual((outcome['action'], outcome['tag_name']), ('attach', 'Alpha compute'))
        saved = json.loads(self.db.one('SELECT decision_json FROM tickets WHERE id=?', (second['id'],))[0])
        self.assertEqual(saved['decision'], 'reject')
        self.assertEqual(saved['rejection_resolution']['action'], 'existing')
        self.assertIsNone(self.db.one("SELECT 1 FROM tags WHERE name='Compute family'"))
        self.assertEqual(outcome['inspection_reuse_count'], 1)

    def test_completed_target_details_are_in_initial_context_and_read_dependencies(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Beta thermal', 'Liquid Cooling')
        coordinator = ReviewCoordinator(self.db, ModelAdapter('fake'))
        claim = coordinator.claim(first)
        coordinator.commit(claim, coordinator.prepare_serial(claim))
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            return live_review_result(self.approve('Beta thermal'), 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = coordinator.claim(second)
            prepared = coordinator.prepare_serial(claim)
            outcome = coordinator.commit(claim, prepared)
        target, = contexts[0]['inspection_targets']
        self.assertEqual(target['object']['name'], 'Alpha compute')
        self.assertIn(target['object']['id'], prepared.snapshot.index.metadata()['node_ids'])
        self.assertEqual(outcome['inspection_review_count'], 0)

    def test_attach_without_directory_change_still_triggers_linked_recheck(self):
        first = self.propose('one', 'Power memo', 'Liquid Cooling')
        second = self.propose('two', 'Beta compute', 'NVIDIA')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            payload = ({'action': 'keep', 'reason': 'Different scopes.'} if 'changes' in context else
                       self.approve('Nuclear' if context['ticket']['id'] == first['id'] else 'Beta compute'))
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claims = [coordinator.claim(ticket) for ticket in (first, second)]
            prepared = [coordinator.prepare_serial(claim) for claim in claims]
            before = [tuple(row) for row in self.db.all('SELECT * FROM tags ORDER BY name')]
            coordinator.commit(claims[0], prepared[0])
            self.assertEqual(before, [tuple(row) for row in self.db.all('SELECT * FROM tags ORDER BY name')])
            outcome = coordinator.commit(claims[1], prepared[1])
        self.assertEqual(len(contexts), 3)
        self.assertEqual(contexts[-1]['changes']['inspection_targets'][0]['action'], 'attach')
        self.assertEqual(outcome['inspection_review_count'], 1)

    def test_reverse_edge_inserted_after_initial_review_rechecks_the_earlier_ticket(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Beta thermal', 'Liquid Cooling')
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            payload = ({'action': 'keep', 'reason': 'Different scopes.'} if 'changes' in context else
                       self.approve(context['ticket']['proposed_name']))
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claims = [coordinator.claim(ticket) for ticket in (first, second)]
            prepared = [coordinator.prepare_serial(claim) for claim in claims]
            coordinator.commit(claims[1], prepared[1])
            self.link(second, first)
            outcome = coordinator.commit(claims[0], prepared[0])
        self.assertEqual(contexts[-1]['changes']['inspection_targets'][0]['ticket_id'], second['id'])
        self.assertEqual(outcome['inspection_review_count'], 1)

    def test_missing_merge_target_in_replacement_continuation_is_never_created(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Rejected memo', 'Liquid Cooling')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        lookups = []

        def reply(prompt, context, **kwargs):
            assessments = [{'message_id': 'two', 'quote': 'Rejected memo',
                            'applicability': 'applies', 'reason': 'Supported.'}]
            if 'changes' in context:
                payload = {'action': 'revise', 'reason': 'Explicit merge to missing target.',
                           'decision': {**self.approve('Missing merge target'), 'decision': 'approve_with_changes',
                                        'change': 'merge_to_existing', 'merge_to_existing': 'Missing merge target',
                                        'message_assessments': assessments}}
            elif 'rejection' in context:
                if 'lookup_reason' not in context:
                    lookups.append(context)
                    payload = ({'action': 'research', 'reason': 'Find broader object.'} if len(lookups) == 1 else
                               {'action': 'none', 'reason': 'No verified alternative.',
                                'message_assessments': [{**assessments[0], 'applicability': 'does_not_apply'}]})
                else:
                    other = coordinator.claim(first)
                    coordinator.commit(other, coordinator.prepare_serial(other))
                    payload = {'action': 'new', 'tag_name': 'Compute family', 'one_liner': 'Compute',
                               'scope_hint': 'Compute scope', 'reason': 'Broader object.',
                               'external_citations': [fixture_citation('compute', 'Compute')],
                               'message_assessments': assessments}
            elif context['ticket']['id'] == first['id']:
                payload = self.approve('Alpha compute')
            else:
                payload = {'decision': 'reject', 'research_body': 'Memo is not an object.'}
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = coordinator.claim(second)
            outcome = coordinator.commit(claim, coordinator.prepare_serial(claim))
        self.assertIsNone(self.db.one("SELECT 1 FROM tags WHERE name='Missing merge target'"))
        self.assertEqual(outcome['action'], 'reject')
        self.assertEqual(outcome['inspection_reuse_count'], 0)

    def test_multiple_targets_share_one_round_and_mid_review_completion_is_checked_again(self):
        ticket = self.propose('candidate', 'Beta thermal', 'Liquid Cooling')
        others = [self.propose(f'other-{i}', f'Compute target {i}', 'NVIDIA') for i in range(3)]
        for other in others:
            self.link(ticket, other)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        rounds = []

        def commit_other(other):
            claim = coordinator.claim(other)
            return coordinator.commit(claim, coordinator.prepare_serial(claim))

        def reply(prompt, context, **kwargs):
            if 'changes' in context:
                rounds.append(context['changes']['inspection_targets'])
                if len(rounds) == 1:
                    commit_other(others[2])
                payload = {'action': 'keep', 'reason': 'These are different objects.'}
            else:
                payload = self.approve(context['ticket']['proposed_name'])
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = coordinator.claim(ticket)
            prepared = coordinator.prepare_serial(claim)
            for other in others[:2]:
                commit_other(other)
            outcome = coordinator.commit(claim, prepared)
        self.assertEqual([len(rows) for rows in rounds], [2, 1])
        self.assertEqual({row['ticket_id'] for rows in rounds for row in rows}, {row['id'] for row in others})
        self.assertEqual(outcome['inspection_review_count'], 2)
        self.assertEqual(outcome['action'], 'new')

    def test_resume_does_not_repeat_a_completed_inspection_review(self):
        first = self.propose('one', 'Alpha compute', 'NVIDIA')
        second = self.propose('two', 'Beta thermal', 'Liquid Cooling')
        self.link(second, first)
        model = ModelAdapter('live')
        coordinator = ReviewCoordinator(self.db, model)
        contexts = []

        def reply(prompt, context, **kwargs):
            contexts.append(context)
            payload = ({'action': 'keep', 'reason': 'Different scopes.'} if 'changes' in context else
                       self.approve(context['ticket']['proposed_name']))
            return live_review_result(payload, 'live', 'fixture', prompt, 0)

        with patch.object(model, 'request', side_effect=reply):
            claim = coordinator.claim(second)
            prepared = coordinator.prepare_serial(claim)
            other = coordinator.claim(first)
            coordinator.commit(other, coordinator.prepare_serial(other))
            with patch('demo_superagent1.flow.review.apply_worker_decision', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    coordinator.commit(claim, prepared)
            before = len(contexts)
            current = dict(self.db.one('SELECT * FROM tickets WHERE id=?', (second['id'],)))
            resumed = coordinator.claim(current)
            outcome = coordinator.commit(resumed, coordinator.prepare_serial(resumed))
        self.assertEqual(before, 3)
        self.assertEqual(len(contexts), before)
        self.assertEqual(outcome['inspection_review_count'], 1)
        self.assertEqual(self.db.one('SELECT count(*) FROM worker_decisions')[0], 2)

    def test_unlinked_or_purely_rejected_tickets_do_not_trigger_target_review(self):
        for rejected in (False, True):
            with self.subTest(rejected=rejected):
                first = self.propose(f'one-{rejected}', f'Alpha compute {rejected}', 'NVIDIA')
                second = self.propose(f'two-{rejected}', f'Beta thermal {rejected}', 'Liquid Cooling')
                if rejected:
                    self.link(second, first)
                model = ModelAdapter('fake')
                coordinator = ReviewCoordinator(self.db, model)
                candidate = coordinator.claim(second)
                prepared = coordinator.prepare_serial(candidate)
                claim = coordinator.claim(first)
                other = coordinator.prepare_serial(claim)
                if rejected:
                    other.result.payload = {'decision': 'reject', 'research_body': 'No sustainable object.'}
                coordinator.commit(claim, other)
                with patch.object(model, 'reconsider_review', side_effect=AssertionError('No target exists')):
                    result = coordinator.commit(candidate, prepared)
                self.assertEqual(result['inspection_review_count'], 0)
