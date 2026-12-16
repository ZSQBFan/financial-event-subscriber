import copy
import tempfile
import unittest
from pathlib import Path

from message_tree import domain
from message_tree.store import Store

NOW = '2026-12-14T09:00:00+00:00'
LATER = '2026-12-14T10:00:00+00:00'
EMPTY = {'schema_version': 1, 'matches': [], 'subscriptions': []}


class DiscoveryStoreTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.store = Store(Path(temporary.name) / 'tree.sqlite')
        self.addCleanup(self.store.close)
        self.store.ingest({'id': 'seed', 'body': 'plan'}, now=NOW)
        self.store.apply_decision('seed', {**EMPTY, 'subscriptions': [{
            'target_description': 'filing', 'scheduled_at': LATER,
            'evidence': {'quote': 'plan'}}]}, NOW)
        self.sid = 'sub:seed:1'

    def test_subscription_changes_preserves_complete_values_and_order(self):
        before = [{'subscription_id': 'a', 'status': 'pending', 'nested': {'x': 1}},
                  {'subscription_id': 'b', 'status': 'pending'}]
        after = [{'subscription_id': 'a', 'status': 'delayed', 'nested': {'x': 2}},
                 {'subscription_id': 'c', 'status': 'pending'}]
        self.assertEqual(domain.subscription_changes(before, after), {
            'added': [after[1]], 'updated': [after[0]], 'removed': ['b']})

    def test_five_actions_preserve_or_replace_schedules(self):
        original = self.store.get_subscription(self.sid)
        for index, (action, schedule) in enumerate([
                ('unchanged', None), ('advanced', None),
                ('advanced', LATER), ('delayed', '2026-12-14T11:00:00+00:00'),
                ('delayed', None)]):
            mid = f'change-{index}'
            self.store.ingest({'id': mid, 'body': 'plan'}, now=NOW)
            match = {'subscription_id': self.sid, 'action': action, 'evidence': {'quote': 'plan'}}
            if schedule:
                match['scheduled_at'] = schedule
            self.store.apply_decision(mid, {**EMPTY, 'matches': [match]}, NOW)
            subscription = self.store.get_subscription(self.sid)
            if action == 'unchanged':
                self.assertEqual(subscription, original)
                self.assertEqual(self.store.list_tasks()[0]['status'], 'queued')
            else:
                self.assertEqual(subscription['status'], action)
                self.assertEqual(subscription.get('scheduled_at'), schedule)
                self.assertIn(subscription, self.store.list_active_subscriptions())
            self.assertEqual(self.store.get_subscription_events(self.sid)[-1]['evidence'], {'quote': 'plan'})
        self.assertEqual([task['status'] for task in self.store.list_tasks()], ['cancelled'] * 3)

    def test_set_analysis_input_replaces_running_snapshot_and_fences_finished_run(self):
        message, _ = self.store.ingest({'id': 'match', 'body': 'plan'}, now=NOW)
        snapshot = self.store.analysis_input(message, NOW)
        run_id = self.store.start_analysis('match', snapshot, NOW)
        revised = copy.deepcopy(snapshot)
        revised['active_subscriptions'] = []
        self.store.set_analysis_input(run_id, revised)
        self.assertEqual(self.store.list_analysis_runs('match')[0]['input'], revised)
        self.store.finish_analysis(run_id, NOW, decision=EMPTY)
        with self.assertRaises(domain.DecisionConflictError):
            self.store.set_analysis_input(run_id, snapshot)

    def test_transaction_snapshot_conflicts_only_for_match_relevant_changes(self):
        for index, (change, matched, conflicts) in enumerate([
                ('added', False, False), ('added', True, True),
                ('unrelated_updated', True, False), ('unrelated_removed', True, False),
                ('matched_updated', True, True), ('matched_removed', True, True),
                ('reordered', True, False), ('excluded_added', True, False)]):
            with self.subTest(change=change, matched=matched):
                # Independent database per scenario, with a second connection acting as a writer.
                store = Store(Path(self.store.path).with_name(f'scenario-{index}.sqlite'))
                self.addCleanup(store.close)
                writer = Store(store.path)
                self.addCleanup(writer.close)
                for sid in ('a', 'b'):
                    store._save_subscription({'subscription_id': sid, 'status': 'pending',
                                              'target_description': sid, 'scheduled_at': LATER})
                message, _ = store.ingest({'id': str(index), 'body': 'plan'},
                    {'excluded_subscription_ids': ['excluded']}, now=NOW)
                snapshot = store.analysis_input(message, NOW)
                run_id = store.start_analysis(str(index), snapshot, NOW)
                if change.endswith('added'):
                    sid = 'excluded' if change == 'excluded_added' else 'new'
                    writer._save_subscription({'subscription_id': sid, 'status': 'pending'})
                elif change.endswith('updated'):
                    subscription = store.get_subscription('a' if change.startswith('matched') else 'b')
                    subscription['target_description'] = 'updated'
                    writer._save_subscription(subscription)
                elif change.endswith('removed'):
                    subscription = store.get_subscription('a' if change.startswith('matched') else 'b')
                    subscription['status'] = 'cancelled'
                    writer._save_subscription(subscription)
                else:
                    snapshot['active_subscriptions'].reverse()
                    store.set_analysis_input(run_id, snapshot)
                decision = {**EMPTY, 'matches': [{'subscription_id': 'a', 'action': 'fulfilled',
                    'evidence': {'quote': 'plan'}}] if matched else []}
                if conflicts:
                    with self.assertRaises(domain.SnapshotConflictError):
                        store.apply_decision(str(index), decision, NOW, run_id=run_id)
                    self.assertIsNone(store.get_message(str(index))['decision'])
                else:
                    store.apply_decision(str(index), decision, NOW, run_id=run_id)

    def test_message_clock_and_run_identity_remain_strict(self):
        for field in ('message', 'now'):
            message, _ = self.store.ingest({'id': field, 'body': 'plan'}, now=NOW)
            snapshot = self.store.analysis_input(message, NOW)
            snapshot[field] = {'id': 'wrong'} if field == 'message' else LATER
            run_id = self.store.start_analysis(field, snapshot, NOW)
            with self.assertRaises(domain.DecisionConflictError):
                self.store.apply_decision(field, EMPTY, NOW, run_id=run_id)
        with self.assertRaises(domain.DecisionConflictError):
            self.store.apply_decision('message', EMPTY, NOW, run_id='missing')
