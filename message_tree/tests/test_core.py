import tempfile
import unittest
from pathlib import Path

from message_tree.service import MessageTreeService
from message_tree.store import Store

NOW = '2026-12-14T09:00:00+00:00'
LATER = '2026-12-14T10:00:00+00:00'
EMPTY = {'schema_version': 1, 'matches': [], 'subscriptions': []}


class Processor:
    def __init__(self, analyze):
        self.analyze = analyze


class CoreTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'tree.sqlite'
        self.store = Store(self.path)
        self.addCleanup(self.store.close)

    def test_processor_sees_committed_message_and_outbox(self):
        def analyze(message, active, now):
            second = Store(self.path)
            try:
                self.assertEqual(second.get_message('m')['payload'], message)
                self.assertEqual(second.claim_outbox(1, 'delivery', now)[0]['event_id'], 'message:m')
            finally:
                second.close()
            return EMPTY

        service = MessageTreeService(self.store, Processor(analyze))
        service.ingest_message({'message_id': 'm', 'body': '原文'}, now=NOW)
        self.assertEqual(self.store.get_message('m')['raw_payload'], {'message_id': 'm', 'body': '原文'})

    def test_invalid_decision_rolls_back_and_retry_preserves_original_error(self):
        valid = {'target_description': 'Review filing', 'scheduled_at': LATER,
                 'evidence': {'field': 'title', 'quote': '公告'}}
        invalid = {**valid, 'evidence': {'quote': 'fake'}}
        service = MessageTreeService(self.store, Processor(lambda *args: {**EMPTY, 'subscriptions': [valid, invalid]}))
        with self.assertRaises(ValueError):
            service.ingest_message({'id': 'm', 'title': '新公告', 'body': ''}, now=NOW)
        self.assertEqual(self.store.list_active_subscriptions(), [])
        self.assertEqual(self.store.list_pending_analysis()[0]['message_id'], 'm')
        service = MessageTreeService(self.store, Processor(lambda *args: {**EMPTY, 'subscriptions': [valid]}))
        service.retry_analysis('m', now=NOW)
        self.assertIsNotNone(self.store.get_subscription('sub:m:1'))
        self.assertEqual(len(self.store.list_analysis_errors('m')), 1)
        self.assertIsNotNone(self.store.list_analysis_errors('m')[0]['resolved_at'])

    def test_outbox_lease_reclaim_fences_old_owner(self):
        service = MessageTreeService(self.store, Processor(lambda *args: EMPTY))
        service.ingest_message({'id': 'm', 'body': ''}, now=NOW)
        self.assertEqual(self.store.claim_outbox(1, 'first', NOW)[0]['attempts'], 1)
        self.assertEqual(self.store.claim_outbox(1, 'second', NOW), [])
        self.assertEqual(self.store.claim_outbox(1, 'second', LATER)[0]['attempts'], 2)
        with self.assertRaises(ValueError):
            self.store.ack_outbox('message:m', 'first', now=LATER)
        self.store.ack_outbox('message:m', 'second', now=LATER)
        self.assertEqual(self.store.claim_outbox(1, 'third', LATER), [])

    def test_delivery_key_replay_is_independent_of_acquisition_identity(self):
        service = MessageTreeService(self.store, Processor(lambda *args: EMPTY))
        message = {'body': 'same'}
        service.ingest_message(message, delivery_key='capture', now=NOW)
        service.ingest_message(message, delivery_key='capture', now=NOW)
        service.ingest_message(message, now=NOW)
        self.assertEqual(len(self.store.list_messages()), 2)
        with self.assertRaises(ValueError):
            service.ingest_message({'body': 'changed'}, delivery_key='capture', now=NOW)

    def test_reschedule_back_to_original_time_creates_new_task(self):
        candidate = {'target_description': 'filing', 'scheduled_at': LATER,
                     'evidence': {'quote': 'plan'}}
        service = MessageTreeService(self.store, Processor(lambda *args: {**EMPTY, 'subscriptions': [candidate]}))
        service.ingest_message({'id': 'seed', 'body': 'plan'}, now=NOW)
        for mid, action, schedule in [('change', 'delayed', '2026-12-14T11:00:00+00:00'),
                                      ('back', 'advanced', LATER)]:
            self.store.ingest({'id': mid, 'body': 'plan'}, now=NOW)
            self.store.apply_decision(mid, {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1',
                'action': action, 'scheduled_at': schedule, 'evidence': candidate['evidence']}]}, NOW)
        tasks = self.store.list_subscription_tasks('sub:seed:1')
        self.assertEqual(len(tasks), 3)
        self.assertEqual([task['status'] for task in tasks], ['cancelled', 'cancelled', 'queued'])

    def test_delayed_removes_current_schedule_but_keeps_history(self):
        candidate = {'target_description': 'filing', 'scheduled_at': LATER,
                     'evidence': {'quote': 'plan'}}
        self.store.ingest({'id': 'seed', 'body': 'plan'}, now=NOW)
        self.store.apply_decision('seed', {**EMPTY, 'subscriptions': [candidate]}, NOW)
        self.store.ingest({'id': 'delay', 'body': 'late'}, now=NOW)
        self.store.apply_decision('delay', {**EMPTY, 'matches': [{'subscription_id': 'sub:seed:1',
            'action': 'delayed', 'evidence': {'quote': 'late'}}]}, NOW)
        self.assertNotIn('scheduled_at', self.store.get_subscription('sub:seed:1'))
        self.assertEqual(self.store.get_subscription_events('sub:seed:1')[0]['scheduled_at'], LATER)

    def test_analysis_trace_and_failed_run_survive_reopen(self):
        class TracedProcessor:
            def analyze(inner, message, active, now, *, trace_sink=None):
                trace_sink({'attempts': [{'response': {'bad': True}}]})
                raise RuntimeError('model transport failed')
        service = MessageTreeService(self.store, TracedProcessor())
        with self.assertRaises(RuntimeError):
            service.ingest_message({'id': 'trace', 'body': ''}, now=NOW)
        reopened = Store(self.path)
        try:
            runs = reopened.list_analysis_runs('trace')
            self.assertEqual(runs[0]['status'], 'failed')
            self.assertEqual(runs[0]['traces'][0]['attempts'][0]['response'], {'bad': True})
            MessageTreeService(reopened, Processor(lambda *args: EMPTY)).retry_analysis('trace', now=NOW)
            runs = reopened.list_analysis_runs('trace')
            self.assertEqual([run['status'] for run in runs], ['failed', 'completed'])
            self.assertEqual(runs[1]['decision'], EMPTY)
        finally:
            reopened.close()
