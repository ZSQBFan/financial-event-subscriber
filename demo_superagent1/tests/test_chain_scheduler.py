import os
import threading
import unittest
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import patch

from demo_superagent1.config import router_concurrency, router_task_window
from demo_superagent1.flow.scheduler import Pipeline, _CountingBoundedSemaphore


class RouterConcurrencyConfigTests(unittest.TestCase):
    def test_default_router_concurrency_is_four(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(router_concurrency(), 4)

    def test_explicit_router_concurrency_precedes_environment(self):
        with patch.dict(os.environ, {'LLM_ROUTER_CONCURRENCY': 'invalid'}):
            self.assertEqual(router_concurrency(2), 2)

    def test_environment_router_concurrency_must_be_positive(self):
        with patch.dict(os.environ, {'LLM_ROUTER_CONCURRENCY': '0'}):
            with self.assertRaisesRegex(ValueError, 'positive integer'):
                router_concurrency()

    def test_router_task_window_scales_with_multiplier(self):
        self.assertEqual(router_task_window(4, 2), 8)
        self.assertEqual(router_task_window(4, 65), 260)

    def test_router_request_count_tracks_attempt_slot_context(self):
        stats = {'router_requests_in_flight': 0, 'peak_router_requests': 0}
        slot = _CountingBoundedSemaphore(2, stats, threading.Lock())

        with slot:
            self.assertEqual(stats['router_requests_in_flight'], 1)
            with slot:
                self.assertEqual(stats['router_requests_in_flight'], 2)
                self.assertEqual(stats['peak_router_requests'], 2)

        self.assertEqual(stats['router_requests_in_flight'], 0)

    def test_wait_collection_keeps_router_future_completed_between_polls(self):
        future = Future()
        future.set_result({'action': 'new'})
        pipeline = Pipeline.__new__(Pipeline)
        pipeline.review_queue = SimpleNamespace(waiting=lambda: [])
        pipeline.dual_reviews = SimpleNamespace(waiting=lambda: [])
        pipeline.active_intake = None
        pipeline.router_jobs = [(None, None, SimpleNamespace(future=future))]
        pipeline.intake_jobs = []
        pipeline.delivery = None

        self.assertEqual(pipeline._waiting_futures(), [future])
