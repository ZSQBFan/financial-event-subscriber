"""Global dual model cap resolves explicit configuration before defaults."""
import os
import unittest
from unittest.mock import patch

from demo_superagent1.config import dual_model_concurrency, dual_queue_windows


class DualModelConcurrencyConfigTests(unittest.TestCase):
    def test_resolved_pipeline_fallback_skips_invalid_review_environment(self):
        with patch.dict(os.environ, {'LLM_REVIEW_CONCURRENCY': 'invalid'}, clear=True):
            self.assertEqual(dual_model_concurrency(fallback=1), 1)

    def test_dual_environment_overrides_resolved_pipeline_fallback(self):
        env = {'LLM_DUAL_MODEL_CONCURRENCY': '3', 'LLM_REVIEW_CONCURRENCY': 'invalid'}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(dual_model_concurrency(fallback=1), 3)

    def test_explicit_value_overrides_dual_and_review_environments(self):
        env = {'LLM_DUAL_MODEL_CONCURRENCY': 'invalid', 'LLM_REVIEW_CONCURRENCY': 'invalid'}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(dual_model_concurrency(2), 2)

    def test_review_concurrency_is_used_only_without_explicit_or_dual_setting(self):
        with patch.dict(os.environ, {'LLM_REVIEW_CONCURRENCY': '3'}, clear=True):
            self.assertEqual(dual_model_concurrency(), 3)

    def test_explicit_queue_windows_skip_invalid_review_environment(self):
        with patch.dict(os.environ, {'LLM_REVIEW_CONCURRENCY': 'invalid'}, clear=True):
            self.assertEqual(dual_queue_windows(aw=1, cw_router=2, cw_worker=3), {
                'AW_QUEUE': 1,
                'CW_ROUTER_QUEUE': 2,
                'CW_WORKER_QUEUE': 3,
            })

    def test_pipeline_window_fallbacks_skip_review_default_and_keep_env_priority(self):
        env = {'LLM_REVIEW_CONCURRENCY': 'invalid', 'LLM_AW_WINDOW': '4'}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(dual_queue_windows(aw_fallback=1, cw_router_fallback=2,
                                                cw_worker_fallback=3), {
                'AW_QUEUE': 4,
                'CW_ROUTER_QUEUE': 2,
                'CW_WORKER_QUEUE': 3,
            })


if __name__ == '__main__':
    unittest.main()
