"""Tests for business-independent model route resolution."""
from __future__ import annotations

import unittest

from fes_shared.llm.routing import RouteSettings, max_output_tokens_flag, resolve_route


class RouteResolutionTests(unittest.TestCase):
    def test_stage_cli_then_stage_env_then_global_cli_then_global_env(self):
        route = resolve_route(
            "router",
            explicit={"model": "global-cli", "api": "openai-chat"},
            stage_overrides={"model": "stage-cli"},
            env={
                "LLM_ROUTER_MODEL": "stage-env",
                "LLM_MODEL": "global-env",
                "LLM_ROUTER_REASONING_EFFORT": "high",
                "LLM_REASONING_EFFORT": "low",
            },
        )

        self.assertEqual(route.model, "stage-cli")
        self.assertEqual(route.api, "openai-chat")
        self.assertEqual(route.reasoning_effort, "high")

    def test_message_tree_prefix_uses_dedicated_values_before_global_defaults(self):
        route = resolve_route(
            "message_tree",
            env_prefix="LLM_MESSAGE_TREE",
            explicit={"model": "global-cli", "api": "openai-chat"},
            env={
                "LLM_MESSAGE_TREE_MODEL": "tree-env",
                "LLM_MESSAGE_TREE_API": "openai-responses",
                "LLM_MODEL": "sa1-env",
                "LLM_API": "anthropic-messages",
                "LLM_API_KEY": "global-key",
                "LLM_TAGGER_API_KEY": "tagger-key",
                "LLM_MESSAGE_TREE_API_KEY": "tree-key",
            },
        )

        self.assertEqual(route.model, "tree-env")
        self.assertEqual(route.api, "openai-responses")
        self.assertEqual(route.api_key, "tree-key")

    def test_message_tree_falls_back_to_global_defaults_without_stage_credentials(self):
        route = resolve_route(
            "message_tree",
            env_prefix="LLM_MESSAGE_TREE",
            env={"LLM_MODEL": "global", "LLM_API_KEY": "global-key", "LLM_TAGGER_API_KEY": "wrong-key"},
        )

        self.assertEqual(route.model, "global")
        self.assertEqual(route.api_key, "global-key")

    def test_empty_stage_key_falls_back_to_global_key(self):
        route = resolve_route("tagger", env={"LLM_TAGGER_API_KEY": "", "LLM_API_KEY": "global-key"})
        self.assertEqual(route.api_key, "global-key")

    def test_timeout_must_be_positive_and_finite(self):
        with self.assertRaises(ValueError):
            resolve_route(env={"LLM_TIMEOUT": "inf"})
        with self.assertRaises(ValueError):
            resolve_route(env={"LLM_TIMEOUT": "0"})

    def test_retry_attempts_include_the_first_request(self):
        self.assertEqual(resolve_route(env={"LLM_MAX_TRANSPORT_ATTEMPTS": "1"}).retry_attempts, 1)
        with self.assertRaises(ValueError):
            resolve_route(env={"LLM_MAX_TRANSPORT_ATTEMPTS": "0"})
        with self.assertRaises(ValueError):
            resolve_route(env={"LLM_MAX_TRANSPORT_ATTEMPTS": "1.5"})

    def test_max_output_tokens_rejects_fractional_values(self):
        with self.assertRaises(ValueError):
            resolve_route(env={"LLM_MAX_OUTPUT_TOKENS": "12.5"})

    def test_repr_redacts_api_key(self):
        text = repr(resolve_route(env={"LLM_API_KEY": "secret-key"}))
        self.assertNotIn("secret-key", text)
        self.assertIn("[REDACTED]", text)

    def test_dedicated_prefix_uses_generic_max_output_flag(self):
        self.assertEqual(max_output_tokens_flag("message_tree", env_prefix="LLM_MESSAGE_TREE"),
                         "--max-output-tokens")
        self.assertEqual(max_output_tokens_flag("router"), "--router-max-output-tokens")
        self.assertEqual(max_output_tokens_flag(), "--max-output-tokens")

    def test_route_settings_are_immutable_and_exportable(self):
        route = RouteSettings(model="fixture", api="openai-chat", retry_attempts=4)
        self.assertEqual(route.as_dict()["model"], "fixture")
        with self.assertRaises(AttributeError):
            route.model = "changed"

if __name__ == "__main__":
    unittest.main()
