import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from message_tree.model import LLMProcessor, ProcessingError, validate_decision
from message_tree.contracts import validate_decision as validate_v1_decision


class QueueAdapter:
    mode = "live"

    def __init__(self, payloads):
        self.payloads = list(payloads)
        self.calls = []

    def request(self, system, context, **kwargs):
        call = [system, context, kwargs]
        self.calls.append(call)
        response = self.payloads.pop(0)
        if isinstance(response, SimpleNamespace):
            result = response
        else:
            result = SimpleNamespace(payload=response, error=None, raw={"payload": response}, requests=[])
        call.append(result)
        return result


class ModelHTTPFixture(BaseHTTPRequestHandler):
    requests = []
    fail_remaining = 0
    response_text = ""
    response_texts = []

    def log_message(self, format_string, *args):
        pass

    def do_POST(self):
        length = int(self.headers["Content-Length"])
        body = json.loads(self.rfile.read(length))
        type(self).requests.append({"path": self.path, "headers": {key.lower(): value for key, value in self.headers.items()}, "body": body})
        if type(self).fail_remaining:
            type(self).fail_remaining -= 1
            encoded = b"temporary upstream failure"
            self.send_response(503)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)
            return

        response_text = type(self).response_texts.pop(0) if type(self).response_texts else type(self).response_text
        if self.path.endswith("/chat/completions"):
            response = {"choices": [{"message": {"content": response_text}}]}
        elif self.path.endswith("/responses"):
            response = {"status": "completed", "output": [{"type": "message", "content": [
                {"type": "output_text", "text": response_text},
            ]}]}
        else:
            response = {"stop_reason": "end_turn", "content": [
                {"type": "text", "text": response_text},
            ]}
        encoded = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


class LocalModelServer:
    def __enter__(self):
        ModelHTTPFixture.requests = []
        ModelHTTPFixture.fail_remaining = 0
        ModelHTTPFixture.response_texts = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), ModelHTTPFixture)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_port}/gateway/v1"
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class LLMProcessorTests(unittest.TestCase):
    def test_discovery_uses_only_source_and_business_time(self):
        candidate = {
            "target_description": "获取年度报告",
            "scheduled_at": "2027-03-15T09:00:00+08:00",
            "evidence": {"quote": "将于2027年3月15日发布年度报告。"},
        }
        adapter = QueueAdapter([{"schema_version": 1, "matches": [], "subscriptions": [candidate]}])
        processor = LLMProcessor(adapter=adapter)
        message = {"id": "m-discovery", "title": "公告", "body": "将于2027年3月15日发布年度报告。"}
        traces = []

        result = processor.discover(message, "2026-12-14T18:00:00+08:00", trace_sink=traces.append)

        self.assertEqual(result, [candidate])
        self.assertEqual(adapter.calls[0][1], {
            "message": message,
            "now": "2026-12-14T18:00:00+08:00",
        })
        self.assertNotIn("active_subscriptions", adapter.calls[0][1])
        self.assertEqual(traces[0]["stage"], "discovery")

    def test_matching_receives_discovery_candidates_and_returns_absorption_context(self):
        candidate = {
            "target_description": "AMD 第四季度财报",
            "scheduled_at": "2027-02-05T09:00:00+08:00",
            "evidence": {"quote": "财报将于2月5日发布"},
        }
        independent = {
            "target_description": "AMD 第四季度业绩电话会",
            "scheduled_at": "2027-02-06T09:00:00+08:00",
            "evidence": {"quote": "2月6日举行电话会"},
        }
        active = [{"subscription_id": "S123", "status": "pending",
                   "target_description": "AMD 第四季度财报", "scheduled_at": "2027-02-01T09:00:00+08:00"}]
        message = {"id": "m-match", "body": "AMD 财报将于2月5日发布，2月6日举行电话会"}
        model_decision = {"schema_version": 1, "matches": [{
            "subscription_id": "S123", "action": "delayed",
            "scheduled_at": "2027-02-05T09:00:00+08:00",
            "evidence": {"quote": "财报将于2月5日发布"},
        }], "absorbed_candidates": [{"candidate_id": "D1", "subscription_id": "S123"}]}
        decision = {"schema_version": 1, "matches": model_decision["matches"],
                    "subscriptions": [independent]}
        adapter = QueueAdapter([model_decision])
        processor = LLMProcessor(adapter=adapter)
        traces = []

        result, context = processor.match(message, active, "2026-12-14T18:00:00+08:00",
                                          [candidate, independent], trace_sink=traces.append)

        self.assertEqual(result, decision)
        self.assertIsNotNone(context)
        self.assertEqual(adapter.calls[0][1], {
            "message": message,
            "active_subscriptions": active,
            "now": "2026-12-14T18:00:00+08:00",
            "candidates": [{**candidate, "candidate_id": "D1"}, {**independent, "candidate_id": "D2"}],
        })
        self.assertNotIn("candidate_id", candidate)
        self.assertNotIn("candidate_id", independent)
        self.assertEqual(traces[0]["stage"], "matching")

    def test_five_match_actions_accept_schedules_only_for_advanced_and_delayed(self):
        message = {"body": "The report date was confirmed."}
        cases = [("fulfilled", False), ("cancelled", False), ("advanced", False),
                 ("advanced", True), ("delayed", False), ("delayed", True), ("unchanged", False)]
        active = [{"subscription_id": f"S{i}", "status": "pending"} for i in range(len(cases))]
        matches = []
        for index, (action, with_schedule) in enumerate(cases):
            match = {"subscription_id": f"S{index}", "action": action,
                     "evidence": {"quote": "report date was confirmed"}}
            if with_schedule:
                match["scheduled_at"] = "2027-03-15T09:00:00+08:00"
            matches.append(match)
        decision = {"schema_version": 1, "matches": matches, "subscriptions": []}

        now = "2026-12-14T18:00:00+08:00"
        self.assertEqual(validate_decision(decision, message, active, now), [])
        self.assertEqual(validate_v1_decision(message, active, decision, now), decision)
        for action in ("fulfilled", "cancelled", "unchanged", "rescheduled"):
            with self.subTest(action=action):
                invalid = {**decision, "matches": [{**matches[3], "action": action}]}
                issues = validate_decision(invalid, message, active, now)
                expected = "invalid_action" if action == "rescheduled" else "schedule_not_allowed"
                self.assertIn(expected, [issue["category"] for issue in issues])
                with self.assertRaises(ValueError):
                    validate_v1_decision(message, active, invalid, now)

    def test_analyze_returns_valid_decision_with_only_current_inputs(self):
        body = "本公告宣布，将于2027年3月15日发布年度报告。"
        quote = body[body.index("将于"):]
        payload = {
            "schema_version": 1,
            "matches": [],
            "subscriptions": [{
                "target_description": "获取年度报告",
                "scheduled_at": "2027-03-15T09:00:00+08:00",
                "evidence": {"quote": quote},
            }],
        }
        adapter = QueueAdapter([payload, {"schema_version": 1, "matches": [], "absorbed_candidates": []}])
        processor = LLMProcessor(adapter=adapter)
        message = {"id": "m-1", "title": "公告", "body": body}
        active = [{"subscription_id": "s-1", "status": "pending", "target_description": "获取报告"}]

        traces = []
        decision = processor.analyze(message, active, "2026-12-14T18:00:00+08:00", trace_sink=traces.append)

        self.assertEqual(decision, payload)
        source = {"message": message, "now": "2026-12-14T18:00:00+08:00"}
        self.assertEqual(adapter.calls[0][1], source)
        self.assertEqual(adapter.calls[1][1], {**source, "active_subscriptions": active,
            "candidates": [{**payload["subscriptions"][0], "candidate_id": "D1"}]})
        self.assertEqual([call[2]["stage"] for call in adapter.calls], ["discovery", "matching"])
        self.assertEqual([trace["stage"] for trace in traces], ["discovery", "matching"])
        self.assertIsNone(adapter.calls[1][2].get("previous_result"))

    def test_unknown_subscription_is_repaired_and_trace_preserves_first_response(self):
        body = "公司将于2027年3月15日发布年度报告。"
        start = body.index("将于")
        evidence = {"quote": body[start:]}
        invalid = {
            "schema_version": 1,
            "matches": [{"subscription_id": "invented", "action": "fulfilled", "evidence": evidence}],
            "absorbed_candidates": [],
        }
        repaired = {"schema_version": 1, "matches": [], "absorbed_candidates": []}
        adapter = QueueAdapter([invalid, repaired])
        traces = []
        processor = LLMProcessor(adapter=adapter)
        message = {"id": "m-2", "body": body}
        active = [{"subscription_id": "s-1", "status": "pending"}]

        result, _ = processor.match(message, active, "2026-12-14T18:00:00+08:00", [], trace_sink=traces.append)

        self.assertEqual(result, {"schema_version": 1, "matches": [], "subscriptions": []})
        self.assertEqual(len(adapter.calls), 2)
        repair_context = adapter.calls[1][1]
        self.assertEqual(repair_context["validation_errors"][0]["path"], "/matches/0/subscription_id")
        self.assertEqual(repair_context["validation_errors"][0]["category"], "unknown_subscription")
        self.assertEqual(repair_context["allowed_remove_paths"], ["/matches/0"])
        self.assertIs(adapter.calls[1][2]["previous_result"], adapter.calls[0][3])
        self.assertEqual(traces[0]["attempts"][0]["response"], {"payload": invalid})
        self.assertEqual(traces[0]["attempts"][1]["attempt"], 1)
        self.assertEqual(traces[0]["attempts"][1]["mode"], "field_patch")

    def test_second_repair_uses_immediately_previous_response(self):
        message = {"title": "公告", "body": "公告将于2027年3月15日发布。"}
        evidence = {"quote": "将于2027年3月15日"}
        first = {"schema_version": 1, "matches": [{"subscription_id": [], "action": [],
                "evidence": evidence}], "absorbed_candidates": []}
        second = {"schema_version": 1, "matches": [{"subscription_id": "ghost", "action": "fulfilled",
                 "evidence": evidence}], "absorbed_candidates": []}
        fixed = {"schema_version": 1, "matches": [], "absorbed_candidates": []}
        adapter = QueueAdapter([first, second, fixed])
        processor = LLMProcessor(adapter=adapter)

        result, _ = processor.match(message, [{"subscription_id": "s1", "status": "pending"}],
                                    "2026-12-14T18:00:00+08:00", [])

        self.assertEqual(result, {"schema_version": 1, "matches": [], "subscriptions": []})
        self.assertIs(adapter.calls[1][2]["previous_result"], adapter.calls[0][3])
        self.assertIs(adapter.calls[2][2]["previous_result"], adapter.calls[1][3])
        self.assertEqual([call[2]["stage"] for call in adapter.calls], ["matching"] * 3)
        self.assertIn("absorbed_candidates", adapter.calls[1][0])
        self.assertTrue(adapter.calls[1][1]["repair_instructions"].strip())

    def test_invalid_json_is_repaired_and_raw_response_is_traced(self):
        raw = {"text": "{invalid json"}
        malformed = SimpleNamespace(payload=None, error="invalid model JSON: parse error", raw=raw, requests=[])
        fixed = {"schema_version": 1, "matches": [], "subscriptions": []}
        traces = []
        processor = LLMProcessor(adapter=QueueAdapter([malformed, fixed]))

        result = processor.analyze({"body": "无相关安排。"}, [], "2026-12-14T18:00:00+08:00",
                                   trace_sink=traces.append)

        self.assertEqual(result, fixed)
        self.assertEqual(traces[0]["attempts"][0]["response"], raw)
        self.assertEqual(traces[0]["attempts"][0]["validation_errors"][0]["category"], "json_syntax")

    def test_repair_exhaustion_preserves_error_lineage(self):
        invalid = {"schema_version": 1, "matches": [{"subscription_id": "ghost", "action": "fulfilled",
                   "evidence": {"quote": "消息"}}], "absorbed_candidates": []}
        traces = []
        processor = LLMProcessor(adapter=QueueAdapter([invalid]), repair_attempts=0)

        with self.assertRaises(ProcessingError) as raised:
            processor.match({"body": "消息"}, [{"subscription_id": "s1", "status": "pending"}],
                            "2026-12-14T18:00:00+08:00", [], trace_sink=traces.append)

        self.assertEqual(raised.exception.error_type, "DecisionValidationError")
        self.assertEqual(len(raised.exception.lineage), 1)
        self.assertEqual(traces[0]["final_validation_errors"][0]["category"], "unknown_subscription")

    def test_validation_uses_optional_title_field_with_unicode_text(self):
        title = "📣新公告：年度报告发布"
        quote = "年度报告"
        decision = {"schema_version": 1, "matches": [{"subscription_id": "s1", "action": "fulfilled",
                    "evidence": {"quote": quote, "field": "title"}}],
                    "subscriptions": []}

        issues = validate_decision(decision, {"title": title, "body": "正文"},
                                   [{"subscription_id": "s1", "status": "pending"}],
                                   "2026-12-14T18:00:00+08:00")

        self.assertEqual(issues, [])

    def test_wrong_types_and_bad_schedules_become_repair_issues(self):
        message = {"title": "标题", "body": "正文证据"}
        invalid = {"schema_version": 1, "matches": [{"subscription_id": {}, "action": [],
                   "scheduled_at": "2026-12-14T18:00:00+08:00",
                   "evidence": {"quote": "错引", "field": "body"}}],
                   "subscriptions": [{"target_description": "材料", "scheduled_at": "2026-12-14T18:00:00+08:00",
                                      "evidence": {"quote": "正文"}}]}

        issues = validate_decision(invalid, message, [{"subscription_id": "s1", "status": []}],
                                   "2026-12-14T18:00:00+08:00")
        categories = [issue["category"] for issue in issues]

        self.assertIn("wrong_type", categories)
        self.assertIn("invalid_action", categories)
        self.assertIn("evidence_mismatch", categories)
        self.assertIn("schedule_not_allowed", categories)
        self.assertIn("not_future", categories)

    def test_missing_evidence_and_obsolete_offsets_are_rejected(self):
        decision = {"schema_version": 1, "matches": [
            {"subscription_id": "s1", "action": "fulfilled"},
            {"subscription_id": "s2", "action": "fulfilled",
             "evidence": {"quote": "消息", "start": True, "end": 2}},
        ], "subscriptions": []}

        issues = validate_decision(decision, {"body": "消息"}, [
            {"subscription_id": "s1", "status": "pending"},
            {"subscription_id": "s2", "status": "pending"},
        ], "2026-12-14T18:00:00+08:00")

        self.assertIn("missing_field", [issue["category"] for issue in issues])
        self.assertTrue(any(issue["path"] == "/matches/1/evidence/start" and
                            issue["category"] == "unknown_field" for issue in issues))

    def test_window_may_overlap_now_when_its_end_is_future(self):
        decision = {"schema_version": 1, "matches": [], "subscriptions": [{
            "target_description": "获取会议记录",
            "window_start": "2026-12-14T17:00:00+08:00",
            "window_end": "2026-12-14T19:00:00+08:00",
            "evidence": {"quote": "会后发布会议记录"},
        }]}

        issues = validate_decision(decision, {"body": "会后发布会议记录"}, [],
                                   "2026-12-14T18:00:00+08:00")

        self.assertEqual(issues, [])

    def test_model_adapter_sends_three_protocols_headers_and_explicit_token_limit(self):
        decision = {"schema_version": 1, "matches": [], "subscriptions": []}
        protocols = {
            "openai-chat": ("/chat/completions", "Authorization", "Bearer fixture-key", "max_tokens"),
            "openai-responses": ("/responses", "Authorization", "Bearer fixture-key", "max_output_tokens"),
            "anthropic-messages": ("/messages", "x-api-key", "fixture-key", "max_tokens"),
        }
        with LocalModelServer() as server, patch.dict(os.environ, {
            "LLM_API_KEY": "fixture-key",
            "LLM_TAGGER_MODEL": "wrong-stage-model",
            "LLM_TAGGER_API": "openai-chat",
            "LLM_TAGGER_REASONING_EFFORT": "high",
            "LLM_TAGGER_MAX_OUTPUT_TOKENS": "7",
            "LLM_TAGGER_CHAT_OUTPUT_TOKEN_FIELD": "max_completion_tokens",
        }):
            ModelHTTPFixture.response_text = json.dumps(decision)
            for api, (endpoint, auth_header, auth_value, token_field) in protocols.items():
                with self.subTest(api=api):
                    processor = LLMProcessor(
                        model="fixture-model", base_url=server.base_url, api=api,
                        reasoning_effort="minimal", max_output_tokens=321,
                        chat_output_token_field="max_tokens",
                    )
                    result = processor.analyze({"body": "测试消息"}, [], "2026-12-14T18:00:00+08:00")
                    request = ModelHTTPFixture.requests[-1]

                    self.assertEqual(result, decision)
                    self.assertTrue(request["path"].endswith(endpoint))
                    self.assertEqual(request["headers"][auth_header.lower()], auth_value)
                    self.assertEqual(request["body"][token_field], 321)
                    self.assertEqual(request["body"]["model"], "fixture-model")

                    if api == "anthropic-messages":
                        self.assertEqual(request["headers"]["anthropic-version"], "2023-06-01")
                        self.assertEqual(request["body"]["output_config"]["effort"], "minimal")
                    else:
                        self.assertEqual(request["body"]["reasoning_effort"] if api == "openai-chat"
                                         else request["body"]["reasoning"]["effort"], "minimal")

    def test_model_adapter_retries_real_http_transport_failure(self):
        decision = {"schema_version": 1, "matches": [], "subscriptions": []}
        with LocalModelServer() as server, patch.dict(os.environ, {"LLM_API_KEY": "fixture-key"}):
            ModelHTTPFixture.response_text = json.dumps(decision)
            ModelHTTPFixture.fail_remaining = 1
            processor = LLMProcessor(model="fixture-model", base_url=server.base_url,
                                     api="openai-chat", max_output_tokens=64)
            traces = []

            result = processor.analyze({"body": "测试消息"}, [], "2026-12-14T18:00:00+08:00",
                                       trace_sink=traces.append)

            self.assertEqual(result, decision)
            self.assertEqual(len(ModelHTTPFixture.requests), 2)
            self.assertEqual(len(traces[0]["attempts"][0]["request_trace"]), 2)
            self.assertTrue(traces[0]["attempts"][0]["request_trace"][0]["retryable"])

    def test_real_http_model_repairs_quote_with_previous_result(self):
        body = "年度报告将发布"
        draft = {"schema_version": 1, "matches": [], "subscriptions": [{
            "target_description": "获取年度报告",
            "scheduled_at": "2027-03-15T09:00:00+08:00",
            "evidence": {"quote": "错误报告"},
        }]}
        fixed = {"schema_version": 1, "matches": [], "subscriptions": [{
            "target_description": "获取年度报告",
            "scheduled_at": "2027-03-15T09:00:00+08:00",
            "evidence": {"quote": "年度报告"},
        }]}
        repair = {"patches": [
            {"path": "/subscriptions/0/evidence/quote", "value": "年度报告"},
        ]}
        with LocalModelServer() as server, patch.dict(os.environ, {"LLM_API_KEY": "fixture-key"}):
            ModelHTTPFixture.response_texts = [json.dumps(draft), json.dumps(repair)]
            processor = LLMProcessor(model="fixture-model", base_url=server.base_url,
                                     api="openai-chat", max_output_tokens=256)
            traces = []

            result = processor.analyze({"body": body}, [], "2026-12-14T18:00:00+08:00",
                                       trace_sink=traces.append)

            self.assertEqual(result, fixed)
            self.assertEqual(len(ModelHTTPFixture.requests), 2)
            revision = ModelHTTPFixture.requests[1]["body"]["messages"]
            self.assertEqual([item["role"] for item in revision], ["system", "user", "assistant", "user"])
            self.assertEqual(traces[0]["attempts"][1]["mode"], "field_patch")
            self.assertEqual(traces[0]["attempts"][1]["repair_input_errors"][0]["category"], "evidence_mismatch")
