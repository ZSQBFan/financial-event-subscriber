#!/usr/bin/env python3
"""Offline fixed-input benchmark for the cumulative SA1 parallelization stages.

The benchmark keeps the production pipeline entry points intact and only replaces
model/tool calls with deterministic local fixtures.  It reports both performance
and business-semantic fingerprints so a faster run cannot hide a semantic drift.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import statistics
import sys
import tempfile
import threading
import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime
from functools import partial
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from demo_superagent1.db import Database
from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.model import ModelAdapter, ModelResult
from demo_superagent1.pipeline import ingest_batch, review_pending
from demo_superagent1.review_batch import ReviewCoordinator
from demo_superagent1.tools import ToolResponse, request_with_retries


SCENARIOS = (
    {"name": "serial", "tool_concurrency": 1, "taggers": 1, "reviewers": 1, "durable": False},
    {"name": "p1", "tool_concurrency": 2, "taggers": 1, "reviewers": 1, "durable": False},
    {"name": "p2", "tool_concurrency": 2, "taggers": 1, "reviewers": 2, "durable": False},
    {"name": "p3", "tool_concurrency": 2, "taggers": 2, "reviewers": 2, "durable": False},
    {"name": "p4", "tool_concurrency": 2, "taggers": 2, "reviewers": 2, "durable": True},
    {"name": "p4_batch_ordered", "tool_concurrency": 2, "taggers": 2, "reviewers": 2,
     "durable": True, "batch_ordered": True},
)


class OfflineModel(ModelAdapter):
    """Deterministic fake model with optional fixed latency instrumentation."""

    def __init__(self, delay_ms: float = 0.0):
        super().__init__("fake")
        self.delay_seconds = max(0.0, delay_ms) / 1000.0

    def _delay(self) -> None:
        # This delay is a performance fixture only. No correctness assertion uses it.
        if self.delay_seconds:
            time.sleep(self.delay_seconds)

    def tag(self, message, index, feedback=None):
        self._delay()
        return super().tag(message, index, feedback)

    def plan_proposal(self, proposal, message, routing):
        self._delay()
        return super().plan_proposal(proposal, message, routing)

    def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
        self._delay()
        return super().review(ticket, evidence, index, feedback, history_lookup)

    def repair_review(self, ticket, evidence, index, original, feedback, *, repair_mode, repair_fields):
        self._delay()
        return super().repair_review(ticket, evidence, index, original, feedback,
                                     repair_mode=repair_mode, repair_fields=repair_fields)

    def supplement_review(self, ticket, evidence, index, decision, previous_research, missing_fields):
        self._delay()
        return super().supplement_review(ticket, evidence, index, decision, previous_research, missing_fields)


class ActiveCalls:
    """Track overlap without making overlap a correctness requirement."""

    def __init__(self):
        self.lock = threading.Lock()
        self.active = 0
        self.maximum = 0

    @contextmanager
    def call(self):
        with self.lock:
            self.active += 1
            self.maximum = max(self.maximum, self.active)
        try:
            yield
        finally:
            with self.lock:
                self.active -= 1


def _json_response(payload: dict) -> io.BytesIO:
    response = io.BytesIO(json.dumps(payload).encode("utf-8"))
    response.headers = {"Content-Type": "application/json"}
    return response


def run_tool_round(concurrency: int, delay_ms: float) -> dict:
    """Run one local ModelAdapter tool round with independent deterministic tools."""
    tool_calls = [
        {"id": "search-1", "function": {"name": "web_search", "arguments": json.dumps({"query": "fixture search"})}},
        {"id": "fetch-1", "function": {"name": "web_fetch", "arguments": json.dumps({"url": "https://fixture.test/page"})}},
    ]
    first = {
        "model": "fixture-model",
        "choices": [{"message": {"content": None, "tool_calls": tool_calls}}],
    }
    final = {
        "model": "fixture-model",
        "choices": [{"message": {"content": '{"ok": true}'}}],
    }
    attempts_by_tool = defaultdict(int)
    attempts_lock = threading.Lock()
    overlap = ActiveCalls()
    started = time.perf_counter()

    def execute_tool(name, arguments, base_url, api_key):
        attempts = []

        def send():
            with overlap.call():
                if delay_ms:
                    time.sleep(delay_ms / 1000.0)
                with attempts_lock:
                    attempts_by_tool[name] += 1
                    number = attempts_by_tool[name]
                if number == 1:
                    raise HTTPError(
                        f"https://fixture.test/{name}", 429, "fixture rate limit", {},
                        io.BytesIO(b'{"error":"fixture 429"}'),
                    )
                payload = ({"results": [{"url": "https://fixture.test/page"}]}
                           if name == "web_search" else {"content": "fixture page"})
                return payload, None, {"fixture_requests": 1}

        data, error, _ = request_with_retries(
            send, attempts,
            lambda exc, detail=None: f"fixture {name} HTTP {exc.code}" if isinstance(exc, HTTPError)
            else f"fixture {name} error: {exc}",
            "fixture-secret",
            tool=name,
            turn=1,
        )
        return ToolResponse(data if isinstance(data, dict) else {"error": error}, attempts)

    responses_seen = [False]

    def response_side_effect(request, **kwargs):
        del request, kwargs
        payload = first if not responses_seen[0] else final
        responses_seen[0] = True
        return _json_response(payload)

    env = {
        "LLM_API": "openai-chat",
        "LLM_BASE_URL": "https://fixture.test/v1",
        "LLM_MODEL": "fixture-model",
        "LLM_API_KEY": "fixture-key",
        "LLM_TOOL_CONCURRENCY": str(concurrency),
    }
    with patch.dict(os.environ, env, clear=False), \
            patch("urllib.request.urlopen", side_effect=response_side_effect), \
            patch("demo_superagent1.tools.execute_tool", side_effect=execute_tool):
        result = ModelAdapter("live").request(
            "Return only JSON.", {}, tools=[
                {"type": "function", "function": {"name": "web_search", "parameters": {}}},
                {"type": "function", "function": {"name": "web_fetch", "parameters": {}}},
            ],
        )
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    tool_entries = result.tool_calls or []
    request_rows = [row for entry in tool_entries for row in entry.get("requests", [])]
    retry_rows = [row for row in request_rows if row.get("attempt", 1) > 1]
    rate_limit_rows = [row for row in request_rows if "429" in str(row.get("error"))]
    return {
        "elapsed_ms": elapsed_ms,
        "payload": result.payload,
        "tool_order": [entry.get("name") for entry in tool_entries],
        "tool_request_count": len(request_rows),
        "retry_count": len(retry_rows),
        "429_count": len(rate_limit_rows),
        "max_active_tools": overlap.maximum,
        "error": result.error,
    }


def load_messages() -> list[dict]:
    path = ROOT / "demo_superagent1" / "testdata" / "messages.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [{"id": row["message_id"], "origin": row["source"], "etype": "event",
             "title": row["title"], "body": row["body"], "published_at": row["published_at"],
             "url": row["url"], "tickers": row["tickers"]} for row in rows]


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return float(values[0])
    return float(statistics.quantiles(values, n=100, method="inclusive")[94])


def _stable_json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _semantic_snapshot(db: Database) -> dict:
    canonical_tags = [tuple(row) for row in db.all(
        "SELECT name,kind,aliases_json,status FROM tags ORDER BY name")]
    tags = [tuple(row) for row in db.all(
        "SELECT message_id,tag_name,source,why,quote FROM message_tags ORDER BY message_id,tag_name")]
    tickets = [tuple(row) for row in db.all(
        "SELECT id,proposed_name,kind,status FROM tickets ORDER BY id")]
    evidence = [tuple(row) for row in db.all(
        "SELECT ticket_id,message_id,proposal_id,quote FROM ticket_evidence ORDER BY ticket_id,message_id,proposal_id")]
    citations = [tuple(row) for row in db.all(
        "SELECT ticket_id,source_url,quote,source_type FROM external_citations ORDER BY ticket_id,id")]
    handoffs = []
    for row in db.all("SELECT message_id,revision,payload_json,status FROM handoffs ORDER BY message_id,revision"):
        payload = json.loads(row["payload_json"])
        for key in ("event_id", "revision", "payload_hash", "result_fingerprint", "supersedes"):
            payload.pop(key, None)
        handoffs.append((row["message_id"], row["revision"], row["status"], payload))
    snapshot = {"canonical_tags": canonical_tags, "tags": tags, "tickets": tickets,
                "evidence": evidence, "citations": citations, "handoffs": handoffs}
    snapshot["fingerprint"] = hashlib.sha256(_stable_json(snapshot).encode()).hexdigest()
    business = {
        "canonical_tags": [(row[0], row[1], row[2], row[3]) for row in canonical_tags],
        "tag_assignments": [(row[0], row[1]) for row in tags],
        "tickets": [(row[1], row[2], row[3]) for row in tickets],
        "handoff_business": [(row[0], row[2], row[3].get("status"),
                              sorted(tag["tag_name"] for tag in row[3].get("tags", [])),
                              sorted(item["proposed_name"] for item in row[3].get("new_tag_proposals", [])))
                             for row in handoffs],
    }
    snapshot["business_fingerprint"] = hashlib.sha256(_stable_json(business).encode()).hexdigest()
    return snapshot


def _deliver_and_replay_handoffs(db: Database, sink: Path, first_delivery_needed: bool,
                               include_replay: bool = True) -> tuple[int, int, int, int]:
    """Count the first delivery and optionally one replay for every ready event."""
    rows = db.all("SELECT payload_json FROM handoffs WHERE status='ready' ORDER BY event_id")
    delivery_attempts = duplicate_receipts = 0
    if first_delivery_needed:
        for row in rows:
            payload = json.loads(row["payload_json"])
            receipt = sqlite_delivery(sink, payload)
            delivery_attempts += 1
            duplicate_receipts += int(receipt.get("duplicate", False))
    if include_replay:
        for row in rows:
            payload = json.loads(row["payload_json"])
            receipt = sqlite_delivery(sink, payload)
            delivery_attempts += 1
            duplicate_receipts += int(receipt.get("duplicate", False))
    unique_events = db.one("SELECT COUNT(DISTINCT event_id) AS n FROM handoffs")["n"]
    total_events = db.one("SELECT COUNT(*) AS n FROM handoffs")["n"]
    return delivery_attempts, duplicate_receipts, total_events - unique_events, len(rows)


def _run_pipeline_scenario(scenario: dict, messages: list[dict], delay_ms: float) -> dict:
    with tempfile.TemporaryDirectory(prefix="sa1-benchmark-") as temp:
        folder = Path(temp)
        source = folder / "source.sqlite"
        sink = folder / "sink.sqlite"
        db = Database(source)
        model = OfflineModel(delay_ms)
        completion_ms: list[float] = []
        original_commit = ReviewCoordinator.commit

        def recording_commit(coordinator, claim, review):
            result = original_commit(coordinator, claim, review)
            if "completion_ms" in result:
                completion_ms.append(float(result["completion_ms"]))
            return result

        started = time.perf_counter()
        batch_results = []
        pipeline_stats = {}
        with patch.object(ReviewCoordinator, "commit", recording_commit):
            if scenario["durable"]:
                for message in messages:
                    enqueue(db, message)
                pipeline_kwargs = {
                    "taggers": scenario["taggers"], "reviewers": scenario["reviewers"],
                    "delivery_limit": 4, "poll_interval": 0.001,
                }
                if scenario.get("batch_ordered"):
                    pipeline_kwargs["batch_ordered"] = True
                pipeline_stats = run_pipeline(
                    db, model, partial(sqlite_delivery, sink), **pipeline_kwargs,
                )
            else:
                batch_results = list(ingest_batch(db, messages, model, concurrency=scenario["taggers"]))
                batch_results = review_pending(db, model, concurrency=scenario["reviewers"])
            if not scenario["durable"]:
                manual_delivery_attempts, manual_duplicate_receipts, _, manual_ready_count = _deliver_and_replay_handoffs(
                    db, sink, first_delivery_needed=True, include_replay=False)
            else:
                manual_delivery_attempts = manual_duplicate_receipts = manual_ready_count = 0
        pipeline_elapsed_ms = (time.perf_counter() - started) * 1000.0

        delivery_attempts_replay, duplicate_receipts_replay, duplicate_handoff_rows, ready_count = _deliver_and_replay_handoffs(
            db, sink, first_delivery_needed=False, include_replay=True)
        normal_delivery_attempts = int(pipeline_stats.get("delivery_attempts", 0))
        normal_delivered = int(pipeline_stats.get("delivered", 0))
        normal_duplicate_receipts = int(pipeline_stats.get("duplicate_receipts", 0))
        manual_first_delivery = manual_ready_count
        snapshot = _semantic_snapshot(db)
        counts = {
            "messages": len(messages),
            "tagged_messages": db.one("SELECT COUNT(*) AS n FROM messages WHERE status='tagged'")["n"],
            "tags": db.one("SELECT COUNT(*) AS n FROM tags WHERE status='active'")["n"],
            "tickets": db.one("SELECT COUNT(*) AS n FROM tickets")["n"],
            "completed_tickets": db.one("SELECT COUNT(*) AS n FROM tickets WHERE status='completed'")["n"],
            "failed_tickets": db.one("SELECT COUNT(*) AS n FROM tickets WHERE status='failed'")["n"],
            "citations": db.one("SELECT COUNT(*) AS n FROM external_citations")["n"],
            "handoffs": db.one("SELECT COUNT(*) AS n FROM handoffs")["n"],
            "ready_handoffs": ready_count,
            "unique_handoff_events": db.one("SELECT COUNT(DISTINCT event_id) AS n FROM handoffs")["n"],
            "delivery_attempts": normal_delivery_attempts + manual_delivery_attempts + delivery_attempts_replay,
            "delivered": normal_delivered + manual_first_delivery,
            "duplicate_receipts": normal_duplicate_receipts + manual_duplicate_receipts + duplicate_receipts_replay,
            "duplicate_handoff_rows": duplicate_handoff_rows,
        }
        conflict_count = sum(int(row.get("conflicts", 0)) for row in batch_results)
        rereview_count = sum(int(row.get("re_reviews", 0)) for row in batch_results)
        if scenario["durable"]:
            conflict_count = int(pipeline_stats.get("review_conflicts", 0))
            rereview_count = int(pipeline_stats.get("re_reviews", 0))
        result = {
            "pipeline_elapsed_ms": pipeline_elapsed_ms,
            "completion_p95_ms": _p95(completion_ms),
            "completion_count": len(completion_ms),
            "conflicts": conflict_count,
            "re_reviews": rereview_count,
            "pipeline_429_count": 0,
            "pipeline_retry_count": 0,
            "pipeline_stats": pipeline_stats,
            "counts": counts,
            "semantic": snapshot,
        }
        db.close()
        return result


def run_once(scenario: dict, messages: list[dict], delay_ms: float) -> dict:
    tool = run_tool_round(scenario["tool_concurrency"], delay_ms)
    pipeline = _run_pipeline_scenario(scenario, messages, delay_ms)
    return {
        "tool_elapsed_ms": tool["elapsed_ms"],
        "pipeline_elapsed_ms": pipeline["pipeline_elapsed_ms"],
        "total_elapsed_ms": tool["elapsed_ms"] + pipeline["pipeline_elapsed_ms"],
        "ticket_completion_p95_ms": pipeline["completion_p95_ms"],
        "conflicts": pipeline["conflicts"],
        "re_reviews": pipeline["re_reviews"],
        "429_count": tool["429_count"] + pipeline["pipeline_429_count"],
        "retry_count": tool["retry_count"] + pipeline["pipeline_retry_count"],
        "delivery_attempts": pipeline["counts"]["delivery_attempts"],
        "delivered": pipeline["counts"]["delivered"],
        "duplicate_receipts": pipeline["counts"]["duplicate_receipts"],
        "duplicate_handoff_rows": pipeline["counts"]["duplicate_handoff_rows"],
        "tool_max_active": tool["max_active_tools"],
        "tool_order": tool["tool_order"],
        "tool_payload": tool["payload"],
        "pipeline_counts": pipeline["counts"],
        "semantic_fingerprint": pipeline["semantic"]["fingerprint"],
        "business_fingerprint": pipeline["semantic"]["business_fingerprint"],
        "tool_error": tool["error"],
    }


def summarize(scenario: dict, runs: list[dict]) -> dict:
    numeric = lambda key: [float(run[key]) for run in runs]
    first = runs[0]
    return {
        "scenario": scenario["name"],
        "repeats": len(runs),
        "total_elapsed_ms": {"runs": numeric("total_elapsed_ms"), "mean": statistics.mean(numeric("total_elapsed_ms")),
                             "p95": _p95(numeric("total_elapsed_ms"))},
        "pipeline_elapsed_ms": {"mean": statistics.mean(numeric("pipeline_elapsed_ms"))},
        "tool_elapsed_ms": {"mean": statistics.mean(numeric("tool_elapsed_ms"))},
        "ticket_completion_p95_ms": {"runs": numeric("ticket_completion_p95_ms"),
                                      "mean": statistics.mean(numeric("ticket_completion_p95_ms"))},
        "conflicts": {"runs": [run["conflicts"] for run in runs], "total": sum(run["conflicts"] for run in runs)},
        "re_reviews": {"runs": [run["re_reviews"] for run in runs], "total": sum(run["re_reviews"] for run in runs)},
        "429_count": {"runs": [run["429_count"] for run in runs], "total": sum(run["429_count"] for run in runs)},
        "retry_count": {"runs": [run["retry_count"] for run in runs], "total": sum(run["retry_count"] for run in runs)},
        "delivery_attempts": {"runs": [run["delivery_attempts"] for run in runs], "total": sum(run["delivery_attempts"] for run in runs)},
        "delivered": {"runs": [run["delivered"] for run in runs], "total": sum(run["delivered"] for run in runs)},
        "duplicate_receipts": {"runs": [run["duplicate_receipts"] for run in runs], "total": sum(run["duplicate_receipts"] for run in runs)},
        "duplicate_handoff_rows": {"runs": [run["duplicate_handoff_rows"] for run in runs], "total": sum(run["duplicate_handoff_rows"] for run in runs)},
        "tool_max_active": {"runs": [run["tool_max_active"] for run in runs]},
        "semantic_fingerprints": sorted({run["semantic_fingerprint"] for run in runs}),
        "business_fingerprints": sorted({run["business_fingerprint"] for run in runs}),
        "tool_semantics": {"payloads": sorted({_stable_json(run["tool_payload"]) for run in runs}),
                           "orders": sorted({tuple(run["tool_order"]) for run in runs}),
                           "errors": sorted({run["tool_error"] for run in runs})},
        "pipeline_counts": first["pipeline_counts"],
    }


def _run_workload(name: str, messages: list[dict], repeats: int, delay_ms: float) -> dict:
    summaries = []
    for scenario in SCENARIOS:
        runs = [run_once(scenario, messages, delay_ms) for _ in range(repeats)]
        summaries.append(summarize(scenario, runs))
    serial_fingerprint = summaries[0]["semantic_fingerprints"][0]
    serial_business = summaries[0]["business_fingerprints"][0]
    for summary in summaries:
        summary["semantic_matches_serial"] = summary["semantic_fingerprints"] == [serial_fingerprint]
        summary["business_matches_serial"] = summary["business_fingerprints"] == [serial_business]
    return {
        "name": name,
        "messages": len(messages),
        "serial_semantic_fingerprint": serial_fingerprint,
        "serial_business_fingerprint": serial_business,
        "scenarios": summaries,
        "strict_serial_equivalence": all(row["business_matches_serial"] for row in summaries),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--delay-ms", type=float, default=1.0,
                        help="fixed local fixture delay per model/tool attempt")
    args = parser.parse_args()
    if args.repeats < 2:
        parser.error("--repeats must be at least 2")
    if args.delay_ms < 0:
        parser.error("--delay-ms must be nonnegative")
    messages = load_messages()
    workloads = {
        "raw_36": messages,
        "strict_disjoint_6": messages[:6],
    }
    results = {name: _run_workload(name, rows, args.repeats, args.delay_ms)
               for name, rows in workloads.items()}
    raw = results["raw_36"]
    strict = results["strict_disjoint_6"]
    required = {"serial", "p1", "p2", "p3", "p4_batch_ordered"}
    raw_required = [row for row in raw["scenarios"] if row["scenario"] in required]
    raw_overlap = next(row for row in raw["scenarios"] if row["scenario"] == "p4")
    output = {
        "benchmark": "SA1 fixed-input cumulative parallelization",
        "generated_at": datetime.now().astimezone().isoformat(),
        "command": "python3 -B scripts/benchmark_parallel.py " +
                   f"--repeats {args.repeats} --delay-ms {args.delay_ms:g}",
        "input": {"path": "demo_superagent1/testdata/messages.jsonl", "messages": len(messages),
                  "sha256": hashlib.sha256((ROOT / "demo_superagent1" / "testdata" / "messages.jsonl").read_bytes()).hexdigest(),
                  "strict_disjoint_definition": "first six cold messages, each with a distinct concept and no repeated concept name"},
        "delay_ms": args.delay_ms,
        "correctness": {
            "raw_required_full_provenance_matches_serial": all(row["semantic_matches_serial"] for row in raw_required),
            "raw_required_business_fingerprint_matches_serial": all(row["business_matches_serial"] for row in raw_required),
            "raw_overlap_p4_full_provenance_drift_observed": not raw_overlap["semantic_matches_serial"],
            "raw_overlap_p4_business_drift_observed": not raw_overlap["business_matches_serial"],
            "strict_disjoint_business_fingerprint_matches_serial": strict["strict_serial_equivalence"],
            "strict_disjoint_full_provenance_matches_serial": all(row["semantic_matches_serial"] for row in strict["scenarios"]),
            "all_tool_payloads_equal": all(len(row["tool_semantics"]["payloads"]) == 1
                                             for workload in results.values() for row in workload["scenarios"]),
            "all_tool_orders_equal": all(len(row["tool_semantics"]["orders"]) == 1
                                           for workload in results.values() for row in workload["scenarios"]),
        },
        "workloads": results,
        "interpretation": {
            "raw_36": "full-provenance drift is reported separately because overlapping tagger/worker phases intentionally expose newly created canonical tags to later messages",
            "strict_disjoint_6": "business and full-provenance equality is the isolated correctness gate",
        },
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
