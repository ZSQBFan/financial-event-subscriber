"""Validate the portable Message Tree replay fixture package."""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


SPLITS = ("development", "holdout")
EVENT_TYPES = {
    "advance_clock",
    "inject_external_message",
    "inject_tool_result",
    "run_due_tasks",
    "restart",
}
EXPECTED_GOLD_KEYS = {"scenario_id", "subscription_status", "edges", "tasks", "deliveries"}


def _jsonl(path: Path) -> list[dict]:
    if not path.exists():
        raise ValueError(f"missing fixture file: {path}")
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def _instant(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp lacks UTC offset: {value}")
    return parsed.astimezone(timezone.utc)


def _has_forbidden_calendar_key(value: object) -> bool:
    if isinstance(value, dict):
        return any(
            key in {"calendar_event_id", "account_id", "account_ids"}
            or _has_forbidden_calendar_key(nested)
            for key, nested in value.items()
        )
    if isinstance(value, list):
        return any(_has_forbidden_calendar_key(item) for item in value)
    return False


def validate_package(root: str | Path) -> dict:
    """Validate schemas, provenance, test-only decisions, and replay split isolation."""
    root = Path(root)
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("schema_version") != 1:
        raise ValueError("unsupported fixture manifest schema_version")

    scenario_ids: set[str] = set()
    all_ids_by_split: dict[str, set[str]] = {}
    scenario_counts: Counter[str] = Counter()
    message_counts: Counter[str] = Counter()
    result_counts: Counter[str] = Counter()
    class_counts: Counter[str] = Counter()

    for split in SPLITS:
        directory = root / split
        messages = _jsonl(directory / "messages.jsonl")
        scenarios = json.loads((directory / "scenarios.json").read_text(encoding="utf-8"))
        results = _jsonl(directory / "task_results.jsonl")
        expected = _jsonl(directory / "expected.jsonl")
        provenance = _jsonl(directory / "provenance.jsonl")
        stubs = _jsonl(directory / "processor_stubs.jsonl")

        input_ids = {message.get("id") for message in messages}
        if len(input_ids) != len(messages) or None in input_ids:
            raise ValueError(f"{split}: message IDs must be present and unique")
        for message in messages:
            for field in ("title", "body", "urls", "origin", "source_name", "etype", "entities", "t_event", "t_ingest"):
                if field not in message:
                    raise ValueError(f"{split}: message {message['id']} is missing {field}")
            message_counts[split] += 1

        result_ids = {row.get("task_result_id") for row in results}
        if len(result_ids) != len(results) or None in result_ids:
            raise ValueError(f"{split}: task_result_id values must be present and unique")
        result_counts[split] = len(results)
        returned_messages = [message for result in results for message in result.get("messages", [])]
        returned_ids = {message.get("id") for message in returned_messages}
        if len(returned_ids) != len(returned_messages) or None in returned_ids:
            raise ValueError(f"{split}: returned message IDs must be present and unique")
        for result in results:
            if not {"task_id", "attempt_id", "messages", "complete", "error", "error_type"}.issubset(result):
                raise ValueError(f"{split}: incomplete task result {result.get('task_result_id')}")
            if not result["attempt_id"].startswith(result["task_id"] + ":attempt:"):
                raise ValueError(f"{split}: task attempt ID does not match task ID")
            for message in result["messages"]:
                if not message.get("id"):
                    raise ValueError(f"{split}: task-returned message needs an ID")

        scenario_counts[split] = len(scenarios)
        expected_by_id = {row.get("scenario_id"): row for row in expected}
        if len(expected_by_id) != len(expected) or set(expected_by_id) != {row.get("scenario_id") for row in scenarios}:
            raise ValueError(f"{split}: gold rows must match scenario IDs exactly")
        for gold in expected:
            if set(gold) != EXPECTED_GOLD_KEYS:
                raise ValueError(f"{split}: gold rows must contain only scenario_id and the four exact assertion arrays")
            if any(not isinstance(gold[key], list) for key in ("subscription_status", "edges", "tasks", "deliveries")):
                raise ValueError(f"{split}: gold assertion values must be arrays")

        for scenario in scenarios:
            scenario_id = scenario["scenario_id"]
            if scenario_id in scenario_ids:
                raise ValueError(f"duplicate scenario ID: {scenario_id}")
            scenario_ids.add(scenario_id)
            if scenario.get("split") != split:
                raise ValueError(f"{scenario_id}: split label mismatch")
            if "expectation" in scenario or "gold" in scenario:
                raise ValueError(f"{scenario_id}: gold data must remain outside scenario directives")
            if not set(scenario.get("message_ids", [])).issubset(input_ids):
                raise ValueError(f"{scenario_id}: references a message outside its split")
            initial = _instant(scenario["initial_now"])
            previous_at = initial
            for event in scenario.get("events", []):
                if event.get("type") not in EVENT_TYPES:
                    raise ValueError(f"{scenario_id}: unknown event type {event.get('type')}")
                event_at = _instant(event["at"]) if event.get("at") else previous_at
                if event_at < previous_at:
                    raise ValueError(f"{scenario_id}: events are not chronological")
                previous_at = event_at
                if event["type"] == "inject_external_message":
                    message_id = event.get("message_id")
                    if message_id not in input_ids:
                        raise ValueError(f"{scenario_id}: external message is missing from messages.jsonl")
                    if _instant(next(row for row in messages if row["id"] == message_id)["t_ingest"]) > event_at:
                        raise ValueError(f"{scenario_id}: message injected before intake time")
                if event["type"] == "inject_tool_result" and event.get("task_result_id") not in result_ids:
                    raise ValueError(f"{scenario_id}: task result is missing from task_results.jsonl")

        all_ids = input_ids | returned_ids
        stub_ids = [row.get("message_id") for row in stubs]
        if len(stub_ids) != len(set(stub_ids)) or set(stub_ids) != all_ids:
            raise ValueError(f"{split}: processor stubs must contain one row per input and task-returned message")
        for row in stubs:
            if row.get("mode") != "fixture_stub_not_model_result":
                raise ValueError(f"{split}: processor stub mode marker is missing")
            decision = row.get("decision", {})
            if decision.get("schema_version") != 1 or not isinstance(decision.get("matches"), list) or not isinstance(decision.get("subscriptions"), list):
                raise ValueError(f"{split}: invalid scripted processor decision for {row.get('message_id')}")

        provenance_by_id = {row.get("message_id"): row for row in provenance}
        if len(provenance_by_id) != len(provenance) or set(provenance_by_id) != all_ids:
            raise ValueError(f"{split}: provenance must cover input and returned messages exactly")
        for message_id, row in provenance_by_id.items():
            classification = row.get("classification")
            if classification not in {"real", "derived_synthetic", "engineering_synthetic"}:
                raise ValueError(f"{split}: invalid classification for {message_id}")
            class_counts[classification] += 1
            if classification == "real" and not row.get("source", {}).get("member"):
                raise ValueError(f"{message_id}: real source record lacks an archive member")
            if classification == "derived_synthetic" and row.get("source", {}).get("event_index") is None:
                raise ValueError(f"{message_id}: derived record lacks source event index")
            if _has_forbidden_calendar_key(row):
                raise ValueError(f"{message_id}: forbidden calendar identifiers appear in provenance")

        all_ids_by_split[split] = all_ids

    if all_ids_by_split["development"] & all_ids_by_split["holdout"]:
        raise ValueError("message IDs must be isolated between development and holdout")

    counts = manifest.get("counts", {})
    if counts.get("scenarios") != sum(scenario_counts.values()):
        raise ValueError("manifest scenario count does not match package")
    if counts.get("task_result_records") != sum(result_counts.values()):
        raise ValueError("manifest task result count does not match package")
    if manifest.get("classification_counts") != dict(class_counts):
        raise ValueError("manifest classification counts do not match package")

    archives = manifest["source_archives"]
    return {
        "scenario_count": sum(scenario_counts.values()),
        "message_count": sum(len(ids) for ids in all_ids_by_split.values()),
        "real_message_count": class_counts["real"],
        "derived_synthetic_message_count": class_counts["derived_synthetic"],
        "engineering_synthetic_message_count": class_counts["engineering_synthetic"],
        "source_archive_file_counts": {
            "news": archives["news"]["file_entries"],
            "calendar": archives["calendar"]["file_entries"],
        },
        "news_item_count": archives["news"]["actual_item_count"],
        "news_declared_item_count": archives["news"]["declared_item_count_sum"],
        "task_result_counts": dict(result_counts),
        "classification_counts": dict(class_counts),
    }
