from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

from .contracts import FetchResult
from .delivery import SA1DeliveryAdapter, deliver_outbox
from .domain import timestamp
from .model import LLMProcessor
from .scheduler import Scheduler
from .service import MessageTreeService
from .store import Store


GOLD_KEYS = {"scenario_id", "subscription_status", "edges", "tasks", "deliveries"}
DIMENSION_KEYS = {
    "subscription_status": ("subscription_id",),
    "edges": ("kind", "source_id", "target_id"),
    "tasks": ("task_id",),
    "deliveries": ("event_id",),
}
DIMENSION_FIELDS = {
    "subscription_status": {"subscription_id", "status"},
    "edges": {"kind", "source_id", "target_id"},
    "tasks": {"task_id", "status", "attempts"},
    "deliveries": {"event_id", "message_id", "status", "attempts", "receipt"},
}
ATTEMPT_FIELDS = {"attempt_id", "status", "complete", "returned_message_ids"}


class ReplayConfigurationError(ValueError):
    pass


class _ScriptedProcessor:
    def __init__(self, decisions: dict[str, dict[str, Any]]):
        self._decisions = decisions

    def analyze(self, message, active_subscriptions, now):
        message_id = message.get("id")
        try:
            return self._decisions[message_id]
        except KeyError:
            raise ReplayConfigurationError(f"missing scripted processor decision for {message_id}") from None


class _ScenarioExecutor:
    def __init__(self, results: dict[str, dict[str, Any]]):
        self._results = results
        self._released: set[str] = set()
        self.consumed: set[str] = set()

    def release(self, task_result_id: str) -> None:
        if task_result_id not in self._results:
            raise ReplayConfigurationError(f"unknown task result {task_result_id}")
        self._released.add(task_result_id)

    def fetch(self, task, attempt_id):
        candidates = [row for result_id, row in self._results.items()
                     if result_id in self._released
                     and row["task_id"] == task["task_id"]
                     and row["attempt_id"] == attempt_id]
        if len(candidates) != 1:
            return FetchResult([], False, f"expected one released result for {task['task_id']} {attempt_id}, found {len(candidates)}",
                               "ReplayFixtureError")
        result = candidates[0]
        self.consumed.add(result["task_result_id"])
        return FetchResult(
            messages=result["messages"],
            complete=result["complete"],
            error=result.get("error"),
            error_type=result.get("error_type"),
            retry_at=result.get("retry_at"),
        )


def _jsonl(path: Path, *, required: bool = True) -> list[dict[str, Any]]:
    if not path.exists():
        if required:
            raise ReplayConfigurationError(f"missing fixture file: {path}")
        return []
    rows = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        value = json.loads(line)
        if not isinstance(value, dict):
            raise ReplayConfigurationError(f"{path}:{number} must contain a JSON object")
        rows.append(value)
    return rows


def _json_file(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ReplayConfigurationError(f"missing fixture file: {path}") from None


def _scenario_directory_name(scenario_id: str) -> str:
    if not isinstance(scenario_id, str) or not scenario_id:
        raise ReplayConfigurationError("scenario_id must be a nonempty string")
    name = re.sub(r"[^A-Za-z0-9._-]+", "_", scenario_id).strip("._")
    if not name:
        raise ReplayConfigurationError(f"scenario_id cannot be used as a directory name: {scenario_id!r}")
    return name


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _row_key(dimension: str, row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in DIMENSION_KEYS[dimension])


def _validate_dimension_keys(scenario_id: str, dimension: str, rows: list[dict[str, Any]]) -> None:
    seen = set()
    seen_attempt_ids = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ReplayConfigurationError(f"{scenario_id}: {dimension} entries must be objects")
        if set(row) != DIMENSION_FIELDS[dimension]:
            raise ReplayConfigurationError(f"{scenario_id}: invalid {dimension} fields for row {_row_key(dimension, row)}")
        key = _row_key(dimension, row)
        if any(not isinstance(value, str) or not value for value in key):
            raise ReplayConfigurationError(
                f"{scenario_id}: {dimension} entry is missing identity fields {DIMENSION_KEYS[dimension]}")
        if key in seen:
            raise ReplayConfigurationError(f"{scenario_id}: duplicate {dimension} gold key {key}")
        seen.add(key)
        if dimension == "tasks":
            attempts = row.get("attempts")
            if not isinstance(attempts, list):
                raise ReplayConfigurationError(f"{scenario_id}: task {key} attempts must be an explicit array")
            attempt_ids = [attempt.get("attempt_id") for attempt in attempts if isinstance(attempt, dict)]
            if (len(attempt_ids) != len(attempts)
                    or any(set(attempt) != ATTEMPT_FIELDS for attempt in attempts)
                    or any(not isinstance(attempt_id, str) or not attempt_id for attempt_id in attempt_ids)
                    or len(set(attempt_ids)) != len(attempt_ids)
                    or seen_attempt_ids.intersection(attempt_ids)):
                raise ReplayConfigurationError(f"{scenario_id}: task {key} has duplicate or invalid attempt_id values")
            task_id = row["task_id"]
            for attempt_id in attempt_ids:
                suffix = attempt_id.removeprefix(f"{task_id}:attempt:")
                if (not attempt_id.startswith(f"{task_id}:attempt:")
                        or not suffix.isascii() or not suffix.isdecimal() or int(suffix) < 1):
                    raise ReplayConfigurationError(f"{scenario_id}: invalid attempt_id {attempt_id!r} for task {task_id}")
                seen_attempt_ids.add(attempt_id)


def _normalize_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    normalized = {"scenario_id": snapshot["scenario_id"]}
    normalized["subscription_status"] = sorted(
        snapshot["subscription_status"], key=lambda row: row["subscription_id"])
    normalized["edges"] = sorted(
        snapshot["edges"], key=lambda row: (row["kind"], row["source_id"], row["target_id"]))
    task_rows = []
    for task in snapshot["tasks"]:
        task_rows.append({
            "task_id": task["task_id"],
            "status": task["status"],
            "attempts": sorted(task["attempts"], key=lambda row: row["attempt_id"]),
        })
    normalized["tasks"] = sorted(task_rows, key=lambda row: row["task_id"])
    normalized["deliveries"] = sorted(snapshot["deliveries"], key=lambda row: row["event_id"])
    return normalized


def _compare_dimension(dimension: str, expected_rows: list[dict[str, Any]], actual_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    expected_map = {_row_key(dimension, row): row for row in expected_rows}
    actual_map = {_row_key(dimension, row): row for row in actual_rows}
    mismatches = []
    for key in sorted(expected_map.keys() - actual_map.keys(), key=repr):
        mismatches.append({"dimension": dimension, "key": key, "expected": expected_map[key], "actual": None})
    for key in sorted(actual_map.keys() - expected_map.keys(), key=repr):
        mismatches.append({"dimension": dimension, "key": key, "expected": None, "actual": actual_map[key]})
    for key in sorted(expected_map.keys() & actual_map.keys(), key=repr):
        expected = expected_map[key]
        actual = actual_map[key]
        if _canonical(expected) != _canonical(actual):
            mismatches.append({"dimension": dimension, "key": key, "expected": expected, "actual": actual})
    return mismatches


def compare_gold(expected: dict[str, Any], actual: dict[str, Any]) -> list[dict[str, Any]]:
    if set(expected) != GOLD_KEYS:
        missing = sorted(GOLD_KEYS - set(expected))
        extra = sorted(set(expected) - GOLD_KEYS)
        raise ReplayConfigurationError(f"{expected.get('scenario_id')}: gold keys mismatch, missing={missing}, extra={extra}")
    if expected["scenario_id"] != actual["scenario_id"]:
        raise ReplayConfigurationError("scenario_id mismatch between gold and actual snapshot")
    for dimension in DIMENSION_KEYS:
        if not isinstance(expected[dimension], list):
            raise ReplayConfigurationError(f"{expected['scenario_id']}: gold {dimension} must be an explicit array")
        _validate_dimension_keys(expected["scenario_id"], dimension, expected[dimension])
    expected = _normalize_snapshot(expected)
    actual = _normalize_snapshot(actual)
    return [mismatch for dimension in DIMENSION_KEYS
            for mismatch in _compare_dimension(dimension, expected[dimension], actual[dimension])]


def snapshot_store(store: Store, scenario_id: str) -> dict[str, Any]:
    subscriptions = store.list_subscriptions()
    edges = store.all("SELECT kind,source_id,target_id FROM edges ORDER BY rowid")
    tasks = []
    for task in store.list_tasks():
        attempts = []
        for attempt in store.list_task_attempts(task["task_id"]):
            attempts.append({
                "attempt_id": attempt["attempt_id"],
                "status": attempt["status"],
                "complete": attempt.get("complete"),
                "returned_message_ids": attempt.get("returned_message_ids", []),
            })
        tasks.append({"task_id": task["task_id"], "status": task["status"], "attempts": attempts})
    deliveries = [store._outbox(row) for row in store.all("SELECT * FROM outbox ORDER BY rowid")]
    return {
        "scenario_id": scenario_id,
        "subscription_status": [
            {"subscription_id": row["subscription_id"], "status": row["status"]}
            for row in subscriptions
        ],
        "edges": edges,
        "tasks": tasks,
        "deliveries": [
            {key: row[key] for key in ("event_id", "message_id", "status", "attempts", "receipt")}
            for row in deliveries
        ],
    }


def _assert_fixture_boundaries(store: Store, source_messages: dict[str, dict[str, Any]], processor_inputs_forbidden: set[str]) -> list[str]:
    errors = []
    for message_id, source in source_messages.items():
        saved = store.get_message(message_id)
        if saved is None:
            errors.append(f"source message missing from database: {message_id}")
        elif saved["raw_payload"] != source:
            errors.append(f"raw payload changed for message {message_id}")
    for row in store.all("SELECT input FROM analysis_runs"):
        payload = json.loads(row["input"])
        leaked = processor_inputs_forbidden & set(payload)
        if leaked:
            errors.append(f"fixture-only fields entered processor input: {sorted(leaked)}")
    return errors


def _validate_gold_rows(rows: list[dict[str, Any]], scenarios: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    gold = {}
    for row in rows:
        if set(row) != GOLD_KEYS:
            missing, extra = sorted(GOLD_KEYS - set(row)), sorted(set(row) - GOLD_KEYS)
            raise ReplayConfigurationError(
                f"{row.get('scenario_id')}: gold keys mismatch, missing={missing}, extra={extra}")
        scenario_id = row["scenario_id"]
        if scenario_id in gold:
            raise ReplayConfigurationError(f"duplicate gold row for scenario {scenario_id}")
        for dimension in DIMENSION_KEYS:
            if not isinstance(row[dimension], list):
                raise ReplayConfigurationError(f"{scenario_id}: gold {dimension} must be an explicit array")
            _validate_dimension_keys(scenario_id, dimension, row[dimension])
        gold[scenario_id] = row
    scenario_ids = {scenario["scenario_id"] for scenario in scenarios}
    if set(gold) != scenario_ids:
        raise ReplayConfigurationError(
            f"gold/scenario IDs differ, missing={sorted(scenario_ids - set(gold))}, extra={sorted(set(gold) - scenario_ids)}")
    return gold


def _load_processor(args, stubs):
    if args.mode == "stub":
        path = Path(args.stub_decisions) if args.stub_decisions else None
        if path is None:
            raise ReplayConfigurationError("stub mode requires --stub-decisions")
        rows = _jsonl(path)
        decisions = {}
        for row in rows:
            if row.get("mode") != "fixture_stub_not_model_result":
                raise ReplayConfigurationError(f"{path}: invalid test-only processor stub marker")
            message_id = row.get("message_id")
            if not isinstance(message_id, str) or message_id in decisions:
                raise ReplayConfigurationError(f"{path}: duplicate or invalid message_id {message_id!r}")
            decisions[message_id] = row.get("decision")
        if set(decisions) != set(stubs):
            raise ReplayConfigurationError(
                f"processor stub IDs differ, missing={sorted(set(stubs) - set(decisions))}, extra={sorted(set(decisions) - set(stubs))}")
        return _ScriptedProcessor(decisions)
    return LLMProcessor(
        model=args.model,
        base_url=args.base_url,
        api=args.api,
        reasoning_effort=args.reasoning_effort,
        max_output_tokens=args.max_output_tokens,
        chat_output_token_field=args.chat_output_token_field,
    )


def _run_scenario(args, scenario, messages, results, stubs):
    output_root = Path(args.output).resolve()
    scenario_dir = output_root / _scenario_directory_name(scenario["scenario_id"])
    scenario_dir.mkdir(parents=True, exist_ok=False)
    store_path = scenario_dir / "message_tree.sqlite"
    sa1_path = scenario_dir / "sa1.sqlite"
    store = Store(store_path)
    adapter = SA1DeliveryAdapter(sa1_path)
    executor = None
    processor = _load_processor(args, stubs)
    service = MessageTreeService(store, processor, sa1_enqueue=adapter)
    now = args.now or scenario["initial_now"]
    errors = []
    source_messages = {}
    allowed_message_ids = set(scenario.get("message_ids", []))
    allowed_result_ids = set(scenario.get("task_result_ids", []))
    scenario_results = {result_id: results[result_id] for result_id in allowed_result_ids if result_id in results}
    if scenario_results.keys() != allowed_result_ids:
        raise ReplayConfigurationError(f"{scenario['scenario_id']}: references missing task result IDs")
    executor = _ScenarioExecutor(scenario_results)

    try:
        for event in scenario.get("events", []):
            now = timestamp(event.get("at") or now)
            event_type = event["type"]
            if event_type == "advance_clock":
                continue
            if event_type == "inject_external_message":
                message_id = event["message_id"]
                if message_id not in allowed_message_ids or message_id not in messages:
                    raise ReplayConfigurationError(f"{scenario['scenario_id']}: message {message_id} is outside scenario inputs")
                message = messages[message_id]
                source_messages[message_id] = message
                try:
                    service.ingest_message(message, event.get("intake_context"),
                                           delivery_key=event.get("delivery_key"), now=now)
                except Exception as exc:
                    errors.append({"phase": "message_analysis", "message_id": message_id,
                                   "error": f"{type(exc).__name__}: {exc}"})
                continue
            if event_type == "inject_tool_result":
                result_id = event["task_result_id"]
                if result_id not in allowed_result_ids:
                    raise ReplayConfigurationError(f"{scenario['scenario_id']}: task result {result_id} is outside scenario inputs")
                executor.release(result_id)
                source_messages.update({row["id"]: row for row in scenario_results[result_id]["messages"]})
                continue
            if event_type == "run_due_tasks":
                stats = Scheduler(store, service, executor).run_due_tasks(now)
                if stats.get("locked"):
                    errors.append({"phase": "scheduler", "error": f"unexpected scheduler state: {stats}"})
                continue
            if event_type == "restart":
                store.close()
                store = Store(store_path)
                service = MessageTreeService(store, processor, sa1_enqueue=adapter)
                continue
            raise ReplayConfigurationError(f"{scenario['scenario_id']}: unsupported event type {event_type}")

        unconsumed_results = allowed_result_ids - executor.consumed
        if unconsumed_results:
            errors.append({"phase": "tool_result", "error": f"unconsumed task results: {sorted(unconsumed_results)}"})
        delivery_stats = deliver_outbox(store, adapter, now=now)
        if delivery_stats["failed"]:
            errors.extend({"phase": "delivery", **error} for error in delivery_stats["errors"])
        snapshot = snapshot_store(store, scenario["scenario_id"])
        engineering_errors = _assert_fixture_boundaries(
            store, source_messages,
            {"expected", "task_results", "provenance", "processor_stubs", "gold"},
        )
        analysis_errors = store.all("SELECT message_id,error_type,error_text FROM analysis_errors ORDER BY sequence")
        pending = store.list_pending_analysis()
        if pending:
            pending_error = {"message_id": pending[0]["message_id"], "error_type": "PendingAnalysis",
                             "error_text": "analysis remains pending"}
            analysis_errors.append(pending_error)
            errors.append({"phase": "analysis", **pending_error})
        return {
            "scenario_id": scenario["scenario_id"],
            "snapshot": snapshot,
            "event_errors": errors,
            "engineering_errors": engineering_errors,
            "analysis_errors": analysis_errors,
            "analysis_runs": store.all("SELECT message_id,status,error FROM analysis_runs ORDER BY rowid"),
        }
    finally:
        store.close()


def _check_output_directory(output: Path, fixtures: Path) -> None:
    if output == fixtures or fixtures in output.parents:
        raise ReplayConfigurationError("replay output must be outside the fixture source directory")
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ReplayConfigurationError(f"replay output must be a new or empty directory: {output}")


def run_replay(args) -> int:
    fixtures = Path(args.fixtures).resolve()
    split_dir = fixtures / args.split
    output = Path(args.output).resolve()
    try:
        messages_list = _jsonl(split_dir / "messages.jsonl")
        messages = {row["id"]: row for row in messages_list}
        if len(messages) != len(messages_list):
            raise ReplayConfigurationError(f"{args.split}: duplicate message IDs")
        scenarios = _json_file(split_dir / "scenarios.json")
        if not isinstance(scenarios, list) or not scenarios:
            raise ReplayConfigurationError(f"{args.split}: scenario selection is empty")
        scenarios = [scenario for scenario in scenarios if scenario.get("split") == args.split]
        if not scenarios:
            raise ReplayConfigurationError(f"{args.split}: no scenarios selected")
        if any(not scenario.get("message_ids") for scenario in scenarios):
            raise ReplayConfigurationError(f"{args.split}: every scenario must select at least one message")
        if len({_scenario_directory_name(row["scenario_id"]) for row in scenarios}) != len(scenarios):
            raise ReplayConfigurationError("scenario IDs collide after output-directory normalization")
        results_list = _jsonl(split_dir / "task_results.jsonl", required=False)
        results = {row["task_result_id"]: row for row in results_list}
        if len(results) != len(results_list):
            raise ReplayConfigurationError(f"{args.split}: duplicate task_result_id")
        referenced_result_ids = []
        for scenario in scenarios:
            scenario_result_ids = scenario.get("task_result_ids", [])
            event_result_ids = [event.get("task_result_id") for event in scenario.get("events", [])
                                if event.get("type") == "inject_tool_result"]
            if len(scenario_result_ids) != len(set(scenario_result_ids)) or set(scenario_result_ids) != set(event_result_ids):
                raise ReplayConfigurationError(f"{scenario['scenario_id']}: task_result_ids must match one injection event per result")
            event_message_ids = [event.get("message_id") for event in scenario.get("events", [])
                                 if event.get("type") == "inject_external_message"]
            if len(scenario.get("message_ids", [])) != len(set(scenario.get("message_ids", []))) or set(scenario.get("message_ids", [])) != set(event_message_ids):
                raise ReplayConfigurationError(f"{scenario['scenario_id']}: message_ids must match external-message injection events")
            referenced_result_ids.extend(scenario_result_ids)
        if len(referenced_result_ids) != len(set(referenced_result_ids)) or set(referenced_result_ids) != set(results):
            raise ReplayConfigurationError(
                f"{args.split}: unreferenced or multiply assigned task results, missing={sorted(set(results) - set(referenced_result_ids))}, extra={sorted(set(referenced_result_ids) - set(results))}")
        if args.mode == "stub":
            args.stub_decisions = args.stub_decisions or str(split_dir / "processor_stubs.jsonl")
            stub_rows = _jsonl(Path(args.stub_decisions))
            stubs = {row["message_id"] for row in stub_rows}
            expected_stub_ids = set(messages)
            expected_stub_ids.update(message["id"] for result in results_list for message in result["messages"])
            if stubs != expected_stub_ids:
                raise ReplayConfigurationError(
                    f"processor stub IDs differ, missing={sorted(expected_stub_ids - stubs)}, extra={sorted(stubs - expected_stub_ids)}")
        else:
            stubs = set()
        gold_rows = _jsonl(split_dir / "expected.jsonl")
        gold = _validate_gold_rows(gold_rows, scenarios)
        if (fixtures / "manifest.json").exists():
            from .fixture_validation import validate_package
            validate_package(fixtures)
        _check_output_directory(output, fixtures)
        if args.mode == "llm" and args.model_report:
            model_report_path = Path(args.model_report).resolve()
            if model_report_path.exists() or model_report_path == fixtures or fixtures in model_report_path.parents:
                raise ReplayConfigurationError(f"model report path must be new and outside fixtures: {model_report_path}")
    except Exception as exc:
        print(f"Replay configuration error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    output.mkdir(parents=True, exist_ok=True)
    scenario_reports = []
    for scenario in scenarios:
        try:
            result = _run_scenario(args, scenario, messages, results, stubs)
            mismatches = compare_gold(gold[scenario["scenario_id"]], result["snapshot"])
            engineering_errors = result["engineering_errors"] + result["event_errors"]
            credential_errors = [error for error in result["analysis_errors"]
                                 if "missing LLM_BASE_URL/LLM_MODEL/LLM_API_KEY" in error.get("error_text", "")]
            if args.mode == "llm":
                if not result["analysis_runs"]:
                    quality_status = "FAIL"
                else:
                    quality_status = "ERROR" if credential_errors else ("PASS" if not mismatches and not result["analysis_errors"] else "FAIL")
                model_quality = {
                    "status": quality_status,
                    "credential_errors": credential_errors,
                    "gold_mismatches": mismatches,
                    "analysis_errors": result["analysis_errors"],
                }
            else:
                model_quality = {"status": "not_run"}
            engineering_status = "PASS" if not engineering_errors else "FAIL"
            snapshot_status = "PASS" if not mismatches else "FAIL"
            overall = engineering_status == "PASS" and (snapshot_status == "PASS" if args.mode == "stub" else model_quality["status"] == "PASS")
            scenario_report = {
                "scenario_id": scenario["scenario_id"],
                "status": "PASS" if overall else "FAIL",
                "engineering": {"status": engineering_status, "errors": engineering_errors,
                                "gold_snapshot_status": snapshot_status if args.mode == "stub" else "separately_scored"},
                "model_quality": model_quality,
                "mismatches": mismatches,
                "analysis_runs": result["analysis_runs"],
            }
        except Exception as exc:
            scenario_report = {
                "scenario_id": scenario["scenario_id"], "status": "FAIL",
                "engineering": {"status": "FAIL", "errors": [{"error": f"{type(exc).__name__}: {exc}"}]},
                "model_quality": {"status": "ERROR" if args.mode == "llm" else "not_run"},
                "mismatches": [], "analysis_runs": [],
            }
        scenario_reports.append(scenario_report)

    passed = sum(row["status"] == "PASS" for row in scenario_reports)
    report = {
        "schema_version": 1,
        "split": args.split,
        "mode": args.mode,
        "summary": {"scenarios": len(scenario_reports), "passed": passed,
                    "failed": len(scenario_reports) - passed, "status": "PASS" if passed == len(scenario_reports) else "FAIL"},
        "scenarios": scenario_reports,
    }
    report_path = output / "report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if args.mode == "llm":
        model_report_path = Path(args.model_report).resolve() if args.model_report else output / "model-quality.json"
        model_report_path.parent.mkdir(parents=True, exist_ok=True)
        model_report_path.write_text(json.dumps({
            "schema_version": 1, "split": args.split,
            "scenarios": [{"scenario_id": row["scenario_id"], "model_quality": row["model_quality"]}
                          for row in scenario_reports],
        }, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report["summary"], ensure_ascii=False, sort_keys=True))
    return 0 if report["summary"]["status"] == "PASS" else 1
