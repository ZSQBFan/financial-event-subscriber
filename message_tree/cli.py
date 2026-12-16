from __future__ import annotations

import argparse
import importlib
import json
import os
import sys
from collections import deque
from pathlib import Path
from typing import Any

from .delivery import SA1DeliveryAdapter, deliver_outbox
from .domain import instant, timestamp
from .model import LLMProcessor
from .scheduler import Scheduler
from .service import MessageTreeService
from .store import Store


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, default=str)


def _add_db_argument(parser: argparse.ArgumentParser, *, required: bool = False) -> None:
    parser.add_argument(
        "--db",
        default=argparse.SUPPRESS if not required else None,
        required=required,
        help="Message Tree SQLite database path",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Operate the Message Tree SQLite service")
    parser.add_argument("--db", default=os.environ.get("MESSAGE_TREE_DB", "message_tree.sqlite3"),
                        help="Message Tree SQLite database path")
    commands = parser.add_subparsers(dest="command", required=True)

    init = commands.add_parser("init", help="initialize a Message Tree database")
    _add_db_argument(init)

    ingest = commands.add_parser("ingest", help="persist one source message for later analysis")
    _add_db_argument(ingest)
    ingest.add_argument("--input", required=True, help="UTF-8 JSON message file")
    ingest.add_argument("--delivery-key", help="optional idempotency key")
    ingest.add_argument("--now", help="explicit ISO-8601 processing time")

    process = commands.add_parser("process", help="analyze pending messages with the configured LLM")
    _add_db_argument(process)
    process.add_argument("--message-id", help="analyze only this message")
    process.add_argument("--now", help="explicit ISO-8601 processing time")
    process.add_argument("--concurrency", type=int, default=4, help="maximum in-flight batch model requests (default 4)")
    process.add_argument("--window", type=int, default=8, help="maximum pending batch analyses (default 8)")
    process.add_argument("--max-snapshot-retries", type=int, default=3, help="matching continuations per conflicting input (default 3)")
    _add_model_arguments(process)

    retry = commands.add_parser("retry", help="retry analysis for one message")
    _add_db_argument(retry)
    retry.add_argument("message_id")
    retry.add_argument("--now", help="explicit ISO-8601 processing time")
    _add_model_arguments(retry)

    due = commands.add_parser("due", help="list queued tasks due at the selected time")
    _add_db_argument(due)
    due.add_argument("--now", help="ISO-8601 time used for due filtering")

    run_due = commands.add_parser("run-due", help="execute due tasks with an importable executor")
    _add_db_argument(run_due)
    run_due.add_argument("--now", help="ISO-8601 processing time")
    run_due.add_argument("--executor-factory", required=True, metavar="MODULE:CALLABLE")
    run_due.add_argument("--max-attempts", type=int, default=3)
    run_due.add_argument("--retry-seconds", type=int, default=60)
    _add_model_arguments(run_due)

    deliver = commands.add_parser("deliver", help="deliver pending outbox messages to SA1")
    _add_db_argument(deliver)
    deliver.add_argument("--sa1-db", required=True, help="separate SA1 SQLite database path")
    deliver.add_argument("--now", help="ISO-8601 processing time")
    deliver.add_argument("--limit", type=int, default=100)

    show = commands.add_parser("show", help="show one message and its analysis record")
    _add_db_argument(show)
    show.add_argument("message_id")

    tree = commands.add_parser("tree", help="show a message, related subscriptions, tasks and edges")
    _add_db_argument(tree)
    tree.add_argument("message_id")
    tree.add_argument("--text", action="store_true", help="print connected paths as readable text")

    replay = commands.add_parser("replay", help="run fixture replay and compare deterministic gold assertions")
    _add_db_argument(replay)
    replay.add_argument("--fixtures", default="message_tree/testdata", help="fixture package directory")
    replay.add_argument("--split", choices=("development", "holdout"), required=True)
    replay.add_argument("--output", required=True, help="new or empty directory for run database and report")
    replay.add_argument("--mode", choices=("stub", "llm"), default="stub")
    replay.add_argument("--stub-decisions", help="test-only processor stub JSONL, defaults to split package")
    replay.add_argument("--model-report", help="optional separate path for real-model quality report")
    replay.add_argument("--now", help="optional override for initial replay clock")
    _add_model_arguments(replay)

    return parser


def _add_model_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--model", default=None, help="model identifier")
    parser.add_argument("--base-url", default=None, help="model API base URL")
    parser.add_argument("--api", choices=("openai-chat", "openai-responses", "anthropic-messages"), default=None)
    parser.add_argument("--reasoning-effort", default=None)
    parser.add_argument("--max-output-tokens", type=int, default=None)
    parser.add_argument("--chat-output-token-field", default=None)


def _processor(args) -> LLMProcessor:
    return LLMProcessor(
        model=args.model,
        base_url=args.base_url,
        api=args.api,
        reasoning_effort=args.reasoning_effort,
        max_output_tokens=args.max_output_tokens,
        chat_output_token_field=args.chat_output_token_field,
    )


def _load_factory(specification: str):
    module_name, separator, attribute = specification.partition(":")
    if not separator or not module_name or not attribute:
        raise ValueError("executor factory must use MODULE:CALLABLE syntax")
    factory = getattr(importlib.import_module(module_name), attribute)
    return factory()


def _store(path: str) -> Store:
    return Store(path)


def _run(args) -> int:
    if args.command == "init":
        store = _store(args.db)
        store.close()
        print(_json({"database": str(Path(args.db).resolve()), "initialized": True}))
        return 0

    if args.command == "ingest":
        message = json.loads(Path(args.input).read_text(encoding="utf-8"))
        if not isinstance(message, dict):
            raise ValueError("input JSON must be an object")
        store = _store(args.db)
        try:
            stored, inserted = store.ingest(message, delivery_key=args.delivery_key, now=args.now)
        finally:
            store.close()
        print(_json({"message_id": stored["message_id"], "inserted": inserted,
                     "analysis_status": stored["analysis_status"]}))
        return 0

    if args.command in {"process", "retry"}:
        store = _store(args.db)
        service = MessageTreeService(store, _processor(args))
        try:
            if args.command == "retry":
                result = service.retry_analysis(args.message_id, now=args.now)
                print(_json(result))
                return 0
            if args.concurrency < 1 or args.window < 1 or args.max_snapshot_retries < 0:
                raise ValueError("positive concurrency and window, nonnegative max-snapshot-retries required")
            if args.message_id:
                if store.get_message(args.message_id) is None:
                    raise KeyError(args.message_id)
                try:
                    results = [service.analyze_message(args.message_id, now=args.now,
                                                        max_snapshot_retries=args.max_snapshot_retries)]
                except Exception as exc:
                    results = [{"message_id": args.message_id, "error": f"{type(exc).__name__}: {exc}"}]
            else:
                results = service.process_pending(now=args.now, concurrency=args.concurrency, window=args.window,
                                                  max_snapshot_retries=args.max_snapshot_retries)
            print(_json({"processed": len(results), "results": results}))
            return 1 if any('error' in row for row in results) else 0
        finally:
            store.close()

    if args.command == "due":
        now = timestamp(args.now)
        store = _store(args.db)
        try:
            due_tasks = [task for task in store.list_tasks()
                         if task["status"] == "queued" and instant(task["due_at"]) <= instant(now)]
        finally:
            store.close()
        print(_json({"now": now, "tasks": due_tasks}))
        return 0

    if args.command == "run-due":
        store = _store(args.db)
        service = MessageTreeService(store, _processor(args))
        try:
            stats = Scheduler(store, service, _load_factory(args.executor_factory),
                              max_attempts=args.max_attempts, retry_seconds=args.retry_seconds).run_due_tasks(args.now)
        finally:
            store.close()
        print(_json(stats))
        return 1 if stats["locked"] else 0

    if args.command == "deliver":
        store = _store(args.db)
        try:
            stats = deliver_outbox(store, SA1DeliveryAdapter(args.sa1_db), now=timestamp(args.now), limit=args.limit)
        finally:
            store.close()
        print(_json(stats))
        return 1 if stats["failed"] else 0

    if args.command == "show":
        store = _store(args.db)
        try:
            message = store.get_message(args.message_id)
            errors = store.list_analysis_errors(args.message_id)
            runs = store.list_analysis_runs(args.message_id)
            outbox_row = store.one("SELECT * FROM outbox WHERE event_id=?", (f"message:{args.message_id}",))
            outbox = store._outbox(outbox_row) if outbox_row else None
        finally:
            store.close()
        if message is None:
            raise KeyError(args.message_id)
        print(_json({"message": message, "analysis_errors": errors, "analysis_runs": runs,
                     "outbox": outbox}))
        return 0

    if args.command == "tree":
        store = _store(args.db)
        try:
            message = store.get_message(args.message_id)
            if message is None:
                raise KeyError(args.message_id)
            frontier = deque([args.message_id])
            visited = set()
            edge_map = {}
            path_map = {args.message_id: ([], [])}
            while frontier:
                node_id = frontier.popleft()
                if node_id in visited:
                    continue
                visited.add(node_id)
                for edge in store.all(
                    "SELECT kind,source_id,target_id FROM edges WHERE source_id=? OR target_id=? ORDER BY rowid",
                    (node_id, node_id),
                ):
                    edge_key = (edge["kind"], edge["source_id"], edge["target_id"])
                    edge_map[edge_key] = edge
                    other = edge["target_id"] if edge["source_id"] == node_id else edge["source_id"]
                    if other not in path_map:
                        path_map[other] = (
                            path_map[node_id][0] + [other],
                            path_map[node_id][1] + [edge["kind"]],
                        )
                        frontier.append(other)
                subscription = store.get_subscription(node_id)
                if subscription is not None:
                    for task in store.list_subscription_tasks(node_id):
                        task_id = task["task_id"]
                        if task_id not in path_map:
                            path_map[task_id] = (
                                path_map[node_id][0] + [task_id],
                                path_map[node_id][1] + ["subscription_has_task"],
                            )
                            frontier.append(task_id)
            edges = sorted(edge_map.values(), key=lambda edge: (edge["kind"], edge["source_id"], edge["target_id"]))
            messages = [store.get_message(node_id) for node_id in sorted(visited)
                        if store.get_message(node_id) is not None]
            subscriptions = [store.get_subscription(node_id) for node_id in sorted(visited)
                             if store.get_subscription(node_id) is not None]
            tasks = []
            for node_id in sorted(visited):
                task = store.get_task(node_id)
                if task is not None:
                    task["attempts"] = store.list_task_attempts(node_id)
                    tasks.append(task)
            analysis = {
                item["message_id"]: {
                    "errors": store.list_analysis_errors(item["message_id"]),
                    "runs": store.list_analysis_runs(item["message_id"]),
                }
                for item in messages
            }
            status_history = {
                item["subscription_id"]: store.get_subscription_events(item["subscription_id"])
                for item in subscriptions
            }
            deliveries = []
            for item in messages:
                row = store.one("SELECT * FROM outbox WHERE event_id=?", (f"message:{item['message_id']}",))
                if row is not None:
                    deliveries.append(store._outbox(row))
            labels = {args.message_id: f"message {args.message_id}"}
            labels.update({item["message_id"]: f"message {item['message_id']} ({item['payload'].get('title', '')})"
                           for item in messages})
            labels.update({item["subscription_id"]: f"subscription {item['subscription_id']} [{item['status']}]"
                           for item in subscriptions})
            labels.update({item["task_id"]: f"task {item['task_id']} [{item['status']}]"
                           for item in tasks})
            paths = [
                {"node_ids": [args.message_id, *node_ids], "relationships": relationships}
                for node_ids, relationships in path_map.values()
            ]
        finally:
            store.close()
        if args.text:
            for path in paths:
                text = labels.get(path["node_ids"][0], path["node_ids"][0])
                for relationship, node_id in zip(path["relationships"], path["node_ids"][1:]):
                    text += f" --{relationship}--> {labels.get(node_id, node_id)}"
                print(text)
        else:
            print(_json({"root_message_id": args.message_id, "messages": messages,
                         "subscriptions": subscriptions, "tasks": tasks, "edges": edges,
                         "paths": paths, "status_history": status_history,
                         "analysis": analysis, "deliveries": deliveries}))
        return 0

    if args.command == "replay":
        from .replay import run_replay

        return run_replay(args)
    raise ValueError(f"unsupported command: {args.command}")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exit_error:
        return int(exit_error.code)
    try:
        return _run(args)
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
