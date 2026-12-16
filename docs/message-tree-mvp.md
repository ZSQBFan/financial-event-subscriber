# Message Tree MVP CLI and replay

This document describes the command-line entry points for the Message Tree MVP. The service uses a local SQLite database for message, analysis, relationship, task, and outbox state. SA1 uses a separate SQLite database for its inbox.

## CLI

Run commands from the repository root.

```sh
python -m message_tree.cli --help
python -m message_tree.cli --db /tmp/message-tree.sqlite init
python -m message_tree.cli --db /tmp/message-tree.sqlite ingest --input /path/to/message.json --delivery-key source:stable-id
```

`ingest` preserves the submitted JSON object in `raw_payload`, stores the normalized payload and an outbox event, and leaves analysis pending. `process` analyzes pending messages, while `retry MESSAGE_ID` retries one failed analysis.

Configure a live model through `--model`, `--base-url`, `--api`, `--reasoning-effort`, and `--max-output-tokens`. Supported API values are `openai-chat`, `openai-responses`, and `anthropic-messages`. `LLM_BASE_URL`, `LLM_MODEL`, and `LLM_API_KEY` may supply missing connection settings. A failed request or missing configuration exits nonzero and leaves an auditable analysis error.

Within each analysis invocation, invalid model JSON is corrected in a continuous conversation, preserving the original input and preceding assistant/tool turns. Parsed field errors use authorized value/removal patches or a complete draft whose differences pass the same path checks. Syntax errors or a non-object root request a complete valid object. Every candidate passes the full decision validator before persistence. A new message or explicit retry of an unfinished analysis starts a fresh conversation and retains prior traces for audit. Configuration and trace details are in [the model processor guide](message-tree-model.md).

### Batch analysis

`process` selects up to 100 pending messages in ingestion order. Model calls may finish in any order. The coordinator commits decisions in first-in, first-out (FIFO) order and checks each result against the subscriptions visible at commit time. A database-wide analysis lock serializes separate analysis invocations against the same SQLite file. The example shows the default batch settings.

```sh
python -m message_tree.cli --db /tmp/message-tree.sqlite process \
  --concurrency 4 --window 8 --max-snapshot-retries 3 \
  --api anthropic-messages \
  --base-url "$LLM_BASE_URL" \
  --model "$LLM_MODEL" \
  --max-output-tokens 2048
```

- `--concurrency` limits simultaneous model HTTP requests, including repairs and retries. Each request releases its slot when it ends.
- `--window` limits claimed messages awaiting their turn to finish. For example, if message 2 finishes before message 1, it releases its HTTP slot but keeps its window slot. A full window pauses intake. Both limits must be positive integers.
- `--max-snapshot-retries` sets how many times a message can be reanalyzed if its subscription snapshot changes before commit. The default allows three fresh analyses after the initial one. Model-output repairs count separately. Set this to `0` to fail on the first snapshot conflict.

If a message exhausts its snapshot retries, `process` records `SnapshotConflictError`, leaves the message `pending`, continues with later messages and exits nonzero. Use `show MESSAGE_ID` to inspect the error and `retry MESSAGE_ID` with your model settings to retry it. FIFO applies only within the selected batch. A later retry leaves previously committed decisions intact.

`process --message-id MESSAGE_ID` selects a single message and honors `--max-snapshot-retries`. Batch concurrency and window settings do not affect single-message processing or `run-due`.

### Inspect messages and run tasks

```sh
python -m message_tree.cli --db /tmp/message-tree.sqlite show MESSAGE_ID
python -m message_tree.cli --db /tmp/message-tree.sqlite tree MESSAGE_ID
python -m message_tree.cli --db /tmp/message-tree.sqlite tree MESSAGE_ID --text
```

`show` includes persisted analysis errors and run traces. `tree` follows connected message, subscription, and task edges recursively, including queued tasks that have no returned messages yet. Its JSON output includes a spanning set of `paths`; pass `--text` for readable relationship paths. The tree also includes task attempts, delivery state, and subscription status history.

`due --now ISO_TIMESTAMP` lists queued tasks due at that instant. `run-due` executes them through an importable executor factory that returns an object implementing `fetch(task, attempt_id) -> FetchResult`. Model options apply to analysis of returned messages.

`deliver` sends outbox events to the SA1 inbox through the shared `fes_shared.inbox` writer. Use a distinct, durable SA1 database file. The delivery adapter rejects `:memory:` and the Message Tree database path for SA1.

```sh
python -m message_tree.cli --db /tmp/message-tree.sqlite due --now 2027-04-20T09:00:00+08:00
python -m message_tree.cli --db /tmp/message-tree.sqlite run-due \
  --executor-factory my_package.executor:create_executor \
  --api anthropic-messages --model "$LLM_MODEL" --base-url "$LLM_BASE_URL" \
  --max-output-tokens 2048
python -m message_tree.cli --db /tmp/message-tree.sqlite deliver --sa1-db /tmp/sa1-inbox.sqlite
```

## Deterministic fixture replay

The fixture package has `development` and `holdout` splits. Each split contains `messages.jsonl`, `scenarios.json`, `task_results.jsonl`, `expected.jsonl`, `provenance.jsonl`, and `processor_stubs.jsonl`. Scenario events advance a virtual clock, inject messages or task results, run due tasks, and restart the SQLite-backed service. Each scenario writes isolated Message Tree and SA1 databases below the supplied output directory.

The test-only stub mode requires the explicit marker `fixture_stub_not_model_result`. It sends only the current message, current active subscriptions, and current virtual time to the scripted processor. Gold assertions, task results, provenance, and fixture stubs are not included in processor inputs. Every input and returned message needs exactly one stub decision. Exact gold comparisons cover subscription status, relationship edges, task status/attempts, and outbox delivery receipts. Missing, extra, duplicate, or malformed gold rows fail the scenario or reject the fixture package.

Choose a new or empty output directory. Replay does not write into the fixture source directory or overwrite an existing nonempty output directory.

```sh
python -m message_tree.cli replay \
  --fixtures message_tree/testdata \
  --split development \
  --mode stub \
  --output /tmp/message-tree-replay-development
```

The standalone entry point accepts the same replay options.

```sh
python scripts/message_tree_replay.py \
  --fixtures message_tree/testdata \
  --split holdout \
  --mode stub \
  --output /tmp/message-tree-replay-holdout
```

The command exits `0` only when every selected scenario passes, `1` when replayed scenario assertions fail, and `2` for invalid configuration or fixture input. It writes `report.json` with per-scenario engineering and gold results.

## Real-model replay

Real-model mode uses `LLMProcessor` and the configured live API transport. It is scored separately from deterministic engineering checks. Every selected scenario must make model requests and complete analysis. Missing credentials or configuration yields an error result and a nonzero command status, never an engineering success. The model-quality report is written to `model-quality.json` inside the run output directory, or to a new path supplied with `--model-report`.

```sh
python -m message_tree.cli replay \
  --fixtures message_tree/testdata \
  --split development \
  --mode llm \
  --output /tmp/message-tree-replay-model \
  --api anthropic-messages \
  --base-url "$LLM_BASE_URL" \
  --model "$LLM_MODEL" \
  --max-output-tokens 2048
```

Gold data remains a replay assertion input and is not sent to the model. Model output quality is reported in the model-quality report; deterministic persistence, payload integrity, fixture isolation, and event execution are reported in the engineering section.

## Tests

Run the CLI, deterministic replay, lifecycle acceptance, and full project suites from the repository root.

```sh
python3 -B -m unittest message_tree.tests.test_cli message_tree.tests.test_replay message_tree.tests.test_acceptance -v
python3 -B -m unittest discover -s message_tree/tests -v
```
