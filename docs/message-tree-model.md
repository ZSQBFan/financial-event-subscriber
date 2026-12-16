# Message Tree Model Processor

`message_tree.model.Processor` is an alias for `LLMProcessor`. It analyzes one original message against the active subscriptions supplied by the service and returns one validated decision object. The processor sends requests through the shared `fes_shared.llm.client.ModelClient`; its optional `adapter` argument remains available for compatible explicit adapter injection.

## Configuration

The processor accepts explicit route settings or reads Message Tree's dedicated environment values, falling back to the corresponding global model settings. The CLI exposes route settings on `process`, `retry`, `run-due`, and LLM-mode `replay` commands. The precedence is programmatic `stage_overrides`, explicit constructor/CLI values, `LLM_MESSAGE_TREE_*`, global `LLM_*` environment values, then defaults. Message Tree does not read SA1 stage-specific settings.

```python
processor = Processor(
    model="MODEL",
    base_url="https://MODEL_GATEWAY",
    api="openai-responses",
    reasoning_effort="low",
    max_output_tokens=4096,
)
```

For the CLI, pass route fields directly or configure the Message Tree environment variables. This example runs the development fixtures through the configured provider:

```sh
export LLM_API_KEY="GATEWAY_KEY" # shared fallback
export LLM_MESSAGE_TREE_API_KEY="TREE_GATEWAY_KEY" # optional route-specific key
export LLM_MESSAGE_TREE_MODEL="TREE_MODEL_ID"
export LLM_MESSAGE_TREE_BASE_URL="https://MODEL_GATEWAY/v1"
export LLM_MESSAGE_TREE_API="openai-responses"
export LLM_MESSAGE_TREE_REASONING_EFFORT="low"
python3 -B -m message_tree.cli replay --split development --mode llm --output "$run_dir/tree-live" \
  --max-output-tokens 4096
```

Supported `api` values are `openai-chat`, `openai-responses`, and `anthropic-messages`. Route fields have dedicated environment names `LLM_MESSAGE_TREE_MODEL`, `LLM_MESSAGE_TREE_API`, `LLM_MESSAGE_TREE_BASE_URL`, `LLM_MESSAGE_TREE_API_KEY`, `LLM_MESSAGE_TREE_REASONING_EFFORT`, `LLM_MESSAGE_TREE_MAX_OUTPUT_TOKENS`, `LLM_MESSAGE_TREE_CHAT_OUTPUT_TOKEN_FIELD`, `LLM_MESSAGE_TREE_TIMEOUT`, and `LLM_MESSAGE_TREE_MAX_TRANSPORT_ATTEMPTS`. Each falls back to its global `LLM_*` counterpart, including `LLM_API_KEY`. The precedence is Python `stage_overrides` first, explicit constructor/CLI values next, dedicated Message Tree environment values after that, then global environment and defaults. Message Tree has no SA1 stage, so `LLM_TAGGER_*`, `LLM_ROUTER_*`, and `LLM_WORKER_*` settings do not affect its route. Anthropic uses the shared Messages API path and headers. When no output-token limit is configured, Message Tree queries the gateway model metadata for `max_tokens`. If the metadata cannot provide a usable limit, configure `max_output_tokens` explicitly.

For tests or integrations, pass an adapter implementing `request(system, context, *, stage=None, previous_result=None)` (or accepting these keyword arguments through `**kwargs`). Initial calls omit `previous_result`; correction calls pass the immediately preceding `ModelResult`. The shared client retains the protocol transcript in `ModelResult.conversation`, a dictionary with `api`, `system`, and `messages`. The public processor method is:

```python
Processor.analyze(
    message: dict[str, Any],
    active_subscriptions: list[dict[str, Any]],
    now: str,
    *,
    trace_sink: Callable[[dict[str, Any]], None] | None = None,
    attempt_slot=None,
) -> dict[str, Any]
```

During [batch analysis](message-tree-mvp.md#batch-analysis), `LLMProcessor.analyze` accepts an optional `attempt_slot` semaphore. The built-in client holds a slot for each HTTP attempt. An injected adapter holds one for each `request` call. Custom processors and adapters shared across batch workers must be thread-safe.

## Decision validation

The result has exactly `schema_version`, `matches`, and `subscriptions`, with integer `schema_version` equal to `1`. Matches refer only to unique active `subscription_id` values and use one of `fulfilled`, `delayed`, `rescheduled`, or `cancelled`. Only `rescheduled` matches may carry a new schedule. New subscriptions require a concrete `target_description`, evidence, and either one `scheduled_at` point or a complete `window_start`/`window_end` window.

Every schedule timestamp includes an explicit UTC offset. Point schedules must be strictly after `now`. Windows must be ordered and their end must be after `now`.

Evidence contains a required nonempty `quote` and optional `field`. An explicit `field` selects `title` or `body`. Omitting it searches both original fields. The shared `fes_shared.quotes.find_quote` resolver checks for a continuous excerpt, preserving word and numeric boundaries. Exact repetitions are accepted. Sentence-initial letter case and straight/curly quotation marks have limited compatibility when they resolve to one unique excerpt. Successful validation stores that original excerpt in `quote`. New decisions containing `start` or `end` receive `unknown_field` errors with exact deletion permissions. Historical persisted JSON retains its original fields on readback.

## Repair and trace

A schema or JSON parsing error triggers up to `repair_attempts` correction rounds (default `2`, after the initial response). Corrections continue the original analysis conversation with the original system prompt and input at the beginning, followed by protocol-native assistant responses, tool calls/results, and each correction's user feedback. The repair context carries `repair_instructions`, `repair_mode`, `validation_errors`, `allowed_paths`, `allowed_remove_paths`, `repair_attempt`, and `repair_limit`. The input snapshot remains the current message, its active subscriptions, and `now`.

The reusable `fes_shared.llm.repair.RepairSession` is caller-driven. `advance(response=result)` produces a draft for external validation. The processor then supplies the validation feedback through `advance(feedback=..., allowed_paths=..., allowed_remove_paths=...)` to receive a repair request, or a completed/failed step. The session does not issue model requests, apply Message Tree business rules, or persist decisions. Callers can serialize a paused session with `to_dict()` and restore it with `from_dict()` without repeating a model call or business action.

For a parsed draft with field errors, submit `{"patches":[{"path":"/field/path","value":"replacement"}]}` using the supplied `allowed_paths`. Value patches contain only `path` and `value`. An explicitly authorized deletion uses `{"op":"remove","path":"/field/path"}` and must match an exact entry in `allowed_remove_paths`. Setting `value` to `null` assigns JSON null. Duplicate or overlapping paths are invalid. Unknown fields authorize removal of that precise field, and invalid or duplicate subscription matches can authorize the exact `/matches/i` item. Schedule and evidence issues may authorize related fields together so the result can remain consistent.

A complete response is also accepted when all its differences from the current draft satisfy the same update and removal permissions. The processor converts those differences into patches, then revalidates the complete resulting decision, including subscription identities, timestamps, and continuous evidence quotes. Unapproved deletions or unrelated changes are reported at their paths. Invalid JSON or a non-object root uses `regenerate` and requests a complete response in the expected analysis schema. A parsed object continues in `field_patch` mode.

Transport failures are returned as recoverable `ProcessingError` exceptions with `error_type`, `error_text`, and attempt `lineage`. Provider prompt-cache hits and cost savings require separate measurements from actual usage data.

When supplied, `trace_sink` receives one trace object for the completed analysis. Each attempt retains `mode` (`initial`, `field_patch`, or `regenerate`), the raw `response`, `repair_input_errors`, `validation_errors`, and `request_trace`. Successful patch application also retains `merged_draft`. The service can persist trace events through this callback. The processor also returns the validated decision directly so the service can persist it as the successful analysis result. Exhausted repairs leave the message and SA1 outbox durable and the failed analysis retryable; no invalid intermediate decision is applied.

Conversation continuation applies within one `analyze` invocation. Each new message starts an independent conversation. Explicit `retry_analysis` of an unfinished analysis starts a new run with a fresh active-subscription snapshot and time, while prior runs and errors remain available for audit. A successful decision returns `already_applied` on later analysis calls. Replaying an identical `delivery_key` returns the existing message without invoking analysis.

## Prompt evaluation

The model extracts the decision and its continuous source quote. The processor resolves the quote through the shared matcher and sends evidence errors back for correction. The [analysis prompt](../message_tree/prompts/analysis.md) uses a full local-day window for a date without a stated time. When scoring historical fixtures, report correct dates separately from exact schedule agreement if the reference assumes a specific hour.

Future comparisons focus on **A** (one combined request, the current processor default) and **C** (two parallel, independent conversations for matching and discovery in the experiment). Keep B (serial continuation) as a historical reference. C uses a top-level `stage_instruction` for each task. Merge the matching branch's `matches` and the discovery branch's `subscriptions` only after both pass validation. This is an experiment setup, with no new CLI mode.

Use identical message, active-subscription and clock snapshots for each pair. Hold the model, reasoning setting, prompts and per-task repair budget constant apart from the task instruction. Include cases with both an update and a new target. Compare first-response matches and discoveries separately from validated decisions. Record evidence errors, repairs, end-to-end latency and total token usage across both branches, including retries. Flag missing usage explicitly.

## Tests

Run the shared component, SA1, and Message Tree test suites from the repository root with:

```sh
python3 -B -m unittest discover -s fes_shared/tests -t .
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s message_tree/tests -t .
```

The focused processor test command is `python3 -B -m unittest message_tree.tests.test_model message_tree.tests.test_quote_evidence -v`. The tests use unittest and local fake HTTP endpoints. They cover validation and repair, successive response lineage, quote-only title/body evidence, limited quote equivalence, obsolete-field deletion, historical JSON readback, malformed JSON and exhaustion, active configuration isolation, OpenAI Chat Completions, OpenAI Responses, Anthropic Messages, gateway headers, output-token limits, and HTTP retry behavior. Local HTTP responses verify request structure and engineering behavior. Real-model semantic scoring and provider-cache measurement have their own reports.
