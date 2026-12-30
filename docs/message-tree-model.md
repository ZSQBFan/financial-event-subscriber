# Message Tree Model Processor

`message_tree.model.Processor` is an alias for `LLMProcessor`. The service runs new-subscription discovery (`discovery`) first, then existing-subscription matching (`matching`) against the latest active subscriptions. Discovery extracts future candidates from the original message. Matching determines existing-subscription actions and absorbs candidates covered by existing subscriptions. The final validated decision contains matches and the remaining candidates as new subscriptions. Requests use the shared `fes_shared.llm.client.ModelClient`; the optional `adapter` argument supports explicit adapter injection.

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

For tests or integrations, pass an adapter implementing `request(system, context, *, stage=None, previous_result=None)` (or accepting these keyword arguments through `**kwargs`). Initial calls omit `previous_result`; corrections and incremental matching calls pass the preceding result. The shared client retains the protocol transcript in `ModelResult.conversation`, a dictionary with `api`, `system`, and `messages`. The compatibility analysis method is:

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

During [batch analysis](message-tree-mvp.md#batch-analysis), discovery, matching, repairs and incremental matching calls share the optional `attempt_slot` semaphore. The built-in client holds a slot for each HTTP attempt. An injected adapter holds one for each `request` call. Custom processors and adapters shared across batch workers must be thread-safe.

## Discovery and matching

The stage prompts are [discovery.md](../message_tree/prompts/discovery.md) for new-subscription discovery and [matching.md](../message_tree/prompts/matching.md) for existing-subscription matching. Adapter requests and new trace events use the lowercase `stage` values `discovery` and `matching`. Candidate IDs remain `D1`, `D2`, and so on. Historical persisted traces retain their original values.

Discovery receives `message` and `now`. Its model response contains only `schema_version: 1` and `subscriptions`. Historical `matches: []` remains readable; nonempty matches are invalid at discovery. The Python `discover` method returns the candidate list. Each candidate requires a concrete future information target, an executable time, and a continuous source quote. Discovery has its own independent conversation.

```python
Processor.discover(message, now, *, trace_sink=None, attempt_slot=None) -> list[dict]
Processor.match(
    message, active_subscriptions, now, candidates, *, previous_result=None,
    changes=None, trace_sink=None, attempt_slot=None,
) -> tuple[dict, dict]
```

After discovery completes, the service refreshes the active subscription list. Matching receives `message`, `active_subscriptions`, `now`, and `candidates` with stable per-message IDs `D1`, `D2`, and so on. Its response has `schema_version`, `matches`, and `absorbed_candidates`. Each absorption has `candidate_id` and `subscription_id` and references an existing matched subscription. Unabsorbed candidates become new subscriptions in the final persisted decision. An empty active list skips the first matching request and commits the discovery candidates.

The Python `match` method returns `(final_decision, continuation)`. Pass the continuation as `previous_result` with the next subscription delta. For example, assume `now` is `2028-05-01T12:00:00+08:00` and candidate `D1` is the report already tracked by `sub-report`. For source text `report delayed until May 9 at 09:00 UTC+8`, matching can return this response.

```json
{
  "schema_version": 1,
  "matches": [
    {
      "subscription_id": "sub-report",
      "action": "delayed",
      "scheduled_at": "2028-05-09T09:00:00+08:00",
      "evidence": {"quote": "report delayed until May 9 at 09:00 UTC+8"}
    }
  ],
  "absorbed_candidates": [
    {"candidate_id": "D1", "subscription_id": "sub-report"}
  ]
}
```

When the matching result contains matches, an active-list addition or a change/removal affecting a referenced subscription triggers continuation in the matching conversation. The new context contains only `subscription_changes`, with full rows in `added` and `updated` and IDs in `removed`. Changes accumulate in conversation order. Matching returns `{"changed":false}` only when its entire preceding decision, including all matches, actions, schedules and absorption links, still holds under the latest subscription view. Otherwise it returns a complete revised matching result. Discovery candidates and prior matching context remain available. The incremental budget defaults to three continuations after the initial matching call, configured by `--max-snapshot-retries`.

The processor revalidates a retained result against the latest active subscriptions. If `changed:false` retains an ID that has become inactive or removed, it enters output repair instead of committing the stale result. The repair asks for a complete rewritten matching decision (`repair_mode: rewrite`), dropping invalid matches and absorption links while retaining valid judgments. A discovery candidate whose absorption is removed becomes an unabsorbed new-subscription candidate again. This output repair uses its own repair budget within the incremental matching invocation.

A matching result with an empty `matches` array commits directly. Changes confined to unreferenced existing subscriptions allow commit. Historical backmatching is deferred, so later-created subscriptions can miss earlier committed messages. See the [runtime boundary](message-tree-mvp.md#batch-analysis).

## Decision validation

The final persisted result has exactly `schema_version`, `matches`, and `subscriptions`, with integer `schema_version` equal to `1`. Matches refer only to unique active `subscription_id` values and use `fulfilled`, `cancelled`, `advanced`, `delayed`, or `unchanged`. `advanced` and `delayed` may include a point schedule or complete time window when the source supplies a replacement time. With no replacement time they clear the current schedule. `unchanged` records related-message evidence and preserves the status, schedule, and task. An empty match list creates no matching edge to an existing subscription; unabsorbed discovery candidates may still create new subscriptions and their creation edges. New subscriptions require a concrete `target_description`, evidence, and either one `scheduled_at` point or a complete `window_start`/`window_end` window. Legacy persisted `rescheduled` data remains supported.

If an `advanced` or `delayed` subscription currently has no schedule and a later message supplies its new date, matching retains that direction and supplies the new executable schedule. An explicit new advance or delay takes the direction stated in that message. The task is created when the schedule is restored. Historical `rescheduled` subscriptions remain valid inputs and executable, while new model decisions use the five current actions.

Every schedule timestamp includes an explicit UTC offset. Point schedules must be strictly after `now`. Windows must be ordered and their end must be after `now`.

Evidence contains a required nonempty `quote` and optional `field`. An explicit `field` selects `title` or `body`. Omitting it searches both original fields. The shared `fes_shared.quotes.find_quote` resolver checks for a continuous excerpt, preserving word and numeric boundaries. Exact repetitions are accepted. Sentence-initial letter case and straight/curly quotation marks have limited compatibility when they resolve to one unique excerpt. Successful validation stores that original excerpt in `quote`. New decisions containing `start` or `end` receive `unknown_field` errors with exact deletion permissions. Historical persisted JSON retains its original fields on readback.

## Repair and trace

A schema or JSON parsing error triggers up to `repair_attempts` correction rounds (default `2`, after the initial response). Discovery and matching validate and repair within their respective conversations. Corrections retain the original system prompt and stage input, followed by protocol-native assistant responses, tool calls/results, and each correction's user feedback. The repair context carries `repair_instructions`, `repair_mode`, `validation_errors`, `allowed_paths`, `allowed_remove_paths`, `repair_attempt`, and `repair_limit`. Incremental matching continuation and output correction have separate budgets.

The reusable `fes_shared.llm.repair.RepairSession` is caller-driven. `advance(response=result)` produces a draft for external validation. The processor then supplies the validation feedback through `advance(feedback=..., allowed_paths=..., allowed_remove_paths=...)` to receive a repair request, or a completed/failed step. The session does not issue model requests, apply Message Tree business rules, or persist decisions. Callers can serialize a paused session with `to_dict()` and restore it with `from_dict()` without repeating a model call or business action.

For a parsed draft with field errors, submit `{"patches":[{"path":"/field/path","value":"replacement"}]}` using the supplied `allowed_paths`. Value patches contain only `path` and `value`. An explicitly authorized deletion uses `{"op":"remove","path":"/field/path"}` and must match an exact entry in `allowed_remove_paths`. Setting `value` to `null` assigns JSON null. Duplicate or overlapping paths are invalid. Unknown fields authorize removal of that precise field, and invalid or duplicate subscription matches can authorize the exact `/matches/i` item. Schedule and evidence issues may authorize related fields together so the result can remain consistent.

A complete response is also accepted when all its differences from the current draft satisfy the same update and removal permissions. The processor converts those differences into patches, then revalidates the complete resulting decision, including subscription identities, timestamps, and continuous evidence quotes. Unapproved deletions or unrelated changes are reported at their paths. Invalid JSON or a non-object root uses `regenerate` and requests a complete response in the expected analysis schema. A parsed object continues in `field_patch` mode.

Transport failures are returned as recoverable `ProcessingError` exceptions with `error_type`, `error_text`, and attempt `lineage`. Provider prompt-cache hits and cost savings require separate measurements from actual usage data.

When supplied, `trace_sink` receives one trace object per stage invocation, including an incremental matching invocation. Each trace identifies its discovery/matching `stage`. Each attempt retains `mode` (`initial`, `field_patch`, `rewrite`, or `regenerate`), the raw `response`, `repair_input_errors`, `validation_errors`, and `request_trace`. Successful patch application also retains `merged_draft`. The service persists trace events through this callback. The processor also returns the validated decision directly so the service can persist it as the successful analysis result. Exhausted repairs leave the message and SA1 outbox durable and the failed analysis retryable; no invalid intermediate decision is applied.

Each new message starts independent discovery and matching conversations. Incremental matching continues the existing matching conversation and retains discovery candidates. Explicit `retry_analysis` of an unfinished analysis starts a fresh analysis using the current time, while prior runs and errors remain available for audit. A successful decision returns `already_applied` on later analysis calls. Replaying an identical `delivery_key` returns the existing message without invoking analysis.

## Prompt evaluation

The model extracts decisions and their continuous source quotes. The processor resolves quotes through the shared matcher and sends evidence errors back for correction. Date-only future targets use full local-day windows. When scoring historical fixtures, report correct dates separately from exact schedule agreement if the reference assumes a specific hour.

Earlier A/C experiments compared a combined request with parallel independent matching/discovery branches. Those results describe the historical experiment. The current runtime follows discovery → matching, allowing matching to absorb discovery candidates and continue against subscription changes.

For new comparisons, freeze message and clock inputs and record the subscription view used by matching. Hold the model, reasoning setting, prompts and repair budget constant. Include cases with both an update and a new target. Report discovery candidates, matching actions, absorption, final new subscriptions, evidence errors, repairs, end-to-end latency and total token usage, including incremental matching calls. Flag missing usage explicitly.

## Tests

Run the shared component, SA1, and Message Tree test suites from the repository root with:

```sh
python3 -B -m unittest discover -s fes_shared/tests -t .
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s message_tree/tests -t .
```

The focused processor test command is `python3 -B -m unittest message_tree.tests.test_model message_tree.tests.test_quote_evidence -v`. The tests use unittest and local fake HTTP endpoints. They cover discovery/matching inputs, candidate absorption, validation and repair, successive response lineage, quote-only title/body evidence, limited quote equivalence, obsolete-field deletion, historical JSON readback, malformed JSON and exhaustion, active configuration isolation, OpenAI Chat Completions, OpenAI Responses, Anthropic Messages, gateway headers, output-token limits, and HTTP retry behavior. Run `python3 -B -m unittest message_tree.tests.test_parallel_acceptance -v` for latest-list matching, excluded IDs, empty matching, incremental changes, retry exhaustion, HTTP concurrency/window limits and completion-order commits. Local HTTP responses verify request structure and engineering behavior. Real-model semantic scoring and provider-cache measurement have their own reports.
