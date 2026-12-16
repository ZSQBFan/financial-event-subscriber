# Message Tree MVP contracts

This document freezes the Python and persisted JSON contracts for the MVP. It follows the archived [design discussion](archive/message-tree/design-discussion.md) and [architecture](architecture.md). Every independently ingested acquisition is retained. No semantic message or subscription deduplication is performed.

## Message payload and identity

The public message payload follows the SA1 contract and preserves all fields and nested values. Known fields are `id`, `title`, `body`, `urls`, `origin`, `source_name`, `etype`, `entities`, `t_event`, and `t_ingest`. Additional fields are accepted and retained. Legacy input with `message_id` and no `id` maps `message_id` to `id`; if both occur, `id` is authoritative and both original keys remain in `raw_payload`.

A manager Message has a `message_id` (the normalized payload `id` when supplied, otherwise a generated UUID), `payload` (normalized dict), `raw_payload` (the exact submitted JSON-compatible object), `intake_context` (optional JSON-compatible dict), and `ingested_at` (UTC ISO-8601). No transformation of `title`, `body`, URLs, or metadata is permitted. Equal content with distinct acquisitions remains distinct. A supplied `id` already used by another acquisition without the same `delivery_key` raises `DuplicateMessageError`, even when payloads are equal. The caller must assign a distinct acquisition ID or provide a stable `delivery_key` for a runtime retry. Reusing a `delivery_key` with identical payload returns the original Message and outbox event without additional side effects; reusing it with changed payload raises `IdempotencyConflictError`. `delivery_key` is never used for content deduplication.

## Processor contract

A processor exposes:

```python
class Processor(Protocol):
    def analyze(
        self,
        message: dict[str, Any],
        active_subscriptions: list[dict[str, Any]],
        now: str,
        *, trace_sink: Callable[[dict], None] | None = None,
    ) -> dict[str, Any]: ...
```

For input `{"body": "published", "title": "future filing"}`, it can return this JSON-compatible object:

```json
{
  "schema_version": 1,
  "matches": [
    {
      "subscription_id": "sub-123",
      "action": "fulfilled",
      "evidence": {"quote": "published"}
    }
  ],
  "subscriptions": [
    {
      "target_description": "Obtain the investor-day presentation",
      "window_start": "2027-04-20T00:00:00+08:00",
      "window_end": "2027-04-21T00:00:00+08:00",
      "evidence": {"field": "title", "quote": "future filing"}
    }
  ]
}
```

`schema_version` is exactly integer `1`. `matches` and `subscriptions` are arrays. Accepted match `action` values for new decisions are `fulfilled`, `cancelled`, `advanced`, `delayed`, and `unchanged`. Each match references an active `subscription_id` supplied to the matching stage, at most once per decision. `advanced` and `delayed` accept either `scheduled_at`, both `window_start` and `window_end`, or no schedule when the message gives no replacement time. Other actions carry no schedule. A new subscription requires a nonempty `target_description` and either `scheduled_at` or both window bounds. Timestamps are ISO-8601 with an explicit UTC offset. A point schedule must be later than `now`. Window start must not follow window end and its end must be later than `now`, so a currently open window remains executable. Historical stored `rescheduled` decisions remain readable, and subscriptions with that legacy status remain active and executable.

The built-in processor separates new-subscription discovery (`discovery`) from existing-subscription matching (`matching`). Discovery receives the message and `now`, and extracts future candidates. Matching receives the message, latest active subscriptions, `now`, and candidates identified as `D1`, `D2`, and so on. Matching returns matches and `absorbed_candidates` entries with `candidate_id` and `subscription_id`. Absorption records which existing matched subscription covers a discovery candidate. The final persisted decision keeps the standard `schema_version` / `matches` / `subscriptions` shape, with only unabsorbed candidates in `subscriptions`. Legacy processors exposing `analyze` remain callable.

Each new `evidence` contains a required nonempty `quote` and optional `field`. `field` is exactly `title` or `body`; when omitted, the shared `fes_shared.quotes.find_quote` resolver searches both original fields. The quote must resolve to a continuous source excerpt with word and numeric boundaries preserved. Exact repetitions are accepted. Limited sentence-initial case and straight/curly quotation compatibility requires a unique matching excerpt, which is saved verbatim in the decision. Evidence is validated before any decision is applied. `start` and `end` in new decisions are unknown fields and authorize only precise removal. Historical persisted JSON with those fields remains readable, including replay of an already-applied decision.

Each new candidate has a concrete target and schedule. A message may match multiple active subscriptions and create multiple independent subscriptions. `unchanged` records the related message and its evidence while preserving the subscription status and current task. An empty match list creates no matching edge to an existing subscription; unabsorbed discovery candidates may still create new subscriptions and their creation edges.

When an `advanced` or `delayed` subscription has no current time, a later message supplying the new date uses the same action with its new schedule, unless that message explicitly changes the direction again. This restores a task for the existing subscription; matching can absorb the corresponding discovery candidate so it does not become a duplicate subscription.

Model-output corrections within one analysis retain the original input snapshot and continue its assistant/tool history. Value patches use `path` and `value` and are restricted to `allowed_paths`. Deletion patches use `op: remove` and `path` and require an exact entry in `allowed_remove_paths`. A complete draft returned during field correction satisfies the same difference checks before patch application. Invalid JSON or a non-object root requests a regenerated object. Every resulting decision passes the full validation above before `Store.apply_decision`. See [the model guide](message-tree-model.md) for correction modes and traces.

## Persisted states, relationships, and errors

Subscription status values are `pending`, `fulfilled`, `advanced`, `delayed`, `cancelled`, `fail`, and legacy `rescheduled`. Active matching includes `pending`, `advanced`, `delayed`, and legacy `rescheduled`. `unchanged` is a match action that preserves the existing status. `fulfilled`, `cancelled`, and `fail` are terminal for automatic matching. A `fail` is recorded only after the relevant retrieval window has ended and a retrieval completed with no target result. Processor, retrieval, protocol, and tool errors are execution errors and never produce business `fail`.

Relationship `kind` values are `message_creates_subscription`, `message_fulfills_subscription`, `message_updates_subscription`, `task_returns_message`, `subscription_obtains_message`, and `task_error`. Edges are many-to-many and immutable/idempotent under the same decision application. Subscription status events retain `subscription_id`, `old_status`, `new_status`, `message_id`, `evidence`, `occurred_at`, and optional schedule fields.

Analysis errors are stored against `message_id` in `analysis_errors` with `attempt`, `error_type`, `error_text`, `occurred_at`, and `resolved_at`. Each analysis also creates an `analysis_runs` row before the model call, retaining the input snapshot, attempt number, started/ended timestamps, status, decision and error. Optional processor `trace_sink` events are persisted in `analysis_traces` and exposed by `list_analysis_runs(message_id)`.

A database-wide file lock serializes analysis invocations on the same database. Within a [batch](message-tree-mvp.md#batch-analysis), messages run concurrently and completed results commit immediately. The write transaction verifies the active run and message input. When the matching result contains matches, a newly visible active subscription or a changed/removed referenced subscription requires an incremental matching continuation. Changes confined to unreferenced existing subscriptions allow commit. A matching result with an empty `matches` array commits directly. On a relevant conflict with retries remaining, the coordinator marks the run `stale`, retains discovery candidates, and continues matching outside the transaction using the original `now`, preceding conversation, and `subscription_changes` containing `added`, `updated`, and `removed`. Exhaustion marks the final run `failed`, records `SnapshotConflictError` and leaves the message `pending`.

Historical backmatching is deferred. A subscription created after a message has committed may leave that earlier message unmatched. This boundary also applies to empty matching results and an empty initial active list.

An incremental matching response `{"changed":false}` retains the preceding complete decision only after revalidation against the current active view. If the preceding decision references an inactive or removed subscription, output repair requests a complete rewritten matching decision, including valid matches and absorption links. Invalid absorption links must be removed, returning those discovery candidates to the final unabsorbed candidate list. This repair is separate from the incremental-continuation budget.

Interrupted runs become `interrupted` on the next retry. Successful run completion commits atomically with its decision. The message remains durable, its analysis remains retryable, and its SA1 outbox remains independently deliverable. Single-message calls raise processor exceptions after recording them. Batch processing records individual failures and continues with other messages. Retrying analysis never re-ingests or duplicates the message.

## Store and service surface

```python
Store(path: str | Path)
Store.close() -> None
Store.transaction()  # SQLite transaction context manager
Store.get_message(message_id: str) -> dict | None
Store.list_messages(limit: int = 100, offset: int = 0) -> list[dict]
Store.get_subscription(subscription_id: str) -> dict | None
Store.list_active_subscriptions() -> list[dict]
Store.get_message_edges(message_id: str) -> list[dict]
Store.get_subscription_edges(subscription_id: str) -> list[dict]
Store.get_subscription_events(subscription_id: str) -> list[dict]
Store.list_subscription_tasks(subscription_id: str) -> list[dict]
Store.list_pending_analysis(limit: int = 100) -> list[dict]
Store.record_analysis_error(message_id: str, error: BaseException, now: str) -> dict
Store.apply_decision(message_id: str, decision: dict, now: str, *, run_id: str | None = None) -> dict
Store.list_analysis_errors(message_id: str) -> list[dict]
Store.list_analysis_runs(message_id: str) -> list[dict]
Store.list_subscriptions() -> list[dict]
Store.list_tasks() -> list[dict]
Store.get_task(task_id: str) -> dict | None
Store.list_task_attempts(task_id: str) -> list[dict]
Store.claim_outbox(limit: int, owner_id: str, now: str, lease_seconds: int = 60) -> list[dict]
Store.ack_outbox(event_id: str, owner_id: str, receipt: dict | None = None, now: str | None = None) -> None
Store.fail_outbox(event_id: str, owner_id: str, error: str, retry_at: str | None = None, now: str | None = None) -> None
```

`apply_decision` validates and atomically stores the decision, edges, new subscriptions, tasks, and status events. Reapplying the same decision for a message is idempotent. A conflicting different decision for an already-applied message raises `DecisionConflictError`. SQLite transactions are confined to local persistence. No model or external call is made while a transaction is open.

```python
MessageTreeService(store: Store, processor: Processor, sa1_enqueue: Callable[[dict], Any] | None = None)
MessageTreeService.ingest_message(
    message: dict[str, Any],
    intake_context: dict[str, Any] | None = None,
    *, delivery_key: str | None = None,
    now: str | None = None,
) -> dict[str, Any]
MessageTreeService.analyze_message(
    message_id: str, *, now: str | None = None, max_snapshot_retries: int = 3,
) -> dict[str, Any]
MessageTreeService.process_pending(
    *, now: str | None = None, concurrency: int = 4, window: int = 8,
    max_snapshot_retries: int = 3,
) -> list[dict[str, Any]]
MessageTreeService.retry_analysis(message_id: str, *, now: str | None = None) -> dict[str, Any]
```

`ingest_message` first commits the immutable Message, SA1 outbox record, and pending-analysis row in one short SQLite transaction. Only after commit may it invoke SA1 enqueue and processor analysis. SA1 delivery errors leave outbox work retryable. Analysis errors leave the raw message and outbox intact and are independently retryable. An optional `delivery_key` makes retry of the same runtime result idempotent; absent that key each acquisition is a new Message. For the built-in split processor, `analyze_message` runs discovery, refreshes active subscriptions for matching, then applies the validated decision atomically. All model requests run outside SQLite transactions.

`ingest_message` returns the persisted Message row with `message_id`, `payload`, `raw_payload`, `intake_context`, `ingested_at`, `delivery_key`, `analysis_status`, and `decision`. A delivery-key replay returns the same row without invoking analysis again. An explicit `retry_analysis` retries a pending analysis. Single-message analysis methods return `{message_id, decision, status}`, where status is `completed` or `already_applied`.

`process_pending` selects up to 100 pending IDs at the start of the batch. It returns results in completion order, with a single-message result for each success and `{message_id, error}` for each failure. A later retry of a failed message leaves already committed messages intact.

Each new message and explicitly retried unfinished analysis starts independent discovery and matching conversations. A retry creates a new `analysis_runs` row using current inputs and `now`, retaining earlier run traces and errors. Output correction history stays within its stage invocation. Incremental matching continues the preceding matching conversation with the subscription delta and preserved discovery candidates. An already applied decision is returned directly.

## Outbox and SA1 integration

Message Tree sends `message['payload']` to `fes_shared.inbox.enqueue_path(path, message)`. On a new database this creates only `pipeline_inbox` and its index. SA1 initializes its other tables when it opens the file. Its existing `demo_superagent1.flow.scheduler.enqueue(db, message)` uses the same writer. Both require a nonempty string `id`, reuse an existing inbox row on identical redelivery and reject conflicting content under the same ID.

The message tree stores a durable outbox item with stable `event_id = "message:<message_id>"`, payload equal to the normalized message, status, attempt count, `owner_id`, `lease_until`, `next_attempt_at`, `last_error`, timestamps, and optional receipt. Delivery is at-least-once. A receiver should use the event ID as its idempotency key when supported. `claim_outbox` atomically selects due pending/retry rows and running rows whose lease expired, increments attempts, and renews the claim lease. The default lease is 60 seconds. Acknowledgment and failure require the current owner ID, so stale workers cannot overwrite a recovered claim. Outbox claim/ack/fail transitions are transactional. Delivery failure cannot roll back message persistence or subscription analysis.

## Task and executor contracts

`SubscriptionTask` is separate from subscription state and retains `task_id`, `subscription_id`, `scheduled_at` or `window_start`/`window_end`, `status`, `attempt_count`, and `created_at`. Its deterministic ID is `task:{subscription_id}:{scheduled_at}` for a point schedule and `task:{subscription_id}:{window_start}..{window_end}` for a window. Tasks use statuses `queued`, `running`, `completed`, `failed`, and `cancelled`. A task attempt retains unique `attempt_id` in the form `{task_id}:attempt:{attempt_number}` (attempt numbers begin at 1), start/end, `status`, `complete`, returned message IDs, and raw error. A process-wide single-host lock is acquired before recovery or due-task claims; the lock is held across the scheduler run so recovery never resets another live process's `running` task. Task claiming is atomic in SQLite.

New subscription IDs are `sub:{creating_message_id}:{candidate_index}`, where candidate index starts at 1 in the final decision array. Reusing a previously scheduled time creates a new task with `:revision:{total_subscription_task_count + 1}` appended to its base ID. `advanced` or `delayed` with a new schedule cancels the prior queued/running task and creates a replacement. Either action without a time clears the current schedule and retains old times in task/event history. Cancelled subscriptions cancel queued/running tasks. Fulfilled subscriptions retain their original task. `unchanged` preserves the status, schedule, and task, adds a `message_updates_subscription` relationship, and records the new message evidence in a status event whose old and new statuses are equal.

Executor contract:

```python
class Executor(Protocol):
    def fetch(self, task: dict[str, Any], attempt_id: str) -> FetchResult: ...

@dataclass
class FetchResult:
    messages: list[dict[str, Any]]
    complete: bool
    error: str | None = None
    error_type: str | None = None
    retry_at: str | None = None
```

Every returned message is immediately sent through `ingest_message` with `delivery_key=f"{task_id}:{attempt_id}:{index}"`, including partial results accompanying a fetch error. A fetch error preserves the first error and links any subsequent attempt with `previous_attempt_id`; it does not imply business failure. Only a complete retrieval that reaches the end of the relevant window with no target message can set subscription status to `fail`. Advanced or delayed with no explicit new time creates no scheduled task. Window tasks make a finite, explicit retry plan within the window and never busy-poll. Before execution, re-read subscription status and attach already-fulfilled target IDs to the task's match-exclusion list, while preserving and executing the original task.

`Scheduler(store, service, executor, *, max_attempts=3, retry_seconds=60)` exposes `run_due_tasks(now=None)` and alias `run_due`. The result contains `executed`, `recovered`, and `locked`. Fetch results are durably saved before ingesting their messages. On restart, a saved result is ingested with the original delivery keys. Pending analysis from earlier task results is retried before another fetch and prevents a business failure while unresolved. Both task claim and completion re-read current task and schedule. Complete empty window retrieval at its opening schedules one final retrieval at `window_end`. Execution errors retry with a positive delay up to the configured attempt bound, with a final window-end check when applicable.

Before deciding whether to mark a subscription `fail`, the scheduler waits for any analysis batch already running on the same database to finish. Other `pending` messages outside that batch may still await analysis when the scheduler makes its decision.

An attempt retains `fetched_at`. Deadline decisions use that actual retrieval timestamp, including during restart recovery, so recovering an early empty retrieval after the window closes still triggers the final deadline retrieval. Recovery scans unfinished attempts even when an earlier returned message already cancelled the task, preserving all remaining returned messages. `executed` counts claimed attempts and excludes due tasks invalidated earlier in the same batch.

## Deterministic clock, replay, and delivery collaborators

All time-dependent service/store/scheduler methods accept an optional UTC-offset ISO-8601 `now` value; the scheduler's clock is injectable. Replay advances that clock only through scenario events. `run_due_tasks(now)` executes tasks due at that instant and routes all executor messages through the same `ingest_message` method. Replays call the same service methods as normal operation. Fixture gold and expected transitions are test-harness inputs only and are never passed to `Processor.analyze`.

Delivery is an independent collaborator over `claim_outbox`, `ack_outbox`, and `fail_outbox`. The service can make a best-effort immediate SA1 enqueue after commit, but the persistent outbox is authoritative and restart-safe.
