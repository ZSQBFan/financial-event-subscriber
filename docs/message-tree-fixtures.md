# Message Tree replay fixture package

## Layout

The package contains 21 scenarios split by complete event chain. The development split has 13 scenarios and the holdout split has 8. Each split contains:

- `messages.jsonl` for external messages injected into the scenario.
- `scenarios.json` for the ordered clock, ingest, task-result, and due-task events.
- `task_results.jsonl` for partial, failed, empty-complete, and successful executor outcomes.
- `processor_stubs.jsonl` for deterministic test-only decisions, including every task-returned message.
- `expected.jsonl` for exact subscription, relationship, task, and delivery assertions.
- `provenance.jsonl` for source classification, source snapshots, source locations, and transformations.

The runner releases a task result only when its scenario emits the corresponding `inject_tool_result` event. Returned messages are persisted and flow through unified ingest. In the holdout cascade, the first successful due task returns a Q-company quarterly report. That message fulfills its subscription and creates a separately scheduled earnings-call subscription. A second successful due task returns the call materials and fulfills the new subscription.

## Processor and gold isolation

Deterministic replay uses the compatible `analyze(message, active_subscriptions, now)` processor surface and `processor_stubs.jsonl` rows marked `fixture_stub_not_model_result`. Each input or task-returned message has exactly one deterministic decision row. The live processor uses the discovery → matching stages described in the [model guide](message-tree-model.md). Existing fixture rows and historical verdicts retain their original provenance. Generated evidence contains only `quote` and optional `field`, and each quote is copied from one continuous source excerpt.

The gold assertions live only in `expected.jsonl`. Neither gold, source provenance, scenario event directives, nor unreleased task results belong in the processor request. Split assignment is by full scenario chain. Message IDs and task-result IDs are split-local.

## Provenance

`real` rows retain selected news archive item fields exactly, including title, summary, source, URL, category, and publication metadata when present. Title-only items retain an empty body and null `t_event`. Their `t_ingest` comes from the archive digest filename time.

`derived_synthetic` rows are based on selected calendar ledger records. The `source_record` preserves the archived `title`, `evidence_summary`, `start`, and `source_urls` exactly. The replay message uses archived `start` as `t_event` and the archive observation time as `t_ingest`. This provenance `start` remains the original event timestamp under the quote-only decision contract. Calendar event identifiers, account identifiers, and sync metadata are excluded.

`engineering_synthetic` rows exercise lifecycle and boundary behavior. They make no claim that the described events are real.

The news archive `飞书每日新闻_2026-08-09至2026-12-12.zip` has SHA-256 `b43a3c764edb2880ae173aea8fa9c521305ad840c98606743d99d1ec2477b232` and 121 file entries. Its actual `items` total is 1,163 while declared `item_count` totals 1,161. The files `2026-09-02-1900.json` and `2026-09-09-1900.json` each contain one more item than declared.

The calendar archive `market-calendar-dsh-migration-20261210-200730.zip` has SHA-256 `3cdf96c1e07730597898352cf58b1cfd75f112e3f1fcbbb4ee9c839fe6b7ae1f`, 89 file entries, and 354 ledger events. Selected source indices are 322, 352, and 353.

## Rebuild and validation

The checked-in package is generated from curated snapshots, so normal tests do not need the source ZIPs.

```sh
python3 scripts/message_tree_fixtures.py --output message_tree/testdata
python3 -m unittest message_tree.tests.test_fixtures -v
python3 scripts/message_tree_fixtures.py --verify-sources NEWS_ZIP CALENDAR_ZIP
```

Replay each split with the real stub-mode runner and a new output directory:

```sh
python3 -m message_tree.cli replay --fixtures message_tree/testdata --split development --output /tmp/message-tree-development --mode stub
python3 -m message_tree.cli replay --fixtures message_tree/testdata --split holdout --output /tmp/message-tree-holdout --mode stub
```

The validator checks schemas, chronological event order, message and provenance coverage, source classifications, exact gold keys, processor stub coverage, source archive totals, and split isolation. The generator checks source ZIP digests and record totals without extracting files.
