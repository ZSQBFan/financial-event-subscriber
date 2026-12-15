# Message Tree replay fixtures

This package contains 21 deterministic event-chain scenarios split by complete scenario between development and holdout. Each split has `messages.jsonl`, `scenarios.json`, `task_results.jsonl`, `expected.jsonl`, `provenance.jsonl`, and `processor_stubs.jsonl`.

`messages.jsonl` contains messages injected directly by scenario events. Fetch results live in `task_results.jsonl` and become available only after the matching `inject_tool_result` event. Returned payloads are persisted and enter the normal unified ingest path. The holdout retrieval chain demonstrates a due task returning a message that fulfills one subscription and creates a later target, followed by a second successful retrieval.

`processor_stubs.jsonl` supplies deterministic test-only decisions for every input and task-returned message. Rows carry `fixture_stub_not_model_result`. The processor entry point remains `analyze(message, active_subscriptions, now)`.

`expected.jsonl` contains exact subscription, edge, task, and delivery assertions. It is physically separate from processor inputs. Split assignment is by complete scenario chain.

Message classes are `real` for archived news items copied without invented text, `derived_synthetic` for calendar-ledger evidence transformed into replay payloads, and `engineering_synthetic` for constructed boundary and task-lifecycle cases. Calendar event/account identifiers and sync metadata are excluded. Provenance retains archive hash, exact member and item/event index, source URLs, source snapshots, and transformation notes.

The news archive has 121 file entries and 1,163 actual `items`, while its declared `item_count` fields sum to 1,161. The two undercounts are documented in `manifest.json`.

Rebuild with `python3 scripts/message_tree_fixtures.py --output message_tree/testdata`. Verify source ZIPs with `python3 scripts/message_tree_fixtures.py --verify-sources NEWS_ZIP CALENDAR_ZIP`. Normal tests use curated portable snapshots and do not require the source archives.
