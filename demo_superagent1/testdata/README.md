# Synthetic tag workflow fixtures

This directory holds the 36-message batch, its evaluator manifest, and the A/B/C source generators. [`examples/`](examples/) holds the three-message quickstart input and the Terra evaluation inputs and labels. The [fixture contract tests](../tests/test_fixtures.py) live with the other SA1 tests.

Run these commands from the repository root. The scripts use only the Python standard library and make no network requests.

```sh
python3 -m demo_superagent1.testdata.generate
python3 demo_superagent1/testdata/sim_source_a.py
python3 demo_superagent1/testdata/sim_source_b.py
python3 demo_superagent1/testdata/sim_source_c.py
python3 -B -m unittest -v demo_superagent1.tests.test_fixtures
```

The generation command replaces [messages.jsonl](messages.jsonl) and [manifest.json](manifest.json) with deterministic output. The [A](sim_source_a.py), [B](sim_source_b.py), and [C](sim_source_c.py) commands each print their own 12 JSONL messages to stdout: structured release and filing records, watchlist search excerpts, and unscreened trade or local reporting, respectively. All events, release values, and URLs are fictional; company names, tickers, and research concepts can be real. The reserved `.example` URLs identify fixture records, not external evidence for the fictional events.

The corpus has two messages per calendar month from January 2025 through June 2026, ordered by UTC publication timestamp. Use that order when replaying the corpus. The first six are mutually distinct cold starts, the next 18 relate to those concepts, and the final 12 interleave six unrelated items and six distinct new-tag research cases. `unrelated` means no valid reuse of the earlier primary concept; it can still warrant a proposal of its own. `new_tag` deliberately tests semantic separation or normalization during review rather than skipping review. When evaluating real research, look up terminology or scope independently; do not treat any search result as corroboration of a fixture event.

The manifest is a direct message-ID map for evaluators only; never feed it to the tagging model or worker. Score whether the primary concept is captured with its expected kind, whether the quote is verbatim in the message, whether a related event reuses the concept (or attaches to its pending review), and whether a near-neighbor is kept distinct. `expected_concept` names the primary concept, not an exhaustive list of tags. `expected_aliases` lists acceptable variants in context, not mandatory tags. `forbidden_tags` names incorrect substitutes for the primary concept; a secondary tag grounded independently in the text can still be valid where noted in `boundary`. `prior_message_id` points to the first evidence for a related case.

| Group | Human sample IDs |
| --- | --- |
| Cold | `sim-a-01`, `sim-b-01`, `sim-c-01` |
| Related | `sim-b-03`, `sim-c-03`, `sim-a-05` |
| Unrelated | `sim-a-09`, `sim-c-09`, `sim-b-10` |
| New tag | `sim-b-09`, `sim-a-10`, `sim-c-10` |
