"""Replay a JSONL batch through the serial MVP2 and print a result per message."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from demo_superagent1.durable_pipeline import coordinator_lock
from demo_superagent1.model import ModelAdapter
from scripts.run_live import chronological, normalize_message

from .mvp import Pipeline


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jsonl', type=Path, help='input messages; processed by published_at')
    parser.add_argument('--db', default='artifacts/sa1-mvp2/mvp2.sqlite', help='dedicated MVP2 SQLite database')
    parser.add_argument('--retry-failed', action='store_true', help='retry failed messages from this input')
    args = parser.parse_args(argv)
    os.environ.setdefault('LLM_MODEL', 'gpt-6.1-terra')
    os.environ.setdefault('LLM_REASONING_EFFORT', 'low')
    os.environ.setdefault('LLM_API', 'openai-responses')
    os.environ['LLM_TOOL_CONCURRENCY'] = '1'
    failed = False
    try:
        with args.jsonl.open(encoding='utf-8') as source:
            messages = sorted((normalize_message(json.loads(line)) for line in source if line.strip()),
                              key=chronological)
        with coordinator_lock(args.db), closing(sqlite3.connect(args.db)) as db:
            model = ModelAdapter('live')
            app = Pipeline(db, model, model)
            for message in messages:
                result = app.process(message, retry_failed=args.retry_failed)
                failed |= result['status'] == 'failed'
                print(json.dumps(result, ensure_ascii=False), flush=True)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f'{exc}\n')
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
