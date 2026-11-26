"""Helpers shared by the three source simulators."""

import json
import sys


def fixture(source, host, records):
    """Normalize source records to the same seven-field message contract."""
    for number, (date, path, title, body, tickers) in enumerate(records, 1):
        yield {
            "message_id": f"sim-{source.lower()}-{number:02d}",
            "source": source,
            "title": title,
            "body": f"[Synthetic event] {body}",
            "published_at": f"{date}T14:00:00Z",
            "url": f"https://{host}.example/{path}",
            "tickers": list(tickers),
        }


def jsonl(messages):
    return "".join(json.dumps(message, ensure_ascii=True) + "\n" for message in messages)


def emit(messages):
    sys.stdout.write(jsonl(messages))
