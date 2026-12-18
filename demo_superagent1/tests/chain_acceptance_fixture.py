"""Shared offline fixtures for persistent proposal-chain acceptance tests."""
from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path

from demo_superagent1.durable_pipeline import enqueue, run_pipeline, sqlite_delivery
from demo_superagent1.db import Database
from demo_superagent1.model import ModelAdapter, ModelResult


def proposal(name: str) -> dict:
    return {
        'name': name,
        'kind': 'theme',
        'quote': name,
        'scope_hint': f'{name} scope',
    }


def message(mid: str, *names: str) -> dict:
    body = ' '.join(names)
    return {'id': mid, 'title': body, 'body': body}


class ChainAcceptanceModel(ModelAdapter):
    """Deterministic fake adapter with hooks at business model boundaries."""

    def __init__(self, proposals_by_message, *, plan, review=None, review_completed=None):
        super().__init__('fake')
        self.proposals_by_message = proposals_by_message
        self.plan = plan
        self.review_hook = review
        self.review_completed_hook = review_completed

    def tag(self, incoming, index, feedback=None):
        return ModelResult(
            {'tags': [], 'proposals': self.proposals_by_message[incoming['id']]},
            'fake', self.model, 'offline acceptance tagger', 0,
        )

    def plan_proposal(self, item, incoming, context, *, previous_result=None):
        response = self.plan(item, incoming, context)
        return ModelResult(response, 'fake', self.model, 'offline acceptance router', 0)

    def review(self, ticket, evidence, index, feedback=None, history_lookup=None):
        if self.review_hook is not None:
            self.review_hook(ticket, evidence)
        name = ticket['proposed_name']
        result = ModelResult({
            'decision': 'approve',
            'tag_name': name,
            'kind': ticket['kind'],
            'aliases': [],
            'one_liner': f'Acceptance fixture for {name}',
            'scope_hint': ticket.get('scope_hint') or f'{name} scope',
            'research_body': f'Offline review fixture for {name}.',
            'citations': [],
            'external_citations': [
                {'source_url': 'https://fixture.example/chain', 'quote': f'Fixture evidence for {name}',
                 'source_type': 'fixture'}
            ],
        }, 'fake', self.model, 'offline acceptance worker', 0)
        if self.review_completed_hook is not None:
            self.review_completed_hook(ticket, evidence)
        return result


class ChainAcceptanceFixture:
    def __init__(self, directory: Path):
        directory.mkdir(parents=True, exist_ok=True)
        self.database_path = directory / 'source.sqlite'
        self.sink_path = directory / 'sink.sqlite'
        self.db = Database(self.database_path)

    def close(self):
        self.db.close()

    def enqueue(self, *messages):
        return [enqueue(self.db, row) for row in messages]

    def run(self, model, **options):
        deliver = options.pop('deliver', lambda payload: sqlite_delivery(self.sink_path, payload))
        return run_pipeline(self.db, model, deliver, poll_interval=0.01, **options)

    def route_rows(self):
        return [dict(row) for row in self.db.all('SELECT * FROM proposal_routes ORDER BY id')]

    def wait_for_route(self, mid, *, state=None, action=None, timeout=5):
        """Wait until a committed route projection is visible to another connection."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with closing(sqlite3.connect(self.database_path, timeout=1)) as connection:
                connection.execute('PRAGMA busy_timeout=1000')
                connection.row_factory = sqlite3.Row
                rows = connection.execute(
                    'SELECT * FROM proposal_routes WHERE mid=? ORDER BY id', (mid,)
                ).fetchall()
            for row in rows:
                if state is not None and row['state'] != state:
                    continue
                if action is not None and row['action'] != action:
                    continue
                return dict(row)
            time.sleep(0.01)
        raise AssertionError(f'proposal route for {mid!r} did not reach state={state!r}, action={action!r}')


class EventLog:
    """Thread-safe ordered events used to verify actual overlap and release order."""

    def __init__(self):
        self._lock = threading.Lock()
        self.events = []

    def add(self, name):
        with self._lock:
            self.events.append(name)

    def snapshot(self):
        with self._lock:
            return list(self.events)


def deliver_to_sqlite(fixture: ChainAcceptanceFixture, event_log: EventLog, delivered: dict):
    def deliver(payload):
        if payload['message_id'] == 'C':
            event_log.add('C-delivering')
        receipt = sqlite_delivery(fixture.sink_path, payload)
        if payload['message_id'] == 'C':
            delivered['C'].set()
        return receipt

    return deliver
