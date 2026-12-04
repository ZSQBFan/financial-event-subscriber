"""Bounded review workers and an ordered SQLite commit coordinator."""
from __future__ import annotations

import json
import os
from collections import deque
from concurrent.futures import Executor, ThreadPoolExecutor
from dataclasses import dataclass
from time import monotonic
from uuid import uuid4

from .db import Database
from .model import ModelAdapter, ModelResult
from .pipeline import (_format_error, _payload_fingerprint, _review_tickets, _stored_worker_result,
                       list_pending_tickets, load_index, record_model, set_stage, tag_history,
                       ticket_detail, ticket_review_state)


class StaleReview(RuntimeError):
    pass


class SupersededReview(RuntimeError):
    pass


@dataclass
class Claim:
    ticket: dict
    token: str
    started: float

    @property
    def ticket_id(self):
        return self.ticket['id']


@dataclass
class Review:
    detail: dict
    index: list[dict]
    version: str
    checkpoint_version: str
    history: list
    result: ModelResult
    checkpoint_id: str | None = None


def _snapshot(db: Database, tid: str):
    detail = ticket_detail(db, tid)
    if detail['kind'] == 'object':
        from .objects import load_object_index
        index = load_object_index(db)
    else:
        index = load_index(db)
    for evidence in detail['evidence']:
        evidence['observed_tags'] = [row['tag_name'] for row in db.all(
            'SELECT mt.tag_name FROM message_tags mt JOIN tags t ON t.name=mt.tag_name '
            "WHERE mt.message_id=? AND t.status='active' ORDER BY mt.tag_name", (evidence['message_id'],))]
    rows = db.all('''SELECT m.id, m.content_hash, m.revision, m.status, p.id AS proposal_id,
                            p.status AS proposal_status, p.raw_json, e.ticket_id, e.quote, e.why,
                            CASE WHEN t.status IN ('queued','running','failed') THEN 'open' ELSE t.status END AS ticket_state
                     FROM ticket_evidence e JOIN tag_proposals p ON p.id=e.proposal_id
                     JOIN tickets t ON t.id=e.ticket_id JOIN messages m ON m.id=e.message_id
                     WHERE e.message_id IN (SELECT message_id FROM ticket_evidence WHERE ticket_id=?)
                        OR e.proposal_id IN (SELECT proposal_id FROM ticket_evidence WHERE ticket_id=?)
                     ORDER BY m.id,p.id,e.ticket_id''', (tid, tid))
    # Inactive canonical names can also block a new tag. Include them in the guard.
    inactive = [tuple(row) for row in db.all("SELECT * FROM tags WHERE status!='active' ORDER BY name")]
    stable_ticket = {key: value for key, value in detail.items()
                     if key not in {'status', 'research_body', 'decision_json', 'last_activity_at', 'completed_at'}}
    base = {'ticket': stable_ticket, 'index': index, 'inactive': inactive}
    checkpoint = _payload_fingerprint({**base, 'related_evidence': [
        {key: row[key] for key in row.keys() if key != 'status'} for row in rows]})
    version = _payload_fingerprint({**base, 'ticket': detail, 'related_evidence': [tuple(row) for row in rows]})
    return detail, index, version, checkpoint


def _history_matches(db: Database, tid: str, observations: list) -> bool:
    return all(tag_history(db, tid, names) == result for names, result in observations)


class ReviewCoordinator:
    def __init__(self, db: Database, model: ModelAdapter, max_re_reviews: int = 2):
        self.db = db
        self.model = model
        self.max_re_reviews = max_re_reviews

    def candidates(self, retry_failed: bool = False):
        tickets = list_pending_tickets(self.db)
        if retry_failed:
            tickets += [dict(row) for row in self.db.all("SELECT * FROM tickets WHERE status='failed' ORDER BY created_at,id")
                        if ticket_review_state(row, self.db) == 'failed']
        return tickets

    def claim(self, ticket: dict) -> Claim | None:
        db, tid = self.db, ticket['id']
        token = uuid4().hex
        with db.transaction(immediate=True) as conn:
            current = dict(db.one('SELECT * FROM tickets WHERE id=?', (tid,)))
            if current['status'] == 'completed' or (current['status'] == 'failed' and ticket['status'] != 'failed'):
                return None
            for row in db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (tid,)):
                set_stage(db, row['message_id'], 'worker', 'running', result={'ticket_id': tid}, commit=False)
            conn.execute("UPDATE tickets SET status='running' WHERE id=?", (tid,))
            conn.execute('INSERT INTO review_claims VALUES(?,?) ON CONFLICT(ticket_id) DO UPDATE SET token=excluded.token',
                         (tid, token))
        return Claim(current, token, monotonic())

    def submit(self, executor: Executor, claim: Claim):
        path = self.db.path
        image = self.db.conn.serialize() if path == ':memory:' else None
        return executor.submit(self._read_review, path, image, claim)

    def _read_review(self, path: str, image: bytes | None, claim: Claim):
        with Database.review_reader(path, image) as reader:
            return self._prepare(reader, claim)

    def _prepare(self, reader: Database, claim: Claim, previous: Review | None = None) -> Review:
        ticket, tid = claim.ticket, claim.ticket_id
        detail, index, version, checkpoint_version = _snapshot(reader, tid)
        history = []
        last_failure = json.loads(ticket['decision_json'] or '{}')
        resume = ticket['status'] == 'running' or (ticket['status'] == 'failed' and
                  last_failure.get('failure_kind') == 'transport')
        if resume and previous is None:
            saved = _stored_worker_result(reader, f'worker:{tid}')
            if saved:
                rid, result, metadata = saved
                if metadata.get('checkpoint_version') == checkpoint_version and (not result.error or _format_error(result.error)):
                    history = metadata.get('history_queries', [])
                    if _history_matches(reader, tid, history):
                        return Review(detail, index, version, checkpoint_version, history, result, rid)
        if ticket['status'] == 'running' or previous is not None:
            ticket = {**detail, 'status': ticket['status']}
            ticket.pop('evidence')

        def lookup(names):
            value = tag_history(reader, tid, names)
            history.append([names, value])
            return value

        feedback = claim.ticket['research_body'] if claim.ticket['status'] == 'failed' else None
        if previous is not None and previous.result.mode == 'live' and previous.result.tool_calls:
            prior_web = [call for call in previous.result.tool_calls
                         if call['name'] in ('web_search', 'web_fetch') and not call['result'].get('error')]
            result = self.model.reconsider_review(dict(ticket), detail['evidence'], index, feedback, lookup, prior_web)
        else:
            result = self.model.review(dict(ticket), detail['evidence'], index, feedback, lookup)
        return Review(detail, index, version, checkpoint_version, history, result)

    def prepare_serial(self, claim: Claim, previous: Review | None = None) -> Review:
        # File readers have a separate connection even during re-review. For an
        # ephemeral database use a detached image, keeping the writer available.
        path = self.db.path
        image = self.db.conn.serialize() if path == ':memory:' else None
        with Database.review_reader(path, image) as reader:
            return self._prepare(reader, claim, previous)

    def commit(self, claim: Claim, review: Review) -> dict:
        db, tid = self.db, claim.ticket_id
        conflicts = 0

        def check_owner():
            row = db.one('SELECT token FROM review_claims WHERE ticket_id=?', (tid,))
            ticket = db.one('SELECT status FROM tickets WHERE id=?', (tid,))
            if not row or row['token'] != claim.token or ticket['status'] == 'completed':
                raise SupersededReview(tid)

        def guard():
            check_owner()
            if (_snapshot(db, tid)[2] != review.version or not _history_matches(db, tid, review.history)):
                raise StaleReview(tid)

        def finish(row):
            return {**row, 'conflicts': conflicts, 're_reviews': min(conflicts, self.max_re_reviews),
                    'completion_ms': (monotonic() - claim.started) * 1000}

        while True:
            try:
                check_owner()
                rid = review.checkpoint_id or record_model(db, f'worker:{tid}', review.result, repair={
                    'snapshot_version': review.version, 'checkpoint_version': review.checkpoint_version,
                    'history_queries': review.history})
                guard()
                prepared = review.detail, review.index, rid, review.result, bool(review.checkpoint_id)
                output, = _review_tickets(db, self.model, [claim.ticket], prepared=prepared, write_guard=guard)
            except SupersededReview:
                return finish({'ticket_id': tid, 'status': 'superseded'})
            except StaleReview:
                conflicts += 1
                with db.transaction(immediate=True) as conn:
                    conn.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?', ('stale review snapshot', rid))
                    if conflicts > self.max_re_reviews:
                        try:
                            check_owner()
                        except SupersededReview:
                            return finish({'ticket_id': tid, 'status': 'superseded'})
                        error = 'review snapshot changed beyond the retry limit'
                        failure = json.dumps({'failure_kind': 'snapshot_conflict', 'error': error})
                        conn.execute("UPDATE tickets SET status='failed',decision_json=?,research_body=? WHERE id=?",
                                     (failure, error, tid))
                        for evidence in db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (tid,)):
                            set_stage(db, evidence['message_id'], 'worker', 'failed', result={'ticket_id': tid},
                                      error=error, commit=False)
                        conn.execute('DELETE FROM review_claims WHERE ticket_id=? AND token=?', (tid, claim.token))
                if conflicts > self.max_re_reviews:
                    return finish({'ticket_id': tid, 'status': 'failed', 'failure_kind': 'snapshot_conflict'})
                review = self.prepare_serial(claim, review)
            else:
                with db.transaction(immediate=True) as conn:
                    conn.execute('DELETE FROM review_claims WHERE ticket_id=? AND token=?', (tid, claim.token))
                return finish(output)


def review_batch(db: Database, model: ModelAdapter, retry_failed: bool = False, *,
                 concurrency: int | None = None) -> list[dict]:
    concurrency = int(os.getenv('LLM_REVIEW_CONCURRENCY', '4')) if concurrency is None else concurrency
    if concurrency < 1:
        raise ValueError('review concurrency must be positive')
    max_re_reviews = int(os.getenv('LLM_MAX_RE_REVIEWS', '2'))
    if max_re_reviews < 0:
        raise ValueError('max re-reviews must be nonnegative')
    coordinator = ReviewCoordinator(db, model, max_re_reviews=max_re_reviews)
    tickets = iter(coordinator.candidates(retry_failed))
    if concurrency == 1:
        return [coordinator.commit(claim, coordinator.prepare_serial(claim))
                for ticket in tickets if (claim := coordinator.claim(ticket)) is not None]
    if db.path != ':memory:':
        db.conn.execute('PRAGMA journal_mode=WAL').fetchone()
    output = []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        pending = deque()

        def enqueue():
            for ticket in tickets:
                if (claim := coordinator.claim(ticket)) is not None:
                    pending.append((claim, coordinator.submit(executor, claim)))
                    break

        for _ in range(concurrency):
            enqueue()
        while pending:
            claim, future = pending.popleft()
            output.append(coordinator.commit(claim, future.result()))
            enqueue()
    return output
