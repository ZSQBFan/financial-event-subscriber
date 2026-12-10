"""Single-host SQLite scheduler with an inbox and an at-least-once outbox."""
from __future__ import annotations

import json
import os
import sqlite3
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from pathlib import Path
from threading import BoundedSemaphore, Event

from ..config import (DELIVERY_ATTEMPTS, POLL_INTERVAL, review_concurrency, review_retries,
                      tagger_concurrency, window_multiplier)
from ..db import Database, content_hash, now
from ..model import model_attempt_slot
from ..objects import load_object_index
from .handoff import handoff_is_eligible, refresh_worker_handoff
from .intake import finish_intake, intake_steps, needs_tagger, prepare_tagger
from .model_wait import PendingModelWork, TaggerCall
from .ledger import stage_row
from .group_research import eligible_group_review
from .review import ReviewCoordinator
from .tickets import ticket_review_state


def enqueue(db: Database, message: dict) -> dict:
    if not isinstance(message, dict) or not isinstance(message.get('id'), str) or not message['id'].strip():
        raise ValueError('inbox message requires a nonempty string id')
    for key in ('origin', 'etype', 'title', 'body'):
        if key in message and not isinstance(message[key], str):
            raise ValueError(f'inbox message {key} must be a string')
    message = {'revision': 1, **message}
    mid = message['id']
    fingerprint = content_hash(message)
    payload = json.dumps(message, ensure_ascii=False, sort_keys=True)
    with db.transaction(immediate=True) as conn:
        saved = db.one('SELECT payload_hash,status FROM pipeline_inbox WHERE message_id=?', (mid,))
        existing = db.one('SELECT content_hash FROM messages WHERE id=?', (mid,))
        if ((saved and saved['payload_hash'] != fingerprint) or
                (existing and existing['content_hash'] != fingerprint)):
            raise ValueError(f'immutable message conflict: {mid}')
        if saved:
            return {'message_id': mid, 'inserted': False, 'status': saved['status']}
        conn.execute('INSERT INTO pipeline_inbox(message_id,payload_json,payload_hash,status,updated_at) VALUES(?,?,?,?,?)',
                     (mid, payload, fingerprint, 'queued', now()))
    return {'message_id': mid, 'inserted': True, 'status': 'queued'}


@contextmanager
def coordinator_lock(path: str | Path):
    import fcntl

    if str(path) == ':memory:':
        yield
        return
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = path.with_suffix(path.suffix + '.scheduler.lock')
    with lock.open('a') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('another scheduler or batch writer owns this database') from exc
        yield


def sqlite_delivery(path: str | Path, payload: dict) -> dict:
    """Commit the sink's effect and deduplication key in one transaction."""
    event_id = payload['event_id']
    body = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    conn = sqlite3.connect(path)
    try:
        with conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS consumed_handoffs (
                          event_id TEXT PRIMARY KEY, payload_json TEXT NOT NULL, received_at TEXT NOT NULL)''')
            inserted = conn.execute('INSERT OR IGNORE INTO consumed_handoffs VALUES(?,?,?)',
                                    (event_id, body, now())).rowcount
            saved = conn.execute('SELECT payload_json FROM consumed_handoffs WHERE event_id=?', (event_id,)).fetchone()
            if saved[0] != body:
                raise ValueError(f'conflicting handoff payload: {event_id}')
        return {'event_id': event_id, 'duplicate': not bool(inserted)}
    finally:
        conn.close()


def _recover(db, retry_failed):
    with db.transaction(immediate=True) as conn:
        for table in ('pipeline_inbox', 'handoff_delivery'):
            conn.execute(f"UPDATE {table} SET status='queued' WHERE status='running'")
            if retry_failed:
                conn.execute(f"UPDATE {table} SET status='queued',attempts=0,error=NULL WHERE status='failed'")
        # Reconcile old projections that treated terminal failures as open reviews.
        conn.execute("""INSERT OR IGNORE INTO handoff_refresh_queue(message_id)
                        SELECT m.id FROM messages m WHERE m.status='waiting_review'
                        AND EXISTS (SELECT 1 FROM ticket_evidence e JOIN tickets t ON t.id=e.ticket_id
                                    WHERE e.message_id=m.id AND t.status='failed')
                        AND NOT EXISTS (SELECT 1 FROM ticket_evidence e JOIN tickets t ON t.id=e.ticket_id
                                        WHERE e.message_id=m.id AND t.status IN ('queued','running'))""")
        conn.execute('''INSERT OR IGNORE INTO handoff_delivery(event_id,status,updated_at)
                        SELECT h.event_id, 'queued', h.created_at FROM handoffs h WHERE h.status='ready' ''')


class Pipeline:
    def __init__(self, db, model, deliver, taggers, reviewers, delivery_limit, retry_failed, *,
                 multiplier, batch_ordered=False, max_re_reviews=None):
        self.db = db
        self.model = model
        self.deliver = deliver
        self.taggers = taggers
        self.reviewers = reviewers
        self.intake_window = taggers * multiplier
        self.review_window = reviewers * multiplier
        self.delivery_limit = delivery_limit
        self.inbox_end = (db.one('SELECT COALESCE(MAX(sequence),0) FROM pipeline_inbox')[0]
                          if batch_ordered else None)
        max_re_reviews = review_retries(max_re_reviews)
        self.review = ReviewCoordinator(db, model, max_re_reviews)
        self.db.conn.execute('CREATE TEMP TABLE IF NOT EXISTS pipeline_review_retry (ticket_id TEXT PRIMARY KEY)')
        with self.db.transaction() as conn:
            conn.execute('DELETE FROM pipeline_review_retry')
            if retry_failed:
                conn.execute("INSERT INTO pipeline_review_retry SELECT id FROM tickets WHERE status='failed'")
        self.intake_jobs = deque()
        self.active_intake = None
        self.review_jobs = deque()
        self.active_review = None
        self.delivery = None
        self.stats = dict(intake_completed=0, intake_failed=0, reviews=0, review_failed=0, review_conflicts=0,
                          re_reviews=0, catalog_addition_reuses=0, delivery_attempts=0, delivered=0, duplicate_receipts=0, delivery_failed=0,
                          peak_intake_jobs=0, peak_review_jobs=0,
                           intake_window=self.intake_window, review_window=self.review_window)

    def _schedule_intake(self, executor):
        db = self.db
        pending = len(self.intake_jobs) + (self.active_intake is not None)
        free = self.intake_window - pending
        if free <= 0:
            return False
        if self.inbox_end is None:
            rows = db.all("SELECT * FROM pipeline_inbox WHERE status='queued' ORDER BY sequence LIMIT ?", (free,))
        else:
            rows = db.all("SELECT * FROM pipeline_inbox WHERE status='queued' AND sequence<=? ORDER BY sequence LIMIT ?",
                          (self.inbox_end, free))
        for row in rows:
            with db.transaction(immediate=True) as conn:
                conn.execute("UPDATE pipeline_inbox SET status='running',attempts=attempts+1,updated_at=? WHERE sequence=?",
                             (now(), row['sequence']))
            message = json.loads(row['payload_json'])
            future = executor.submit(prepare_tagger, self.model, message, load_object_index(db)) if needs_tagger(db, message) else None
            self.intake_jobs.append((row, message, future))
        self.stats['peak_intake_jobs'] = max(self.stats['peak_intake_jobs'], pending + len(rows))
        return bool(rows)

    def _complete_intake(self, tagger_executor, router_executor):
        def submit(request):
            executor = tagger_executor if isinstance(request, TaggerCall) else router_executor
            return executor.submit(request)

        if self.active_intake is None:
            if not self.intake_jobs or (self.intake_jobs[0][2] and not self.intake_jobs[0][2].done()):
                return False
            row, message, future = self.intake_jobs.popleft()
            steps = intake_steps(self.db, message, self.model, prepared=future.result() if future else None)
            self.active_intake = row, PendingModelWork(steps)
        row, work = self.active_intake
        progressed, result = work.advance(submit)
        if result is None:
            return progressed
        self.active_intake = None
        db = self.db
        message_id = row['message_id']
        route = stage_row(db, message_id, 'route')
        failed = not route or route['status'] != 'completed'
        if not failed and result['status'] == 'already_processed':
            tagger = stage_row(db, message_id, 'tagger')
            if tagger and tagger['status'] == 'completed' and tagger['result_json']:
                finish_intake(db, message_id, json.loads(tagger['result_json']), row['payload_hash'])
        status = 'failed' if failed else 'completed'
        error = result.get('error') or '; '.join(result.get('errors', [])) or None
        with db.transaction(immediate=True) as conn:
            conn.execute('UPDATE pipeline_inbox SET status=?,error=?,updated_at=? WHERE sequence=?',
                         (status, error, now(), row['sequence']))
        self.stats[f'intake_{status}'] += 1
        return True

    def _schedule_reviews(self, executor):
        db = self.db
        free = self.review_window - len(self.review_jobs)
        if free <= 0:
            return False
        # Only recover running tickets from earlier processes. Active local
        # claims are the bounded set in review_jobs.
        local = [claim.ticket_id for claim, _ in self.review_jobs]
        marks = ','.join('?' for _ in local)
        exclusion = f'AND id NOT IN ({marks})' if local else ''
        queued = db.all(f"SELECT * FROM tickets WHERE status IN ('queued','running') {exclusion} ORDER BY created_at,id",
                        local)
        retries = db.all('SELECT t.* FROM pipeline_review_retry r JOIN tickets t ON t.id=r.ticket_id ORDER BY t.created_at,t.id')
        # Routing may assign a group to a ticket after its review was claimed.
        active = [dict(row) for row in db.all(f'SELECT group_id FROM tickets WHERE id IN ({marks})', local)]
        # A ticket is durable as soon as its proposal is routed, but reviews
        # must see the full set of proposals routed for that message.
        routing_tickets = set()
        if self.active_intake is not None:
            mid = self.active_intake[0]['message_id']
            routing_tickets = {row['ticket_id'] for row in db.all(
                'SELECT ticket_id FROM ticket_evidence WHERE message_id=?', (mid,))}
        scheduled = 0
        for row, retry in [*((row, False) for row in queued), *((row, True) for row in retries)]:
            ticket = dict(row)
            if ticket['id'] in routing_tickets or not eligible_group_review(ticket, active):
                continue
            if retry:
                with db.transaction() as conn:
                    conn.execute('DELETE FROM pipeline_review_retry WHERE ticket_id=?', (ticket['id'],))
                if ticket['status'] != 'failed' or ticket_review_state(ticket, db) != 'failed':
                    continue
            if claim := self.review.claim(ticket):
                self.review_jobs.append((claim, self.review.submit(executor, claim)))
                active.append(claim.ticket)
                scheduled += 1
                if scheduled == free:
                    break
        self.stats['peak_review_jobs'] = max(self.stats['peak_review_jobs'], len(self.review_jobs))
        return bool(scheduled)

    def _complete_review(self, executor):
        if self.active_review is None:
            if not self.review_jobs or not self.review_jobs[0][1].done():
                return False
            claim, future = self.review_jobs[0]
            self.active_review = PendingModelWork(self.review.commit_steps(claim, future.result()))
        progressed, result = self.active_review.advance(executor.submit)
        if result is None:
            return progressed
        self.active_review = None
        self.review_jobs.popleft()
        self.stats['reviews'] += 1
        self.stats['review_failed'] += result.get('status') == 'failed'
        self.stats['review_conflicts'] += result['conflicts']
        self.stats['re_reviews'] += result['re_reviews']
        self.stats['catalog_addition_reuses'] += result['catalog_addition_reused']
        return True

    def _refresh_handoffs(self):
        db = self.db
        rows = db.all('SELECT message_id FROM handoff_refresh_queue ORDER BY rowid LIMIT 32')
        for row in rows:
            refresh_worker_handoff(db, row['message_id'])
        return bool(rows)

    def _schedule_delivery(self, executor):
        if self.delivery is not None:
            return False
        db = self.db
        with db.transaction(immediate=True) as conn:
            row = db.one('''SELECT h.*,d.attempts FROM handoff_delivery d
                            JOIN handoffs h ON h.event_id=d.event_id WHERE d.status='queued'
                            ORDER BY d.updated_at,d.event_id LIMIT 1''')
            if not row:
                return False
            event_id = row['event_id']
            payload = json.loads(row['payload_json'])
            newer = db.one('SELECT 1 FROM handoffs WHERE message_id=? AND revision>?',
                           (row['message_id'], row['revision']))
            if newer or not handoff_is_eligible(db, row, payload):
                conn.execute("UPDATE handoff_delivery SET status='revoked',updated_at=? WHERE event_id=?", (now(), event_id))
                if not newer and row['status'] == 'ready':
                    conn.execute("UPDATE handoffs SET status='needs_review' WHERE event_id=?", (event_id,))
                return True
            conn.execute("UPDATE handoff_delivery SET status='running',attempts=attempts+1,updated_at=? WHERE event_id=?",
                         (now(), event_id))
        self.stats['delivery_attempts'] += 1
        self.delivery = row, executor.submit(self.deliver, json.loads(row['payload_json']))
        return True

    def _complete_delivery(self):
        if not self.delivery or not self.delivery[1].done():
            return False
        row, future = self.delivery
        self.delivery = None
        error = None
        try:
            receipt = future.result()
            if receipt['event_id'] != row['event_id']:
                raise ValueError('receipt event_id does not match delivery')
        except Exception as exc:
            error = f'{type(exc).__name__}: {exc}'
            status = 'failed' if row['attempts'] + 1 >= self.delivery_limit else 'queued'
            self.stats['delivery_failed'] += status == 'failed'
        else:
            status = 'delivered'
            self.stats['delivered'] += 1
            self.stats['duplicate_receipts'] += bool(receipt.get('duplicate'))
        with self.db.transaction(immediate=True) as conn:
            conn.execute('UPDATE handoff_delivery SET status=?,error=?,updated_at=? WHERE event_id=?',
                         (status, error, now(), row['event_id']))
        return True

    def run(self, watch, stop, poll_interval):
        with (ThreadPoolExecutor(max_workers=self.intake_window, initializer=model_attempt_slot.set,
                                 initargs=(BoundedSemaphore(self.taggers),)) as intake,
              ThreadPoolExecutor(max_workers=1) as router,
              ThreadPoolExecutor(max_workers=self.review_window, initializer=model_attempt_slot.set,
                                 initargs=(BoundedSemaphore(self.reviewers),)) as review,
              ThreadPoolExecutor(max_workers=1) as delivery):
            while True:
                completed = [self._complete_intake(intake, router), self._complete_review(review),
                             self._complete_delivery(), self._refresh_handoffs()]
                if not stop.is_set():
                    completed.append(self._schedule_intake(intake))
                    if self.inbox_end is None or (not self.intake_jobs and self.active_intake is None):
                        completed.append(self._schedule_reviews(review))
                    completed.append(self._schedule_delivery(delivery))
                if any(completed):
                    continue
                heads = []
                if self.active_review is not None:
                    heads.append(self.active_review.future)
                elif self.review_jobs:
                    heads.append(self.review_jobs[0][1])
                if self.active_intake is not None:
                    heads.append(self.active_intake[1].future)
                elif self.intake_jobs and self.intake_jobs[0][2] is not None:
                    heads.append(self.intake_jobs[0][2])
                if self.delivery:
                    heads.append(self.delivery[1])
                if heads:
                    wait(heads, timeout=poll_interval, return_when=FIRST_COMPLETED)
                elif watch and not stop.is_set():
                    stop.wait(poll_interval)
                else:
                    break
        for name, table in (('inbox', 'pipeline_inbox'), ('ticket', 'tickets'), ('delivery', 'handoff_delivery')):
            self.stats[f'{name}_failed_rows'] = self.db.one(f"SELECT count(*) FROM {table} WHERE status='failed'")[0]
        return self.stats


def run_pipeline(db: Database, model, deliver, *, taggers=None, reviewers=None, delivery_limit=DELIVERY_ATTEMPTS,
                 retry_failed=False, watch=False, batch_ordered=False, stop=None, poll_interval=POLL_INTERVAL,
                 max_re_reviews=None, multiplier=None):
    if watch and batch_ordered:
        raise ValueError('batch ordering requires a finite drain')
    taggers = tagger_concurrency(taggers)
    reviewers = review_concurrency(reviewers)
    multiplier = window_multiplier(multiplier)
    max_re_reviews = review_retries(max_re_reviews)
    if min(taggers, reviewers, delivery_limit) < 1 or poll_interval <= 0:
        raise ValueError('worker limits and poll interval must be positive')
    if db.path == ':memory:':
        raise ValueError('the persistent scheduler requires a database file')
    with coordinator_lock(db.path):
        if db.conn.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise ValueError('the persistent scheduler requires SQLite WAL')
        _recover(db, retry_failed)
        return Pipeline(db, model, deliver, taggers, reviewers, delivery_limit, retry_failed,
                        multiplier=multiplier, batch_ordered=batch_ordered, max_re_reviews=max_re_reviews).run(
            watch, stop if stop is not None else Event(), poll_interval)
