"""Prepare, validate and commit review work in claim order."""
from __future__ import annotations

import json
from collections import deque
from concurrent.futures import Executor, ThreadPoolExecutor
from dataclasses import dataclass, replace
from time import monotonic
from uuid import uuid4

from ..config import REPAIR_LIMIT, review_concurrency, review_retries
from ..db import Database, now
from ..model import ModelAdapter, ModelResult
from ..output_repair import apply_repair_response, format_error as _format_error
from ..tag_history import tag_history
from .group_research import eligible_group_review
from .handoff import refresh_worker_handoff
from .ledger import (_json, _payload_fingerprint, _stored_worker_result, archive_session,
                     record_model, set_stage)
from .tickets import list_pending_tickets, load_index, ticket_detail, ticket_review_state
from .worker import (MissingMaterials, WorkerFormatError, WorkerKindConflict, WorkerRewriteRequired,
                     _check_worker_output_fields, _merge_materials, _missing_materials,
                     apply_worker_decision, validate_worker_decision)


def _transport_exhausted(result: ModelResult) -> bool:
    return (any(row.get('exhausted') for row in result.requests or [])
            or any(row.get('exhausted') for call in result.tool_calls or [] for row in call.get('requests', [])))


def _review_tickets(db, model, tickets, *, prepared=None, write_guard=None):
    output = []
    touched_messages = set()
    for ticket in tickets:
        tid = ticket['id']
        evidence_rows = db.all('SELECT DISTINCT message_id FROM ticket_evidence WHERE ticket_id=?', (tid,))
        detail, index, original_id, original, resume = prepared
        ticket = {key: value for key, value in detail.items() if key != 'evidence'}
        role = f'worker:{tid}'
        touched_messages.update(row['message_id'] for row in evidence_rows)
        rid, current = original_id, original
        repair_id = repair_mode = supplement_id = None
        repair_fields = []

        def apply(result):
            if result.error:
                if _format_error(result.error):
                    raise WorkerFormatError(result.error)
                raise ValueError(result.error)
            return apply_worker_decision(db, tid, result.payload, model_result=result, write_guard=write_guard)

        def apply_or_supplement(result):
            nonlocal rid, current, supplement_id
            try:
                if not result.error and result.mode == 'live':
                    try:
                        _check_worker_output_fields(result.payload, ticket['kind'])
                    except WorkerRewriteRequired as rewrite:
                        try:
                            validate_worker_decision(db, ticket, result.payload, live=True, evidence=detail['evidence'])
                        except WorkerFormatError as issues:
                            feedback = {**rewrite.feedback, **issues.feedback}
                            raise WorkerRewriteRequired('；'.join(feedback.values()), feedback) from issues
                        raise
                return apply(result)
            except MissingMaterials as exc:
                base_id = rid
                saved = _stored_worker_result(db, role + ':citation-supplement', original_id=original_id) if resume else None
                if (saved and saved[2].get('base_model_run_id') == base_id and
                        (not saved[1].error or _format_error(saved[1].error))):
                    supplement_id, supplemented, _ = saved
                else:
                    previous_research = [*(original.tool_calls or [])]
                    if result is not original:
                        previous_research.extend(result.tool_calls or [])
                    supplemented = model.supplement_review(dict(ticket), detail['evidence'], index,
                                                          result.payload, previous_research, exc.fields)
                    supplement_id = record_model(db, role + ':citation-supplement', supplemented, repair={
                        'original_model_run_id': original_id, 'base_model_run_id': base_id,
                        'missing_fields': exc.fields})
                rid, current = supplement_id, supplemented
                if supplemented.error and not _format_error(supplemented.error):
                    raise ValueError(supplemented.error)
                revised = _merge_materials(result.payload, supplemented.payload or {})
                if missing := _missing_materials(revised.get('external_citations')):
                    rejected = {**revised, 'decision': 'reject',
                                'research_body': revised['research_body'] + '\n\n补充后仍缺少：' + '、'.join(missing),
                                'material_rejection': {'missing_fields': missing, 'original_decision': result.payload['decision']}}
                    return apply_worker_decision(db, tid, rejected, write_guard=write_guard)
                return apply_worker_decision(db, tid, revised, model_result=result, write_guard=write_guard)

        try:
            draft = original.payload if isinstance(original.payload, dict) else None
            candidate = original
            patch_error = None
            rewrite_source = None
            for attempt in range(REPAIR_LIMIT + 1):
                try:
                    if patch_error:
                        raise patch_error
                    result_item = apply_or_supplement(candidate)
                    break
                except WorkerFormatError as exc:
                    db.conn.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?',
                                    ('worker validation: ' + str(exc), rid))
                    db.conn.commit()
                    if attempt == REPAIR_LIMIT:
                        raise
                    feedback = exc.feedback if patch_error is None else {**feedback, '': str(exc)}
                    if isinstance(exc, WorkerRewriteRequired) and rewrite_source is None:
                        rewrite_source = candidate.payload
                    repair_mode = ('rewrite' if rewrite_source is not None else
                                   'fields' if draft is not None else 'regenerate')
                    repair_fields = [path for path in feedback if path] if repair_mode != 'rewrite' else []
                    repair_audit = {'original_model_run_id': original_id, 'mode': repair_mode, 'fields': repair_fields,
                                    'attempt': attempt + 1, 'validation_feedback': feedback}
                    saved = (_stored_worker_result(db, role + ':format-repair', original_id=original_id,
                                                   repair_attempt=attempt + 1) if resume else None)
                    if (saved and saved[2].get('mode') == repair_mode and
                            (not saved[1].error or _format_error(saved[1].error))):
                        repair_id, repaired, _ = saved
                    else:
                        repaired = model.repair_review(dict(ticket), detail['evidence'], index, original, feedback,
                                                       draft=rewrite_source if repair_mode == 'rewrite' else draft,
                                                       rewrite=repair_mode == 'rewrite')
                        repair_id = record_model(db, role + ':format-repair', repaired, repair=repair_audit)
                    rid, current = repair_id, repaired
                    patch_error = None
                    if repaired.error and not _format_error(repaired.error):
                        raise ValueError(repaired.error)
                    if draft is None or repair_mode == 'rewrite':
                        if isinstance(repaired.payload, dict) and not repaired.error:
                            draft = repaired.payload
                        candidate = repaired
                    else:
                        try:
                            if repaired.error:
                                raise ValueError(repaired.error)
                            draft = apply_repair_response(draft, repaired.payload, repair_fields)
                        except ValueError as error:
                            patch_error = WorkerFormatError(str(error))
                        candidate = replace(repaired, payload=draft, error=None)
            result_item.update(model_run_id=rid)
            if repair_id:
                result_item.update(original_model_run_id=original_id, repair_mode=repair_mode, repair_fields=repair_fields)
            if supplement_id:
                result_item.update(original_model_run_id=original_id, supplement_model_run_id=supplement_id)
            for row in evidence_rows:
                set_stage(db, row['message_id'], 'worker', 'completed',
                          result={'ticket_id': tid, 'decision_id': result_item.get('decision_id')})
                archive_session(db, row['message_id'])
            output.append(result_item)
        except ValueError as exc:
            error = str(exc)
            failure = {'failure_kind': ('kind_conflict' if isinstance(exc, WorkerKindConflict) else
                                         'format' if isinstance(exc, WorkerFormatError) else
                                        'transport' if _transport_exhausted(current) else
                                        'operational_limit' if error.startswith('worker operational limit:') else 'worker_error'),
                        'error': error, 'original_model_run_id': original_id}
            if isinstance(exc, WorkerKindConflict):
                failure.update(exc.details)
            if repair_id:
                failure.update(repair_model_run_id=repair_id, repair_mode=repair_mode, repair_fields=repair_fields)
            if supplement_id:
                failure['supplement_model_run_id'] = supplement_id
            with db.transaction(immediate=True) as c:
                write_guard()
                c.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?', ('worker validation: ' + error, rid))
                c.execute("UPDATE tickets SET status='failed',research_body=?,decision_json=?,last_activity_at=? WHERE id=?",
                          (error, _json(failure), now(), tid))
                for row in evidence_rows:
                    set_stage(db, row['message_id'], 'worker', 'failed', result={'ticket_id': tid}, error=error, commit=False)
            output.append({'ticket_id': tid, 'status': 'failed', 'model_run_id': rid, **failure})
    for mid in sorted(touched_messages):
        refresh_worker_handoff(db, mid)
    return output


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
        from ..objects import load_object_index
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
        if ticket.get('group_id') or ticket['status'] == 'running' or previous is not None:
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
                 concurrency: int | None = None, max_re_reviews: int | None = None) -> list[dict]:
    concurrency = review_concurrency(concurrency)
    if concurrency < 1:
        raise ValueError('review concurrency must be positive')
    max_re_reviews = review_retries(max_re_reviews)
    coordinator = ReviewCoordinator(db, model, max_re_reviews=max_re_reviews)
    tickets = coordinator.candidates(retry_failed)
    if concurrency == 1:
        return [coordinator.commit(claim, coordinator.prepare_serial(claim))
                for ticket in tickets if (claim := coordinator.claim(ticket)) is not None]
    if db.path != ':memory:':
        db.conn.execute('PRAGMA journal_mode=WAL').fetchone()
    output = []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        pending = deque()

        def enqueue():
            active = [claim.ticket for claim, _ in pending]
            while (ticket := next((ticket for ticket in tickets if eligible_group_review(ticket, active)), None)):
                tickets.remove(ticket)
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
