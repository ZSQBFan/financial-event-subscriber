"""Single-host SQLite scheduler with an inbox and an at-least-once outbox."""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from threading import BoundedSemaphore, Event, Lock
from time import sleep

from fes_shared.inbox import enqueue as enqueue_inbox

from ..config import (DELIVERY_ATTEMPTS, POLL_INTERVAL, review_concurrency, review_retries,
                      dual_model_concurrency, dual_queue_windows,
                      router_concurrency as configured_router_concurrency,
                      router_window as configured_router_window,
                      router_task_window as configured_router_task_window,
                      tagger_concurrency, window_multiplier)
from ..db import Database, now, stable_id
from ..model import ModelResult, model_attempt_slot
from ..objects import load_object_index
from .handoff import handoff_is_eligible, refresh_worker_handoff
from . import intake
from .intake import (finish_intake, intake_steps, needs_tagger, prepare_tagger,
                      prepared_is_current)
from .model_wait import PendingModelWork, TaggerCall, run_inline
from .dual_provisional import provisional_create_summary, verified_formal_reuse
from .dual_review import ResolvedCatalogRequest, aw_review_steps, cw_review_steps
from .ledger import record_model, set_stage, stage_row, validate_handoff_payload
from .group_research import inspection_links, review_identities
from .review import ReviewCoordinator
from .review_dispatch import ReviewQueue, select_review
from .review_trees import DirectoryTrees, ticket_roots_many
from .tickets import ticket_review_state
from .cw_routing import route_cw_research
from .dual_scheduler import AW_QUEUE, CW_ROUTER_QUEUE, CW_WORKER_QUEUE, DualReviewQueues, DualTicketStore
from .dual_worker import (CW_CONTEXT_POLICY, DualWorkerContractError, TicketContext, build_aw_article_context,
                           catalog_request_fingerprint, validate_ticket_context)
from .path_review import article_structure_errors
from . import chains, routing


def _stored_model_result(db, run_id):
    if not run_id:
        return None
    row = db.one('SELECT * FROM model_runs WHERE id=?', (run_id,))
    if row is None:
        raise ValueError(f'missing persisted model result: {run_id}')
    response = json.loads(row['response_json'] or '{}')
    if 'result_error' not in response:
        raise ValueError(f'model result is not resumable: {run_id}')
    return ModelResult(response.get('payload'), row['mode'], row['model'], row['prompt_text'],
                       row['elapsed_ms'], json.loads(row['usage_json'] or 'null'), response['result_error'],
                       json.loads(row['params_json'] or '{}'), response.get('raw'), response.get('tool_calls'),
                       response.get('requests'), response.get('conversation'))


class _CompositeAttemptSlot:
    """Acquire the Pipeline-wide transport cap and one stage-local cap."""

    def __init__(self, *slots):
        self.slots = slots

    def __enter__(self):
        entered = []
        try:
            for slot in self.slots:
                slot.__enter__()
                entered.append(slot)
        except BaseException:
            for slot in reversed(entered):
                slot.__exit__(*sys.exc_info())
            raise
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        for slot in reversed(self.slots):
            slot.__exit__(exc_type, exc_value, traceback)


def _aw_checkpoint(ticket):
    for candidate in (ticket.get('continuation'), ticket.get('request')):
        while isinstance(candidate, dict):
            if isinstance(candidate.get('article_context'), dict) and isinstance(candidate.get('evidence'), list):
                return candidate
            candidate = candidate.get('checkpoint')
    raise ValueError(f"typed AW checkpoint is missing: {ticket.get('ticket_id')}")


_AW_DISCOVERY_LIMIT = 2


def _settled_path_request(request, output, context, message, nodes, dependencies):
    """An approved path node already consumes its own Tagger CW result."""
    operation = request['operation']
    if operation not in ('create', 'reuse'):
        return False
    ref = request['object_ref']
    matches = [dep for dep in dependencies if dep['request']['object_ref'] == ref
               and (operation == 'reuse' or dep['request']['operation'] == 'create')]
    if len(matches) != 1 or matches[0]['ticket_type'] != 'TAGGER_CW':
        return False
    dep, = matches
    positions = [i for i, node in enumerate(nodes) if node.get('object_ref') == ref]
    if len(positions) != 1:
        return False
    position, = positions
    if not request['quote'] == dep['request']['quote'] == nodes[position]['quote']:
        return False
    scope = dict(message=message, path_id=context.path_id, aw_ticket_id=context.ticket_id)
    formal = verified_formal_reuse(dep, **scope)
    created = None
    if operation == 'reuse':
        # Fold only across create→reuse, not a repeated AW child request or a
        # different identification of this temporary node.
        if not formal or request['target_ref'] != formal or any(
                request[key] != dep['request'][key] for key in ('message_id', 'path_id', 'source')):
            return False
    else:
        created = None if formal else provisional_create_summary(dep, **scope)
        if not (created or formal) or request['name'] not in (dep['request']['name'], created and created['name']):
            return False
    if position == len(nodes) - 1:
        return any(row['applicability'] == 'applies' for row in output.get('message_assessments', []))
    return any(row['position'] == position and (
        (formal and row['action'] == 'reuse' and row['object_id'] == formal) or
        (created and row['action'] == 'new' and row['ref'] == ref)) for row in output.get('path_review', []))


def _collect_article_checks(db, evidence, output, issues):
    """Read-only cross-stage checks. Never dispatch children from a rejected draft."""
    if output.get('decision') == 'reject':
        return
    # The secondary coverage check requires a coherent set of selected positions,
    # but a bad catalog request or verdict reason does not invalidate those positions.
    if not (issues.under('/path_review') or issues.under('/path_adjustments') or
            issues.under('/message_assessments') or '/article_assessment' in issues or
            '/article_assessment/applicability' in issues or '/decision' in issues):
        issues.merge(article_structure_errors(db, evidence, output))


def _create_conflicts(requests, dependencies, *, incomplete=False):
    """Reference ownership is independent of an article's path edits."""
    creates = {dep['request']['object_ref']: dep['request'] for dep in dependencies
               if dep['request']['operation'] == 'create'}
    # A canonical-name echo may be settled once a broken path is corrected.
    canonical = {d['request']['object_ref']: d['result']['cw_output'].get('name') for d in dependencies
                 if d['ticket_type'] == 'TAGGER_CW' and d['request']['operation'] == 'create'} if incomplete else {}
    conflicts = []
    for request in requests:
        if request['operation'] == 'create':
            ref = request['object_ref']
            prior = creates.setdefault(ref, request)
            if request['name'] not in (prior['name'], canonical.get(ref)) or prior['quote'] != request['quote']:
                conflicts.append(f'{ref} 已用于 {prior["name"]!r}、引文 {prior["quote"]!r}。')
    return ''.join(conflicts) + '沿用已审核的对象，或为不同对象使用独立的新引用。' if conflicts else None


def _catalog_children(context, requests, dependencies):
    """Dispatch only new intents. Re-parking on settled children spins forever."""
    if conflict := _create_conflicts(requests, dependencies):
        raise DualWorkerContractError({'/catalog_requests': conflict})
    settled = {dep['request_fingerprint']: dep for dep in dependencies}
    seen = set(settled)
    children = []
    for request in requests:
        fingerprint = catalog_request_fingerprint(request)
        if fingerprint in seen:
            continue
        seen.add(fingerprint)
        child = TicketContext(
            ticket_id=stable_id('ticket', 'AW_CHILD_CW', context.message_id, context.path_id, fingerprint),
            ticket_type='AW_CHILD_CW', parent_ticket_id=context.ticket_id,
            message_id=context.message_id, path_id=context.path_id,
            catalog_snapshot_id=context.catalog_snapshot_id, catalog_fingerprint=context.catalog_fingerprint,
            context_policy=CW_CONTEXT_POLICY, origin='aw', worker_role='CW')
        children.append((child, request, fingerprint))
    if not children:
        completed = []
        for fingerprint in dict.fromkeys(map(catalog_request_fingerprint, requests)):
            dep = settled[fingerprint]
            outcome = dep['result']['cw_output']
            completed.append(f"{dep['request']['object_ref']} → {outcome['decision']}")
        raise ResolvedCatalogRequest({
            '/catalog_requests': 'All submitted catalog requests are already resolved. '
            f"已完成：{'; '.join(completed)}。删除重复请求，使用已有结果完成文章判断，不再派发 CW。"})
    return children


def _article_context(db, context, checkpoint, dependencies):
    article = dict(checkpoint['article_context'])
    nodes = article['path']['nodes']
    article['reviewable_prefix_positions'] = list(range(len(nodes) - 1))
    relevant = {node.get('object_id') for node in nodes}
    if dependencies:
        article.update(build_aw_article_context(article['path'], dependencies))
        snapshot = article['provisional_catalog_snapshot']
        snapshot.update(snapshot_id=context.catalog_snapshot_id, catalog_fingerprint=context.catalog_fingerprint)
        for dep in snapshot['dependencies']:
            output = dep['cw_output']
            relevant.update((output.get('object_id'), output.get('target_id')))
    article['article_objects'] = [obj for obj in load_object_index(db) if obj['id'] in relevant]
    return article


def enqueue(db: Database, message: dict) -> dict:
    return enqueue_inbox(db.conn, message)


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


class _CountingBoundedSemaphore(BoundedSemaphore):
    def __init__(self, value, stats, lock):
        super().__init__(value)
        self.stats = stats
        self.lock = lock

    def __enter__(self):
        self.acquire()
        with self.lock:
            current = self.stats['router_requests_in_flight'] + 1
            self.stats['router_requests_in_flight'] = current
            self.stats['peak_router_requests'] = max(self.stats['peak_router_requests'], current)
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        with self.lock:
            self.stats['router_requests_in_flight'] -= 1
        self.release()


def sqlite_delivery(path: str | Path, payload: dict) -> dict:
    """Commit the sink's effect and deduplication key in one transaction."""
    validate_handoff_payload(payload)
    if payload.get('status') != 'tagged' or not payload['tags'] or payload.get('unresolved') != []:
        raise ValueError('handoff is not ready')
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


def _recover(db, retry_failed, batch_ordered=False):
    with db.transaction(immediate=True) as conn:
        for table in ('pipeline_inbox', 'handoff_delivery'):
            conn.execute(f"UPDATE {table} SET status='queued' WHERE status='running'")
            if retry_failed:
                conn.execute(f"UPDATE {table} SET status='queued',attempts=0,error=NULL WHERE status='failed'")
        conn.execute("UPDATE tagger_handoffs SET status='pending' WHERE status='running'")
        if retry_failed:
            conn.execute("UPDATE tagger_handoffs SET status='pending' WHERE status='failed'")
        if not batch_ordered:
            conn.execute("""UPDATE pipeline_inbox SET status='running',attempts=attempts+1,updated_at=?
                            WHERE status='queued' AND message_id IN
                            (SELECT message_id FROM tagger_handoffs WHERE status='pending')""", (now(),))
        # Reconcile old projections that treated terminal failures as open reviews.
        conn.execute("""INSERT OR IGNORE INTO handoff_refresh_queue(message_id)
                        SELECT m.id FROM messages m WHERE m.status='waiting_review'
                        AND (EXISTS (SELECT 1 FROM ticket_evidence e JOIN tickets t ON t.id=e.ticket_id
                                     WHERE e.message_id=m.id AND t.status='failed')
                             OR EXISTS (SELECT 1 FROM dual_tickets aw
                                        WHERE aw.message_id=m.id AND aw.ticket_type='TAGGER_AW'
                                        AND aw.state='FAILED'))
                        AND NOT EXISTS (SELECT 1 FROM ticket_evidence e JOIN tickets t ON t.id=e.ticket_id
                                        WHERE e.message_id=m.id AND t.status IN ('queued','running'))""")
        conn.execute('''INSERT OR IGNORE INTO handoff_delivery(event_id,status,updated_at)
                        SELECT h.event_id, 'queued', h.created_at FROM handoffs h WHERE h.status='ready' ''')


class Pipeline:
    def __init__(self, db, model, deliver, taggers, reviewers, delivery_limit, retry_failed, *,
                 multiplier, batch_ordered=False, max_re_reviews=None, review_order=None, router_window=None,
                 router_concurrency_value=None, dual_store=None):
        self.db = db
        self.model = model
        if hasattr(model, 'bind_audit'):
            model.bind_audit(db.path)
        self.deliver = deliver
        self.taggers = taggers
        self.reviewers = reviewers
        self.intake_window = taggers * multiplier
        self.review_window = reviewers * multiplier
        self.router_window = configured_router_window(router_window)
        self.router_concurrency = configured_router_concurrency(router_concurrency_value)
        self.router_task_window = configured_router_task_window(self.router_concurrency, multiplier)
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
        self.router_jobs = []
        self.router_request_lock = Lock()
        self.review_order = review_order or ('fifo' if batch_ordered else 'ready')
        if self.review_order not in ('ready', 'fifo'):
            raise ValueError('review order must be ready or fifo')
        self.review_queue = ReviewQueue(self.review, fifo=self.review_order == 'fifo')
        self.dual_store = dual_store or DualTicketStore(db)
        self.global_attempt_slot = BoundedSemaphore(dual_model_concurrency(fallback=self.reviewers))
        dual_windows = dual_queue_windows(aw_fallback=self.review_window,
                                          cw_router_fallback=self.router_task_window,
                                          cw_worker_fallback=self.review_window)
        self.dual_reviews = DualReviewQueues(self.dual_store, windows=dual_windows,
                                             attempt_slot=self.global_attempt_slot,
                                             fifo=self.review_order == 'fifo')
        self.review_bypasses = {}
        self.delivery = None
        self.stats = dict(intake_completed=0, intake_failed=0, reviews=0, review_failed=0, review_conflicts=0,
                          re_reviews=0, catalog_addition_reuses=0, catalog_change_reuses=0,
                          inspection_dispatch_deferrals=0, inspection_review_count=0, inspection_reuse_count=0,
                          delivery_attempts=0, delivered=0, duplicate_receipts=0, delivery_failed=0,
                          peak_intake_jobs=0, peak_review_jobs=0, peak_router_jobs=self._router_jobs(),
                          tagger_snapshot_conflicts=0, tagger_snapshot_reuses=0, tagger_retags=0,
                           intake_window=self.intake_window, review_window=self.review_window,
                           router_window=self.router_window,
                           router_concurrency=self.router_concurrency,
                           router_task_window=self.router_task_window,
                           peak_router_tasks=0, peak_router_requests=0, router_requests_in_flight=0,
                           review_order=self.review_order)
        self.router_attempt_slots = _CountingBoundedSemaphore(
            self.router_concurrency, self.stats, self.router_request_lock)

    def _schedule_intake(self, executor):
        db = self.db
        pending = len(self.intake_jobs) + (self.active_intake is not None and self.inbox_end is not None)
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
        if self.inbox_end is None:
            tagged = self._complete_ready_taggers(tagger_executor)
            routed = self._complete_router(router_executor)
            return tagged or routed

        def submit(request):
            executor = tagger_executor if isinstance(request, TaggerCall) else router_executor
            return executor.submit(request)

        if self.active_intake is None:
            if not self.intake_jobs or (self.intake_jobs[0][2] and not self.intake_jobs[0][2].done()):
                return False
            row, message, future = self.intake_jobs.popleft()
            steps = intake_steps(self.db, message, self.model, prepared=future.result() if future else None,
                                 dual_store=self.dual_store)
            self.active_intake = row, PendingModelWork(steps)
        row, work = self.active_intake
        progressed, result = work.advance(submit)
        if result is None:
            return progressed
        self.active_intake = None
        self._finish_intake(row, result)
        return True

    def _router_jobs(self):
        return self.db.one("SELECT count(*) FROM tagger_handoffs WHERE status IN ('pending','running')")[0]

    def _complete_ready_taggers(self, executor):
        progressed = False
        for job in list(self.intake_jobs):
            row, message, future = job
            if future is not None and not future.done():
                continue
            prepared = future.result() if future is not None else None
            index = load_object_index(self.db)
            if prepared is not None and not prepared_is_current(prepared, index, self.stats):
                replacement = executor.submit(prepare_tagger, self.model, message, index)
                self.intake_jobs[self.intake_jobs.index(job)] = row, message, replacement
                progressed = True
                continue
            gated = prepared.attempts[-1][1] if prepared is not None else None
            if prepared is None and (stage := stage_row(self.db, message['id'], 'tagger')):
                gated = json.loads(stage['result_json'] or '{}')
            if intake.legacy_proposals(gated or {}) and self._router_jobs() >= self.router_window:
                continue
            result = run_inline(intake_steps(self.db, message, self.model, prepared=prepared, tagger_only=True,
                                             dual_store=self.dual_store))
            self.intake_jobs.remove(job)
            if result['status'] != 'routing_pending':
                self._finish_intake(row, result)
            self.stats['peak_router_jobs'] = max(self.stats['peak_router_jobs'], self._router_jobs())
            progressed = True
        return progressed

    def _complete_router(self, executor):
        progressed = False
        for job in list(self.router_jobs):
            route, row, work = job
            advanced, result = work.advance(executor.submit)
            progressed |= advanced
            if result is None:
                continue
            self.router_jobs.remove(job)
            progressed = True

        # A drain and a restart use the same durable outcome, regardless of
        # which proposal finished last or whether its Future still exists.
        settled = self.db.all('''SELECT i.* FROM pipeline_inbox i JOIN tagger_handoffs h ON h.message_id=i.message_id
            WHERE i.status='running' AND h.status IN ('pending','running')
            AND NOT EXISTS (SELECT 1 FROM proposal_routes p WHERE p.mid=i.message_id
                            AND p.state IN ('pending','routing'))
            ORDER BY h.sequence''')
        for row in settled:
            mid = row['message_id']
            failed = self.db.one("""SELECT item_json, failure_kind, error FROM proposal_routes
                WHERE mid=? AND state='failed' ORDER BY position,id LIMIT 1""", (mid,))
            if failed:
                count = self.db.one("SELECT count(*) FROM proposal_routes WHERE mid=? AND state='routed'", (mid,))[0]
                intake.finish_route_failure(self.db, mid, row['payload_hash'], json.loads(failed['item_json']),
                                            failed['failure_kind'] or 'routing_request_error', failed['error'],
                                            count, inbox_sequence=row['sequence'])
                self.stats['intake_failed'] += 1
                progressed = True
                continue
            tagger = stage_row(self.db, mid, 'tagger')
            if tagger and tagger['status'] == 'completed' and tagger['result_json']:
                self._finish_routed_message(row, json.loads(tagger['result_json']))
                progressed = True

        while len(self.router_jobs) < self.router_task_window:
            route = chains.claim_route(self.db)
            if route is None:
                break
            row = self.db.one('SELECT * FROM pipeline_inbox WHERE message_id=?', (route['mid'],))
            if row is None:
                chains.fail_route(self.db, route['tid'], route['token'], 'missing pipeline inbox row')
                progressed = True
                continue
            message = json.loads(row['payload_json'])
            steps = self._route_claim_steps(route, message)
            self.router_jobs.append((route, row, PendingModelWork(steps)))
            progressed = True
        self.stats['peak_router_tasks'] = max(self.stats['peak_router_tasks'], len(self.router_jobs))
        return progressed

    def _route_claim_steps(self, route, message):
        generator = intake._route_proposal(self.db, route['mid'], message, route['item'], self.model)
        try:
            first = True
            response = None
            while True:
                try:
                    with routing.route_claim(route['token']):
                        request = next(generator) if first else generator.send(response)
                except StopIteration:
                    return {'status': 'completed', 'message_id': route['mid']}
                response = yield request
                first = False
        except Exception as exc:
            kind = exc.kind if isinstance(exc, routing.RouteError) else 'routing_request_error'
            error = str(exc) if isinstance(exc, routing.RouteError) else f'{type(exc).__name__}: {exc}'
            chains.fail_route(self.db, route['tid'], route['token'], error, failure_kind=kind)
            return {'status': 'failed', 'message_id': route['mid'], 'error': error}
        finally:
            generator.close()

    def _dual_stage_steps(self, claim):
        context = validate_ticket_context(claim)
        message = json.loads(self.db.one('SELECT raw_json FROM messages WHERE id=?',
                                         (context.message_id,))['raw_json'])
        if context.worker_role == 'CW':
            if claim['claim_from'] == 'READY':
                route = yield from route_cw_research(
                    self.db, context, claim['request'], message, self.model,
                    candidates=self.dual_store.cw_candidates(context.ticket_id))
                if not self.dual_store.finish_route(context.ticket_id, claim['claim_token'], route):
                    raise ValueError(f"stale CW Router claim: {context.ticket_id}")
                return route
            if claim['claim_from'] != 'ROUTED_CW':
                raise ValueError(f"unexpected CW queue state: {claim['claim_from']}")
            worker_claim = claim
            feedback = (claim.get('continuation') or {}).get('catalog_conflict_rebase')
            if feedback is not None:
                worker_claim = dict(claim, request=dict(claim['request'], catalog_conflict_rebase=feedback))
            envelope = yield from cw_review_steps(self.db, self.model, worker_claim, message)
            if not self.dual_store.finish_cw(context.ticket_id, claim['claim_token'], envelope):
                raise ValueError(f"stale CW Worker claim: {context.ticket_id}")
            return envelope

        if context.worker_role != 'AW':
            raise ValueError(f"unsupported typed worker role: {context.worker_role}")
        checkpoint = _aw_checkpoint(claim)
        dependencies = self.dual_store.catalog_dependencies(context.ticket_id)
        if claim['claim_from'] == 'READY_FOR_FINAL_GATE':
            # Final Gate only raises for formal endpoint/edge drift.  Reconcile
            # the same relevant roots before commit as well, so additions on a
            # reviewed parent path trigger the bounded CW re-review exactly once.
            if self.dual_store.requeue_catalog_drift(context.ticket_id, claim['claim_token']):
                return {'status': 'catalog_rereview'}
            aw_model_ids = self._model_run_ids(f'dual-aw:{context.ticket_id}')
            cw_model_ids = [{'ticket_id': row['ticket_id'],
                             'route_model_run_id': (row.get('route') or {}).get('model_run_id'),
                             'worker_model_run_id': (row.get('result') or {}).get('model_run_id')}
                            for row in dependencies]
            return self.review.commit_dual_review(
                self.dual_store, context.ticket_id, claim['claim_token'],
                aw_output=claim['result'], cw_outputs=[row['result'] for row in dependencies],
                evidence=checkpoint['evidence'],
                catalog_fingerprint=context.catalog_fingerprint,
                model_run_ids={'aw': aw_model_ids, 'cw': cw_model_ids})
        if claim['claim_from'] not in ('READY', 'RESUME_AW'):
            raise ValueError(f"unexpected AW queue state: {claim['claim_from']}")
        article_context = _article_context(self.db, context, checkpoint, dependencies)
        pending = (claim.get('continuation') or {}).get('resolved_repair')
        previous_run_id = checkpoint.get('previous_aw_model_run_id')
        previous_result = _stored_model_result(self.db, pending['run_id'] if pending else previous_run_id)
        model_run_ids = list(checkpoint.get('aw_model_run_ids', []))
        if previous_run_id and previous_run_id not in model_run_ids:
            model_run_ids.insert(0, previous_run_id)
        children = []
        effective_requests = None

        def validate_article(output, issues):
            nonlocal effective_requests
            _collect_article_checks(self.db, checkpoint['evidence'], output, issues)
            if (issues.under('/catalog_requests') or issues.under('/path_review') or
                    issues.under('/message_assessments') or '/article_assessment' in issues or
                    '/article_assessment/applicability' in issues or '/decision' in issues):
                requests = output.get('catalog_requests')
                if isinstance(requests, list):
                    valid = [r for i, r in enumerate(requests) if not issues.under(f'/catalog_requests/{i}')]
                    if conflict := _create_conflicts(valid, dependencies, incomplete=True):
                        issues['/catalog_requests'] = conflict
                return
            if requests := output.get('catalog_requests'):
                remaining = [r for r in requests if not _settled_path_request(
                    r, output, context, message, article_context['path']['nodes'], dependencies)]
                try:
                    planned = _catalog_children(context, remaining, dependencies) if remaining else []
                except DualWorkerContractError as exc:
                    issues.merge(exc.feedback)
                    raise type(exc)(issues) from exc
                if not issues:
                    children.extend(planned)
                    effective_requests = remaining

        aw_output, model_run_ids = yield from aw_review_steps(
            self.model, context, message, article_context, previous_result,
            record_result=partial(record_model, self.db, f'dual-aw:{context.ticket_id}'),
            reserve_call=partial(self.dual_store.reserve_aw_call, context.ticket_id, claim['claim_token']),
            record_failure=partial(self.dual_store.record_aw_validation_failure,
                                   context.ticket_id, claim['claim_token'], article_context),
            initial_model_run_ids=model_run_ids,
            collect=validate_article, pending=pending)
        run_id = model_run_ids[-1]
        if children:
            rounds = checkpoint.get('catalog_discovery_rounds', 0)
            if rounds >= _AW_DISCOVERY_LIMIT:
                raise ValueError('AW catalog discovery limit reached')
            continuation = {'article_context': checkpoint['article_context'],
                            'catalog_discovery_rounds': rounds + 1,
                            'evidence': checkpoint['evidence'],
                            'previous_aw_model_run_id': run_id,
                            'aw_model_run_ids': model_run_ids}
            if self.dual_store.park_aw(context.ticket_id, claim['claim_token'], children, continuation) is None:
                raise ValueError(f"stale AW claim while parking: {context.ticket_id}")
            return {'status': 'waiting_catalog', 'model_run_id': run_id}
        if effective_requests is not None:
            aw_output = dict(aw_output, catalog_requests=effective_requests)
        if not self.dual_store.finish_aw(context.ticket_id, claim['claim_token'], aw_output):
            raise ValueError(f"stale AW claim: {context.ticket_id}")
        return {'status': 'ready_for_final_gate', 'model_run_id': run_id}

    def _model_run_ids(self, role):
        return [row['id'] for row in self.db.all('SELECT id FROM model_runs WHERE role=? ORDER BY rowid', (role,))]

    def _typed_messages(self, ticket_id):
        ticket = self.dual_store.get(ticket_id)
        if ticket is None:
            return set()
        if ticket['ticket_type'] == 'TAGGER_AW':
            return {ticket['message_id']}
        return {row['message_id'] for row in self.db.all('''SELECT DISTINCT aw.message_id FROM dual_catalog_dependencies d
            JOIN dual_tickets aw ON aw.ticket_id=d.aw_ticket_id WHERE d.cw_ticket_id=?''', (ticket_id,))}

    def _sync_typed_worker_stage(self, message_id):
        rows = self.db.all("SELECT ticket_id,state,result_json FROM dual_tickets "
                           "WHERE ticket_type='TAGGER_AW' AND message_id=? ORDER BY rowid", (message_id,))
        if not rows:
            return
        failed = [row['ticket_id'] for row in rows if row['state'] == 'FAILED']
        pending = [row['ticket_id'] for row in rows if row['state'] != 'COMMITTED' and row['state'] != 'FAILED']
        if failed:
            result = {'typed_path_ticket_ids': [row['ticket_id'] for row in rows], 'failed_ticket_ids': failed}
            set_stage(self.db, message_id, 'worker', 'failed', result=result,
                      error='typed article review failed')
        elif pending:
            set_stage(self.db, message_id, 'worker', 'pending',
                      result={'typed_path_ticket_ids': [row['ticket_id'] for row in rows]})
        else:
            set_stage(self.db, message_id, 'worker', 'completed',
                      result={'typed_path_ticket_ids': [row['ticket_id'] for row in rows],
                              'typed_results': [json.loads(row['result_json'] or '{}') for row in rows]})

    def _queue_handoff_refresh(self, message_id):
        with self.db.transaction(immediate=True) as conn:
            conn.execute('INSERT OR IGNORE INTO handoff_refresh_queue(message_id) VALUES(?)', (message_id,))

    def _complete_dual(self, executor):
        progressed, results = self.dual_reviews.advance(executor)
        for ticket_id, _ in results:
            ticket = self.dual_store.get(ticket_id)
            if ticket and ticket['state'] in ('COMMITTED', 'FAILED'):
                for message_id in self._typed_messages(ticket_id):
                    self._sync_typed_worker_stage(message_id)
                    self._queue_handoff_refresh(message_id)
        return progressed

    def _schedule_dual(self):
        return bool(self.dual_reviews.schedule(self._dual_stage_steps,
                                               allow_review=self._batch_routes_complete()))

    def _batch_routes_complete(self):
        """Batch mode admits typed review only after initial input routing drains.

        AW_CHILD_CW dependencies are created by an already-admitted AW review,
        so they are intentionally excluded from the initial TAGGER_CW barrier.
        """
        if self.inbox_end is None:
            return True
        pending_intake = self.db.one("""SELECT 1 FROM pipeline_inbox
            WHERE sequence<=? AND status IN ('queued','running') LIMIT 1""", (self.inbox_end,))
        if pending_intake:
            return False
        pending_root_route = self.db.one("""SELECT 1 FROM dual_tickets cw
            JOIN pipeline_inbox inbox ON inbox.message_id=cw.message_id
            WHERE inbox.sequence<=? AND cw.ticket_type='TAGGER_CW' AND cw.worker_role='CW'
            AND cw.route_json IS NULL AND cw.state!='FAILED' LIMIT 1""", (self.inbox_end,))
        return pending_root_route is None

    def _finish_routed_message(self, row, gated):
        mid = row['message_id']
        with self.db.transaction(immediate=True) as conn:
            set_stage(self.db, mid, 'route', 'completed', input_fingerprint=row['payload_hash'],
                      result=intake.route_result(gated), commit=False)
            conn.execute("UPDATE tagger_handoffs SET status='completed' WHERE message_id=?", (mid,))
        finish_intake(self.db, mid, gated, row['payload_hash'])
        status = self.db.one('SELECT status FROM messages WHERE id=?', (mid,))['status']
        self._finish_intake(row, {'status': status})

    def _finish_intake(self, row, result):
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

    def _schedule_reviews(self, executor):
        db = self.db
        free = self.review_window - len(self.review_queue)
        if free <= 0:
            return False
        # Only recover running tickets from earlier processes. Active local
        # claims are the bounded set in review_queue.
        local = [job.claim.ticket_id for job in self.review_queue.jobs]
        marks = ','.join('?' for _ in local)
        exclusion = f'AND id NOT IN ({marks})' if local else ''
        queued = db.all(f"SELECT * FROM tickets WHERE status IN ('queued','running') {exclusion} ORDER BY created_at,id",
                        local)
        retries = db.all('SELECT t.* FROM pipeline_review_retry r JOIN tickets t ON t.id=r.ticket_id ORDER BY t.created_at,t.id')
        # Routing may assign a group to a ticket after its review was claimed.
        active = [dict(row) for row in db.all(f'SELECT * FROM tickets WHERE id IN ({marks})', local)]
        # A ticket is durable as soon as its proposal is routed, but reviews
        # must see the full set of proposals routed for that message.
        routing_tickets = {row['ticket_id'] for row in db.all('''SELECT e.ticket_id FROM ticket_evidence e
            JOIN stage_ledger s ON s.message_id=e.message_id AND s.stage='route'
            WHERE s.status!='completed' ''')}
        scheduled = 0
        retry_ids = {row['id'] for row in retries}
        candidates = [dict(row) for row in (*queued, *retries) if row['id'] not in routing_tickets]
        if not candidates:
            return False
        trees = DirectoryTrees(load_object_index(db)) if self.review_order != 'fifo' else None
        roots = ticket_roots_many(db, [*candidates, *active], trees) if trees is not None else {}
        identities = review_identities(db, [*candidates, *active])
        links = inspection_links(db, [ticket['id'] for ticket in [*candidates, *active]]) if trees is not None else {}
        while candidates and scheduled < free:
            ticket = select_review(db, candidates, active, trees=trees, roots=roots,
                                   bypasses=self.review_bypasses, fifo=self.review_order == 'fifo', identities=identities,
                                   links=links, stats=self.stats)
            if ticket is None:
                break
            candidates.remove(ticket)
            if ticket['id'] in retry_ids:
                with db.transaction() as conn:
                    conn.execute('DELETE FROM pipeline_review_retry WHERE ticket_id=?', (ticket['id'],))
                if ticket['status'] != 'failed' or ticket_review_state(ticket, db) != 'failed':
                    continue
            if claim := self.review.claim(ticket):
                self.review_queue.add(claim, self.review.submit(executor, claim))
                active.append(claim.ticket)
                scheduled += 1
        self.stats['peak_review_jobs'] = max(self.stats['peak_review_jobs'], len(self.review_queue))
        return bool(scheduled)

    def _complete_review(self, executor):
        progressed, results = self.review_queue.advance(executor)
        for result in results:
            self.stats['reviews'] += 1
            self.stats['review_failed'] += result.get('status') == 'failed'
            self.stats['review_conflicts'] += result['conflicts']
            self.stats['re_reviews'] += result['re_reviews']
            self.stats['catalog_addition_reuses'] += result['catalog_addition_reused']
            self.stats['catalog_change_reuses'] += result.get('catalog_change_reused', False)
            self.stats['inspection_review_count'] += result.get('inspection_review_count', 0)
            self.stats['inspection_reuse_count'] += result.get('inspection_reuse_count', 0)
        return progressed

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

    def _waiting_futures(self):
        heads = self.review_queue.waiting()
        heads.extend(self.dual_reviews.waiting())
        if self.active_intake is not None:
            heads.append(self.active_intake[1].future)
        heads.extend(work.future for _, _, work in self.router_jobs if work.future is not None)
        heads.extend(job[2] for job in self.intake_jobs
                     if job[2] is not None and not job[2].done())
        if self.delivery:
            heads.append(self.delivery[1])
        return heads

    def run(self, watch, stop, poll_interval):
        with (ThreadPoolExecutor(max_workers=self.intake_window, initializer=model_attempt_slot.set,
                                 initargs=(_CompositeAttemptSlot(self.global_attempt_slot,
                                                                 BoundedSemaphore(self.taggers)),)) as intake,
              ThreadPoolExecutor(max_workers=self.router_task_window, initializer=model_attempt_slot.set,
                                 initargs=(_CompositeAttemptSlot(self.global_attempt_slot,
                                                                 self.router_attempt_slots),)) as router,
              ThreadPoolExecutor(max_workers=self.review_window, initializer=model_attempt_slot.set,
                                 initargs=(_CompositeAttemptSlot(self.global_attempt_slot,
                                                                 BoundedSemaphore(self.reviewers)),)) as review,
              ThreadPoolExecutor(max_workers=sum(self.dual_reviews.windows.values()),
                                 initializer=model_attempt_slot.set,
                                 initargs=(self.global_attempt_slot,)) as dual,
              ThreadPoolExecutor(max_workers=1) as delivery):
            while True:
                completed = [self._complete_intake(intake, router), self._complete_dual(dual),
                             self._complete_review(review),
                             self._complete_delivery(), self._refresh_handoffs()]
                if not stop.is_set():
                    completed.append(self._schedule_intake(intake))
                    completed.append(self._schedule_dual())
                    if self.inbox_end is None or (not self.intake_jobs and self.active_intake is None):
                        completed.append(self._schedule_reviews(review))
                    completed.append(self._schedule_delivery(delivery))
                if any(completed):
                    continue
                heads = self._waiting_futures()
                if heads:
                    wait(heads, timeout=poll_interval, return_when=FIRST_COMPLETED)
                elif self.router_jobs:
                    sleep(poll_interval)
                elif self.intake_jobs:
                    sleep(poll_interval)
                elif watch and not stop.is_set():
                    stop.wait(poll_interval)
                else:
                    break
        for name, table in (('inbox', 'pipeline_inbox'), ('ticket', 'tickets'), ('delivery', 'handoff_delivery')):
            self.stats[f'{name}_failed_rows'] = self.db.one(f"SELECT count(*) FROM {table} WHERE status='failed'")[0]
        self.stats['dual_ticket_failed_rows'] = self.db.one(
            "SELECT count(*) FROM dual_tickets WHERE state='FAILED'")[0]
        return self.stats


def run_pipeline(db: Database, model, deliver, *, taggers=None, reviewers=None, delivery_limit=DELIVERY_ATTEMPTS,
                 retry_failed=False, watch=False, batch_ordered=False, stop=None, poll_interval=POLL_INTERVAL,
                 max_re_reviews=None, multiplier=None, review_order=None, router_window=None,
                 router_concurrency=None):
    if watch and batch_ordered:
        raise ValueError('batch ordering requires a finite drain')
    taggers = tagger_concurrency(taggers)
    reviewers = review_concurrency(reviewers)
    multiplier = window_multiplier(multiplier)
    router_window = configured_router_window(router_window)
    router_concurrency = configured_router_concurrency(router_concurrency)
    configured_router_task_window(router_concurrency, multiplier)
    max_re_reviews = review_retries(max_re_reviews)
    if min(taggers, reviewers, delivery_limit) < 1 or poll_interval <= 0:
        raise ValueError('worker limits and poll interval must be positive')
    if db.path == ':memory:':
        raise ValueError('the persistent scheduler requires a database file')
    with coordinator_lock(db.path):
        if db.conn.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            raise ValueError('the persistent scheduler requires SQLite WAL')
        dual_store = DualTicketStore(db)
        _recover(db, retry_failed, batch_ordered)
        dual_store.recover(retry_failed=retry_failed)
        if not batch_ordered:
            chains.recover(db, retry_failed)
        return Pipeline(db, model, deliver, taggers, reviewers, delivery_limit, retry_failed,
                        multiplier=multiplier, batch_ordered=batch_ordered, max_re_reviews=max_re_reviews,
                        review_order=review_order, router_window=router_window,
                        router_concurrency_value=router_concurrency, dual_store=dual_store).run(
            watch, stop if stop is not None else Event(), poll_interval)
