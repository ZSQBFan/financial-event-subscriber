"""Unified durable intake and analysis service."""
import fcntl
import inspect
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from queue import SimpleQueue
from threading import BoundedSemaphore

from .domain import SnapshotConflictError, timestamp


@dataclass
class _Analysis:
    run_id: str
    snapshot: dict
    future: Future | None = None
    traced: bool = False
    trace_error: Exception | None = None
    retries: int = 0
    stage: str = 'analyze'
    candidates: list | None = None
    previous_result: object = None
    changes: dict | None = None


_FINISHED = object()


def _validate_options(concurrency=4, window=8, max_snapshot_retries=3):
    for name, value, minimum in [('concurrency', concurrency, 1), ('window', window, 1),
                                 ('max_snapshot_retries', max_snapshot_retries, 0)]:
        if type(value) is not int or value < minimum:
            raise ValueError(f'{name} must be an integer >= {minimum}')


class MessageTreeService:
    def __init__(self, store, processor, sa1_enqueue=None):
        self.store = store
        self.processor = processor
        self.sa1_enqueue = sa1_enqueue

    def ingest_message(self, message, intake_context=None, *, delivery_key=None, now=None):
        now = timestamp(now)
        stored, inserted = self.store.ingest(message, intake_context, delivery_key=delivery_key, now=now)
        if not inserted:
            return stored
        if self.sa1_enqueue is not None:
            # Delivery is independently retryable and its failure must not suppress analysis.
            from .delivery import deliver_outbox
            deliver_outbox(self.store, self.sa1_enqueue, now=now)
        self.analyze_message(stored['message_id'], now=now)
        return self.store.get_message(stored['message_id'])

    @contextmanager
    def _analysis_lock(self):
        # One coordinator per DB. The scheduler may enter analysis, never the reverse.
        if self.store.path == ':memory:':
            yield
            return
        path = Path(f'{Path(self.store.path).resolve()}.analysis.lock')
        with path.open('a') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _prepare(self, message_id, now, submit=None):
        message = self.store.get_message(message_id)
        if message is None:
            raise KeyError(message_id)
        if message['decision'] is not None:
            return {'message_id': message_id, 'decision': message['decision'], 'status': 'already_applied'}
        run_id = None
        try:
            snapshot = self.store.analysis_input(message, now)
            run_id = self.store.start_analysis(message_id, snapshot, now)
            split = callable(getattr(self.processor, 'discover', None)) and callable(getattr(self.processor, 'match', None))
            job = _Analysis(run_id, snapshot, stage='discover' if split else 'analyze')
            if submit is not None:
                submit(job)
            return job
        except Exception as error:
            self._fail(message_id, run_id, now, error)
            raise

    def _fail(self, message_id, run_id, now, error):
        if run_id is not None:
            self.store.finish_analysis(run_id, now, error=error)
        self.store.record_analysis_error(message_id, error, now)

    def _analyze(self, job, slot, trace_sink):
        method = getattr(self.processor, job.stage)
        parameters = inspect.signature(method).parameters
        kwargs = {}
        if 'trace_sink' in parameters:
            kwargs['trace_sink'] = trace_sink
        if 'attempt_slot' in parameters:
            kwargs['attempt_slot'] = slot
            slot = None
        # A legacy processor has no request boundary, so bound its entire call.
        with slot if slot is not None else nullcontext():
            data = job.snapshot
            if job.stage == 'discover':
                return method(data['message'], data['now'], **kwargs)
            if job.stage == 'match':
                return method(data['message'], data['active_subscriptions'], data['now'], job.candidates,
                              previous_result=job.previous_result, changes=job.changes, **kwargs)
            return method(data['message'], data['active_subscriptions'], data['now'], **kwargs)

    def _trace(self, job, trace):
        self.store.append_analysis_trace(job.run_id, trace)
        job.traced = True

    def analyze_message(self, message_id, *, now=None, max_snapshot_retries=3):
        _validate_options(max_snapshot_retries=max_snapshot_retries)
        with self._analysis_lock():
            result = self._process([message_id], now, 1, 1, max_snapshot_retries)[0]
        if isinstance(result, Exception):
            raise result
        return result

    def process_pending(self, *, now=None, concurrency=4, window=8, max_snapshot_retries=3):
        """Analyze up to 100 pending messages and commit each completed result."""
        _validate_options(concurrency, window, max_snapshot_retries)
        with self._analysis_lock():
            return self._process(self.store.pending_analysis_ids(), now, concurrency, window,
                                 max_snapshot_retries, batch=True)

    def _process(self, message_ids, now, concurrency, window, max_snapshot_retries, batch=False):
        slot = BoundedSemaphore(concurrency)
        results, jobs = [], {}
        pending = deque(message_ids)
        events = SimpleQueue()

        def submit(job):
            sink = (lambda trace: events.put((job, deepcopy(trace)))) if batch else (lambda trace: self._trace(job, trace))
            if pool is None:
                job.future = Future()
                try:
                    job.future.set_result(self._analyze(job, slot, sink))
                except BaseException as error:
                    job.future.set_exception(error)
            else:
                job.future = pool.submit(self._analyze, job, slot, sink)
            job.future.add_done_callback(lambda _: events.put((job, _FINISHED)))

        def error_result(mid, error):
            return {'message_id': mid, 'error': f'{type(error).__name__}: {error}'} if batch else error

        with ThreadPoolExecutor(max_workers=window) if batch else nullcontext() as pool:
            while pending or jobs:
                while pending and len(jobs) < window:
                    mid = pending.popleft()
                    try:
                        job = self._prepare(mid, timestamp(now), submit)
                    except Exception as error:
                        results.append(error_result(mid, error))
                        continue
                    if isinstance(job, dict):
                        results.append(job)
                    else:
                        jobs[mid] = job
                if not jobs:
                    continue
                job, trace = events.get()
                if trace is not _FINISHED:
                    try:
                        self._trace(job, trace)
                    except Exception as error:
                        job.trace_error = error
                    continue
                mid = job.snapshot['message']['id']
                future, job.future = job.future, None
                try:
                    if job.trace_error is not None:
                        raise job.trace_error
                    value = future.result()
                    if job.stage == 'discover':
                        job.candidates = value
                        job.snapshot = self.store.analysis_input(self.store.get_message(mid), job.snapshot['now'])
                        self.store.set_analysis_input(job.run_id, job.snapshot)
                        job.stage = 'match'
                        if job.snapshot['active_subscriptions']:
                            submit(job)
                            continue
                        decision = {'schema_version': 1, 'matches': [], 'subscriptions': job.candidates}
                    elif job.stage == 'match':
                        decision, job.previous_result = value
                    else:
                        decision = value
                    try:
                        result = self.store.apply_decision(mid, decision, job.snapshot['now'], run_id=job.run_id)
                    except SnapshotConflictError as error:
                        if job.retries >= max_snapshot_retries:
                            raise
                        self.store.finish_analysis(job.run_id, job.snapshot['now'], error=error, stale=True)
                        try:
                            retry = self._prepare(mid, job.snapshot['now'])
                        except Exception as preparation_error:
                            results.append(error_result(mid, preparation_error))
                            del jobs[mid]
                            continue
                        retry.retries = job.retries + 1
                        if job.stage == 'match':
                            from .domain import subscription_changes
                            retry.stage, retry.candidates = 'match', job.candidates
                            retry.previous_result = job.previous_result
                            retry.changes = subscription_changes(job.snapshot['active_subscriptions'],
                                                                 retry.snapshot['active_subscriptions'])
                        job = retry
                        jobs[mid] = retry
                        submit(retry)
                        continue
                    results.append(result)
                except Exception as error:
                    lineage = getattr(error, 'lineage', None)
                    if lineage and not job.traced:
                        self.store.append_analysis_trace(job.run_id, lineage)
                    self._fail(mid, job.run_id, job.snapshot['now'], error)
                    results.append(error_result(mid, error))
                del jobs[mid]
        return results

    def retry_analysis(self, message_id, *, now=None):
        return self.analyze_message(message_id, now=now)
