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
    finished: bool = False
    trace_error: Exception | None = None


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
            job = _Analysis(run_id, snapshot)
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
        parameters = inspect.signature(self.processor.analyze).parameters
        kwargs = {}
        if 'trace_sink' in parameters:
            kwargs['trace_sink'] = trace_sink
        if 'attempt_slot' in parameters:
            kwargs['attempt_slot'] = slot
            slot = None
        # A legacy processor has no request boundary, so bound its entire call.
        with slot if slot is not None else nullcontext():
            data = job.snapshot
            return self.processor.analyze(data['message'], data['active_subscriptions'], data['now'], **kwargs)

    def _trace(self, job, trace):
        self.store.append_analysis_trace(job.run_id, trace)
        job.traced = True

    def _result(self, job, events):
        if job.future is None:
            return self._analyze(job, None, lambda trace: self._trace(job, trace))
        # Flush all workers' diagnostics while waiting for this FIFO head. Each
        # completion marker follows its traces, including on a processor error.
        while not job.finished:
            owner, trace = events.get()
            if trace is _FINISHED:
                owner.finished = True
            else:
                try:
                    self._trace(owner, trace)
                except Exception as error:
                    owner.trace_error = error
        # The future's callback holds the job, including its subscription snapshot.
        future, job.future = job.future, None
        if job.trace_error is not None:
            raise job.trace_error
        return future.result()

    def _complete(self, message_id, job, max_snapshot_retries, submit=None, events=None):
        while isinstance(job, _Analysis):
            now = job.snapshot['now']
            try:
                decision = self._result(job, events)
                try:
                    return self.store.apply_decision(message_id, decision, now, run_id=job.run_id)
                except SnapshotConflictError as error:
                    if not max_snapshot_retries:
                        raise
                    self.store.finish_analysis(job.run_id, now, error=error, stale=True)
            except Exception as error:
                lineage = getattr(error, 'lineage', None)
                if lineage and not job.traced:
                    self.store.append_analysis_trace(job.run_id, lineage)
                self._fail(message_id, job.run_id, now, error)
                raise
            max_snapshot_retries -= 1
            job = self._prepare(message_id, now, submit)
        return job

    def analyze_message(self, message_id, *, now=None, max_snapshot_retries=3):
        _validate_options(max_snapshot_retries=max_snapshot_retries)
        with self._analysis_lock():
            job = self._prepare(message_id, timestamp(now))
            return self._complete(message_id, job, max_snapshot_retries)

    def process_pending(self, *, now=None, concurrency=4, window=8, max_snapshot_retries=3):
        """Analyze up to 100 pending messages and commit in acquisition order."""
        _validate_options(concurrency, window, max_snapshot_retries)
        slot = BoundedSemaphore(concurrency)
        results, jobs = [], deque()
        events = SimpleQueue()

        def submit(job):
            job.future = pool.submit(self._analyze, job, slot, lambda trace: events.put((job, deepcopy(trace))))
            job.future.add_done_callback(lambda _: events.put((job, _FINISHED)))

        with self._analysis_lock(), ThreadPoolExecutor(max_workers=window) as pool:
            pending = deque(self.store.pending_analysis_ids())
            while pending or jobs:
                while pending and len(jobs) < window:
                    mid = pending.popleft()
                    try:
                        job = self._prepare(mid, timestamp(now), submit)
                    except Exception as error:
                        job = error
                    jobs.append((mid, job))
                mid, job = jobs.popleft()
                try:
                    if isinstance(job, Exception):
                        raise job
                    results.append(self._complete(mid, job, max_snapshot_retries, submit, events))
                except Exception as error:
                    results.append({'message_id': mid, 'error': f'{type(error).__name__}: {error}'})
        return results

    def retry_analysis(self, message_id, *, now=None):
        return self.analyze_message(message_id, now=now)
