"""Unified durable intake and analysis service."""
import fcntl
import inspect
from contextlib import contextmanager
from pathlib import Path

from .domain import timestamp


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
    def _analysis_lock(self, message_id):
        import hashlib
        suffix = hashlib.sha256(message_id.encode()).hexdigest()
        path = Path(f'{self.store.path}.analysis-{suffix}.lock')
        if self.store.path == ':memory:':
            yield
            return
        with path.open('a') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def analyze_message(self, message_id, *, now=None):
        now = timestamp(now)
        with self._analysis_lock(message_id):
            message = self.store.get_message(message_id)
            if message is None:
                raise KeyError(message_id)
            if message['decision'] is not None:
                return {'message_id': message_id, 'decision': message['decision'], 'status': 'already_applied'}
            active = self.store.list_active_subscriptions()
            excluded = (message['intake_context'] or {}).get('excluded_subscription_ids', [])
            active = [sub for sub in active if sub['subscription_id'] not in excluded]
            snapshot = {'message': message['payload'], 'active_subscriptions': active, 'now': now}
            run_id = self.store.start_analysis(message_id, snapshot, now)
            try:
                kwargs = {}
                if 'trace_sink' in inspect.signature(self.processor.analyze).parameters:
                    kwargs['trace_sink'] = lambda trace: self.store.append_analysis_trace(run_id, trace)
                decision = self.processor.analyze(message['payload'], active, now, **kwargs)
                from .contracts import validate_decision
                validate_decision(message['payload'], active, decision, now)
                result = self.store.apply_decision(message_id, decision, now, run_id=run_id)
                return result
            except Exception as error:
                lineage = getattr(error, 'lineage', None)
                if lineage:
                    self.store.append_analysis_trace(run_id, lineage)
                self.store.record_analysis_error(message_id, error, now)
                self.store.finish_analysis(run_id, now, error=error)
                raise

    def retry_analysis(self, message_id, *, now=None):
        return self.analyze_message(message_id, now=now)
