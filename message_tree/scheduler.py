"""Single-host serialized scheduler with durable fetch-result recovery."""
import fcntl
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

from .contracts import FetchResult
from .domain import ACTIVE_STATUSES, instant, timestamp
from .store import encode


class Scheduler:
    def __init__(self, store, service, executor, *, max_attempts=3, retry_seconds=60):
        if max_attempts < 1 or retry_seconds < 1:
            raise ValueError('positive retry limits required')
        self.store, self.service, self.executor = store, service, executor
        self.max_attempts, self.retry_seconds = max_attempts, retry_seconds

    @contextmanager
    def _lock(self):
        if self.store.path == ':memory:':
            yield True
            return
        path = Path(f'{Path(self.store.path).resolve()}.scheduler.lock')
        with path.open('a') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def run_due_tasks(self, now=None):
        now = timestamp(now)
        stats = {'executed': 0, 'recovered': 0, 'locked': False}
        with self._lock() as acquired:
            if not acquired:
                stats['locked'] = True
                return stats
            for task in self.store.list_tasks():
                attempts = self.store.list_task_attempts(task['task_id'])
                attempt = attempts[-1] if attempts else None
                if attempt and attempt['status'] == 'running':
                    if 'fetch_result' in attempt:
                        self._ingest_result(task, attempt, now)
                    else:
                        self._finish_interrupted(task, attempt, now)
                    stats['recovered'] += 1
            # Snapshot prevents retries from immediately executing again in the same run.
            due = [task for task in self.store.list_tasks() if task['status'] == 'queued'
                   and instant(task['due_at']) <= instant(now)]
            for task in due:
                if self._execute(task, now):
                    stats['executed'] += 1
        return stats

    run_due = run_due_tasks

    def _save_attempt(self, attempt, status):
        self.store.conn.execute('INSERT INTO task_attempts VALUES(?,?,?,?) ON CONFLICT(attempt_id) DO UPDATE SET status=excluded.status,data=excluded.data',
                                (attempt['attempt_id'], attempt['task_id'], status, encode(attempt)))

    def _execute(self, task, now):
        with self.store.transaction():
            task = self.store.get_task(task['task_id'])
            if task['status'] != 'queued':
                return False
            subscription = self.store.get_subscription(task['subscription_id'])
            if not self._current_schedule(task, subscription):
                self.store.conn.execute("UPDATE tasks SET status='cancelled' WHERE task_id=?", (task['task_id'],))
                return False
            task['excluded_subscription_ids'] = [subscription['subscription_id']] if subscription['status'] == 'fulfilled' else []
            previous = self.store.list_task_attempts(task['task_id'])
            number = task['attempt_count'] + 1
            attempt = {'attempt_id': f"{task['task_id']}:attempt:{number}", 'task_id': task['task_id'],
                       'previous_attempt_id': previous[-1]['attempt_id'] if previous else None,
                       'started_at': now, 'returned_message_ids': [], 'analysis_errors': []}
            self.store.conn.execute("UPDATE tasks SET status='running',attempt_count=? WHERE task_id=?", (number, task['task_id']))
            self._save_attempt(attempt, 'running')
        task['attempt_count'] = number
        try:
            for pending in self._pending_results(task):
                self.service.retry_analysis(pending['message_id'], now=now)
            refreshed = self.store.get_task(task['task_id'])
            current_subscription = self.store.get_subscription(task['subscription_id'])
            if refreshed['status'] != 'running' or not self._current_schedule(refreshed, current_subscription):
                result = FetchResult([], True)
            else:
                result = self.executor.fetch(task, attempt['attempt_id'])
            if not isinstance(result, FetchResult):
                raise ValueError('executor must return FetchResult')
            if not isinstance(result.messages, list) or type(result.complete) is not bool:
                raise ValueError('invalid fetch result')
            if result.retry_at is not None:
                try:
                    instant(result.retry_at)
                except (ValueError, TypeError) as error:
                    result.error = result.error or f'invalid retry_at: {error}'
                    result.error_type = result.error_type or 'ValueError'
                    result.retry_at = None
        except Exception as error:
            result = FetchResult([], False, str(error), type(error).__name__)
        attempt['fetch_result'] = vars(result)
        attempt['fetched_at'] = now
        attempt['excluded_subscription_ids'] = task['excluded_subscription_ids']
        # Persist the raw result before routing any returned message.
        with self.store.transaction():
            self._save_attempt(attempt, 'running')
        self._ingest_result(task, attempt, now)
        return True

    def _ingest_result(self, task, attempt, now):
        result = FetchResult(**attempt['fetch_result'])
        attempt['analysis_errors'] = []
        for index, message in enumerate(result.messages):
            context = {'task_id': task['task_id'], 'attempt_id': attempt['attempt_id'],
                       'excluded_subscription_ids': attempt.get('excluded_subscription_ids', [])}
            key = f"{task['task_id']}:{attempt['attempt_id']}:{index}"
            try:
                stored = self.service.ingest_message(message, context, delivery_key=key, now=now)
                if stored['analysis_status'] == 'pending':
                    self.service.retry_analysis(stored['message_id'], now=now)
            except Exception as error:
                stored_row = self.store.one('SELECT message_id FROM messages WHERE delivery_key=?', (key,))
                stored = self.store.get_message(stored_row['message_id']) if stored_row else None
                attempt['analysis_errors'].append({'index': index, 'error_type': type(error).__name__, 'error': str(error)})
            if stored:
                mid = stored['message_id']
                if mid not in attempt['returned_message_ids']:
                    attempt['returned_message_ids'].append(mid)
                with self.store.transaction():
                    self.store.add_edge('task_returns_message', task['task_id'], mid, now)
                    self.store.add_edge('subscription_obtains_message', task['subscription_id'], mid, now)
                    self._save_attempt(attempt, 'running')
        self._finish(task, attempt, result, now)

    def _finish_interrupted(self, task, attempt, now):
        result = FetchResult([], False, 'scheduler interrupted before durable fetch result', 'InterruptedError')
        attempt['fetch_result'] = vars(result)
        self._finish(task, attempt, result, now)

    def _finish(self, task, attempt, result, now):
        # Let an in-flight analysis commit its fulfillment before deciding failure.
        # Never wait on the analysis lock while holding a SQLite write transaction.
        with self.service._analysis_lock(), self.store.transaction():
            current_task = self.store.get_task(task['task_id'])
            subscription = self.store.get_subscription(task['subscription_id'])
            errors = result.error or (attempt['analysis_errors'] and 'returned message analysis failed') or self._pending_results(task)
            incomplete = not result.complete
            window_end = task.get('window_end')
            fetched_at = attempt.get('fetched_at', attempt['started_at'])
            pending_window = window_end is not None and instant(fetched_at) < instant(window_end)
            retry_at = None
            if (errors or incomplete) and task['attempt_count'] < self.max_attempts:
                retry_at = result.retry_at or (instant(now) + timedelta(seconds=self.retry_seconds)).isoformat()
                if instant(retry_at) <= instant(now):
                    retry_at = (instant(now) + timedelta(seconds=self.retry_seconds)).isoformat()
                if window_end and instant(retry_at) > instant(window_end) and pending_window:
                    retry_at = window_end
            elif pending_window and subscription['status'] in ACTIVE_STATUSES:
                retry_at = window_end
            task_status = 'queued' if retry_at else ('failed' if errors or incomplete else 'completed')
            attempt.update(ended_at=now, complete=result.complete, error=result.error, error_type=result.error_type)
            valid_schedule = self._current_schedule(current_task, subscription)
            if current_task['status'] == 'cancelled' or not valid_schedule:
                task_status, retry_at = 'cancelled', None
            if errors and not task.get('first_error'):
                task['first_error'] = result.error or 'returned message analysis remains unresolved'
            data = {key: value for key, value in task.items() if key not in ('status', 'due_at', 'attempt_count')}
            self.store.conn.execute('UPDATE tasks SET status=?,due_at=?,data=? WHERE task_id=?',
                                    (task_status, retry_at or task['due_at'], encode(data), task['task_id']))
            self._save_attempt(attempt, 'failed' if errors or incomplete else 'completed')
            if result.error:
                self.store.add_edge('task_error', task['task_id'], attempt['attempt_id'], now)
            end = window_end or task.get('scheduled_at')
            if (valid_schedule and task_status != 'cancelled' and not errors and result.complete and subscription['status'] in ACTIVE_STATUSES
                    and end and instant(fetched_at) >= instant(end)):
                old_status = subscription['status']
                subscription['status'] = 'fail'
                self.store._save_subscription(subscription)
                self.store._event(subscription, old_status, None, None, now)

    def _current_schedule(self, task, subscription):
        if subscription['status'] in ('delayed', 'cancelled', 'fail'):
            return False
        keys = ('scheduled_at', 'window_start', 'window_end')
        return all(task.get(key) == subscription.get(key) for key in keys)

    def _pending_results(self, task):
        rows = self.store.all("SELECT m.message_id FROM messages m JOIN edges e ON e.target_id=m.message_id WHERE e.source_id=? AND e.kind='subscription_obtains_message' AND m.analysis_status='pending'",
                              (task['subscription_id'],))
        return rows
