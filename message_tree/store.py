"""SQLite persistence for messages, decisions, graph and durable work."""
import json
import sqlite3
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from .contracts import validate_decision
from .domain import (DecisionConflictError, DuplicateMessageError, IdempotencyConflictError,
                     SnapshotConflictError, instant, subscription_changes, task_id, timestamp)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)


class Store:
    def __init__(self, path):
        self.path = str(path)
        if self.path != ':memory:':
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, isolation_level=None, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute('PRAGMA foreign_keys=ON')
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS messages (
                message_id TEXT PRIMARY KEY, payload TEXT NOT NULL, raw_payload TEXT NOT NULL,
                intake_context TEXT, ingested_at TEXT NOT NULL, delivery_key TEXT UNIQUE,
                analysis_status TEXT NOT NULL DEFAULT 'pending', decision TEXT);
            CREATE TABLE IF NOT EXISTS subscriptions (
                subscription_id TEXT PRIMARY KEY, status TEXT NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS edges (
                kind TEXT NOT NULL, source_id TEXT NOT NULL, target_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL, PRIMARY KEY(kind,source_id,target_id));
            CREATE TABLE IF NOT EXISTS status_events (
                sequence INTEGER PRIMARY KEY, subscription_id TEXT NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox (
                event_id TEXT PRIMARY KEY, message_id TEXT NOT NULL REFERENCES messages(message_id),
                payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                owner_id TEXT, lease_until TEXT, next_attempt_at TEXT, last_error TEXT,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL, receipt TEXT);
            CREATE TABLE IF NOT EXISTS analysis_errors (
                sequence INTEGER PRIMARY KEY, message_id TEXT NOT NULL, attempt INTEGER NOT NULL,
                error_type TEXT NOT NULL, error_text TEXT NOT NULL, occurred_at TEXT NOT NULL, resolved_at TEXT);
            CREATE TABLE IF NOT EXISTS analysis_runs (
                run_id TEXT PRIMARY KEY, message_id TEXT NOT NULL, attempt INTEGER NOT NULL,
                status TEXT NOT NULL, input TEXT NOT NULL, decision TEXT, error TEXT,
                started_at TEXT NOT NULL, ended_at TEXT);
            CREATE TABLE IF NOT EXISTS analysis_traces (
                sequence INTEGER PRIMARY KEY, run_id TEXT NOT NULL REFERENCES analysis_runs(run_id), data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY, subscription_id TEXT NOT NULL REFERENCES subscriptions(subscription_id),
                status TEXT NOT NULL, due_at TEXT NOT NULL, attempt_count INTEGER NOT NULL DEFAULT 0,
                data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS task_attempts (
                attempt_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(task_id),
                status TEXT NOT NULL, data TEXT NOT NULL);
        ''')

    def close(self):
        self.conn.close()

    @contextmanager
    def transaction(self):
        self.conn.execute('BEGIN IMMEDIATE')
        try:
            yield self.conn
            self.conn.commit()
        except BaseException:
            self.conn.rollback()
            raise

    def one(self, sql, parameters=()):
        row = self.conn.execute(sql, parameters).fetchone()
        return dict(row) if row else None

    def all(self, sql, parameters=()):
        return [dict(row) for row in self.conn.execute(sql, parameters)]

    def get_message(self, message_id):
        row = self.one('SELECT * FROM messages WHERE message_id=?', (message_id,))
        if row:
            for key in ('payload', 'raw_payload', 'intake_context', 'decision'):
                row[key] = json.loads(row[key]) if row[key] is not None else None
        return row

    def list_messages(self, limit=100, offset=0):
        return [self.get_message(row['message_id']) for row in self.all(
            'SELECT message_id FROM messages ORDER BY rowid LIMIT ? OFFSET ?', (limit, offset))]

    def ingest(self, message, intake_context=None, *, delivery_key=None, now=None):
        now = timestamp(now)
        raw = encode(message)
        if not isinstance(message, dict):
            raise ValueError('message must be an object')
        for field in ('title', 'body', 'origin', 'etype'):
            if field in message and not isinstance(message[field], str):
                raise ValueError(f'{field} must be a string')
        if delivery_key is not None and (not isinstance(delivery_key, str) or not delivery_key):
            raise ValueError('delivery_key must be a nonempty string')
        with self.transaction():
            prior = self.one('SELECT message_id,raw_payload,intake_context FROM messages WHERE delivery_key=?', (delivery_key,))
            if prior:
                context = encode(intake_context) if intake_context is not None else None
                if prior['raw_payload'] != raw or prior['intake_context'] != context:
                    raise IdempotencyConflictError(f'delivery key conflict: {delivery_key}')
                return self.get_message(prior['message_id']), False
            payload = json.loads(raw)
            mid = payload.get('id', payload.get('message_id', str(uuid4())))
            if not isinstance(mid, str) or not mid:
                raise ValueError('message id must be a nonempty string')
            if self.get_message(mid):
                raise DuplicateMessageError(f'duplicate acquisition id: {mid}')
            payload['id'] = mid
            self.conn.execute('INSERT INTO messages(message_id,payload,raw_payload,intake_context,ingested_at,delivery_key) VALUES(?,?,?,?,?,?)',
                              (mid, encode(payload), raw, encode(intake_context) if intake_context is not None else None, now, delivery_key))
            self.conn.execute('INSERT INTO outbox(event_id,message_id,payload,created_at,updated_at) VALUES(?,?,?,?,?)',
                              (f'message:{mid}', mid, encode(payload), now, now))
        return self.get_message(mid), True

    def get_subscription(self, subscription_id):
        row = self.one('SELECT data FROM subscriptions WHERE subscription_id=?', (subscription_id,))
        return json.loads(row['data']) if row else None

    def list_subscriptions(self):
        return [json.loads(row['data']) for row in self.all('SELECT data FROM subscriptions ORDER BY rowid')]

    def list_active_subscriptions(self):
        return [json.loads(row['data']) for row in self.all(
            "SELECT data FROM subscriptions WHERE status IN ('pending','advanced','delayed','rescheduled') ORDER BY rowid")]

    def analysis_input(self, message, now):
        excluded = (message['intake_context'] or {}).get('excluded_subscription_ids', [])
        active = [sub for sub in self.list_active_subscriptions() if sub['subscription_id'] not in excluded]
        return {'message': message['payload'], 'active_subscriptions': active, 'now': now}

    def _save_subscription(self, subscription):
        self.conn.execute('INSERT INTO subscriptions VALUES(?,?,?) ON CONFLICT(subscription_id) DO UPDATE SET status=excluded.status,data=excluded.data',
                          (subscription['subscription_id'], subscription['status'], encode(subscription)))

    def add_edge(self, kind, source_id, target_id, now):
        self.conn.execute('INSERT OR IGNORE INTO edges VALUES(?,?,?,?)', (kind, source_id, target_id, now))

    def get_message_edges(self, message_id):
        return self.all('SELECT * FROM edges WHERE source_id=? OR target_id=? ORDER BY rowid', (message_id, message_id))

    def get_subscription_edges(self, subscription_id):
        return self.get_message_edges(subscription_id)

    def get_subscription_events(self, subscription_id):
        return [json.loads(row['data']) for row in self.all(
            'SELECT data FROM status_events WHERE subscription_id=? ORDER BY sequence', (subscription_id,))]

    def _event(self, subscription, old_status, message_id, evidence, now):
        event = {'subscription_id': subscription['subscription_id'], 'old_status': old_status,
                 'new_status': subscription['status'], 'message_id': message_id,
                 'evidence': evidence, 'occurred_at': now}
        event.update({key: subscription[key] for key in ('scheduled_at', 'window_start', 'window_end') if key in subscription})
        self.conn.execute('INSERT INTO status_events(subscription_id,data) VALUES(?,?)',
                          (subscription['subscription_id'], encode(event)))

    def _create_task(self, subscription, now):
        tid = task_id(subscription['subscription_id'], subscription)
        if self.get_task(tid):
            generation = self.one('SELECT COUNT(*) AS n FROM tasks WHERE subscription_id=?', (subscription['subscription_id'],))['n'] + 1
            tid = f'{tid}:revision:{generation}'
        data = {key: subscription[key] for key in ('scheduled_at', 'window_start', 'window_end') if key in subscription}
        data.update(task_id=tid, subscription_id=subscription['subscription_id'], created_at=now,
                    target_description=subscription['target_description'], first_error=None)
        self.conn.execute('INSERT INTO tasks(task_id,subscription_id,status,due_at,data) VALUES(?,?,?,?,?)',
                          (tid, subscription['subscription_id'], 'queued', subscription.get('scheduled_at', subscription.get('window_start')), encode(data)))

    def apply_decision(self, message_id, decision, now, *, run_id=None):
        with self.transaction():
            message = self.get_message(message_id)
            if message is None:
                raise KeyError(message_id)
            if message['decision'] is not None:
                if encode(message['decision']) != encode(decision):
                    raise DecisionConflictError(f'conflicting decision: {message_id}')
                return {'message_id': message_id, 'decision': decision, 'status': 'already_applied'}
            snapshot = self.analysis_input(message, now)
            if run_id is not None:
                run = self.one("SELECT input FROM analysis_runs WHERE run_id=? AND message_id=? AND status='running'",
                               (run_id, message_id))
                if not run:
                    raise DecisionConflictError(f'inactive analysis: {run_id}')
                previous = json.loads(run['input'])
                if previous['message'] != snapshot['message'] or previous['now'] != snapshot['now']:
                    raise DecisionConflictError(f'analysis input identity changed: {run_id}')
                if decision.get('matches'):
                    changes = subscription_changes(previous['active_subscriptions'], snapshot['active_subscriptions'])
                    matched_ids = {match['subscription_id'] for match in decision['matches']}
                    changed_ids = {item['subscription_id'] for item in changes['updated']} | set(changes['removed'])
                    if changes['added'] or matched_ids & changed_ids:
                        raise SnapshotConflictError(f'analysis snapshot changed: {run_id}')
            validate_decision(message['payload'], snapshot['active_subscriptions'], decision, now)
            for match in decision['matches']:
                subscription = self.get_subscription(match['subscription_id'])
                old_status = subscription['status']
                if match['action'] != 'unchanged':
                    subscription['status'] = match['action']
                if match['action'] in ('advanced', 'delayed', 'cancelled'):
                    self.conn.execute("UPDATE tasks SET status='cancelled' WHERE subscription_id=? AND status IN ('queued','running')",
                                      (subscription['subscription_id'],))
                if match['action'] in ('advanced', 'delayed'):
                    for key in ('scheduled_at', 'window_start', 'window_end'):
                        subscription.pop(key, None)
                    subscription.update({key: match[key] for key in ('scheduled_at', 'window_start', 'window_end') if key in match})
                    if any(key in match for key in ('scheduled_at', 'window_start', 'window_end')):
                        self._create_task(subscription, now)
                self._save_subscription(subscription)
                kind = 'message_fulfills_subscription' if match['action'] == 'fulfilled' else 'message_updates_subscription'
                self.add_edge(kind, message_id, subscription['subscription_id'], now)
                self._event(subscription, old_status, message_id, match['evidence'], now)
            for index, candidate in enumerate(decision['subscriptions'], 1):
                subscription = {**candidate, 'subscription_id': f'sub:{message_id}:{index}', 'status': 'pending',
                                'created_by_message_id': message_id, 'created_at': now}
                self._save_subscription(subscription)
                self._create_task(subscription, now)
                self.add_edge('message_creates_subscription', message_id, subscription['subscription_id'], now)
                self._event(subscription, None, message_id, candidate['evidence'], now)
            self.conn.execute("UPDATE messages SET decision=?,analysis_status='completed' WHERE message_id=?", (encode(decision), message_id))
            self.conn.execute('UPDATE analysis_errors SET resolved_at=? WHERE message_id=? AND resolved_at IS NULL', (now, message_id))
            if run_id:
                self.conn.execute("UPDATE analysis_runs SET status='completed',decision=?,ended_at=? WHERE run_id=?", (encode(decision), now, run_id))
        return {'message_id': message_id, 'decision': decision, 'status': 'completed'}

    def pending_analysis_ids(self, limit=100):
        return [row['message_id'] for row in self.all(
            "SELECT message_id FROM messages WHERE analysis_status='pending' ORDER BY rowid LIMIT ?", (limit,))]

    def list_pending_analysis(self, limit=100):
        return [self.get_message(mid) for mid in self.pending_analysis_ids(limit)]

    def record_analysis_error(self, message_id, error, now):
        with self.transaction():
            attempt = self.one('SELECT COUNT(*) AS n FROM analysis_errors WHERE message_id=?', (message_id,))['n'] + 1
            self.conn.execute('INSERT INTO analysis_errors(message_id,attempt,error_type,error_text,occurred_at) VALUES(?,?,?,?,?)',
                              (message_id, attempt, type(error).__name__, str(error), now))
        return self.list_analysis_errors(message_id)[-1]

    def list_analysis_errors(self, message_id):
        return self.all('SELECT * FROM analysis_errors WHERE message_id=? ORDER BY sequence', (message_id,))

    def start_analysis(self, message_id, snapshot, now):
        with self.transaction():
            self.conn.execute("UPDATE analysis_runs SET status='interrupted',ended_at=? WHERE message_id=? AND status='running'", (now, message_id))
            attempt = self.one('SELECT COUNT(*) AS n FROM analysis_runs WHERE message_id=?', (message_id,))['n'] + 1
            run_id = f'analysis:{message_id}:{attempt}'
            self.conn.execute('INSERT INTO analysis_runs(run_id,message_id,attempt,status,input,started_at) VALUES(?,?,?,?,?,?)',
                              (run_id, message_id, attempt, 'running', encode(snapshot), now))
        return run_id

    def append_analysis_trace(self, run_id, data):
        with self.transaction():
            self.conn.execute('INSERT INTO analysis_traces(run_id,data) VALUES(?,?)', (run_id, encode(data)))

    def set_analysis_input(self, run_id, snapshot):
        with self.transaction():
            cursor = self.conn.execute("UPDATE analysis_runs SET input=? WHERE run_id=? AND status='running'",
                                       (encode(snapshot), run_id))
            if cursor.rowcount != 1:
                raise DecisionConflictError(f'inactive analysis: {run_id}')

    def finish_analysis(self, run_id, now, decision=None, error=None, *, stale=False):
        with self.transaction():
            status = 'stale' if stale else ('failed' if error else 'completed')
            self.conn.execute("UPDATE analysis_runs SET status=?,decision=?,error=?,ended_at=? WHERE run_id=? AND status='running'",
                              (status, encode(decision) if decision is not None else None,
                               str(error) if error else None, now, run_id))

    def list_analysis_runs(self, message_id):
        rows = self.all('SELECT * FROM analysis_runs WHERE message_id=? ORDER BY attempt', (message_id,))
        for row in rows:
            for key in ('input', 'decision'):
                row[key] = json.loads(row[key]) if row[key] else None
            row['traces'] = [json.loads(item['data']) for item in self.all('SELECT data FROM analysis_traces WHERE run_id=? ORDER BY sequence', (row['run_id'],))]
        return rows

    def _outbox(self, row):
        for key in ('payload', 'receipt'):
            row[key] = json.loads(row[key]) if row[key] else None
        return row

    def claim_outbox(self, limit, owner_id, now, lease_seconds=60):
        if limit < 1 or lease_seconds < 1 or not owner_id:
            raise ValueError('positive limit/lease and nonempty owner required')
        now = timestamp(now)
        claimed = []
        with self.transaction():
            rows = self.all("SELECT * FROM outbox WHERE status IN ('pending','failed','running') ORDER BY rowid")
            for row in rows:
                due = row['lease_until'] if row['status'] == 'running' else row['next_attempt_at']
                if due and instant(due) > instant(now):
                    continue
                lease = (instant(now) + timedelta(seconds=lease_seconds)).isoformat()
                self.conn.execute("UPDATE outbox SET status='running',attempts=attempts+1,owner_id=?,lease_until=?,updated_at=? WHERE event_id=?",
                                  (owner_id, lease, now, row['event_id']))
                claimed.append(self._outbox(self.one('SELECT * FROM outbox WHERE event_id=?', (row['event_id'],))))
                if len(claimed) == limit:
                    break
        return claimed

    def ack_outbox(self, event_id, owner_id, receipt=None, now=None):
        with self.transaction():
            cursor = self.conn.execute("UPDATE outbox SET status='delivered',receipt=?,owner_id=NULL,lease_until=NULL,updated_at=? WHERE event_id=? AND owner_id=? AND status='running'",
                                       (encode(receipt) if receipt is not None else None, timestamp(now), event_id, owner_id))
            if cursor.rowcount != 1:
                raise ValueError('stale outbox owner')

    def fail_outbox(self, event_id, owner_id, error, retry_at=None, now=None):
        if retry_at is not None:
            timestamp(retry_at)
        with self.transaction():
            cursor = self.conn.execute("UPDATE outbox SET status='failed',last_error=?,next_attempt_at=?,owner_id=NULL,lease_until=NULL,updated_at=? WHERE event_id=? AND owner_id=? AND status='running'",
                                       (error, retry_at, timestamp(now), event_id, owner_id))
            if cursor.rowcount != 1:
                raise ValueError('stale outbox owner')

    def list_tasks(self):
        return [self.get_task(row['task_id']) for row in self.all('SELECT task_id FROM tasks ORDER BY rowid')]

    def get_task(self, task_id):
        row = self.one('SELECT * FROM tasks WHERE task_id=?', (task_id,))
        if row:
            row = {**json.loads(row.pop('data')), **row}
        return row

    def list_subscription_tasks(self, subscription_id):
        return [task for task in self.list_tasks() if task['subscription_id'] == subscription_id]

    def list_task_attempts(self, task_id):
        return [{**json.loads(row['data']), 'status': row['status']} for row in self.all(
            'SELECT * FROM task_attempts WHERE task_id=? ORDER BY rowid', (task_id,))]
