"""Serial message router and single-worker tagging MVP."""
from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import urlsplit

from demo_superagent1.db import stable_id
from demo_superagent1.pipeline import KINDS, fixed_match, valid_quote
from demo_superagent1.tag_history import HISTORY_TOOL
from demo_superagent1.tools import TOOL_SCHEMAS
from scripts.run_live import normalize_message

from .router import route, text

WORKER_PROMPT = Path(__file__).with_name('worker-prompt.txt').read_text(encoding='utf-8')
APP_ID = 0x46455332
SCHEMA = '''
CREATE TABLE IF NOT EXISTS tickets (
    id TEXT PRIMARY KEY, topic TEXT NOT NULL, scope TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, input TEXT NOT NULL,
    ticket_id TEXT REFERENCES tickets(id), routing TEXT,
    status TEXT NOT NULL CHECK(status IN ('pending','completed','failed')), result TEXT
);
CREATE TABLE IF NOT EXISTS tags (name TEXT PRIMARY KEY, definition TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS message_tags (
    message_id TEXT REFERENCES messages(id), name TEXT REFERENCES tags(name),
    assignment TEXT NOT NULL, PRIMARY KEY(message_id, name)
);
CREATE TABLE IF NOT EXISTS model_runs (
    seq INTEGER PRIMARY KEY, message_id TEXT NOT NULL REFERENCES messages(id),
    role TEXT NOT NULL, trace TEXT NOT NULL
);
'''


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def source_ok(citation):
    if not isinstance(citation, dict) or not text(citation.get('source_url')) or not text(citation.get('quote')):
        return False
    try:
        url = urlsplit(citation['source_url'])
        return url.scheme in ('http', 'https') and bool(url.hostname)
    except ValueError:
        return False


def gate(message, payload, index):
    if (not isinstance(payload, dict) or payload.get('message_id') != message['id']
            or any(not isinstance(payload.get(k), list) for k in ('tags', 'new_tags', 'rejected'))):
        raise ValueError('wrong message_id or output schema')
    proposed, accepted, invalid = {}, {}, []
    for row in payload['new_tags']:
        name = row.get('name') if isinstance(row, dict) else None
        if not text(name) or name != name.strip() or name in index or name in proposed:
            invalid.append(f'invalid or duplicate new name: {name!r}')
            continue
        aliases, citations, kind = row.get('aliases'), row.get('external_citations'), row.get('kind')
        if (not isinstance(kind, str) or kind not in KINDS
                or not all(text(row.get(k)) for k in ('one_liner', 'scope_hint', 'research_body'))
                or not isinstance(aliases, list) or not all(text(a) for a in aliases)
                or not isinstance(citations, list) or not citations or not all(map(source_ok, citations))):
            invalid.append(f'invalid new definition or source: {name}')
            continue
        proposed[name] = {k: row[k] for k in ('name', 'kind', 'one_liner', 'scope_hint', 'research_body',
                                              'aliases', 'external_citations')}
    for row in payload['tags']:
        name = row.get('name') if isinstance(row, dict) else None
        definition = (index.get(name) or proposed.get(name)) if text(name) else None
        if (not definition or name in accepted or definition['kind'] != row.get('kind')
                or not text(row.get('why')) or not valid_quote(message, row.get('quote'))):
            invalid.append(f'invalid or duplicate assignment: {name!r}')
            continue
        accepted[name] = {k: row[k] for k in ('name', 'kind', 'quote', 'why')}
    for name in proposed:
        if name not in accepted:
            invalid.append(f'unassigned new definition: {name}')
    return list(accepted.values()), [row for name, row in proposed.items() if name in accepted], invalid


class Pipeline:
    def __init__(self, db, router_model, worker_model):
        marker = db.execute('PRAGMA application_id').fetchone()[0]
        occupied = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone()
        if marker != APP_ID and (marker or occupied):
            raise ValueError('database belongs to another application; use a separate MVP2 database')
        db.execute('PRAGMA foreign_keys=ON')
        db.executescript(SCHEMA)
        db.execute(f'PRAGMA application_id={APP_ID}')
        self.db, self.router, self.worker = db, router_model, worker_model

    def _listing(self):
        return [dict(id=tid, topic=topic) for tid, topic in self.db.execute('SELECT id,topic FROM tickets ORDER BY rowid')]

    def _assignments(self, mid):
        return [json.loads(row[0]) for row in self.db.execute(
            'SELECT assignment FROM message_tags WHERE message_id=? ORDER BY name', (mid,))]

    def _ticket_messages(self, tid, *, latest=None):
        if latest is None:
            rows = self.db.execute('SELECT id,input,status FROM messages WHERE ticket_id=? ORDER BY seq', (tid,))
        else:
            rows = reversed(self.db.execute('''SELECT id,input,status FROM messages
                WHERE ticket_id=? AND status='completed' ORDER BY seq DESC LIMIT ?''', (tid, latest)).fetchall())
        return [dict(message=json.loads(raw), status=status, tags=self._assignments(mid)) for mid, raw, status in rows]

    def _inspect(self, tid, level):
        topic, scope = self.db.execute('SELECT topic,scope FROM tickets WHERE id=?', (tid,)).fetchone()
        outline = dict(id=tid, topic=topic, scope=scope)
        if level == 'detail':
            return {**outline, 'messages': self._ticket_messages(tid)}
        outline['recent_titles'] = [json.loads(row[0])['title'] for row in self.db.execute(
            'SELECT input FROM messages WHERE ticket_id=? ORDER BY seq DESC LIMIT 3', (tid,))]
        return outline

    def _index(self):
        return {name: {k: row[k] for k in ('name', 'kind', 'aliases', 'one_liner', 'scope_hint')}
                for name, raw in self.db.execute('SELECT name,definition FROM tags ORDER BY name')
                for row in (json.loads(raw),)}

    def _tag_history(self, names, index, tid):
        if not isinstance(names, list) or not 1 <= len(names) <= 8 or not all(map(text, names)):
            return {'error': 'tag_names must contain 1 to 8 canonical tag names'}
        names = list(dict.fromkeys(names))
        if unknown := sorted(set(names) - index.keys()):
            return {'error': 'Unknown or inactive tag', 'unknown_tags': unknown}
        marks = ','.join('?' for _ in names)
        rows = self.db.execute(f'''SELECT m.input, count(*) OVER () FROM messages m
            JOIN message_tags mt ON mt.message_id=m.id WHERE m.ticket_id<>? AND m.status='completed'
            AND mt.name IN ({marks}) GROUP BY m.id HAVING count(*)=? ORDER BY m.seq DESC LIMIT 6''',
            (tid, *names, len(names))).fetchall()
        messages = [json.loads(raw) for raw, _ in rows]
        return dict(tag_names=names, total=rows[0][1] if rows else 0, messages=[
            dict(message_id=m['id'], origin=m['origin'], title=m['title'][:250], excerpt=m['body'][:750])
            for m in messages])

    def _request(self, mid, model, role, prompt, context, **kwargs):
        result = model.request(prompt, context, **kwargs)
        trace = dict(model=result.model, payload=result.payload, error=result.error,
                     params=getattr(result, 'params', None), usage=result.usage,
                     requests=result.requests, tool_calls=result.tool_calls, context=context)
        with self.db:
            self.db.execute('INSERT INTO model_runs(message_id,role,trace) VALUES(?,?,?)', (mid, role, encode(trace)))
        return result

    def _finish(self, mid, tid, *, tags=(), additions=(), rejected=(), invalid=(), error=None):
        result = dict(message_id=mid, ticket_id=tid, status='failed' if error else 'completed',
                      tags=list(tags), new_tags=list(additions), rejected=list(rejected), invalid=list(invalid), error=error)
        with self.db:
            self.db.executemany('INSERT INTO tags VALUES(?,?)', [(t['name'], encode(t)) for t in additions])
            self.db.executemany('INSERT INTO message_tags VALUES(?,?,?)', [(mid, t['name'], encode(t)) for t in tags])
            self.db.execute('UPDATE messages SET status=?,result=? WHERE id=?', (result['status'], encode(result), mid))
        return result

    def process(self, raw, *, retry_failed=False):
        message = normalize_message(raw)
        mid, data = message['id'], encode(message)
        old = self.db.execute('SELECT input,ticket_id,status,result FROM messages WHERE id=?', (mid,)).fetchone()
        if old:
            saved, tid, status, result = old
            if saved != data:
                raise ValueError(f'message ID reused with different input: {mid}')
            if status == 'completed' or (status == 'failed' and not retry_failed):
                return json.loads(result)
        else:
            tid = None
            with self.db:
                self.db.execute("INSERT INTO messages(id,input,status) VALUES(?,?,'pending')", (mid, data))
        if tid is None:
            try:
                decision = route(self.router, message, self._listing(), self._inspect,
                                 lambda *args: self._request(mid, *args))
            except ValueError as exc:
                return self._finish(mid, None, error=f'router: {exc}')
            with self.db:
                if decision['action'] == 'new':
                    tid = stable_id('topic', mid)
                    self.db.execute('INSERT INTO tickets VALUES(?,?,?)', (tid, decision['topic'], decision['scope']))
                else:
                    tid = decision['ticket_id']
                self.db.execute('UPDATE messages SET ticket_id=?,routing=? WHERE id=?', (tid, encode(decision), mid))
        index = self._index()
        visible = list(index.values())
        ticket = self._inspect(tid, 'outline')
        ticket.pop('recent_titles')
        context = dict(message=message, ticket=ticket, ticket_history=self._ticket_messages(tid, latest=6),
                       full_tag_index=visible, prefilter=fixed_match(message, visible))
        outcome = self._request(mid, self.worker, 'worker', WORKER_PROMPT, context,
                                tools=[*TOOL_SCHEMAS, HISTORY_TOOL],
                                history_lookup=lambda names: self._tag_history(names, index, tid))
        if outcome.error:
            return self._finish(mid, tid, error=f'worker: {outcome.error}')
        try:
            tags, additions, invalid = gate(message, outcome.payload, index)
        except ValueError as exc:
            return self._finish(mid, tid, error=f'gate: {exc}')
        return self._finish(mid, tid, tags=tags, additions=additions, rejected=outcome.payload['rejected'],
                            invalid=invalid, error='gate: no valid assignments' if invalid and not tags else None)
