"""Coordinator-owned queue state for SA1's article and catalog stages."""
from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from threading import BoundedSemaphore
from uuid import uuid4

from ..config import dual_model_concurrency, dual_queue_windows, positive_int
from ..db import stable_id
from ..model import model_attempt_slot
from ..objects import load_object_index
from .cw_routing import validate_cw_route_record
from .dual_worker import validate_ticket_context
from .model_wait import PendingModelWork
from .review_dispatch import MAX_TREE_BYPASSES
from .review_trees import DirectoryTrees


AW_QUEUE = 'AW_QUEUE'
CW_ROUTER_QUEUE = 'CW_ROUTER_QUEUE'
CW_WORKER_QUEUE = 'CW_WORKER_QUEUE'
_CLAIM_STATES = {
    AW_QUEUE: ('AW', ('READY', 'RESUME_AW', 'READY_FOR_FINAL_GATE'), 'RUNNING_AW'),
    CW_ROUTER_QUEUE: ('CW', ('READY',), 'RUNNING_CW_ROUTER'),
    CW_WORKER_QUEUE: ('CW', ('ROUTED_CW',), 'RUNNING_CW'),
}
_AW_BARRIER = '''AND NOT EXISTS (
    SELECT 1 FROM dual_tickets other WHERE other.worker_role='AW'
    AND other.message_id=dual_tickets.message_id AND other.ticket_id!=dual_tickets.ticket_id
    AND other.barrier_held=1 AND other.state NOT IN ('COMMITTED','FAILED'))
    AND (dual_tickets.barrier_held=1 OR NOT EXISTS (
        SELECT 1 FROM dual_tickets previous_aw
        WHERE previous_aw.worker_role='AW'
        AND previous_aw.message_id=dual_tickets.message_id
        AND previous_aw.rowid<dual_tickets.rowid
        AND previous_aw.state NOT IN ('COMMITTED','FAILED')))
    AND (dual_tickets.barrier_held=1 OR NOT EXISTS (
        SELECT 1 FROM dual_catalog_dependencies own
        JOIN dual_tickets cw ON cw.ticket_id=own.cw_ticket_id
        JOIN dual_catalog_dependencies target
          ON target.cw_ticket_id=json_extract(cw.route_json,'$.ticket_id')
        JOIN dual_tickets target_aw ON target_aw.ticket_id=target.aw_ticket_id
        WHERE own.aw_ticket_id=dual_tickets.ticket_id
        AND json_extract(cw.route_json,'$.action') IN ('attach','group')
        AND target_aw.message_id=dual_tickets.message_id AND target_aw.rowid<dual_tickets.rowid
        AND target_aw.state NOT IN ('COMMITTED','FAILED')))'''


def _claim_barrier(queue, *, defer_cw_workers):
    """Gate both discovery and atomic claims using the durable AW path owner.

    An already-held AW owner has priority after recovery. Otherwise AW row
    order serializes the article until each path commits or fails. Batch
    Router preflight is exempt so the initial route barrier can drain.
    A routed sibling still owns the path in ready mode. Workers are ordered
    by routed predecessors, not READY rereviews: a recovered/rereviewed Router
    must never make the Worker that currently owns the path ineligible.
    """
    if queue == AW_QUEUE:
        return _AW_BARRIER
    if queue == CW_ROUTER_QUEUE:
        predecessor = "OR (other.state='READY' AND sibling.position<own.position)"
        # Batch mode must route all initial tickets before any Worker can run.
        if not defer_cw_workers:
            predecessor += " OR other.state='ROUTED_CW'"
    else:
        predecessor = "OR (other.state='ROUTED_CW' AND sibling.position<own.position)"
    prior_article = '' if queue == CW_ROUTER_QUEUE and defer_cw_workers else '''
        AND NOT EXISTS (
            SELECT 1
            FROM dual_catalog_dependencies current_dependency
            JOIN dual_tickets current_aw ON current_aw.ticket_id=current_dependency.aw_ticket_id
            JOIN dual_tickets previous_aw ON previous_aw.worker_role='AW'
            WHERE current_dependency.cw_ticket_id=dual_tickets.ticket_id
            AND previous_aw.message_id=dual_tickets.message_id
            AND previous_aw.ticket_id!=current_aw.ticket_id
            AND (previous_aw.barrier_held=1 OR
                 (current_aw.barrier_held=0 AND previous_aw.rowid<current_aw.rowid))
            AND previous_aw.state NOT IN ('COMMITTED','FAILED'))'''
    return f'''AND NOT EXISTS (
        SELECT 1 FROM dual_catalog_dependencies own
        JOIN dual_tickets aw ON aw.ticket_id=own.aw_ticket_id
        JOIN dual_catalog_dependencies sibling ON sibling.aw_ticket_id=own.aw_ticket_id
        JOIN dual_tickets other ON other.ticket_id=sibling.cw_ticket_id
        WHERE own.cw_ticket_id=dual_tickets.ticket_id AND aw.state='WAITING_CATALOG'
        AND other.ticket_id!=dual_tickets.ticket_id AND other.worker_role='CW'
        AND other.message_id=dual_tickets.message_id AND other.path_id=dual_tickets.path_id
        AND (other.state IN ('RUNNING_CW_ROUTER','RUNNING_CW') {predecessor}))
        {prior_article}'''


_ENDPOINT_FIELDS = frozenset(('object_ref', 'object_id', 'child_ref', 'child_id', 'parent_ref', 'parent_id',
                             'old_parent_ref', 'old_parent_id', 'target_ref', 'target_id'))
_ENDPOINT_LISTS = frozenset(('suggested_parent_ids', 'parent_ids', 'add_parent_ids', 'remove_parent_ids',
                             'used_root_ids', 'root_ids'))
_NAME_FIELDS = frozenset(('name', 'new_name', 'proposed_name'))
_CATALOG_REREVIEW_LIMIT = 2
_AW_CALL_LIMIT = 9  # One lifetime budget including repairs, restarts and drift.


def _name(value):
    return ' '.join(value.split()).casefold()


def _texts(values):
    return {value for value in values if isinstance(value, str) and value.strip()}


def _request_endpoints(request):
    object_ids, names = set(), set()
    todo = [request]
    while todo:
        item = todo.pop()
        if not isinstance(item, Mapping):
            continue
        for field, value in item.items():
            if field in _ENDPOINT_FIELDS:
                object_ids.update(_texts([value]))
            elif field in _ENDPOINT_LISTS and isinstance(value, (list, tuple)):
                object_ids.update(_texts(value))
            elif field in _NAME_FIELDS:
                names.update(_texts([value]))
            elif field == 'aliases' and isinstance(value, (list, tuple)):
                names.update(_texts(value))
            elif isinstance(value, Mapping):
                todo.append(value)
            elif isinstance(value, (list, tuple)):
                todo.extend(row for row in value if isinstance(row, Mapping))
    # CW edge reviews may use a 'target' placeholder. Stable ``new:`` refs are
    # shared endpoints within the originating path and must serialize create
    # and edge work that touches the same not-yet-canonical object.
    return {ref for ref in object_ids if ref != 'target'}, set(map(_name, names))


def _catalog_write_payload(value):
    """Project a CW result to its directory write-set, excluding read context."""
    if not isinstance(value, Mapping):
        return {}
    output = value.get('cw_output')
    if isinstance(output, Mapping):
        return output
    if 'catalog_context' in value:
        return {key: item for key, item in value.items() if key != 'catalog_context'}
    return value


def _catalog_roots(rows, selected):
    """Return all roots reached by selected catalog IDs in a snapshot."""
    by_id = {row.get('id'): row for row in rows if isinstance(row, Mapping) and isinstance(row.get('id'), str)}
    roots, pending, seen = set(), list(selected), set()
    while pending:
        identity = pending.pop()
        if identity in seen:
            continue
        seen.add(identity)
        row = by_id.get(identity)
        if row is None:
            continue
        parents = [parent for parent in row.get('parents', ()) if parent in by_id]
        if not parents:
            roots.add(identity)
        else:
            pending.extend(parents)
    return roots


def _catalog_subtree(rows, roots):
    """Project a catalog snapshot to the descendants of the selected roots."""
    by_id = {row.get('id'): row for row in rows if isinstance(row, Mapping) and isinstance(row.get('id'), str)}
    selected = set(roots)
    changed = True
    while changed:
        changed = False
        for identity, row in by_id.items():
            if identity not in selected and any(parent in selected for parent in row.get('parents', ())):
                selected.add(identity)
                changed = True
    return {identity: by_id[identity] for identity in selected if identity in by_id}


def catalog_lock_keys(request, *, trees=None, root_ids=(), object_ids=(), request_fingerprint=None,
                      include_ancestor_roots=True):
    """Use the same namespace for a catalog ID in any endpoint position."""
    endpoints, names = _request_endpoints(request)
    endpoints.update(_texts(root_ids))
    endpoints.update(_texts(object_ids))
    if trees is not None:
        # A named proposal and an active object's ID must collide when they
        # resolve to the same canonical or alias identity. Lock every match.
        for object_id, obj in trees.nodes.items():
            aliases = _texts([obj.get('name'), *obj.get('aliases', ())])
            if names & set(map(_name, aliases)):
                endpoints.add(object_id)
        if include_ancestor_roots:
            endpoints |= trees.roots_for_nodes(endpoints)
    keys = {('catalog_id', value) for value in endpoints} | {('catalog_name', value) for value in names}
    if request_fingerprint:
        keys.add(('request', request_fingerprint))
    return frozenset(keys)


def _dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _ticket(row):
    if row is None:
        return None
    values = dict(row)
    for name in ('request', 'continuation', 'result', 'route'):
        raw = values.pop(f'{name}_json')
        values[name] = json.loads(raw) if raw is not None else None
    return values


class DualTicketStore:
    """Additive queue table; legacy tickets and business writes stay unchanged.

    Construct on the coordinator connection outside a transaction. A write may
    join an existing coordinator transaction by passing its ``conn`` explicitly.
    Only call recover after taking the same exclusive writer lock as Pipeline.
    """

    def __init__(self, db):
        self.db = db
        with self._write(None) as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS dual_tickets (
                ticket_id TEXT PRIMARY KEY NOT NULL,
                ticket_type TEXT NOT NULL CHECK (ticket_type IN ('TAGGER_AW','TAGGER_CW','AW_CHILD_CW')),
                parent_ticket_id TEXT REFERENCES dual_tickets(ticket_id),
                message_id TEXT NOT NULL, path_id TEXT NOT NULL,
                catalog_snapshot_id TEXT NOT NULL, catalog_fingerprint TEXT NOT NULL,
                context_policy TEXT NOT NULL, origin TEXT NOT NULL, worker_role TEXT NOT NULL,
                state TEXT NOT NULL, request_fingerprint TEXT, request_json TEXT,
                continuation_json TEXT, result_json TEXT, route_json TEXT,
                claim_token TEXT, claim_from TEXT, barrier_held INTEGER NOT NULL DEFAULT 0,
                CHECK ((ticket_type='AW_CHILD_CW') = (parent_ticket_id IS NOT NULL)),
                CHECK ((claim_token IS NULL) = (claim_from IS NULL))
            )''')
            # Earlier development databases keyed a child only by message and
            # request fingerprint, which conflated distinct AW path evidence.
            conn.execute('DROP INDEX IF EXISTS uq_dual_child_request')
            conn.execute('''CREATE UNIQUE INDEX IF NOT EXISTS uq_dual_child_request_path
                ON dual_tickets(message_id,path_id,request_fingerprint) WHERE ticket_type='AW_CHILD_CW' ''')
            conn.execute('''CREATE INDEX IF NOT EXISTS idx_dual_ticket_parent
                ON dual_tickets(parent_ticket_id)''')
            conn.execute('''CREATE INDEX IF NOT EXISTS idx_dual_ticket_role_state
                ON dual_tickets(worker_role,state)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS dual_catalog_dependencies (
                aw_ticket_id TEXT NOT NULL REFERENCES dual_tickets(ticket_id) ON DELETE CASCADE,
                cw_ticket_id TEXT NOT NULL REFERENCES dual_tickets(ticket_id),
                position INTEGER NOT NULL CHECK (position >= 0),
                PRIMARY KEY (aw_ticket_id,cw_ticket_id), UNIQUE (aw_ticket_id,position)
            )''')
            conn.execute('''CREATE INDEX IF NOT EXISTS idx_dual_catalog_dependency_cw
                ON dual_catalog_dependencies(cw_ticket_id)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS dual_catalog_rereviews (
                ticket_id TEXT PRIMARY KEY REFERENCES dual_tickets(ticket_id) ON DELETE CASCADE,
                attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0)
            )''')
            conn.execute('''CREATE TABLE IF NOT EXISTS dual_aw_calls (
                ticket_id TEXT PRIMARY KEY REFERENCES dual_tickets(ticket_id) ON DELETE CASCADE,
                reserved INTEGER NOT NULL CHECK (reserved >= 0)
            )''')

    def reserve_aw_call(self, ticket_id, token):
        """Charge before dispatch. A crash may cost a slot, never restore one."""
        with self._write(None) as writer:
            ticket = self.get(ticket_id)
            if ticket is None or ticket['state'] != 'RUNNING_AW' or ticket['claim_token'] != token:
                raise ValueError('stale AW call claim')
            if self._aw_validation_exhausted(ticket):
                raise ValueError('repeated AW validation failure')
            if not writer.execute('SELECT 1 FROM dual_aw_calls WHERE ticket_id=?', (ticket_id,)).fetchone():
                writer.execute('''INSERT INTO dual_aw_calls SELECT ?, count(*) FROM model_runs
                                  WHERE role=?''', (ticket_id, f'dual-aw:{ticket_id}'))
            if not writer.execute('''UPDATE dual_aw_calls SET reserved=reserved+1
                    WHERE ticket_id=? AND reserved<?''', (ticket_id, _AW_CALL_LIMIT)).rowcount:
                raise ValueError('AW model call limit reached')
            if (ticket.get('continuation') or {}).get('resolved_repair'):
                writer.execute("""UPDATE dual_tickets SET continuation_json=json_set(
                    continuation_json, '$.resolved_repair.spent', 1) WHERE ticket_id=?""", (ticket_id,))

    def _aw_validation_exhausted(self, ticket):
        repair = (ticket.get('continuation') or {}).get('resolved_repair')
        if repair and repair.get('spent'):
            return True
        latest = self.db.one('''SELECT response_json FROM model_runs WHERE role=?
            ORDER BY rowid DESC LIMIT 1''', (f"dual-aw:{ticket['ticket_id']}",))
        failure = json.loads(latest['response_json']).get('validation_failure', {}) if latest else {}
        return bool(failure.get('repeated') and
                    failure.get('catalog_fingerprint') == ticket['catalog_fingerprint'])

    def record_aw_validation_failure(self, ticket_id, token, article_context, run_id, payload, error):
        """Attribute wire failures to the charged model run across claim restarts."""
        endpoints, names = _request_endpoints(payload)
        fingerprint = stable_id('aw-validation', _dump({
            'context': article_context, 'feedback': error.feedback,
            'object_ids': sorted(endpoints), 'names': sorted(names),
        }))
        with self._write(None) as writer:
            ticket = self.get(ticket_id)
            if ticket is None or ticket['state'] != 'RUNNING_AW' or ticket['claim_token'] != token:
                raise ValueError('stale AW validation claim')
            role = f'dual-aw:{ticket_id}'
            run = writer.execute('SELECT response_json FROM model_runs WHERE id=? AND role=?',
                                 (run_id, role)).fetchone()
            if run is None:
                raise ValueError('AW validation requires its persisted model run')
            repeated = writer.execute('''SELECT 1 FROM model_runs WHERE role=? AND id!=?
                AND json_extract(response_json,'$.validation_failure.fingerprint')=? LIMIT 1''',
                                      (role, run_id, fingerprint)).fetchone() is not None
            response = json.loads(run['response_json'])
            if getattr(error, 'resolved_request', False):
                continuation = dict(ticket.get('continuation') or {})
                if 'resolved_repair' not in continuation:
                    repair = {'run_id': run_id, 'feedback': error.feedback,
                              'spent': repeated or not error.repair_available}
                    if isinstance(response.get('payload'), dict) and 'patches' in response['payload']:
                        repair['draft'] = payload
                    continuation['resolved_repair'] = repair
                    writer.execute('UPDATE dual_tickets SET continuation_json=? WHERE ticket_id=?',
                                   (_dump(continuation), ticket_id))
            response['validation_failure'] = {
                'fingerprint': fingerprint, 'feedback': dict(error.feedback), 'repeated': repeated,
                'catalog_fingerprint': ticket['catalog_fingerprint'],
            }
            writer.execute('UPDATE model_runs SET response_json=?,error=COALESCE(error,?) WHERE id=?',
                           (_dump(response), f'AW validation: {error}', run_id))
            return repeated

    @contextmanager
    def _write(self, conn):
        if conn is None:
            with self.db.transaction(immediate=True) as transaction:
                yield transaction
        elif conn is self.db.conn and conn.in_transaction:
            conn.execute('SAVEPOINT dual_ticket_write')
            try:
                yield conn
            except BaseException:
                conn.execute('ROLLBACK TO dual_ticket_write')
                raise
            finally:
                conn.execute('RELEASE dual_ticket_write')
        else:
            raise ValueError('expected the active coordinator transaction')

    def get(self, ticket_id):
        return _ticket(self.db.one('SELECT * FROM dual_tickets WHERE ticket_id=?', (ticket_id,)))

    def enqueue(self, context, *, request=None, request_fingerprint=None, conn=None):
        context = validate_ticket_context(context)
        if context.parent_ticket_id is not None:
            raise ValueError('CW child tickets must be enqueued by parking their AW parent')
        with self._write(conn) as writer:
            return self._enqueue(writer, context, request, request_fingerprint)

    def _enqueue(self, conn, context, request, fingerprint):
        values = context.to_dict()
        conn.execute('''INSERT INTO dual_tickets (ticket_id,ticket_type,parent_ticket_id,message_id,path_id,
                        catalog_snapshot_id,catalog_fingerprint,context_policy,origin,worker_role,
                        state,request_fingerprint,request_json)
                        VALUES (:ticket_id,:ticket_type,:parent_ticket_id,:message_id,:path_id,
                        :catalog_snapshot_id,:catalog_fingerprint,:context_policy,:origin,:worker_role,
                        'READY',:fingerprint,:request) ON CONFLICT(ticket_id) DO NOTHING''',
                     dict(values, fingerprint=fingerprint, request=_dump(request) if request is not None else None))
        saved = self.get(context.ticket_id)
        if any(saved[key] != value for key, value in values.items()) or (
            saved['request'] != request or saved['request_fingerprint'] != fingerprint
        ):
            raise ValueError(f'conflicting dual ticket identity: {context.ticket_id}')
        return saved

    def claim(self, ticket_id, queue, *, conn=None, defer_cw_workers=False):
        role, states, running = _CLAIM_STATES[queue]
        marks = ','.join('?' for _ in states)
        barrier = _claim_barrier(queue, defer_cw_workers=defer_cw_workers)
        with self._write(conn) as writer:
            claimed = writer.execute(f'''UPDATE dual_tickets SET claim_from=state,claim_token=?,barrier_held=?,
                state=CASE WHEN state='READY_FOR_FINAL_GATE' THEN 'RUNNING_FINAL_GATE' ELSE ? END
                WHERE ticket_id=? AND worker_role=? AND claim_token IS NULL AND state IN ({marks})
                {barrier}''',
                                     (uuid4().hex, int(role == 'AW'), running, ticket_id, role, *states))
            return self.get(ticket_id) if claimed.rowcount else None

    def ready(self, queue, *, defer_cw_workers=False):
        role, states, _ = _CLAIM_STATES[queue]
        marks = ','.join('?' for _ in states)
        barrier = _claim_barrier(queue, defer_cw_workers=defer_cw_workers)
        return [_ticket(row) for row in self.db.all(f'''SELECT * FROM dual_tickets WHERE worker_role=?
            AND claim_token IS NULL AND state IN ({marks}) {barrier} ORDER BY rowid''',
                                                   (role, *states))]

    def recover(self, *, retry_failed=False, conn=None):
        """Release stale claims and, only when requested, reopen typed failures.

        A failed CW ticket is resumed at the stage that failed: a missing route
        goes back to ``READY`` (CW Router), while a routed ticket goes back to
        ``ROUTED_CW`` (CW Worker).  An AW failed by a catalog dependency stays
        ``WAITING_CATALOG`` until those same dependency rows become provisional;
        this preserves the ticket identity and avoids re-running Tagger or
        already committed sibling work.
        """
        with self._write(conn) as writer:
            recovered = writer.execute('''UPDATE dual_tickets SET state=claim_from,claim_from=NULL,claim_token=NULL
                                          WHERE claim_token IS NOT NULL''').rowcount
            # Older snapshots may retain a terminal path's ownership. A retry
            # must not resurrect it alongside the article's current owner.
            writer.execute("UPDATE dual_tickets SET barrier_held=0 "
                           "WHERE state IN ('COMMITTED','FAILED') AND barrier_held!=0")
            if not retry_failed:
                return recovered

            failed = [_ticket(row) for row in self.db.all(
                "SELECT * FROM dual_tickets WHERE state='FAILED' ORDER BY rowid")]
            for ticket in failed:
                if ticket['worker_role'] == 'CW':
                    # Preserve a successful Router result when only the Worker
                    # failed; otherwise retry the Router on the same ticket.
                    next_state = 'ROUTED_CW' if ticket['route'] is not None else 'READY'
                    route = ticket['route'] if next_state == 'ROUTED_CW' else None
                    writer.execute('''UPDATE dual_tickets SET state=?,result_json=NULL,route_json=?,
                                      claim_from=NULL,claim_token=NULL WHERE ticket_id=? AND state='FAILED' ''',
                                   (next_state, _dump(route) if route is not None else None,
                                    ticket['ticket_id']))
                    recovered += 1
                    continue

                if self._aw_validation_exhausted(ticket):
                    continue
                dependencies = self.catalog_dependencies(ticket['ticket_id'])
                result = ticket.get('result') if isinstance(ticket.get('result'), dict) else {}
                if dependencies and result.get('failed_catalog_ticket_id'):
                    next_state = 'WAITING_CATALOG'
                elif dependencies and ('decision' in result or 'catalog_requests' in result):
                    # Final Gate failures retain the completed AW output and
                    # should retry the gate, not invoke the AW model again.
                    next_state = 'READY_FOR_FINAL_GATE'
                else:
                    next_state = 'READY'
                preserved_result = _dump(result) if next_state == 'READY_FOR_FINAL_GATE' else None
                writer.execute('''UPDATE dual_tickets SET state=?,result_json=?,claim_from=NULL,
                                  claim_token=NULL WHERE ticket_id=? AND state='FAILED' ''',
                               (next_state, preserved_result, ticket['ticket_id']))
                recovered += 1

            # A dependency may have been reset to a ready state above.  Only a
            # completely provisional dependency set can release its AW parent.
            for ticket in failed:
                if ticket['worker_role'] == 'AW':
                    self._resume_ready_aw(writer, ticket['ticket_id'])
            return recovered

    def _finish(self, writer, ticket_id, token, running, state, *, field, value):
        return bool(writer.execute(f'''UPDATE dual_tickets SET state=?,{field}=?,claim_from=NULL,claim_token=NULL,
            barrier_held=CASE WHEN ? IN ('COMMITTED','FAILED') THEN 0 ELSE barrier_held END
            WHERE ticket_id=? AND state=? AND claim_token=?''',
                                   (state, _dump(value), state, ticket_id, running, token)).rowcount)

    def finish_aw(self, ticket_id, token, result, *, conn=None):
        with self._write(conn) as writer:
            finished = self._finish(writer, ticket_id, token, 'RUNNING_AW', 'READY_FOR_FINAL_GATE',
                                    field='result_json', value=result)
            if finished:
                writer.execute("""UPDATE dual_tickets SET continuation_json=json_remove(
                    continuation_json, '$.resolved_repair') WHERE ticket_id=?
                    AND json_type(continuation_json,'$.resolved_repair') IS NOT NULL""", (ticket_id,))
            return finished

    def finish_final_gate(self, ticket_id, token, *, committed, result=None, conn=None):
        """Join the Final Gate's transaction; this method writes no business rows."""
        with self._write(conn) as writer:
            if result is None:
                result = (self.get(ticket_id) or {}).get('result')
            return self._finish(writer, ticket_id, token, 'RUNNING_FINAL_GATE',
                                'COMMITTED' if committed else 'FAILED', field='result_json', value=result)

    def enqueue_catalog_first(self, aw_context, cw_context, request, request_fingerprint, *, continuation=None,
                              conn=None):
        aw, (cw,) = self.enqueue_catalog_batch(aw_context, [(cw_context, request, request_fingerprint)],
                                               continuation=continuation, conn=conn)
        return aw, cw

    def enqueue_catalog_batch(self, aw_context, children, continuation=None, conn=None):
        """Create an AW and ordered ``(context, request, fingerprint)`` CW roots atomically."""
        aw = validate_ticket_context(aw_context)
        children = tuple((validate_ticket_context(context), request, fingerprint)
                         for context, request, fingerprint in children)
        pair = lambda context: (context.message_id, context.path_id, context.catalog_snapshot_id,
                                context.catalog_fingerprint)
        if aw.ticket_type != 'TAGGER_AW' or not children or any(
            cw.ticket_type != 'TAGGER_CW' or pair(aw) != pair(cw) for cw, _, _ in children
        ):
            raise ValueError('catalog-first requires AW and CW roots with the same message, path and snapshot')
        ids = [cw.ticket_id for cw, _, _ in children]
        fingerprints = [fingerprint for _, _, fingerprint in children]
        if len(set(ids)) != len(ids):
            raise ValueError('catalog batch contains duplicate CW ticket identity')
        if any(not isinstance(fingerprint, str) or not fingerprint.strip() for fingerprint in fingerprints):
            raise ValueError('catalog-first requires a request fingerprint')
        members = ({'catalog_ticket_id': ids[0], 'request_fingerprint': fingerprints[0]} if len(ids) == 1
                   else {'catalog_ticket_ids': ids, 'request_fingerprints': fingerprints})
        checkpoint = dict(members, catalog_fingerprint=aw.catalog_fingerprint, checkpoint=continuation)
        with self._write(conn) as writer:
            replay = self.get(aw.ticket_id) is not None
            roots = []
            for cw, request, fingerprint in children:
                existed = not replay and self.get(cw.ticket_id) is not None
                roots.append(self._enqueue(writer, cw, request, fingerprint))
                if existed:
                    raise ValueError(f'catalog-first cannot reuse existing CW root: {cw.ticket_id}')
            saved = self._enqueue(writer, aw, checkpoint, None)
            if saved['state'] == 'READY' and not saved['barrier_held']:
                writer.execute('''UPDATE dual_tickets SET state='WAITING_CATALOG',continuation_json=?
                                 WHERE ticket_id=?''', (_dump(checkpoint), aw.ticket_id))
                writer.executemany('INSERT INTO dual_catalog_dependencies VALUES (?,?,?)',
                                   [(aw.ticket_id, cw_id, index) for index, cw_id in enumerate(ids)])
                self._resume_ready_aw(writer, aw.ticket_id)
            return self.get(aw.ticket_id), tuple(roots)

    def park_aw(self, ticket_id, token, children, continuation, *, conn=None):
        """Atomically release an AW claim and record its complete set of CW dependencies.

        Children are ``(TicketContext, request, fingerprint)`` triples. A child
        is bound to exactly one AW path; cross-path research reuse belongs in
        the CW Router's attach/group relation, never in typed dependencies.
        """
        children = tuple(children)
        if not children:
            raise ValueError('parking AW requires at least one catalog request')
        with self._write(conn) as writer:
            if not self._finish(writer, ticket_id, token, 'RUNNING_AW', 'WAITING_CATALOG',
                                field='continuation_json', value=continuation):
                return None
            parent = self.get(ticket_id)
            settled = {row['cw_ticket_id'] for row in self.db.all(
                'SELECT cw_ticket_id FROM dual_catalog_dependencies WHERE aw_ticket_id=?', (ticket_id,))}
            ids = {}
            for context, request, fingerprint in children:
                context = validate_ticket_context(context)
                if (context.parent_ticket_id != ticket_id or context.message_id != parent['message_id']
                        or context.path_id != parent['path_id']):
                    raise ValueError('CW child must match its AW parent message and path')
                if not isinstance(fingerprint, str) or not fingerprint.strip():
                    raise ValueError('CW child requires a request fingerprint')
                existing = _ticket(self.db.one('''SELECT * FROM dual_tickets WHERE ticket_type='AW_CHILD_CW'
                    AND message_id=? AND path_id=? AND request_fingerprint=?''',
                                               (context.message_id, context.path_id, fingerprint)))
                if existing is None:
                    existing = self._enqueue(writer, context, request, fingerprint)
                elif existing['parent_ticket_id'] != ticket_id:
                    raise ValueError('CW request already belongs to an AW parent')
                ids[existing['ticket_id']] = None
            if not set(ids) - settled:
                raise ValueError('AW catalog requests are already resolved')
            writer.executemany('INSERT INTO dual_catalog_dependencies VALUES (?,?,?)',
                               [(ticket_id, child, index) for index, child in
                                enumerate((child for child in ids if child not in settled), start=len(settled))])
            self._resume_ready_aw(writer, ticket_id)
            return tuple(ids)

    def catalog_dependencies(self, ticket_id):
        return [_ticket(row) for row in self.db.all('''SELECT cw.* FROM dual_catalog_dependencies d
            JOIN dual_tickets cw ON cw.ticket_id=d.cw_ticket_id WHERE d.aw_ticket_id=? ORDER BY d.position''',
                                                   (ticket_id,))]

    def _resume_ready_aw(self, writer, ticket_id):
        writer.execute('''UPDATE dual_tickets SET state='RESUME_AW' WHERE ticket_id=? AND state='WAITING_CATALOG'
            AND NOT EXISTS (SELECT 1 FROM dual_catalog_dependencies d JOIN dual_tickets cw ON cw.ticket_id=d.cw_ticket_id
                            WHERE d.aw_ticket_id=dual_tickets.ticket_id AND cw.state!='PROVISIONAL_SNAPSHOT')''',
                       (ticket_id,))

    def _catalog_drift_dependencies(self, aw):
        """Find CW dependencies whose reviewed root/edge scope changed in the live catalog."""
        from .dual_final_gate import catalog_read_sets

        live_rows = load_object_index(self.db)
        aw_output = aw.get('result') if isinstance(aw.get('result'), Mapping) else {}
        checkpoint = aw.get('continuation') or aw.get('request') or {}
        evidence = (checkpoint.get('checkpoint') or checkpoint).get('evidence', [])
        dependencies = self.catalog_dependencies(aw['ticket_id'])
        affected = []
        for dependency, references in zip(dependencies, catalog_read_sets(dependencies, evidence, aw_output)):
            provisional = dependency.get('result') if isinstance(dependency.get('result'), Mapping) else {}
            frozen_context = provisional.get('catalog_context')
            frozen_rows = (frozen_context.get('object_index')
                           if isinstance(frozen_context, Mapping) else None)
            if not isinstance(frozen_rows, list):
                continue
            output = provisional.get('cw_output')
            if not isinstance(output, Mapping):
                continue
            roots = (_catalog_roots(frozen_rows, references) |
                     _catalog_roots(live_rows, references))
            if not roots:
                continue
            if _catalog_subtree(frozen_rows, roots) != _catalog_subtree(live_rows, roots):
                affected.append(dependency)
        return affected

    def _catalog_name_conflict_dependencies(self, aw):
        """Prefer a sibling's canonical create over an alias, regardless of ticket order."""
        dependencies = self.catalog_dependencies(aw['ticket_id'])
        live_names = {}
        for row in self.db.all('SELECT name,aliases_json FROM tags'):
            for value in (row['name'], *json.loads(row['aliases_json'])):
                if isinstance(value, str) and value.strip():
                    live_names.setdefault(value.strip().casefold(), set()).add(row['name'])

        canonical = {out['name'].strip().casefold() for dep in dependencies
                     if isinstance(out := (dep.get('result') or {}).get('cw_output'), Mapping)
                     and out.get('decision') == 'create' and isinstance(out.get('name'), str)}
        created_names = {}
        affected = []
        for dependency in dependencies:
            result = dependency.get('result')
            output = result.get('cw_output') if isinstance(result, Mapping) else None
            if not isinstance(output, Mapping):
                continue
            decision = output.get('decision')
            if decision not in ('create', 'merge', 'rename'):
                continue

            if decision == 'create':
                owner = output.get('name')
                values = [owner, *output.get('aliases', [])]
            elif decision == 'merge':
                target = self.db.one('SELECT tag_name FROM object_nodes WHERE id=?', (output.get('target_id'),))
                if target is None:
                    continue
                owner = target['tag_name']
                values = output.get('aliases', [])
            else:
                target = self.db.one('''SELECT t.name FROM object_nodes n JOIN tags t ON t.name=n.tag_name
                    WHERE n.id=? AND t.kind='object' AND t.status='active' ''', (output.get('object_id'),))
                if target is None:
                    continue
                owner = target['name']
                values = [output.get('new_name'), *output.get('aliases', [])]

            # A local alias cannot reserve another create's canonical name.
            # Re-review its producer, not the sibling which needs that name.
            shadowed = {alias.strip().casefold() for alias in output.get('aliases', ())
                        if isinstance(alias, str) and alias.strip().casefold() in canonical
                        and alias.strip().casefold() != owner.strip().casefold()}
            conflict = bool(shadowed)
            for value in values:
                if not isinstance(value, str) or not value.strip():
                    continue
                normalized = value.strip().casefold()
                live_owners = live_names.get(normalized, set())
                owners = live_owners | created_names.get(normalized, set())
                conflict |= bool(owners) and (decision == 'create' or bool(owners - {owner}))
                if normalized not in shadowed:
                    created_names.setdefault(normalized, set()).add(owner)
            if conflict:
                affected.append(dependency)
        return affected

    def _requeue_catalog_dependencies(self, writer, aw, token, affected, *, conflict_reason=None):
        if not affected:
            return False
        marker = self.db.one('SELECT attempts FROM dual_catalog_rereviews WHERE ticket_id=?',
                             (aw['ticket_id'],))
        attempts = int(marker['attempts']) if marker else 0
        if attempts >= _CATALOG_REREVIEW_LIMIT:
            return False

        from .dual_final_gate import dual_catalog_fingerprint

        live_fingerprint = dual_catalog_fingerprint(self.db)
        dependencies = self.catalog_dependencies(aw['ticket_id'])
        direct_ids = {row['ticket_id'] for row in affected}
        affected_ids = set(direct_ids)
        producer_refs = set()
        for dependency in dependencies:
            if (dependency['state'] != 'PROVISIONAL_SNAPSHOT'
                    or (dependency['message_id'], dependency['path_id']) != (aw['message_id'], aw['path_id'])):
                continue
            request, result = dependency['request'], dependency.get('result')
            output = result.get('cw_output') if isinstance(result, Mapping) else None
            if not isinstance(request, Mapping) or not isinstance(output, Mapping):
                continue
            ticket_id, ref, target = dependency['ticket_id'], request.get('object_ref'), output.get('target_ref')
            if (request.get('operation') != 'create' or not isinstance(ref, str) or not ref.startswith('new:')
                    or output.get('object_ref', ref) != ref):
                continue
            # Only an actual reuse decision consumes a producer, not seeing it in the tool context.
            # The durable order ensures references reach strictly later siblings in this AW group.
            if (ticket_id in direct_ids and output.get('decision') == 'create'
                    and output.get('object_ref') == ref):
                producer_refs.add(ref)
            elif (output.get('decision') == 'reuse_provisional' and isinstance(target, str)
                  and ref != target and target in producer_refs):
                affected_ids.add(ticket_id)
        writer.execute('''INSERT INTO dual_catalog_rereviews(ticket_id,attempts) VALUES (?,1)
                          ON CONFLICT(ticket_id) DO UPDATE SET attempts=attempts+1''', (aw['ticket_id'],))
        for dependency in dependencies:
            if dependency['ticket_id'] not in affected_ids:
                continue
            if conflict_reason is not None and dependency['ticket_id'] in direct_ids:
                continuation = dict(dependency.get('continuation') or {})
                continuation['catalog_conflict_rebase'] = {
                    'reason': conflict_reason,
                    'previous_output': dependency['result']['cw_output'],
                    'sibling_outputs': [
                        {'ticket_id': sibling['ticket_id'], 'cw_output': sibling['result']['cw_output']}
                        for sibling in dependencies
                        if sibling['ticket_id'] not in affected_ids and isinstance(sibling.get('result'), Mapping)
                        and isinstance(sibling['result'].get('cw_output'), Mapping)
                    ],
                }
                writer.execute('UPDATE dual_tickets SET continuation_json=? WHERE ticket_id=?',
                               (_dump(continuation), dependency['ticket_id']))
            writer.execute('''UPDATE dual_tickets SET state='READY',result_json=NULL,route_json=NULL,
                claim_from=NULL,claim_token=NULL WHERE ticket_id=? AND state='PROVISIONAL_SNAPSHOT' ''',
                           (dependency['ticket_id'],))
        # Advance the concurrency guard only. Settled CWs did not read the new
        # catalog; Final Gate validates their original per-ticket read evidence.
        writer.execute('UPDATE dual_tickets SET catalog_fingerprint=? WHERE ticket_id=?',
                       (live_fingerprint, aw['ticket_id']))
        writer.execute('''UPDATE dual_tickets SET catalog_fingerprint=? WHERE ticket_id IN (
                          SELECT cw_ticket_id FROM dual_catalog_dependencies WHERE aw_ticket_id=?)''',
                       (live_fingerprint, aw['ticket_id']))
        return bool(writer.execute('''UPDATE dual_tickets SET state='WAITING_CATALOG',claim_from=NULL,claim_token=NULL
                          WHERE ticket_id=? AND state='RUNNING_FINAL_GATE' AND claim_token=?''',
                                   (aw['ticket_id'], token)).rowcount)

    def requeue_catalog_drift(self, ticket_id, token, *, conn=None):
        """Boundedly requeue affected CW stages after a relevant catalog drift.

        The transition is durable and ticket-preserving: only affected CW roots
        return to Router, while unaffected provisional siblings remain settled.
        """
        with self._write(conn) as writer:
            aw = self.get(ticket_id)
            if (aw is None or aw['worker_role'] != 'AW' or aw['state'] != 'RUNNING_FINAL_GATE'
                    or aw['claim_token'] != token):
                return False
            affected = self._catalog_drift_dependencies(aw)
            return self._requeue_catalog_dependencies(writer, aw, token, affected)

    def requeue_catalog_name_conflict(self, ticket_id, token, *, conn=None):
        """Boundedly rebase CW outputs whose names/aliases have a conflicting owner."""
        with self._write(conn) as writer:
            aw = self.get(ticket_id)
            if (aw is None or aw['worker_role'] != 'AW' or aw['state'] != 'RUNNING_FINAL_GATE'
                    or aw['claim_token'] != token):
                return False
            affected = self._catalog_name_conflict_dependencies(aw)
            return self._requeue_catalog_dependencies(
                writer, aw, token, affected, conflict_reason='created object name or alias conflicts')

    def finish_route(self, ticket_id, token, route, *, conn=None):
        with self._write(conn) as writer:
            current = self.get(ticket_id)
            if current is None or current['state'] != 'RUNNING_CW_ROUTER' or current['claim_token'] != token:
                return False
            validate_cw_route_record(self.db, current, route)
            action, target = route.get('action'), route.get('ticket_id')
            if action not in ('new', 'attach', 'group') or (
                (target is not None) if action == 'new' else not any(
                    candidate['ticket_id'] == target for candidate in self.cw_candidates(ticket_id))
            ):
                raise ValueError('invalid CW research route target')
            return self._finish(writer, ticket_id, token, 'RUNNING_CW_ROUTER', 'ROUTED_CW',
                                field='route_json', value=route)

    def cw_candidates(self, ticket_id, *, exclude=()):
        excluded = set(exclude)
        return [_ticket(row) for row in self.db.all('''SELECT earlier.* FROM dual_tickets earlier
            JOIN dual_tickets current ON current.ticket_id=? AND current.worker_role='CW'
            WHERE earlier.worker_role='CW' AND earlier.state!='FAILED' AND earlier.rowid < current.rowid
            ORDER BY earlier.rowid''', (ticket_id,)) if row['ticket_id'] not in excluded]

    def finish_cw(self, ticket_id, token, provisional, *, conn=None):
        with self._write(conn) as writer:
            if not self._finish(writer, ticket_id, token, 'RUNNING_CW', 'PROVISIONAL_SNAPSHOT',
                                field='result_json', value=provisional):
                return False
            for row in self.db.all('SELECT aw_ticket_id FROM dual_catalog_dependencies WHERE cw_ticket_id=?',
                                   (ticket_id,)):
                self._resume_ready_aw(writer, row['aw_ticket_id'])
            return True

    def fail(self, ticket_id, token, error, *, conn=None):
        """Fail exactly the claimed stage and any AW waiting on that CW result."""
        with self._write(conn) as writer:
            result = {'error': str(error)}
            failed = writer.execute('''UPDATE dual_tickets SET state='FAILED',result_json=?,claim_from=NULL,
                claim_token=NULL,barrier_held=0 WHERE ticket_id=? AND claim_token=?''',
                                    (_dump(result), ticket_id, token)).rowcount
            if failed:
                parents = self.db.all('''SELECT aw.ticket_id FROM dual_catalog_dependencies d
                    JOIN dual_tickets aw ON aw.ticket_id=d.aw_ticket_id
                    WHERE d.cw_ticket_id=? AND aw.state='WAITING_CATALOG' ''', (ticket_id,))
                for parent in parents:
                    aw_id = parent['ticket_id']
                    detail = _dump(dict(result, failed_catalog_ticket_id=ticket_id))
                    writer.execute("UPDATE dual_tickets SET state='FAILED',result_json=?,barrier_held=0 "
                                   "WHERE ticket_id=?",
                                    (detail, aw_id))
                    # Cancel every unsettled dependency, including TAGGER_CW
                    # catalog-first roots (whose parent_ticket_id is NULL).
                    # Clearing active claims makes late model results stale and
                    # prevents recover() from resurrecting orphan siblings.
                    writer.execute('''UPDATE dual_tickets SET state='FAILED',result_json=?,claim_from=NULL,
                        claim_token=NULL WHERE ticket_id IN (
                            SELECT cw_ticket_id FROM dual_catalog_dependencies WHERE aw_ticket_id=?
                        ) AND state NOT IN ('PROVISIONAL_SNAPSHOT','FAILED')''', (detail, aw_id))
            return bool(failed)


def _model_call(slot, call):
    # ModelClient acquires this slot around each transport attempt, not around
    # tool calls/backoff or a whole generator. Never acquire it again here.
    token = model_attempt_slot.set(slot)
    try:
        return call()
    finally:
        model_attempt_slot.reset(token)


def _research_ids(ticket):
    if ticket['worker_role'] != 'CW':
        return frozenset()
    ids = {ticket['ticket_id']}
    route = ticket.get('route')
    if isinstance(route, Mapping) and route.get('action') in ('attach', 'group'):
        ids.update(_texts([route.get('ticket_id')]))
    return frozenset(ids)


@dataclass
class _DualJob:
    ticket: dict
    work: PendingModelWork
    keys: frozenset


class DualReviewQueues:
    """Writer-thread dispatch and PendingModelWork progression for dual tickets.

    ``stage_steps(claim)`` is a coordinator generator yielding model callables.
    It owns role invocation and durable transition, not scheduling. Reuse one
    instance per exclusive Pipeline writer; a single pool sized to the sum of
    queue windows lets model/tool work from different roles overlap. Inject the
    same ``attempt_slot`` into other contributors if they share the model cap.
    """

    _ORDER = (CW_WORKER_QUEUE, CW_ROUTER_QUEUE, AW_QUEUE)

    def __init__(self, store, *, windows=None, attempt_slot=None, model_concurrency=None, trees=None,
                 lock_keys=None, tree_roots=None, fifo=False):
        self.store = store
        chosen = dual_queue_windows() if windows is None else windows
        if set(chosen) != set(self._ORDER):
            raise ValueError('configure a window for each of the three role queues')
        if attempt_slot is not None and model_concurrency is not None:
            raise ValueError('provide a shared attempt slot or a model concurrency, not both')
        self.windows = {queue: positive_int(size) for queue, size in chosen.items()}
        self.attempt_slot = (attempt_slot if attempt_slot is not None else
                             BoundedSemaphore(dual_model_concurrency(model_concurrency)))
        self.trees = (trees if trees is not None else lambda: DirectoryTrees(load_object_index(store.db)))
        self.lock_keys = lock_keys if lock_keys is not None else self._catalog_keys
        self.tree_roots = tree_roots
        self.fifo = fifo
        self.jobs = {queue: [] for queue in self._ORDER}
        self._bypasses = Counter()

    def __len__(self):
        return sum(map(len, self.jobs.values()))

    def waiting(self):
        return [job.work.future for jobs in self.jobs.values() for job in jobs if job.work.future is not None]

    def _catalog_keys(self, ticket, trees):
        # Inferred common roots are rank, not write identity. Explicit root
        # endpoints, normalized names, aliases and fingerprints stay hard locks.
        direct_keys = partial(catalog_lock_keys, trees=trees, include_ancestor_roots=False)
        if ticket['worker_role'] == 'CW':
            return direct_keys(_catalog_write_payload(ticket['request']),
                               request_fingerprint=ticket['request_fingerprint'])
        if ticket['state'] not in ('READY_FOR_FINAL_GATE', 'RUNNING_FINAL_GATE'):
            return frozenset()
        return frozenset().union(*(direct_keys(_catalog_write_payload(row['request']),
                                               request_fingerprint=row['request_fingerprint']) |
                                   direct_keys(_catalog_write_payload(row['result']))
                                   for row in self.store.catalog_dependencies(ticket['ticket_id'])))

    def schedule(self, stage_steps, *, allow_review=True):
        """Claim only eligible work; locks are held until each stage durably settles."""
        if not any(len(jobs) < self.windows[queue] for queue, jobs in self.jobs.items()):
            return 0
        trees = self.trees() if callable(self.trees) else self.trees
        existing = [job for jobs in self.jobs.values() for job in jobs]
        for job in existing:
            # Honor claim-time roots and any newly discovered roots when the
            # current catalog has moved while the stage was in flight.
            job.keys |= frozenset(self.lock_keys(job.ticket, trees))
        locked = set().union(*(job.keys for job in existing))
        occupied = [self._roots(job.ticket, job.keys, trees) for job in existing]
        active_research = set().union(*(_research_ids(job.ticket) for job in existing))
        count = 0
        for queue, jobs in self.jobs.items():
            if not allow_review and queue in (CW_WORKER_QUEUE, AW_QUEUE):
                continue
            if len(jobs) >= self.windows[queue]:
                continue
            claim_options = {'defer_cw_workers': True} if not allow_review and queue == CW_ROUTER_QUEUE else {}
            candidates = [(ticket, frozenset(self.lock_keys(ticket, trees)))
                          for ticket in self.store.ready(queue, **claim_options)]
            while candidates and len(jobs) < self.windows[queue]:
                candidates = [(ticket, keys) for ticket, keys in candidates if not keys & locked]
                if not candidates:
                    break
                selected = candidates[0] if self.fifo else min(
                    candidates, key=lambda item: self._rank(*item, trees, occupied, active_research))
                candidates.remove(selected)
                ticket, keys = selected
                ticket_id = ticket['ticket_id']
                claimed = self.store.claim(ticket_id, queue, **claim_options)
                if claimed is None:
                    continue
                self._bypasses.pop(ticket_id, None)
                for other, other_keys in candidates:
                    if not other_keys & keys and (queue != AW_QUEUE or other['message_id'] != ticket['message_id']):
                        self._bypasses[other['ticket_id']] += 1
                locked.update(keys)
                occupied.append(self._roots(ticket, keys, trees))
                active_research.update(_research_ids(ticket))
                jobs.append(_DualJob(claimed, PendingModelWork(self._run(stage_steps, claimed)), keys))
                count += 1
        return count

    def _roots(self, ticket, keys, trees):
        if self.tree_roots is not None:
            return frozenset(self.tree_roots(ticket, trees))
        return trees.roots_for_nodes(value for kind, value in keys if kind == 'catalog_id')

    def _rank(self, ticket, keys, trees, occupied, active_research):
        if self._bypasses[ticket['ticket_id']] >= MAX_TREE_BYPASSES:
            return (-1, 0, 0)
        own = self._roots(ticket, keys, trees)
        overlap = sum(bool(own & previous) for previous in occupied)
        research_overlap = bool(_research_ids(ticket) & active_research)
        return (research_overlap, 0 if own and not overlap else 1 if not own else 2, overlap)

    def _run(self, stage_steps, claim):
        ticket_id, token = claim['ticket_id'], claim['claim_token']
        try:
            result = yield from stage_steps(claim)
            if self.store.get(ticket_id)['claim_token'] == token:
                raise RuntimeError('dual stage returned without a durable transition')
        except Exception as error:
            detail = f'{type(error).__name__}: {error}'
            final_gate = claim.get('claim_from') == 'READY_FOR_FINAL_GATE'
            error_text = str(error).casefold()
            drifted = final_gate and 'stale catalog' in error_text and self.store.requeue_catalog_drift(
                ticket_id, token)
            name_conflict = (final_gate and 'created object name or alias conflicts' in error_text
                             and self.store.requeue_catalog_name_conflict(ticket_id, token))
            if drifted or name_conflict:
                result = {'status': 'catalog_rereview', 'error': detail}
            else:
                result = {'error': detail}
                self.store.fail(ticket_id, token, detail)
        # A completed stage may intentionally return None.
        return ticket_id, result

    def advance(self, executor):
        progressed, results = False, []
        for jobs in self.jobs.values():
            for job in list(jobs):
                ticket_id = job.ticket['ticket_id']
                current = self.store.get(ticket_id)
                if current['claim_token'] != job.ticket['claim_token']:
                    if job.work.future is not None and not job.work.future.done():
                        continue
                    job.work.steps.close()
                    jobs.remove(job)
                    results.append((ticket_id, current['result']))
                    progressed = True
                    continue
                changed, result = job.work.advance(lambda request: executor.submit(
                    partial(_model_call, self.attempt_slot, request)))
                progressed |= changed
                if result is not None:
                    jobs.remove(job)
                    results.append(result)
        return progressed, results
