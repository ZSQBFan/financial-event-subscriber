"""Prepare, validate and commit review work in claim order."""
from __future__ import annotations

import json
from collections import deque
from concurrent.futures import Executor, ThreadPoolExecutor
from dataclasses import dataclass, replace
from functools import partial
from time import monotonic
from uuid import uuid4

from ..config import REPAIR_LIMIT, review_concurrency, review_retries
from ..db import Database, now
from ..model import ModelAdapter, ModelResult
from ..output_repair import (MISSING, apply_repair_response, describe_value, format_error as _format_error,
                             pointer)
from ..tag_history import tag_history
from .group_research import eligible_group_review
from .handoff import refresh_worker_handoff
from .ledger import (_json, _payload_fingerprint, _stored_worker_result, archive_session,
                     record_model, set_stage)
from .model_wait import run_inline
from .review_changes import REVIEW_TOOLS, catalog_lookup, review_changes, review_ticket, unrelated_catalog_additions, web_research
from .review_replacement import RejectionResolutionError, resolve_rejection
from .tickets import list_pending_tickets, load_index, ticket_detail, ticket_review_state
from .worker import (MissingMaterials, WorkerFormatError, WorkerKindConflict, WorkerRewriteRequired,
                     _binary_assessments, _check_worker_output_fields, _merge_materials, _missing_materials,
                     apply_worker_decision, validate_worker_decision)


def _transport_exhausted(result: ModelResult) -> bool:
    return (any(row.get('exhausted') for row in result.requests or [])
            or any(row.get('exhausted') for call in result.tool_calls or [] for row in call.get('requests', [])))


def _uses_new_name_without_merge(decision, proposed_name, new_names):
    if not isinstance(decision, dict):
        return False
    dtype = decision.get('decision')
    if dtype == 'approve':
        return decision.get('tag_name', proposed_name) in new_names
    return (dtype == 'approve_with_changes' and decision.get('change') == 'rename'
            and decision.get('tag_name') in new_names)


def _review_tickets(db, model, tickets, *, prepared, write_guard, incremental=False, new_canonical_names=()):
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
        review_research = web_research(original.tool_calls)

        def apply_candidate(decision, model_result=None):
            if _uses_new_name_without_merge(decision, ticket['proposed_name'], new_canonical_names):
                raise WorkerRewriteRequired('审核期间出现同名标签，请明确核对范围后选择合并、改名或否决。')

            def checked_write():
                try:
                    write_guard(decision)
                except StaleReview as conflict:
                    conflict.candidate = replace(original, payload=decision, error=None, tool_calls=review_research)
                    conflict.candidate_id = rid
                    raise

            resolution = None
            if (model_result is not None and model_result.mode == 'live' and ticket['kind'] == 'object'
                    and isinstance(decision, dict) and decision.get('decision') == 'reject'):
                validate_worker_decision(db, ticket, _binary_assessments(decision), live=True,
                                         evidence=detail['evidence'])
                resolution = yield from resolve_rejection(db, model, ticket, detail['evidence'], index, decision, rid,
                                               guard=checked_write, resume=resume)
            return apply_worker_decision(db, tid, decision, model_result=model_result, write_guard=checked_write,
                                         rejection_resolution=resolution)

        def apply(result):
            if result.error:
                if _format_error(result.error):
                    raise WorkerFormatError(result.error)
                raise ValueError(result.error)
            return (yield from apply_candidate(result.payload, result))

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
                return (yield from apply(result))
            except MissingMaterials as exc:
                if incremental:
                    raise
                base_id = rid
                saved = _stored_worker_result(db, role + ':citation-supplement', original_id=original_id) if resume else None
                if (saved and saved[2].get('base_model_run_id') == base_id and
                        (not saved[1].error or _format_error(saved[1].error))):
                    supplement_id, supplemented, _ = saved
                else:
                    previous_research = [*(original.tool_calls or [])]
                    if result is not original:
                        previous_research.extend(result.tool_calls or [])
                    supplemented = yield partial(model.supplement_review, dict(ticket), detail['evidence'], index,
                                                 result.payload, previous_research, exc.fields)
                    supplement_id = record_model(db, role + ':citation-supplement', supplemented, repair={
                        'original_model_run_id': original_id, 'base_model_run_id': base_id,
                        'missing_fields': exc.fields})
                rid, current = supplement_id, supplemented
                review_research.extend(web_research(supplemented.tool_calls))
                if supplemented.error and not _format_error(supplemented.error):
                    raise ValueError(supplemented.error)
                revised = _merge_materials(result.payload, supplemented.payload or {})
                if missing := _missing_materials(revised.get('external_citations')):
                    rejected = {**revised, 'decision': 'reject',
                                'research_body': revised['research_body'] + '\n\n补充后仍缺少：' + '、'.join(missing),
                                'material_rejection': {'missing_fields': missing, 'original_decision': result.payload['decision']}}
                    return (yield from apply_candidate(rejected, result))
                return (yield from apply_candidate(revised, result))

        try:
            draft = original.payload if isinstance(original.payload, dict) else None
            candidate = original
            patch_error = None
            rewrite_source = None
            for attempt in range(REPAIR_LIMIT + 1):
                try:
                    if patch_error:
                        raise patch_error
                    result_item = yield from apply_or_supplement(candidate)
                    break
                except WorkerFormatError as exc:
                    if incremental:
                        raise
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
                        repaired = yield partial(model.repair_review, dict(ticket), detail['evidence'], index,
                                                 original, feedback,
                                                 draft=rewrite_source if repair_mode == 'rewrite' else draft,
                                                 rewrite=repair_mode == 'rewrite')
                        repair_id = record_model(db, role + ':format-repair', repaired, repair=repair_audit)
                    rid, current = repair_id, repaired
                    write_guard()
                    review_research.extend(web_research(repaired.tool_calls))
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
            resolution_error = isinstance(exc, RejectionResolutionError)
            if incremental and not resolution_error:
                raise InvalidContinuation(str(exc)) from exc
            error = str(exc)
            failure = {'failure_kind': (('transport' if exc.transport else 'rejection_resolution') if resolution_error else
                                         'kind_conflict' if isinstance(exc, WorkerKindConflict) else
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
                if not resolution_error:
                    c.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?',
                              ('worker validation: ' + error, rid))
                c.execute("UPDATE tickets SET status='failed',research_body=?,decision_json=?,last_activity_at=? WHERE id=?",
                          (error, _json(failure), now(), tid))
                for row in evidence_rows:
                    set_stage(db, row['message_id'], 'worker', 'failed', result={'ticket_id': tid}, error=error, commit=False)
            output.append({'ticket_id': tid, 'status': 'failed', 'model_run_id': rid, **failure})
    for mid in sorted(touched_messages):
        refresh_worker_handoff(db, mid)
    return output


class StaleReview(RuntimeError):
    candidate: ModelResult | None = None
    candidate_id: str | None = None


class InvalidContinuation(RuntimeError):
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
class Snapshot:
    detail: dict
    index: list[dict]
    tags: dict[str, dict]
    related_evidence: list[dict]
    version: str
    checkpoint_version: str


@dataclass
class Review:
    snapshot: Snapshot
    history: list
    result: ModelResult
    related_tickets: list
    checkpoint_id: str | None = None
    continuation: ModelResult | None = None
    audit: dict | None = None
    incremental: bool = False
    continuation_repairs: tuple[tuple[ModelResult, dict], ...] = ()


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
    # All canonical names can affect the write, including tags outside this ticket's index.
    tags = {row['name']: {**dict(row), 'aliases': json.loads(row['aliases_json'])}
            for row in db.all('SELECT * FROM tags ORDER BY name')}
    related = [dict(row) for row in rows]
    stable_ticket = {key: value for key, value in detail.items()
                     if key not in {'status', 'research_body', 'decision_json', 'last_activity_at', 'completed_at'}}
    base = {'ticket': stable_ticket, 'index': index, 'tags': tags}
    checkpoint = _payload_fingerprint({**base, 'related_evidence': [
        {key: value for key, value in row.items() if key != 'status'} for row in related]})
    version = _payload_fingerprint({**base, 'ticket': detail, 'related_evidence': related})
    return Snapshot(detail, index, tags, related, version, checkpoint)


def _observations_match(db, tid, history, related_tickets):
    return (all(tag_history(db, tid, names) == result for names, result in history)
            and all(review_ticket(db, other) == result for other, result in related_tickets))


def _check_continuation_fields(draft, reader, snapshot):
    action, reason = draft.get('action', MISSING), draft.get('reason', MISSING)
    decision = draft.get('decision', MISSING)
    valid_action = action in ('keep', 'revise', 'full_review')
    feedback = {}
    if not valid_action:
        feedback['/action'] = f'/action 收到 {describe_value(action)}。请填写 keep、revise 或 full_review。'
    if not isinstance(reason, str) or not reason.strip():
        feedback['/reason'] = f'/reason 收到 {describe_value(reason)}。请填写简短的非空理由。'
    if action == 'revise' and not isinstance(decision, dict):
        feedback['/decision'] = f'/decision 收到 {describe_value(decision)}。选择 revise 时请提交完整 Worker 判决对象。'
        feedback['/action'] = '/action 收到 "revise"。若原判仍有效，可改为 keep；确需完整重审时可改为 full_review。'

    allowed = {'action', 'reason'}
    if action == 'revise' or not valid_action:
        allowed.add('decision')
    extra = draft.keys() - allowed
    for key in sorted(extra):
        path = pointer(key)
        feedback[path] = f'{path} 是多余字段，收到 {describe_value(draft[key])}。请将仍有依据的信息归入合法字段。'

    rewrite = bool(extra)
    if action == 'revise' and isinstance(decision, dict):
        try:
            _check_worker_output_fields(decision, snapshot.detail['kind'])
        except WorkerRewriteRequired as exc:
            feedback.update({f'/decision{path}': f'修订判决内部：{message}' for path, message in exc.feedback.items()})
            rewrite = True
        try:
            validate_worker_decision(reader, snapshot.detail, _binary_assessments(decision), live=True,
                                     evidence=snapshot.detail['evidence'])
        except WorkerKindConflict as exc:
            raise InvalidContinuation(str(exc)) from exc
        except WorkerFormatError as exc:
            feedback.update({f'/decision{path}': f'修订判决内部：{message}' for path, message in exc.feedback.items()})
    if feedback:
        error = WorkerRewriteRequired if rewrite else WorkerFormatError
        raise error('；'.join(feedback.values()), feedback)


def _apply_continuation_patches(draft, response, allowed_paths):
    # A switch from an invalid revise reply may make its null decision obsolete.
    drop_null = draft.get('decision', MISSING) is None and {'/action', '/decision'} <= set(allowed_paths)
    if (drop_null and isinstance(response, dict) and 'patches' not in response
            and response.get('action') in ('keep', 'full_review') and 'decision' not in response):
        draft = {key: value for key, value in draft.items() if key != 'decision'}
    patched = apply_repair_response(draft, response, allowed_paths, result_key='action')
    if drop_null and patched.get('action') in ('keep', 'full_review') and patched.get('decision') is None:
        patched.pop('decision', None)
    return patched


def _continuation_decision(parsed, previous, snapshot, new_canonical_names):
    action = parsed['action']
    if action == 'full_review':
        raise InvalidContinuation('worker requested a full review')
    decision = previous.result.payload if action == 'keep' else parsed['decision']

    if decision.get('decision') in ('approve', 'approve_with_changes'):
        field = 'merge_to_existing' if decision.get('change') == 'merge_to_existing' else 'tag_name'
        name = decision.get(field, snapshot.detail['proposed_name'])
        if not isinstance(name, str):
            raise InvalidContinuation('expected a canonical target name')
        before, after = (view.tags.get(name, {}) for view in (previous.snapshot, snapshot))
        if action == 'keep' and any(before.get(key) != after.get(key) for key in ('kind', 'status')):
            raise InvalidContinuation('canonical target availability changed; an explicit revised decision is required')
    if _uses_new_name_without_merge(decision, snapshot.detail['proposed_name'], new_canonical_names):
        raise InvalidContinuation('new same-name tag requires an explicit merge decision')
    return decision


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

    def _read_review(self, path: str, image: bytes | None, claim: Claim, *, previous=None, fallback=None):
        with Database.review_reader(path, image) as reader:
            return self._prepare(reader, claim, previous, fallback=fallback)

    def _prepare(self, reader: Database, claim: Claim, previous: Review | None = None, *,
                 fallback: Review | None = None) -> Review:
        ticket, tid = claim.ticket, claim.ticket_id
        snapshot = _snapshot(reader, tid)
        detail, index = snapshot.detail, snapshot.index
        history, related_tickets = [], []
        last_failure = json.loads(ticket['decision_json'] or '{}')
        resume = ticket['status'] == 'running' or (ticket['status'] == 'failed' and
                  last_failure.get('failure_kind') == 'transport')
        if resume and previous is None and fallback is None:
            saved = _stored_worker_result(reader, f'worker:{tid}')
            if saved:
                rid, result, metadata = saved
                if (metadata.get('checkpoint_version') == snapshot.checkpoint_version
                        and (not result.error or _format_error(result.error))):
                    observed_history = metadata.get('history_queries', [])
                    observed_tickets = metadata.get('related_ticket_queries', [])
                    if _observations_match(reader, tid, observed_history, observed_tickets):
                        return Review(snapshot, observed_history, result, observed_tickets, checkpoint_id=rid,
                                      audit=metadata.get('continuation'), incremental=metadata.get('incremental', False))
        if ticket.get('group_id') or ticket['status'] == 'running' or previous is not None or fallback is not None:
            ticket = {key: value for key, value in detail.items() if key != 'evidence'}
            ticket['status'] = claim.ticket['status']

        def lookup(names):
            value = tag_history(reader, tid, names)
            # Successful or unsuccessful queries can both affect the judgment.
            if not any(query == names for query, _ in history):
                history.append([names, value])
            return value

        feedback = claim.ticket['research_body'] if claim.ticket['status'] == 'failed' else None

        def full_review(research, audit, continuation=None):
            result = self.model.full_re_review(ticket, detail['evidence'], index, feedback, lookup, research,
                                               audit['new_canonical_names'])
            return Review(snapshot, history, result, related_tickets, continuation=continuation, audit=audit)

        if fallback is not None:
            research = web_research(fallback.result.tool_calls)
            return full_review(research, fallback.audit)
        if previous is None or previous.result.mode != 'live':
            result = self.model.review(dict(ticket), detail['evidence'], index, feedback, lookup)
            return Review(snapshot, history, result, related_tickets)

        research = web_research(previous.result.tool_calls)
        prior_names = (previous.audit or {}).get('new_canonical_names', ())
        new_names = set(prior_names) | (snapshot.tags.keys() - previous.snapshot.tags.keys())
        audit = {'previous_model_run_id': previous.checkpoint_id, 'previous_snapshot_version': previous.snapshot.version,
                 'new_canonical_names': sorted(new_names & snapshot.tags.keys())}
        if (previous.result.error or not isinstance(previous.result.payload, dict)
                or previous.result.payload.get('decision') not in ('approve', 'approve_with_changes', 'reject')):
            audit['fallback_reason'] = 'no usable prior decision'
            return full_review(research, audit)

        changes, related_ids = review_changes(reader, previous.snapshot, snapshot)
        history_changes = []
        for names, before in previous.history:
            after = lookup(names)
            if before != after:
                history_changes.append({'tag_names': names, 'before': before, 'after': after})
        if history_changes:
            changes['tag_history'] = history_changes
        ticket_changes = []
        for other, before in previous.related_tickets:
            after = review_ticket(reader, other)
            related_tickets.append([other, after])
            related_ids.add(other)
            if before != after:
                ticket_changes.append(other)
        if ticket_changes:
            changes['changed_related_ticket_ids'] = ticket_changes
        related_ids.discard(tid)

        def local_tool(name, args):
            if name == 'review_catalog':
                return catalog_lookup(index, args)
            other = args.get('ticket_id')
            if not isinstance(other, str) or other not in related_ids:
                return {'error': 'Choose a ticket_id from related_ticket_ids'}
            value = review_ticket(reader, other)
            if not any(queried == other for queried, _ in related_tickets):
                related_tickets.append([other, value])
            return value

        rounds = ticket.get('prior_rounds', [])
        related_ids.update(row['id'] for row in rounds)
        summary = {key: value for key, value in ticket.items() if key not in {'group', 'prior_rounds'}}
        if rounds:
            summary['prior_rounds'] = [{key: row[key] for key in ('id', 'round', 'proposed_name', 'kind')}
                                       for row in rounds]
        context = {'previous_decision': previous.result.payload, 'previous_research': research, 'changes': changes,
                   'related_ticket_ids': sorted(related_ids), 'validation_feedback': feedback,
                   'new_canonical_names': audit['new_canonical_names']}
        reply = self.model.reconsider_review(summary, detail['evidence'], context, lookup, local_tool, REVIEW_TOOLS)
        audit.update(changes=changes, related_ticket_ids=sorted(related_ids))
        sources = web_research([*research, *(reply.tool_calls or [])])
        repair_context = {**context, 'previous_research': sources}
        draft, repairs, failure = self._repair_continuation(reader, snapshot, summary, repair_context, reply)
        audit['repair_count'] = len(repairs)
        try:
            if failure:
                raise InvalidContinuation(failure)
            candidate = _continuation_decision(draft, previous, snapshot, audit['new_canonical_names'])
        except InvalidContinuation as exc:
            audit['fallback_reason'] = str(exc)
            return replace(full_review(sources, audit, reply), continuation_repairs=repairs)
        audit.update(action=draft['action'], reason=draft['reason'])
        candidate_result = ModelResult(candidate, reply.mode, reply.model, reply.prompt, 0, tool_calls=sources)
        return Review(snapshot, history, candidate_result, related_tickets, continuation=reply, audit=audit,
                      incremental=True, continuation_repairs=repairs)

    def _repair_continuation(self, reader, snapshot, summary, context, original):
        draft = None
        repairs = []
        response = original
        mode = 'regenerate'
        for attempt in range(REPAIR_LIMIT + 1):
            if response.error and not _format_error(response.error):
                return None, tuple(repairs), response.error
            feedback = {}
            try:
                if response.error:
                    raise ValueError(response.error)
                if mode == 'fields':
                    draft = _apply_continuation_patches(draft, response.payload, allowed_paths)
                elif isinstance(response.payload, dict):
                    draft = response.payload
                else:
                    raise ValueError(f'根节点应为 JSON 对象，收到 {describe_value(response.payload)}。请重出完整 JSON 对象。')
            except ValueError as exc:
                feedback[''] = str(exc)

            rewrite = mode == 'rewrite' and bool(feedback)
            if draft is not None:
                try:
                    _check_continuation_fields(draft, reader, snapshot)
                except InvalidContinuation as exc:
                    return None, tuple(repairs), str(exc)
                except WorkerFormatError as exc:
                    feedback.update(exc.feedback)
                    rewrite |= isinstance(exc, WorkerRewriteRequired)
            if not feedback:
                return draft, tuple(repairs), None
            if attempt == REPAIR_LIMIT:
                return None, tuple(repairs), 'continuation repair budget exhausted: ' + '；'.join(feedback.values())
            mode = ('rewrite' if rewrite else 'fields' if draft is not None else 'regenerate')
            allowed_paths = [path for path in feedback if path] if mode == 'fields' else []
            response = self.model.repair_continuation(summary, snapshot.detail['evidence'], context, original, feedback,
                                                      draft=draft, mode=mode)
            repairs.append((response, {'attempt': attempt + 1, 'mode': mode, 'fields': allowed_paths,
                                       'validation_feedback': feedback}))

    def prepare_serial(self, claim: Claim, previous: Review | None = None, *, fallback: Review | None = None) -> Review:
        # File readers have a separate connection even during re-review. For an
        # ephemeral database use a detached image, keeping the writer available.
        path = self.db.path
        image = self.db.conn.serialize() if path == ':memory:' else None
        return self._read_review(path, image, claim, previous=previous, fallback=fallback)

    def commit(self, claim: Claim, review: Review) -> dict:
        return run_inline(self.commit_steps(claim, review))

    def commit_steps(self, claim: Claim, review: Review):
        db, tid = self.db, claim.ticket_id
        conflicts = 0
        reused_addition = False

        def prepare_again(*, previous=None, fallback=None):
            path = db.path
            image = db.conn.serialize() if path == ':memory:' else None
            return partial(self._read_review, path, image, claim, previous=previous, fallback=fallback)

        def check_owner():
            row = db.one('SELECT token FROM review_claims WHERE ticket_id=?', (tid,))
            ticket = db.one('SELECT status FROM tickets WHERE id=?', (tid,))
            if not row or row['token'] != claim.token or ticket['status'] == 'completed':
                raise SupersededReview(tid)

        def guard(decision=None):
            nonlocal reused_addition
            check_owner()
            current = _snapshot(db, tid)
            if not _observations_match(db, tid, review.history, review.related_tickets):
                raise StaleReview(tid)
            if current.version == review.snapshot.version:
                return
            candidate = review.result.payload if decision is None else decision
            if not unrelated_catalog_additions(review.snapshot, current, candidate):
                raise StaleReview(tid)
            if decision is not None:
                reused_addition = True

        def finish(row):
            return {**row, 'conflicts': conflicts, 're_reviews': min(conflicts, self.max_re_reviews),
                    'completion_ms': (monotonic() - claim.started) * 1000,
                    'catalog_addition_reused': reused_addition and 'decision_id' in row}

        while True:
            reused_addition = False
            try:
                check_owner()
                snapshot = review.snapshot
                audit = review.audit
                if review.continuation is not None:
                    continuation_id = record_model(db, f'worker:{tid}:incremental-review', review.continuation,
                                                   repair={**audit, 'snapshot_version': snapshot.version})
                    repair_ids = [record_model(db, f'worker:{tid}:incremental-repair', result, repair={
                        **metadata, 'original_model_run_id': continuation_id, 'snapshot_version': snapshot.version,
                    }) for result, metadata in review.continuation_repairs]
                    audit = {**audit, 'model_run_id': continuation_id, 'repair_model_run_ids': repair_ids}
                rid = review.checkpoint_id or record_model(db, f'worker:{tid}', review.result, repair={
                    'snapshot_version': snapshot.version, 'checkpoint_version': snapshot.checkpoint_version,
                    'history_queries': review.history, 'related_ticket_queries': review.related_tickets,
                    'continuation': audit, 'incremental': review.incremental})
                guard()
                prepared = snapshot.detail, snapshot.index, rid, review.result, bool(review.checkpoint_id)
                try:
                    results = yield from _review_tickets(
                        db, self.model, [claim.ticket], prepared=prepared, write_guard=guard,
                        incremental=review.incremental, new_canonical_names=(audit or {}).get('new_canonical_names', ()))
                    output, = results
                except InvalidContinuation as exc:
                    guard()
                    with db.transaction(immediate=True) as conn:
                        conn.execute('UPDATE model_runs SET error=? WHERE id=?', ('worker validation: ' + str(exc), rid))
                    audit = {**audit, 'fallback_reason': str(exc)}
                    review = yield prepare_again(fallback=replace(review, audit=audit))
                    continue
            except SupersededReview:
                return finish({'ticket_id': tid, 'status': 'superseded'})
            except StaleReview as conflict:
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
                previous = replace(review, result=conflict.candidate or review.result,
                                   checkpoint_id=conflict.candidate_id or rid)
                review = yield prepare_again(previous=previous)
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
