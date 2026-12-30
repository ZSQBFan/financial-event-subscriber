"""Prepare, validate and commit guarded Worker reviews."""
from __future__ import annotations

import json
from concurrent.futures import Executor, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from functools import partial
from time import monotonic
from uuid import uuid4

from fes_shared.llm.repair import RepairSession

from ..citation_audit import external_citation_errors
from ..config import REPAIR_LIMIT, review_concurrency, review_retries
from ..db import Database, now
from ..model import ModelAdapter, ModelResult
from ..output_repair import (MISSING, apply_repair_response, describe_value, format_error as _format_error,
                             pointer)
from ..tag_history import tag_history
from .handoff import refresh_worker_handoff
from .ledger import (_json, _payload_fingerprint, _stored_worker_result, archive_session,
                     record_model, set_stage)
from .model_wait import run_inline
from .review_changes import (REVIEW_TOOLS, catalog_lookup, creates_object, inspection_targets, review_changes,
                             review_ticket, unrelated_catalog_additions, web_research)
from .review_replacement import RejectionResolutionError, resolve_rejection, validate_resolution
from .review_scope import CATALOG_TOOLS, ScopedReviewIndex, catalog_unchanged, relevant_catalog_ids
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


def _resolution_decision(decision, resolution):
    if not resolution or resolution.get('action') not in ('new', 'existing'):
        return decision
    return {**{key: value for key, value in resolution.items() if key not in ('action', 'reason')},
            'decision': 'approve', 'kind': 'object', 'aliases': [], 'research_body': resolution['reason']}


def _requires_structural_worker_rewrite(decision, evidence, feedback):
    if any('前缀' in msg and '末端' in msg and '同一对象' in msg for msg in feedback.values()):
        return True
    if any({'edge_reviews', 'withdrawn_edges', 'path_adjustments'} & set(path.split('/')) for path in feedback):
        return True
    if any('/placement/new_nodes/' in path or '/placement/reparent/' in path
           or path.endswith(('/change', '/merge_to_existing', '/placement/parent_ids'))
           for path in feedback):
        return True
    rows = decision.get('path_review') if isinstance(decision, dict) else None
    path_feedback = [(path, message) for path, message in feedback.items()
                     if 'path_review' in path.split('/')]
    if path_feedback and any(path == '/path_review' or path.endswith(('/position', '/action', '/object_id'))
                             or any(marker in message for marker in ('未定义字段', '移除冲突字段'))
                             for path, message in path_feedback):
        return True
    if isinstance(rows, list) and path_feedback:
        expected = sum(len(ev.get('candidate', {}).get('path', {}).get('nodes', [])[:-1])
                       for ev in evidence)
        if len(rows) > expected:
            return True
    assessments = decision.get('message_assessments') if isinstance(decision, dict) else None
    if not isinstance(assessments, list):
        return False
    if not any(path.endswith('/message_assessments') for path in feedback):
        return False
    message_ids = {row['message_id'] for row in evidence if isinstance(row.get('message_id'), str)}
    return len(assessments) > len(message_ids)


def _review_tickets(db, model, tickets, *, prepared, write_guard, incremental=False, new_canonical_names=(),
                    owner_guard=None, rejection_resolution=None):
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
        from .edge_review import EdgeHistory, edge_errors
        proposed_edges = EdgeHistory(catalog=getattr(index, 'catalog', ()))
        require_edges = bool((original.params or {}).get('edge_contract'))

        def apply_candidate(decision, model_result=None):
            if _uses_new_name_without_merge(decision, ticket['proposed_name'], new_canonical_names):
                raise WorkerRewriteRequired('审核期间出现同名标签，请明确核对范围后选择合并、改名或否决。')

            guard_candidate = decision
            replacement_research = []
            if model_result is not None:
                model_result = replace(model_result, tool_calls=review_research)

            def checked_write():
                try:
                    write_guard(guard_candidate)
                    if (model_result is not None and model_result.mode == 'live'
                            and isinstance(index, ScopedReviewIndex)):
                        index.validate_new_parent_scope(guard_candidate, ticket['proposed_name'], all_edges=require_edges)
                except StaleReview as conflict:
                    conflict.candidate = replace(
                        original, payload=decision, error=None,
                        tool_calls=web_research([*review_research, *replacement_research]))
                    conflict.candidate_id = rid
                    conflict.rejection_resolution = resolution
                    raise

            resolution = (rejection_resolution if isinstance(decision, dict) and decision.get('decision') == 'reject'
                          else None)
            if (model_result is not None and model_result.mode == 'live' and ticket['kind'] == 'object'
                    and isinstance(decision, dict) and decision.get('decision') == 'reject'):
                validate_worker_decision(db, ticket, _binary_assessments(decision), live=True,
                                         evidence=detail['evidence'], research=review_research)
                if resolution is None:
                    resolution = yield from resolve_rejection(db, model, ticket, detail['evidence'], index, decision, rid,
                                                     guard=checked_write, resume=resume, owner_guard=owner_guard,
                                                     research_trace=replacement_research)
                if resolution.get('action') in ('existing', 'new'):
                    guard_candidate = _resolution_decision(decision, resolution)
                elif 'used_root_ids' in resolution:
                    guard_candidate = {**decision, 'used_root_ids': [
                        *decision.get('used_root_ids', []), *resolution['used_root_ids']]}
                stored = db.one('SELECT response_json FROM model_runs WHERE id=?', (rid,))
                if stored:
                    if owner_guard:
                        owner_guard()
                    document = json.loads(stored['response_json'])
                    document.setdefault('repair', {})['rejection_resolution'] = resolution
                    in_transaction = db.conn.in_transaction
                    db.conn.execute('UPDATE model_runs SET response_json=? WHERE id=?', (_json(document), rid))
                    if not in_transaction:
                        db.conn.commit()
            return apply_worker_decision(db, tid, decision, model_result=model_result, write_guard=checked_write,
                                          rejection_resolution=resolution, replacement_research=replacement_research)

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
                             validate_worker_decision(db, ticket, result.payload, live=True,
                                                      evidence=detail['evidence'], research=review_research)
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
                    supplemented = yield partial(model.supplement_review, dict(ticket), detail['evidence'], index,
                                                  result.payload, list(review_research), exc.fields)
                    if owner_guard:
                        owner_guard()
                    supplement_id = record_model(db, role + ':citation-supplement', supplemented, repair={
                        'original_model_run_id': original_id, 'base_model_run_id': base_id,
                        'missing_fields': exc.fields})
                rid, current = supplement_id, supplemented
                review_research.extend(web_research(supplemented.tool_calls))
                if supplemented.error and not _format_error(supplemented.error):
                    raise ValueError(supplemented.error)
                revised = _merge_materials(result.payload, supplemented.payload or {}, research=review_research)
                if missing := _missing_materials(revised.get('external_citations')):
                    rejected = {**revised, 'decision': 'reject', 'external_citations': [],
                                'research_body': revised['research_body'] + '\n\n补充后仍缺少：' + '、'.join(missing),
                                'material_rejection': {'missing_fields': missing, 'original_decision': result.payload['decision']}}
                    return (yield from apply_candidate(rejected, result))
                if citation_errors := external_citation_errors(revised.get('external_citations'), review_research):
                    raise WorkerFormatError('；'.join(citation_errors.values()), citation_errors)
                # Feedback paths refer to the merged draft, not to the pre-supplement
                # response. Keep raw replies separate in model_runs.
                session.draft = revised
                return (yield from apply_candidate(revised, result))

        try:
            session = RepairSession(limit=REPAIR_LIMIT, result_key='decision')
            step = session.advance(response=original)
            last_issue = None
            while True:
                if step.status == 'failed':
                    if step.failure_kind == 'transport':
                        raise ValueError(step.error)
                    raise last_issue or WorkerFormatError(step.error)
                if step.status == 'validate':
                    try:
                        if step.previous_error:
                            raise WorkerFormatError(step.previous_error, session.feedback)
                        candidate = replace(session.previous_result, payload=step.draft, error=None)
                        if ticket['kind'] == 'object' and isinstance(step.draft, dict):
                            issues = proposed_edges.check(step.draft, ticket['proposed_name'])
                            if require_edges:
                                issues.update(edge_errors(step.draft, require=True))
                                if isinstance(index, ScopedReviewIndex):
                                    try:
                                        index.validate_new_parent_scope(step.draft, ticket['proposed_name'], all_edges=True)
                                    except WorkerFormatError as exc:
                                        issues.update(exc.feedback)
                            if issues:
                                try:
                                    validate_worker_decision(db, ticket, step.draft, live=candidate.mode == 'live',
                                                             evidence=detail['evidence'], research=review_research)
                                except WorkerFormatError as other:
                                    issues.update(other.feedback)
                                raise WorkerRewriteRequired('；'.join(issues.values()), issues)
                        result_item = yield from apply_or_supplement(candidate)
                    except WorkerFormatError as exc:
                        if incremental:
                            raise
                        last_issue = exc
                        db.conn.execute('UPDATE model_runs SET error=COALESCE(error,?) WHERE id=?',
                                        ('worker validation: ' + str(exc), rid))
                        db.conn.commit()
                        structural_rewrite = _requires_structural_worker_rewrite(step.draft, detail['evidence'],
                                                                                 exc.feedback)
                        step = session.advance(feedback=exc.feedback,
                                               rewrite=isinstance(exc, WorkerRewriteRequired) or structural_rewrite)
                    else:
                        session.advance(feedback={})
                        break
                if step.status != 'repair':
                    continue
                request = step.request
                repair_mode = request.mode
                repair_fields = request.allowed_paths if repair_mode == 'fields' else []
                repair_audit = {**request.metadata(), 'original_model_run_id': original_id, 'fields': repair_fields}
                saved = (_stored_worker_result(db, role + ':format-repair', original_id=original_id,
                                               repair_attempt=request.attempt) if resume else None)
                if (saved and saved[2].get('mode') == repair_mode and
                        (not saved[1].error or _format_error(saved[1].error))):
                    repair_id, repaired, _ = saved
                else:
                    previous_result = request.previous_result
                    repair_source = original
                    if rid == supplement_id:
                        # The earlier Worker conversation does not contain the separate
                        # supplement exchange; send the retained trace with the merged draft.
                        previous_result = None
                        repair_source = replace(original, tool_calls=review_research)
                    if isinstance(index, ScopedReviewIndex):
                        index.include_placement(request.draft, ticket['proposed_name'])
                    repaired = yield partial(model.repair_review, dict(ticket), detail['evidence'], index,
                                               repair_source, request.feedback, draft=request.draft,
                                               rewrite=repair_mode == 'rewrite', previous_result=previous_result)
                    if owner_guard:
                        owner_guard()
                    repair_id = record_model(db, role + ':format-repair', repaired, repair=repair_audit)
                rid, current = repair_id, repaired
                write_guard()
                review_research.extend(web_research(repaired.tool_calls))
                step = session.advance(response=repaired)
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
    rejection_resolution: dict | None = None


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
    core_checkpoint_version: str = ''
    inspection_targets: dict = field(default_factory=dict)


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
    rejection_resolution: dict | None = None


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
    fingerprint_detail = {key: value for key, value in detail.items() if key != 'group_id'}
    group = detail.get('group') or {}
    fingerprint_detail.pop('group', None)
    fingerprint_detail.pop('prior_rounds', None)
    if group.get('research_body') or group.get('research_decision_id') or group.get('sources'):
        fingerprint_detail['group'] = {key: group.get(key) for key in
                                       ('research_body', 'research_decision_id', 'sources')}
    if detail.get('prior_rounds'):
        fingerprint_detail['prior_rounds'] = detail['prior_rounds']
    stable_ticket = {key: value for key, value in fingerprint_detail.items()
                     if key not in {'status', 'research_body', 'decision_json', 'last_activity_at', 'completed_at'}}
    base = {'ticket': stable_ticket, 'index': index, 'tags': tags}
    checkpoint = _payload_fingerprint({**base, 'related_evidence': [
        {key: value for key, value in row.items() if key != 'status'} for row in related]})
    version = _payload_fingerprint({**base, 'ticket': fingerprint_detail, 'related_evidence': related})
    core = _payload_fingerprint({'ticket': stable_ticket, 'related_evidence': [
        {key: value for key, value in row.items() if key != 'status'} for row in related]})
    if detail['kind'] == 'object':
        index = ScopedReviewIndex(db, detail, index, tags)
        index.inspection_targets = inspection_targets(db, tid, index.catalog)
    return Snapshot(detail, index, tags, related, version, checkpoint, core,
                    index.inspection_targets if isinstance(index, ScopedReviewIndex) else {})


def _observations_match(db, tid, history, related_tickets):
    return (all(tag_history(db, tid, names) == result for names, result in history)
            and all(review_ticket(db, other) == result for other, result in related_tickets))


def _check_continuation_fields(draft, reader, snapshot, research):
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
                                      evidence=snapshot.detail['evidence'], research=research)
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
        if hasattr(model, 'bind_audit'):
            model.bind_audit(db.path)
        self.max_re_reviews = max_re_reviews

    def commit_dual_review(self, store, ticket_id, token, **kwargs):
        """Commit a typed AW/CW result through the shared review coordinator."""
        from .dual_final_gate import commit_dual_review

        return commit_dual_review(self.db, store, ticket_id, token, **kwargs)

    def candidates(self, retry_failed: bool = False):
        tickets = list_pending_tickets(self.db)
        if retry_failed:
            tickets += [dict(row) for row in self.db.all("SELECT * FROM tickets WHERE status='failed' ORDER BY created_at,id")
                        if ticket_review_state(row, self.db) == 'failed']
        return tickets

    def claim(self, ticket: dict) -> Claim | None:
        from .chains import review_eligible
        db, tid = self.db, ticket['id']
        token = uuid4().hex
        with db.transaction(immediate=True) as conn:
            current = dict(db.one('SELECT * FROM tickets WHERE id=?', (tid,)))
            if current['status'] == 'completed' or (current['status'] == 'failed' and ticket['status'] != 'failed'):
                return None
            if not review_eligible(db, tid):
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
                reads = metadata.get('catalog_reads')
                scoped_resume = (isinstance(index, ScopedReviewIndex) and reads is not None
                                 and metadata.get('core_checkpoint_version') == snapshot.core_checkpoint_version
                                 and index.restore(reads))
                if ((scoped_resume or (reads is None and metadata.get('checkpoint_version') == snapshot.checkpoint_version))
                        and (not result.error or _format_error(result.error))):
                    observed_history = metadata.get('history_queries', [])
                    observed_tickets = metadata.get('related_ticket_queries', [])
                    if _observations_match(reader, tid, observed_history, observed_tickets):
                        restored = Review(snapshot, observed_history, result, observed_tickets, checkpoint_id=rid,
                                          audit=metadata.get('continuation'),
                                          incremental=metadata.get('incremental', False),
                                          rejection_resolution=metadata.get('rejection_resolution'))
                        observed_targets = metadata.get('inspection_targets', {})
                        if creates_object(snapshot, _resolution_decision(result.payload, restored.rejection_resolution)) and any(
                                observed_targets.get(key) != value for key, value in snapshot.inspection_targets.items()):
                            previous = replace(restored, snapshot=replace(snapshot, inspection_targets=observed_targets))
                        else:
                            return restored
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
                                                audit.get('visible_new_canonical_names', audit['new_canonical_names']))
            if research and result.mode == 'live':
                result = replace(result, tool_calls=[*(result.tool_calls or []), *research])
            return Review(snapshot, history, result, related_tickets, continuation=continuation, audit=audit)

        if fallback is not None:
            if isinstance(index, ScopedReviewIndex) and isinstance(fallback.snapshot.index, ScopedReviewIndex):
                index.inherit(fallback.snapshot.index)
            research = web_research(fallback.result.tool_calls)
            return full_review(research, fallback.audit)
        if previous is None or previous.result.mode != 'live':
            result = self.model.review(dict(ticket), detail['evidence'], index, feedback, lookup)
            return Review(snapshot, history, result, related_tickets)

        research = web_research(previous.result.tool_calls)
        effective_previous = replace(previous, result=replace(previous.result, payload=_resolution_decision(
            previous.result.payload, previous.rejection_resolution)))
        if isinstance(index, ScopedReviewIndex) and isinstance(previous.snapshot.index, ScopedReviewIndex):
            index.inherit(previous.snapshot.index)
        prior_names = (previous.audit or {}).get('new_canonical_names', ())
        new_names = set(prior_names) | (snapshot.tags.keys() - previous.snapshot.tags.keys())
        relevant = (relevant_catalog_ids(previous.snapshot, snapshot, effective_previous.result.payload)
                    if isinstance(index, ScopedReviewIndex) else None)
        visible_new_names = new_names
        if relevant is not None:
            visible_names = {row['name'] for row in index.catalog if row['id'] in relevant}
            _, candidate_names = index.candidate_nodes(effective_previous.result.payload, detail['proposed_name'])
            visible_names.update(index.canonical_conflicts(candidate_names))
            visible_new_names = new_names & visible_names
        audit = {'previous_model_run_id': previous.checkpoint_id, 'previous_snapshot_version': previous.snapshot.version,
                 'new_canonical_names': sorted(new_names & snapshot.tags.keys()),
                 'visible_new_canonical_names': sorted(visible_new_names & snapshot.tags.keys())}
        if (previous.result.error or not isinstance(previous.result.payload, dict)
                or previous.result.payload.get('decision') not in ('approve', 'approve_with_changes', 'reject')):
            audit['fallback_reason'] = 'no usable prior decision'
            return full_review(research, audit)

        changes, related_ids = review_changes(reader, previous.snapshot, snapshot, relevant_ids=relevant)
        targets = [value for key, value in snapshot.inspection_targets.items()
                   if previous.snapshot.inspection_targets.get(key) != value]
        if targets and creates_object(previous.snapshot, effective_previous.result.payload):
            changes['inspection_targets'] = targets
            related_ids.update(row['ticket_id'] for row in targets)
            index.read_nodes(row['object']['id'] for row in targets)
        audit['inspection_review_count'] = (previous.audit or {}).get('inspection_review_count', 0) + bool(
            changes.get('inspection_targets'))
        audit['inspection_target_names'] = sorted(set((previous.audit or {}).get('inspection_target_names', [])) |
            {row['object']['name'] for row in changes.get('inspection_targets', [])})
        if isinstance(index, ScopedReviewIndex):
            query_changes = [{'tool': query['name'], 'arguments': query['arguments'],
                              'before': query['result'], 'after': index._lookup(query['name'], query['arguments'])}
                             for query in previous.snapshot.index.queries
                             if query['result'] != index._lookup(query['name'], query['arguments'])]
            if query_changes:
                changes['catalog_queries'] = query_changes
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
            if isinstance(index, ScopedReviewIndex) and name in {row['function']['name'] for row in CATALOG_TOOLS}:
                return index.invoke(name, args)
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
        context = {'previous_decision': effective_previous.result.payload, 'previous_research': research, 'changes': changes,
                   'related_ticket_ids': sorted(related_ids), 'validation_feedback': feedback,
                     'new_canonical_names': audit['visible_new_canonical_names'],
                   **(index.parent_context() if isinstance(index, ScopedReviewIndex) else {})}
        if previous.rejection_resolution is not None:
            context['original_rejection'] = previous.result.payload
        local_tools = ([*CATALOG_TOOLS, *[row for row in REVIEW_TOOLS if row['function']['name'] != 'review_catalog']]
                       if isinstance(index, ScopedReviewIndex) else REVIEW_TOOLS)
        reply = self.model.reconsider_review(summary, detail['evidence'], context, lookup, local_tool, local_tools)
        audit.update(changes=changes, related_ticket_ids=sorted(related_ids))
        sources = web_research([*research, *(reply.tool_calls or [])])
        repair_context = {**context, 'previous_research': sources}
        draft, repairs, failure = self._repair_continuation(reader, snapshot, summary, repair_context, reply)
        sources = repair_context['previous_research']
        audit['repair_count'] = len(repairs)
        resolution = None
        try:
            if failure:
                raise InvalidContinuation(failure)
            candidate = _continuation_decision(draft, effective_previous, snapshot, audit['new_canonical_names'])
            if previous.rejection_resolution is not None:
                if draft['action'] == 'keep':
                    resolution = previous.rejection_resolution
                else:
                    merge = candidate.get('change') == 'merge_to_existing'
                    name = candidate.get('merge_to_existing') if merge else candidate.get('tag_name', detail['proposed_name'])
                    action = ('none' if candidate.get('decision') == 'reject' else
                              'existing' if merge or isinstance(name, str) and name in snapshot.tags else 'new')
                    fields = {'message_assessments', 'used_root_ids'}
                    if action == 'new':
                        fields.update(('one_liner', 'scope_hint', 'placement', 'external_citations'))
                    resolution = {key: value for key, value in candidate.items() if key in fields}
                    resolution.update(action=action, reason=candidate.get('research_body'))
                    if action != 'none':
                        resolution['tag_name'] = name
                catalog = getattr(index, 'catalog', index)
                reserved = {' '.join(value.split()).casefold() for value in [detail['proposed_name'],
                    *(value for tag in snapshot.tags.values() for value in (tag['name'], *tag['aliases']))]}
                errors = validate_resolution(resolution, 'research' if resolution['action'] == 'new' else 'lookup',
                                             {row['message_id']: row['message'] for row in detail['evidence']},
                                             catalog, reserved)
                if errors:
                    raise InvalidContinuation('replacement continuation: ' + '；'.join(errors.values()))
                candidate = previous.result.payload
        except InvalidContinuation as exc:
            audit['fallback_reason'] = str(exc)
            return replace(full_review(sources, audit, reply), continuation_repairs=repairs)
        audit.update(action=draft['action'], reason=draft['reason'])
        candidate_result = ModelResult(candidate, reply.mode, reply.model, reply.prompt, 0, tool_calls=sources)
        return Review(snapshot, history, candidate_result, related_tickets, continuation=reply, audit=audit,
                       incremental=True, continuation_repairs=repairs, rejection_resolution=resolution)

    def _repair_continuation(self, reader, snapshot, summary, context, original):
        context['previous_research'] = web_research([*context.get('previous_research', ()),
                                                     *(original.tool_calls or [])])
        session = RepairSession(limit=REPAIR_LIMIT, result_key='action', sticky_rewrite=False,
                                apply_response=lambda draft, response, paths, **_: (
                                    _apply_continuation_patches(draft, response, paths)))
        repairs = []
        from .edge_review import EdgeHistory, edge_errors
        previous_edges = EdgeHistory(context.get('previous_decision'))
        step = session.advance(response=original)
        while True:
            if step.status == 'failed':
                prefix = 'continuation ' if step.failure_kind == 'budget' else ''
                return None, tuple(repairs), prefix + step.error
            if step.status == 'validate':
                feedback, rewrite = {}, False
                try:
                    if step.draft.get('action') == 'revise' and isinstance(step.draft.get('decision'), dict):
                        change = step.draft['decision']
                        problems = previous_edges.check(change)
                        if (original.params or {}).get('edge_contract'):
                            problems.update(edge_errors(change, require=True))
                        if problems:
                            raise WorkerRewriteRequired('；'.join(problems.values()),
                                {'/decision' + key: value for key, value in problems.items()})
                    _check_continuation_fields(step.draft, reader, snapshot, context['previous_research'])
                except InvalidContinuation as exc:
                    return None, tuple(repairs), str(exc)
                except WorkerFormatError as exc:
                    feedback = exc.feedback
                    structural_rewrite = _requires_structural_worker_rewrite(
                        step.draft.get('decision'), snapshot.detail['evidence'], feedback)
                    rewrite = isinstance(exc, WorkerRewriteRequired) or structural_rewrite
                step = session.advance(feedback=feedback, rewrite=rewrite)
                if step.status == 'complete':
                    return step.draft, tuple(repairs), None
            if step.status != 'repair':
                continue
            request = step.request
            response = self.model.repair_continuation(summary, snapshot.detail['evidence'], context, original,
                                                      request.feedback, draft=request.draft, mode=request.mode,
                                                      previous_result=request.previous_result)
            repairs.append((response, request.metadata()))
            context['previous_research'] = web_research([*context['previous_research'], *(response.tool_calls or [])])
            step = session.advance(response=response)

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
        reused_change = False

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
            nonlocal reused_addition, reused_change
            check_owner()
            current = _snapshot(db, tid)
            candidate = (_resolution_decision(review.result.payload, review.rejection_resolution)
                         if decision is None else decision)
            if isinstance(review.snapshot.index, ScopedReviewIndex):
                review.snapshot.index.observe_candidate(candidate, review.snapshot.detail['proposed_name'])

            def persist_reads():
                if not isinstance(review.snapshot.index, ScopedReviewIndex):
                    return
                stored = db.one('SELECT response_json FROM model_runs WHERE id=?', (rid,))
                if stored:
                    document = json.loads(stored['response_json'])
                    document.setdefault('repair', {})['catalog_reads'] = review.snapshot.index.metadata()
                    in_transaction = db.conn.in_transaction
                    db.conn.execute('UPDATE model_runs SET response_json=? WHERE id=?', (_json(document), rid))
                    if not in_transaction:
                        db.conn.commit()
            if not _observations_match(db, tid, review.history, review.related_tickets):
                raise StaleReview(tid)
            if creates_object(review.snapshot, candidate) and any(
                    review.snapshot.inspection_targets.get(key) != value
                    for key, value in current.inspection_targets.items()):
                raise StaleReview(tid)
            if current.version == review.snapshot.version:
                persist_reads()
                return
            unchanged = (catalog_unchanged(review.snapshot, current, candidate)
                         if isinstance(review.snapshot.index, ScopedReviewIndex)
                         else unrelated_catalog_additions(review.snapshot, current, candidate))
            if not unchanged:
                raise StaleReview(tid)
            persist_reads()
            if decision is not None:
                reused_change = True
                old_tags, new_tags = review.snapshot.tags, current.tags
                old_rows = {row['id']: row for row in review.snapshot.index.catalog} if isinstance(
                    review.snapshot.index, ScopedReviewIndex) else None
                new_rows = {row['id']: row for row in current.index.catalog} if old_rows is not None else None
                reused_addition = (all(new_tags.get(name) == value for name, value in old_tags.items())
                                   and (old_rows is None or (
                                       old_rows.keys() < new_rows.keys() and all(
                                           all(new_rows[identity].get(key) == value for key, value in row.items()
                                               if key != 'has_children') for identity, row in old_rows.items()))))

        def finish(row):
            audit = review.audit or {}
            return {**row, 'conflicts': conflicts, 're_reviews': min(conflicts, self.max_re_reviews),
                    'inspection_review_count': audit.get('inspection_review_count', 0),
                    'inspection_reuse_count': int(bool(row.get('decision_id')) and row.get('action') in ('merge', 'attach')
                        and row.get('tag_name') in audit.get('inspection_target_names', [])),
                    'completion_ms': (monotonic() - claim.started) * 1000,
                    'catalog_change_reused': reused_change and 'decision_id' in row,
                    'catalog_addition_reused': reused_addition and 'decision_id' in row}

        while True:
            reused_addition = False
            reused_change = False
            try:
                check_owner()
                snapshot = review.snapshot
                if isinstance(snapshot.index, ScopedReviewIndex):
                    snapshot.index.observe_candidate(review.result.payload, snapshot.detail['proposed_name'])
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
                    'core_checkpoint_version': snapshot.core_checkpoint_version,
                    'catalog_reads': snapshot.index.metadata() if isinstance(snapshot.index, ScopedReviewIndex) else None,
                    'inspection_targets': snapshot.inspection_targets,
                    'rejection_resolution': review.rejection_resolution,
                    'history_queries': review.history, 'related_ticket_queries': review.related_tickets,
                    'continuation': audit, 'incremental': review.incremental})
                guard()
                prepared = snapshot.detail, snapshot.index, rid, review.result, bool(review.checkpoint_id)
                try:
                    results = yield from _review_tickets(
                        db, self.model, [claim.ticket], prepared=prepared, write_guard=guard,
                         incremental=review.incremental, new_canonical_names=(audit or {}).get('new_canonical_names', ()),
                         owner_guard=check_owner, rejection_resolution=review.rejection_resolution)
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
                                    checkpoint_id=conflict.candidate_id or rid,
                                    rejection_resolution=conflict.rejection_resolution or review.rejection_resolution)
                review = yield prepare_again(previous=previous)
            else:
                with db.transaction(immediate=True) as conn:
                    conn.execute('DELETE FROM review_claims WHERE ticket_id=? AND token=?', (tid, claim.token))
                return finish(output)


def review_batch(db: Database, model: ModelAdapter, retry_failed: bool = False, *,
                 concurrency: int | None = None, max_re_reviews: int | None = None,
                 review_order: str = 'ready') -> list[dict]:
    from concurrent.futures import FIRST_COMPLETED, wait
    from threading import BoundedSemaphore
    from ..config import window_multiplier
    from ..model import model_attempt_slot
    from ..objects import load_object_index
    from .group_research import inspection_links, review_identities
    from .review_dispatch import ReviewQueue, select_review
    from .review_trees import DirectoryTrees, ticket_roots_many

    concurrency = review_concurrency(concurrency)
    if concurrency < 1:
        raise ValueError('review concurrency must be positive')
    if review_order not in ('ready', 'fifo'):
        raise ValueError('review order must be ready or fifo')
    max_re_reviews = review_retries(max_re_reviews)
    coordinator = ReviewCoordinator(db, model, max_re_reviews=max_re_reviews)
    tickets = coordinator.candidates(retry_failed)
    if concurrency == 1:
        output = []
        while tickets:
            for ticket in tickets:
                if (claim := coordinator.claim(ticket)) is not None:
                    tickets.remove(ticket)
                    output.append(coordinator.commit(claim, coordinator.prepare_serial(claim)))
                    break
            else:
                break
        return output
    if db.path != ':memory:':
        db.conn.execute('PRAGMA journal_mode=WAL').fetchone()
    order = {ticket['id']: number for number, ticket in enumerate(tickets)}
    output, bypasses = [], {}
    window = concurrency * window_multiplier()
    queue = ReviewQueue(coordinator, fifo=review_order == 'fifo')
    with ThreadPoolExecutor(max_workers=window, initializer=model_attempt_slot.set,
                            initargs=(BoundedSemaphore(concurrency),)) as executor:
        while tickets or queue:
            progressed, finished = queue.advance(executor)
            output.extend(finished)
            if len(queue) < window and tickets:
                active = [job.claim.ticket for job in queue.jobs]
                identities = review_identities(db, [*tickets, *active])
                links = (inspection_links(db, [ticket['id'] for ticket in [*tickets, *active]])
                         if review_order != 'fifo' else {})
                trees = DirectoryTrees(load_object_index(db)) if review_order != 'fifo' else None
                roots = ticket_roots_many(db, [*tickets, *active], trees) if trees is not None else {}
                while tickets and len(queue) < window:
                    ticket = select_review(db, tickets, active, trees=trees, roots=roots,
                                           identities=identities, bypasses=bypasses, fifo=review_order == 'fifo',
                                           links=links)
                    if ticket is None:
                        break
                    tickets.remove(ticket)
                    if (claim := coordinator.claim(ticket)) is not None:
                        queue.add(claim, coordinator.submit(executor, claim))
                        active.append(claim.ticket)
                        progressed = True
            if not progressed:
                waiting = queue.waiting()
                if waiting:
                    wait(waiting, return_when=FIRST_COMPLETED)
                else:
                    break
    # Preserve the public batch result order even when commits are ready-first.
    return sorted(output, key=lambda result: order[result['ticket_id']])
