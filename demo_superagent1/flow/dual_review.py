"""Coordinator-side worker calls. Only wire validation may request a revision."""
from __future__ import annotations

import sqlite3
from contextlib import closing
from copy import deepcopy
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from ..db import Database
from ..output_repair import apply_repair_response, evidence_repair_context, evidence_repair_paths
from .dual_cw_tools import CWReadTools
from .dual_worker import (DualWorkerContractError, catalog_edge_candidates, validate_aw_output, validate_cw_output,
                          validate_ticket_context)
from .ledger import audit as ledger_audit, record_model


class ResolvedCatalogRequest(DualWorkerContractError):
    """An AW may correct an already-settled request once, without parking."""
    resolved_request = True


def _review_steps(attempt, validate, record, *, repairs, previous=None, record_failure=None, pending=None):
    """One audit chain per claim. Tool, snapshot and transport failures escape."""
    run_ids = [pending['run_id']] if pending else []
    feedback = pending['feedback'] if pending else None
    draft, allowed_paths = pending.get('draft') if pending else None, []
    last_attempt = 1 if pending else repairs
    for index in range(len(run_ids), last_attempt + 1):
        fields = evidence_repair_context(deepcopy(draft), allowed_paths) if allowed_paths else None
        if feedback is not None and not allowed_paths:
            fields = {'repair_kind': 'rewrite', 'revision_instructions':
                      '本轮返回完整判决 JSON，不再使用上一轮补丁或字段白名单。保留已通过的事实与理由。'}
            if previous is not None and isinstance(previous.payload, dict) and 'patches' in previous.payload:
                fields['draft'] = draft
        result = yield from attempt(previous, feedback, fields)
        repair = None if not index else {
            'incremental': True, 'original_model_run_id': run_ids[0],
            'attempt': index, 'validation_feedback': feedback,
        }
        if repair is not None and allowed_paths:
            repair.update(mode='fields', fields=list(allowed_paths))
        run_ids.append(record(result, repair=repair))
        if result.error:
            if index < last_attempt and result.error.startswith('invalid model JSON:'):
                feedback = {'': result.error}
                previous = result
                continue
            raise ValueError(result.error)
        candidate = result.payload
        patch_error = False
        try:
            if allowed_paths and isinstance(candidate, dict) and 'patches' in candidate:
                try:
                    candidate = apply_repair_response(draft, candidate, allowed_paths)
                except ValueError as error:
                    patch_error = True
                    raise DualWorkerContractError({**feedback, '': str(error)}) from error
            return validate(candidate), run_ids
        except DualWorkerContractError as error:
            if isinstance(error, ResolvedCatalogRequest):
                error.repair_available = index < last_attempt
            if record_failure is not None and record_failure(run_ids[-1], candidate, error):
                raise ValueError(f'repeated AW validation failure: {error}') from error
            if index == last_attempt:
                raise
            if isinstance(error, ResolvedCatalogRequest):
                last_attempt = min(last_attempt, index + 1)
            feedback = dict(error.feedback)
            if not patch_error:
                draft = deepcopy(candidate)
                allowed_paths = evidence_repair_paths(feedback)
            previous = result


def aw_review_steps(model, ticket, message, article_context, previous_result, *,
                    record_result, reserve_call, initial_model_run_ids=(), record_failure=None,
                    structural_validate=None, pending=None, collect=None):
    context = validate_ticket_context(ticket)

    def attempt(previous, feedback, fields):
        data = article_context if feedback is None else dict(
            article_context, repair_mode='aw_validation', validation_feedback=feedback, **(fields or {}))
        reserve_call()
        return (yield partial(model.review_aw, context, message, data, previous))

    def validate(payload):
        output = validate_aw_output(payload, context, message=message, article_context=article_context,
                                    collect=collect)
        if structural_validate is not None:
            structural_validate(output)
        return output

    output, ids = yield from _review_steps(attempt, validate, record_result, repairs=2,
                                         previous=previous_result, record_failure=record_failure, pending=pending)
    return output, [*initial_model_run_ids, *ids]


def _call_cw_review(path, model, ticket, request, message, *, previous_result=None,
                    validation_feedback=None, expected_catalog=None):
    """Bind one attempt's projection and tools to a file-backed read transaction."""
    audit_rows = []
    with Database.review_reader(path) as reader:
        tools = CWReadTools(reader, current_ticket_id=ticket['ticket_id'],
                            audit=lambda *row: audit_rows.append(row))
        context = tools.context()
        if expected_catalog is not None and context != expected_catalog:
            raise DualWorkerContractError({
                '/catalog_context': 'CW revision requires the same frozen catalog projection.'})
        typed_ticket = validate_ticket_context(ticket)
        if previous_result is None:
            result = model.review_cw(typed_ticket, request, message, tools)
        else:
            try:
                result = model.review_cw(typed_ticket, request, message, tools,
                                         previous_result=previous_result,
                                         validation_feedback=validation_feedback)
            except TypeError as error:
                # Keep older deterministic fixtures/adapters usable while the
                # live adapter receives the structured feedback contract.
                if 'validation_feedback' not in str(error):
                    raise
                result = model.review_cw(typed_ticket, request, message, tools,
                                         previous_result=previous_result)
        return result, context, audit_rows


def _copy_cw_snapshot(path, destination):
    """Detach one complete read view, releasing the source before any model call."""
    uri = Path(path).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True)) as source, closing(sqlite3.connect(destination)) as target:
        source.backup(target)
        # A WAL backup inherits WAL mode. The private copy has no concurrent writers.
        target.execute('PRAGMA journal_mode=DELETE')


def _bind_request_reference(output: dict, request: dict) -> dict:
    """Keep CW output tied to the AW atomic request reference."""
    expected = request.get('object_ref')
    if output.get('object_ref') is not None and output.get('object_ref') != expected:
        raise DualWorkerContractError({'/object_ref': 'CW object reference must match the source request.'})
    if request.get('operation') == 'create' and output.get('decision') in ('create', 'merge') \
            and output.get('object_ref') != expected:
        raise DualWorkerContractError({'/object_ref': 'Create output must bind the source request reference.'})
    return output


def cw_review_steps(db, model, claim, message):
    """Yield no-argument CW model callables and return a finish_cw envelope.

    Wire validation gets one continuation with explicit feedback. Each model
    call owns a read transaction over the same detached claim snapshot.
    Transport errors are recorded and raised immediately without a retry.
    """
    context = validate_ticket_context(claim)
    if context.worker_role != 'CW':
        raise DualWorkerContractError({'/worker_role': 'CW review requires a CW ticket.'})
    request = claim.get('request')
    if not isinstance(request, dict):
        raise DualWorkerContractError({'/request': 'CW claim requires one atomic catalog request.'})
    catalog_context = None
    edge_candidates = set()

    def attempt(previous, feedback, fields):
        nonlocal catalog_context
        result, catalog_context, audit_rows = yield partial(
            _call_cw_review, snapshot_path, model, claim, request, message,
            previous_result=previous, validation_feedback=feedback, expected_catalog=catalog_context)
        for row in audit_rows:
            ledger_audit(db, *row)
        return result

    def remember_candidates(_run_id, payload, error):
        # A proposed edge with an unbound endpoint is a wire error, not a
        # candidate that a later draft must recreate. Always keep request edges.
        if isinstance(payload, dict) and isinstance(rows := payload.get('edge_decisions'), list):
            payload = dict(payload, edge_decisions=[
                row for i, row in enumerate(rows) if not any(
                    f'/edge_decisions/{i}/{field}' in error.feedback for field in ('child_id', 'parent_id'))])
        edge_candidates.update(catalog_edge_candidates(payload, request, canonical=False))

    def validate(payload):
        edges = {(row['child_id'], row['parent_id']) for row in catalog_context['edges']}
        objects = catalog_context['object_index']
        allowed_object_ids = {row['id'] for row in objects}
        # A compact no-op rejection may omit its empty edge list. Adapt only
        # live input, not persisted envelopes; explicit conflicts still fail.
        if (isinstance(payload, dict) and payload.get('decision') == 'reject'
                and 'used_root_ids' in payload and payload.keys() <= {'decision', 'reason', 'used_root_ids'}):
            payload = dict(payload, edge_decisions=[])
        # A definition-only formal reuse can omit both compact edge fields and
        # its source reference. Bind the trusted create ref only on live input;
        # leave the recorded model draft and the frozen-envelope reader alone.
        source = request.get('object_ref')
        if (isinstance(payload, dict) and payload.get('decision') == 'reuse'
                and payload.keys() <= {'decision', 'object_id', 'reason', 'used_root_ids'}
                and request.get('operation') == 'create' and isinstance(source, str)
                and source.startswith('new:') and source[4:].strip()):
            payload = dict(payload, object_ref=source)
            allowed_object_ids = {row['id'] for row in objects if row['assignable']
                                  and not row['id'].startswith('new:')}
        allowed_root_ids = catalog_context.get('allowed_root_ids')
        if allowed_root_ids is None:
            allowed_root_ids = [row['id'] for row in objects
                                if isinstance(row, dict) and not row.get('parents')]
        output = validate_cw_output(payload, existing_edges=edges, ticket=claim, request=request,
                                     previous_edge_candidates=edge_candidates,
                                     allowed_object_ids=allowed_object_ids,
                                     provisional_creates=catalog_context.get('provisional_creates', ()),
                                     allowed_root_ids=allowed_root_ids, catalog_context=catalog_context)
        _bind_request_reference(output, request)
        return output

    record = partial(record_model, db, f'dual-cw-worker:{context.ticket_id}')
    with TemporaryDirectory(prefix='sa1-cw-review-') as directory:
        snapshot_path = Path(directory) / 'snapshot.sqlite'
        _copy_cw_snapshot(db.path, snapshot_path)
        output, ids = yield from _review_steps(attempt, validate, record, repairs=1,
                                               record_failure=remember_candidates)
        edge_candidates.update(catalog_edge_candidates(output, request, canonical=False))
        return {'cw_output': output, 'model_run_id': ids[-1], 'model_run_ids': ids,
                 'edge_candidates': [{'child_id': child, 'parent_id': parent}
                                     for child, parent in sorted(edge_candidates)],
                 'route_model_run_id': (claim.get('route') or {}).get('model_run_id'),
                 'catalog_snapshot_id': context.catalog_snapshot_id,
                 'catalog_fingerprint': context.catalog_fingerprint, 'catalog_context': catalog_context}
