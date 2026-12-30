from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
import json
import os
from pathlib import Path
from typing import Any, Callable

from fes_shared.llm.client import ModelClient
from fes_shared.llm.routing import prepare_route, resolve_route
from fes_shared.llm.providers.anthropic_messages import model_output_limit
from fes_shared.llm.repair import RepairSession
from fes_shared.quotes import find_quote


_ACTIVE_STATUSES = {"pending", "advanced", "delayed", "rescheduled"}
_MATCH_ACTIONS = {"fulfilled", "advanced", "delayed", "unchanged", "cancelled"}
_PROMPT_DIR = Path(__file__).with_name("prompts")


class _MessageTreeAdapter:
    """Small compatibility seam around the shared protocol-neutral client."""

    mode = "live"

    def __init__(self, *, model=None, base_url=None, api=None, reasoning_effort=None,
                 max_output_tokens=None, chat_output_token_field=None, stage_overrides=None,
                 metadata_lookup=None):
        explicit = {key: value for key, value in {
            "model": model, "base_url": base_url, "api": api,
            "reasoning_effort": reasoning_effort, "max_output_tokens": max_output_tokens,
            "chat_output_token_field": chat_output_token_field,
        }.items() if value is not None}
        resolved = resolve_route("message_tree", explicit=explicit,
                                 stage_overrides={**explicit, **(stage_overrides or {})},
                                 env_prefix="LLM_MESSAGE_TREE", global_env_prefix="LLM")
        try:
            self.route = prepare_route(
                resolved.as_dict(include_empty=True), stage="message_tree",
                base_url=resolved.base_url or "", api_key=resolved.api_key,
                metadata_lookup=metadata_lookup or model_output_limit,
                env_prefix="LLM_MESSAGE_TREE")
        except ValueError as exc:
            self.route = resolved.as_dict(include_empty=True)
            self.route["route_error"] = str(exc)

    def request(self, system, context, tools=None, *, stage=None, previous_result=None, attempt_slot=None, **kwargs):
        if self.route.get("route_error"):
            from fes_shared.llm.client import ModelResult
            return ModelResult(None, self.mode, self.route.get("model") or "", "", 0,
                               error=self.route["route_error"])
        return ModelClient(route=self.route, mode=self.mode).request(
            system, context, tools, stage=stage, previous_result=previous_result,
            attempt_slot=attempt_slot, prompt_prefix="Return only JSON. Input data:")


@dataclass
class ProcessingError(Exception):
    """Recoverable analysis failure with an auditable request lineage."""

    error_type: str
    error_text: str
    lineage: list[dict[str, Any]]

    def __str__(self) -> str:
        return self.error_text


class DecisionValidationError(ValueError):
    def __init__(self, issues: list[dict[str, Any]]):
        self.issues = issues
        self.error_text = "\n".join(
            f"{item['path']} [{item['category']}] actual={item['actual']}: {item['instruction']}"
            for item in issues
        )
        super().__init__(self.error_text)


class LLMProcessor:
    """Analyze one raw message using the shared model transport."""

    def __init__(
        self,
        *,
        adapter: Any | None = None,
        model: str | None = None,
        base_url: str | None = None,
        api: str | None = None,
        reasoning_effort: str | None = None,
        max_output_tokens: int | None = None,
        chat_output_token_field: str | None = None,
        stage_overrides: dict[str, Any] | None = None,
        metadata_lookup: Callable | None = None,
        repair_attempts: int = 2,
        trace_sink: Callable[[dict[str, Any]], None] | None = None,
    ):
        if type(repair_attempts) is not int or repair_attempts < 0:
            raise ValueError("repair_attempts must be a nonnegative integer")
        self.adapter = adapter or _MessageTreeAdapter(
            model=model,
            base_url=base_url,
            api=api,
            reasoning_effort=reasoning_effort,
            max_output_tokens=max_output_tokens,
            chat_output_token_field=chat_output_token_field,
            stage_overrides=stage_overrides,
            metadata_lookup=metadata_lookup,
        )
        self.repair_attempts = repair_attempts
        self.trace_sink = trace_sink

    def analyze(self, message, active_subscriptions, now, *, trace_sink=None, attempt_slot=None):
        candidates = self.discover(message, now, trace_sink=trace_sink, attempt_slot=attempt_slot)
        active = self._context(message, active_subscriptions, now)["active_subscriptions"]
        if not active:
            return {"schema_version": 1, "matches": [], "subscriptions": candidates}
        decision, _ = self.match(message, active, now, candidates,
                                 trace_sink=trace_sink, attempt_slot=attempt_slot)
        return decision

    def discover(self, message, now, *, trace_sink=None, attempt_slot=None):
        self._context(message, [], now)
        context = {"message": message, "now": now}

        def validate(draft):
            if not isinstance(draft, dict):
                return validate_decision(draft, message, [], now)
            # Discovery has no matching work. Accept old empty arrays without
            # inserting synthetic fields into the raw draft or repair history.
            issues = validate_decision({**draft, "matches": []}, message, [], now)
            if "matches" in draft and draft["matches"] != []:
                issues.append(_issue("/matches", "unknown_field", draft["matches"],
                                     "Omit matches; discovery only returns subscriptions."))
            return issues

        draft, _ = self._run("discovery", context, validate, trace_sink=trace_sink, attempt_slot=attempt_slot)
        return draft["subscriptions"]

    def match(self, message, active_subscriptions, now, candidates, *, previous_result=None,
              changes=None, trace_sink=None, attempt_slot=None):
        context = self._context(message, active_subscriptions, now)
        numbered = [{**item, "candidate_id": f"D{index}"}
                    for index, item in enumerate(candidates, 1)]
        context["candidates"] = numbered
        previous_decision = None
        previous_response = None
        if previous_result is not None:
            previous_decision = previous_result["decision"]
            previous_response = previous_result["response"]
            context = {"subscription_changes": changes or {"added": [], "updated": [], "removed": []}}
        active = self._context(message, active_subscriptions, now)["active_subscriptions"]

        def validate(draft):
            effective = previous_decision if _retains_previous(draft) else draft
            if _retains_previous(draft) and previous_decision is None:
                return [_issue("/changed", "missing_previous_decision", False,
                               "Return a complete matching decision for the first review.")]
            return _validate_matching(effective, message, active, now, numbered)

        draft, response = self._run("matching", context, validate, previous_result=previous_response,
                                    rewrite_on_error=previous_response is not None,
                                    trace_sink=trace_sink, attempt_slot=attempt_slot)
        decision = deepcopy(previous_decision if _retains_previous(draft) else draft)
        absorbed = {item["candidate_id"] for item in decision["absorbed_candidates"]}
        remaining = [{key: value for key, value in item.items() if key != "candidate_id"}
                     for item in numbered if item["candidate_id"] not in absorbed]
        merged = {"schema_version": 1, "matches": decision["matches"], "subscriptions": remaining}
        return merged, {"response": response, "decision": decision}

    def _run(self, stage, context, validate, *, previous_result=None, trace_sink=None, attempt_slot=None,
             rewrite_on_error=False):
        def send(context, **kwargs):
            if attempt_slot is not None and not isinstance(self.adapter, _MessageTreeAdapter):
                with attempt_slot:
                    return self.adapter.request(_prompt(stage), context, stage=stage, **kwargs)
            if attempt_slot is not None:
                kwargs["attempt_slot"] = attempt_slot
            return self.adapter.request(_prompt(stage), context, stage=stage, **kwargs)

        sink = trace_sink if trace_sink is not None else self.trace_sink
        if sink is not None:
            original_sink = sink
            sink = lambda trace: original_sink({"stage": stage, **trace})
        session = RepairSession(limit=self.repair_attempts, result_key="schema_version")
        current = send(context, **({'previous_result': previous_result}
                                   if previous_result is not None else {}))
        lineage = [self._attempt_record(0, current)]
        step = session.advance(response=current)
        initial_issues = []
        if current.error and _is_json_error(current.error):
            initial_issues = [{"path": "/$", "category": "json_syntax",
                               "actual": _describe(_raw_response(current) or current.error),
                               "instruction": "Return one complete JSON object matching the analysis schema."}]
            lineage[-1]["validation_errors"] = initial_issues
        if step.status == "failed":
            issues = initial_issues
            if not issues and step.failure_kind == "budget" and _is_json_error(current.error or ""):
                issues = [{"path": "/$", "category": "json_syntax",
                           "actual": _describe(_raw_response(current) or current.error),
                           "instruction": "Return one complete JSON object matching the analysis schema."}]
            lineage[-1]["validation_errors"] = issues
            self._emit_trace(lineage, issues, sink=sink)
            error_type = ("DecisionValidationError" if step.failure_kind == "budget" and issues
                          else "ModelRequestError")
            raise self._processing_error(step.error or _format_issues(issues), error_type,
                                         lineage, issues=issues)

        while True:
            if step.status == "validate":
                draft = step.draft
                issues = (validate(draft)
                          if draft is not None else [{
                              "path": "/$", "category": "json_syntax",
                              "actual": _describe(_raw_response(current) or current.error),
                              "instruction": "Return one complete JSON object matching the analysis schema.",
                          }])
                lineage[-1]["validation_errors"] = issues
                if step.previous_error:
                    lineage[-1]["previous_error"] = step.previous_error
                    issues = [*issues, {"path": "/$", "category": "repair_response",
                                        "actual": _describe(_raw_response(current)),
                                        "instruction": step.previous_error}]
                    lineage[-1]["validation_errors"] = issues
                allowed_paths, allowed_remove_paths = _allowed_repair_paths(issues)
                step = session.advance(feedback=issues, allowed_paths=allowed_paths,
                                       allowed_remove_paths=allowed_remove_paths, rewrite=rewrite_on_error)
                if step.status == "complete":
                    self._emit_trace(lineage, sink=sink)
                    return draft, current
                if step.status == "failed":
                    self._emit_trace(lineage, issues, sink=sink)
                    error_type = "DecisionValidationError" if step.failure_kind == "budget" else "ModelRequestError"
                    raise self._processing_error(step.error or _format_issues(issues), error_type,
                                                 lineage, issues=issues)

            request = step.request
            repair_context = {
                "repair_instructions": _prompt("repair"),
                "repair_mode": "field_patch" if request.mode == "fields" else request.mode,
                "validation_errors": _repair_feedback_issues(request.feedback, request.previous_error),
                "allowed_paths": request.allowed_paths,
                "allowed_remove_paths": request.allowed_remove_paths,
                "repair_attempt": request.attempt,
                "repair_limit": self.repair_attempts,
            }
            current = send(repair_context, previous_result=request.previous_result)
            lineage.append(self._attempt_record(request.attempt, current, request.feedback))
            lineage[-1]["mode"] = "field_patch" if request.mode == "fields" else request.mode
            step = session.advance(response=current)
            if step.status == "repair" and step.previous_error:
                lineage[-1]["previous_error"] = step.previous_error
                lineage[-1]["validation_errors"] = [{
                    "path": "/$", "category": "json_syntax",
                    "actual": _describe(_raw_response(current) or step.previous_error),
                    "instruction": "Return one complete JSON object matching the analysis schema.",
                }]
            if step.status == "failed":
                issues = []
                if step.failure_kind == "budget" and _is_json_error(current.error or ""):
                    issues = [{"path": "/$", "category": "json_syntax",
                               "actual": _describe(_raw_response(current) or current.error),
                               "instruction": "Return one complete JSON object matching the analysis schema."}]
                lineage[-1]["validation_errors"] = issues
                self._emit_trace(lineage, issues, sink=sink)
                error_type = "DecisionValidationError" if step.failure_kind == "budget" and issues else "ModelRequestError"
                raise self._processing_error(step.error, error_type, lineage, issues=issues)
            if step.draft is not None:
                lineage[-1]["merged_draft"] = step.draft

    def _emit_trace(self, lineage, issues=None, *, sink=None):
        if sink is not None:
            sink({"attempts": lineage, "final_validation_errors": issues or []})

    @staticmethod
    def _context(message: dict[str, Any], subscriptions: list[dict[str, Any]], now: str) -> dict[str, Any]:
        if not isinstance(message, dict):
            raise TypeError("message must be an object")
        if not isinstance(subscriptions, list):
            raise TypeError("active_subscriptions must be an array")
        if not isinstance(now, str) or not now:
            raise TypeError("now must be a nonempty ISO-8601 string")
        _parse_time(now, "/now", "Provide an ISO-8601 timestamp with an explicit UTC offset.")
        active = []
        for index, subscription in enumerate(subscriptions):
            if not isinstance(subscription, dict):
                raise TypeError(f"/active_subscriptions/{index} must be an object")
            status = subscription.get("status")
            if isinstance(status, str) and status in _ACTIVE_STATUSES:
                active.append(subscription)
        return {"message": message, "active_subscriptions": active, "now": now}

    def _validate_response(self, response: Any, message: dict[str, Any], context: dict[str, Any]):
        if response.error:
            return None, [{
                "path": "/$",
                "category": "json_syntax",
                "actual": _describe(_raw_response(response) or response.error),
                "instruction": "Return one complete JSON object matching the analysis schema.",
            }]
        issues = validate_decision(response.payload, message, context["active_subscriptions"], context["now"])
        return (response.payload if isinstance(response.payload, dict) else None), issues

    @staticmethod
    def _attempt_record(attempt: int, response: Any, errors=None) -> dict[str, Any]:
        return {
            "attempt": attempt,
            "mode": "initial" if attempt == 0 else "full_rewrite",
            "response": _raw_response(response),
            "transport_error": response.error,
            "repair_input_errors": errors or [],
            "validation_errors": [],
            "request_trace": response.requests,
        }

    @staticmethod
    def _processing_error(error_text: str, error_type: str, lineage, *, issues=None) -> ProcessingError:
        error = ProcessingError(error_type, error_text, lineage)
        if issues is not None:
            error.issues = issues
        return error


Processor = LLMProcessor


def _retains_previous(draft):
    return isinstance(draft, dict) and set(draft) == {'changed'} and draft['changed'] is False


def _validate_matching(decision, message, active_subscriptions, now, candidates):
    if not isinstance(decision, dict):
        return [_issue('/$', 'wrong_type', decision, 'Return a JSON object.')]
    issues = []
    _keys(decision, {'schema_version', 'matches', 'absorbed_candidates'}, '', issues)
    issues.extend(validate_decision({
        'schema_version': decision.get('schema_version'),
        'matches': decision.get('matches'), 'subscriptions': [],
    }, message, active_subscriptions, now))
    absorbed = decision.get('absorbed_candidates')
    if not isinstance(absorbed, list):
        issues.append(_issue('/absorbed_candidates', 'wrong_type', absorbed,
                             'Provide an array of candidate/subscription pairs.'))
        return issues
    candidate_ids = {item['candidate_id'] for item in candidates}
    matches = decision.get('matches')
    matched_ids = {
        item['subscription_id'] for item in (matches if isinstance(matches, list) else [])
        if isinstance(item, dict) and isinstance(item.get('subscription_id'), str)
    }
    seen = set()
    for index, item in enumerate(absorbed):
        path = f'/absorbed_candidates/{index}'
        if not isinstance(item, dict):
            issues.append(_issue(path, 'wrong_type', item, 'Provide candidate_id and subscription_id.'))
            continue
        _keys(item, {'candidate_id', 'subscription_id'}, path, issues)
        candidate_id = item.get('candidate_id')
        subscription_id = item.get('subscription_id')
        if not isinstance(candidate_id, str) or candidate_id not in candidate_ids:
            issues.append(_issue(path + '/candidate_id', 'unknown_candidate', candidate_id,
                                 'Use one candidate_id supplied by discovery.'))
        elif candidate_id in seen:
            issues.append(_issue(path + '/candidate_id', 'duplicate_candidate', candidate_id,
                                 'Absorb each candidate at most once.'))
        else:
            seen.add(candidate_id)
        if not isinstance(subscription_id, str) or subscription_id not in matched_ids:
            issues.append(_issue(path + '/subscription_id', 'unmatched_subscription', subscription_id,
                                 'Choose a subscription_id present in this response matches.'))
    return issues


def validate_decision(decision: Any, message: dict[str, Any], active_subscriptions: list[dict[str, Any]], now: str):
    issues: list[dict[str, Any]] = []
    if not isinstance(decision, dict):
        return [_issue("/$", "wrong_type", decision, "Return a JSON object.")]
    _keys(decision, {"schema_version", "matches", "subscriptions"}, "", issues)
    if type(decision.get("schema_version")) is not int or decision.get("schema_version") != 1:
        issues.append(_issue("/schema_version", "schema_version", decision.get("schema_version"),
                             "Set schema_version to integer 1."))
    matches = decision.get("matches")
    subscriptions = decision.get("subscriptions")
    if not isinstance(matches, list):
        issues.append(_issue("/matches", "wrong_type", matches, "Provide an array of match decisions."))
        matches = []
    if not isinstance(subscriptions, list):
        issues.append(_issue("/subscriptions", "wrong_type", subscriptions,
                             "Provide an array of new subscriptions."))
        subscriptions = []
    active_ids = set()
    for item in active_subscriptions:
        status = item.get("status")
        subscription_id = item.get("subscription_id")
        if isinstance(status, str) and status in _ACTIVE_STATUSES and isinstance(subscription_id, str):
            active_ids.add(subscription_id)
    seen = set()
    body = message.get("body", "")
    if not isinstance(body, str):
        issues.append(_issue("/message/body", "wrong_type", body, "Supply the original message body as text."))
        body = ""
    for index, match in enumerate(matches):
        path = f"/matches/{index}"
        if not isinstance(match, dict):
            issues.append(_issue(path, "wrong_type", match, "Provide a match object."))
            continue
        _keys(match, {"subscription_id", "action", "evidence", "scheduled_at", "window_start", "window_end"},
              path, issues, optional={"scheduled_at", "window_start", "window_end"})
        subscription_id = match.get("subscription_id")
        if not isinstance(subscription_id, str) or not subscription_id:
            issues.append(_issue(path + "/subscription_id", "wrong_type", subscription_id,
                                 "Use one active subscription_id supplied in the input."))
        elif subscription_id not in active_ids:
            issues.append(_issue(path + "/subscription_id", "unknown_subscription", subscription_id,
                                 "Choose an active subscription_id from the supplied list or remove this match."))
        elif subscription_id in seen:
            issues.append(_issue(path + "/subscription_id", "duplicate_subscription", subscription_id,
                                 "Keep at most one match per active subscription."))
        if isinstance(subscription_id, str):
            seen.add(subscription_id)
        action = match.get("action")
        if not isinstance(action, str) or action not in _MATCH_ACTIONS:
            issues.append(_issue(path + "/action", "invalid_action", action,
                                 "Use fulfilled, cancelled, advanced, delayed, or unchanged."))
        if "evidence" in match:
            issues.extend(_evidence_issues(match["evidence"], message, path + "/evidence"))
        else:
            issues.append(_issue(path + "/evidence", "missing_field", None,
                                 "Provide a continuous quote from the current message title or body."))
        has_schedule = any(key in match for key in ("scheduled_at", "window_start", "window_end"))
        if has_schedule:
            if action not in ("advanced", "delayed"):
                issues.append(_issue(path + "/scheduled_at", "schedule_not_allowed", None,
                                     "Only advanced or delayed matches carry a new schedule."))
            else:
                _schedule_issues(match, path, issues, required=False, now=now)
    for index, subscription in enumerate(subscriptions):
        path = f"/subscriptions/{index}"
        if not isinstance(subscription, dict):
            issues.append(_issue(path, "wrong_type", subscription, "Provide a new subscription object."))
            continue
        _keys(subscription, {"target_description", "scheduled_at", "window_start", "window_end", "evidence"},
              path, issues, optional={"scheduled_at", "window_start", "window_end"})
        target = subscription.get("target_description")
        if not isinstance(target, str) or not target.strip():
            issues.append(_issue(path + "/target_description", "invalid_target", target,
                                 "Describe the specific future information to retrieve."))
        _schedule_issues(subscription, path, issues, required=True, now=now)
        if "evidence" in subscription:
            issues.extend(_evidence_issues(subscription["evidence"], message, path + "/evidence"))
        else:
            issues.append(_issue(path + "/evidence", "missing_field", None,
                                 "Provide a continuous quote from the current message title or body."))
    return issues


def _schedule_issues(item, path, issues, *, required, now):
    scheduled = item.get("scheduled_at")
    start = item.get("window_start")
    end = item.get("window_end")
    has_point = "scheduled_at" in item
    has_window = "window_start" in item or "window_end" in item
    if not has_point and not has_window:
        if required:
            issues.append(_issue(path + "/scheduled_at", "missing_schedule", None,
                                 "Give a precise time or both window_start and window_end."))
        return
    if has_point and has_window:
        issues.append(_issue(path + "/scheduled_at", "conflicting_schedule", scheduled,
                             "Use scheduled_at or a complete window, never both."))
        return
    if has_point:
        if _timestamp_issue(scheduled, path + "/scheduled_at", issues):
            if _parse_time(scheduled, path, "", raise_error=False) <= _parse_time(now, "/now", "", raise_error=False):
                issues.append(_issue(path + "/scheduled_at", "not_future", scheduled,
                                     "Use a schedule strictly after now."))
        return
    if not ("window_start" in item and "window_end" in item):
        missing = "window_end" if "window_start" in item else "window_start"
        issues.append(_issue(path + "/" + missing, "incomplete_window", None,
                             "Provide both window_start and window_end."))
        return
    valid_start = _timestamp_issue(start, path + "/window_start", issues)
    valid_end = _timestamp_issue(end, path + "/window_end", issues)
    if valid_start and valid_end:
        parsed_start = _parse_time(start, path, "", raise_error=False)
        parsed_end = _parse_time(end, path, "", raise_error=False)
        parsed_now = _parse_time(now, "/now", "", raise_error=False)
        if parsed_start > parsed_end:
            issues.append(_issue(path + "/window_end", "invalid_window", end,
                                 "Set window_end at or after window_start."))
        if parsed_end <= parsed_now:
            issues.append(_issue(path + "/window_end", "not_future", end,
                                 "Use a window whose end is strictly after now."))


def _timestamp_issue(value, path, issues):
    if not isinstance(value, str):
        issues.append(_issue(path, "wrong_type", value, "Use an ISO-8601 timestamp with an explicit UTC offset."))
        return False
    try:
        _parse_time(value, path, "Use an ISO-8601 timestamp with an explicit UTC offset.")
        return True
    except ValueError as exc:
        issues.append(_issue(path, "invalid_timestamp", value, str(exc)))
        return False


def _parse_time(value, path, instruction, raise_error=True):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError
        return parsed
    except (TypeError, ValueError):
        if not raise_error:
            return None
        raise ValueError(f"{path} must be ISO-8601 with an explicit UTC offset. {instruction}") from None


def _evidence_issues(evidence, message: dict[str, Any], path: str):
    if not isinstance(evidence, dict):
        return [_issue(path, "wrong_type", evidence, "Provide quote and optional field in an evidence object.")]
    issues = []
    _keys(evidence, {"quote", "field"}, path, issues, optional={"field"})
    quote = evidence.get("quote")
    field = evidence.get("field")
    if "field" in evidence and field not in ("body", "title"):
        issues.append(_issue(path + "/field", "invalid_field", field,
                             "Set field to body or title, or omit it to search both."))
        sources = {}
    else:
        sources = {key: message.get(key, "") for key in ((field,) if field else ("title", "body"))}
        for key, text in sources.items():
            if not isinstance(text, str):
                issues.append(_issue(path + "/field", "wrong_source_type", text,
                                     f"The selected message.{key} must be text."))
    if not isinstance(quote, str) or not quote.strip():
        issues.append(_issue(path + "/quote", "invalid_quote", quote,
                             "Quote a nonempty continuous excerpt of the original title or body."))
    elif sources and all(isinstance(text, str) for text in sources.values()):
        matched = find_quote(sources, quote)
        if matched is None:
            issues.append(_issue(path + "/quote", "evidence_mismatch", quote,
                                 "Use a continuous original excerpt; preserve wording, numbers and word boundaries."))
        else:
            evidence["quote"] = matched
    return issues


def _keys(value, expected, path, issues, optional=frozenset()):
    for key in sorted(expected - value.keys() - optional, key=str):
        issues.append(_issue(_join(path, key), "missing_field", None, f"Add required field {key}."))
    for key in sorted(value.keys() - expected, key=str):
        issues.append(_issue(_join(path, key), "unknown_field", value[key],
                             "Remove this field because it is outside the frozen decision schema."))


def _issue(path, category, actual, instruction):
    try:
        actual_text = json.dumps(actual, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):
        actual_text = repr(actual)
    return {"path": path or "/", "category": category, "actual": actual_text, "instruction": instruction}


def _join(path, key):
    return f"{path}/{str(key).replace('~', '~0').replace('/', '~1')}"


def _describe(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    except (TypeError, ValueError):
        return repr(value)


def _raw_response(result):
    if result.raw is not None:
        return result.raw
    return result.payload


def _is_json_error(error):
    return error.startswith(("invalid model JSON:", "empty model response"))


def _format_issues(issues):
    return "; ".join(f"{item['path']} [{item['category']}] actual={item['actual']}: {item['instruction']}"
                     for item in issues)


def _repair_feedback_issues(feedback, previous_error=None):
    if isinstance(feedback, list):
        return feedback
    if not isinstance(feedback, dict):
        return []
    issues = []
    for path, detail in feedback.items():
        issues.append({
            "path": path or "/$",
            "category": "json_syntax" if not path else "validation",
            "actual": _describe(detail),
            "instruction": str(detail),
        })
    if previous_error and not any(item["path"] == "/$" for item in issues):
        issues.append({"path": "/$", "category": "json_syntax",
                       "actual": _describe(previous_error), "instruction": str(previous_error)})
    return issues


def _allowed_repair_paths(issues):
    paths = set()
    remove_paths = set()
    for issue in issues:
        path = issue["path"]
        category = issue["category"]
        if path == "/$":
            continue
        if category == "unknown_field":
            remove_paths.add(path)
            continue
        if category in {"unknown_subscription", "duplicate_subscription"} and path.startswith("/matches/"):
            index = path.split("/", 3)[2]
            if index.isdigit():
                remove_paths.add(f"/matches/{index}")
        if category in {"unknown_candidate", "duplicate_candidate", "unmatched_subscription"} and path.startswith("/absorbed_candidates/"):
            index = path.split("/", 3)[2]
            if index.isdigit():
                remove_paths.add(f"/absorbed_candidates/{index}")
        if category == "evidence_mismatch":
            paths.add(path)
        elif category == "conflicting_schedule":
            parent = path.rsplit("/", 1)[0]
            paths.update(f"{parent}/{field}"
                         for field in ("scheduled_at", "window_start", "window_end"))
            remove_paths.update(f"{parent}/{field}"
                                for field in ("scheduled_at", "window_start", "window_end"))
        elif category == "missing_schedule":
            paths.update(f"{path.rsplit('/', 1)[0]}/{field}"
                         for field in ("scheduled_at", "window_start", "window_end"))
        elif category == "incomplete_window":
            parent = path.rsplit("/", 1)[0]
            paths.update((f"{parent}/window_start", f"{parent}/window_end"))
        elif category == "invalid_window":
            parent = path.rsplit("/", 1)[0]
            paths.update((f"{parent}/window_start", f"{parent}/window_end"))
        elif category == "schedule_not_allowed":
            parent = path.rsplit("/", 1)[0]
            remove_paths.update(f"{parent}/{field}"
                                for field in ("scheduled_at", "window_start", "window_end"))
        else:
            paths.add(path)
    return sorted(paths), sorted(remove_paths)


def _prompt(name: str) -> str:
    return (_PROMPT_DIR / f"{name}.md").read_text(encoding="utf-8")
