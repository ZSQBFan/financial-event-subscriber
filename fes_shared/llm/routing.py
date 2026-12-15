"""Protocol-independent model route resolution.

The resolver only combines explicit settings and environment values.  Provider
request formatting remains in the transport/client layer so this module can be
used by SA1, Message Tree, and future callers without importing either app.
"""
from __future__ import annotations

from dataclasses import dataclass, fields
from math import isfinite
import os
from typing import Any, Mapping


ROUTE_FIELDS = (
    "model",
    "api",
    "base_url",
    "api_key",
    "reasoning_effort",
    "max_output_tokens",
    "chat_output_token_field",
    "timeout",
    "retry_attempts",
)

DEFAULT_ROUTE_VALUES = {
    "api": "openai-responses",
    "reasoning_effort": "low",
    "retry_attempts": 4,
}

_ENV_NAMES = {
    "model": "MODEL",
    "api": "API",
    "base_url": "BASE_URL",
    "api_key": "API_KEY",
    "reasoning_effort": "REASONING_EFFORT",
    "max_output_tokens": "MAX_OUTPUT_TOKENS",
    "chat_output_token_field": "CHAT_OUTPUT_TOKEN_FIELD",
    "timeout": "TIMEOUT",
    "retry_attempts": "MAX_TRANSPORT_ATTEMPTS",
}


@dataclass(frozen=True)
class RouteSettings:
    """Resolved model settings consumed by a protocol client.

    ``api_key`` deliberately belongs to the resolved route.  A caller can
    therefore resolve concurrent stages independently without sharing mutable
    credential state between requests.
    """

    model: str | None = None
    api: str | None = None
    base_url: str | None = None
    api_key: str = ""
    reasoning_effort: str | None = None
    max_output_tokens: int | None = None
    chat_output_token_field: str | None = None
    timeout: float | None = None
    retry_attempts: int | None = None
    sources: Mapping[str, str] | None = None

    @property
    def key(self) -> str:
        """Short alias for clients that call the credential ``key``."""
        return self.api_key

    def __repr__(self) -> str:
        values = self.as_dict(include_empty=True)
        if values.get("api_key"):
            values["api_key"] = "[REDACTED]"
        return f"RouteSettings({values!r})"

    def as_dict(self, *, include_empty: bool = False) -> dict[str, Any]:
        values = {}
        for item in fields(self):
            if item.name == "sources":
                continue
            value = getattr(self, item.name)
            if value is None or (value == "" and not include_empty):
                continue
            values[item.name] = value
        return values


def max_output_tokens_flag(stage: str | None = None, *, env_prefix: str = "LLM") -> str:
    """Return the CLI option used when a route needs a token-limit hint.

    A dedicated prefix such as ``LLM_MESSAGE_TREE`` already represents one
    route, so its option remains the public generic ``--max-output-tokens``.
    SA1's stage environment uses a stage-qualified option for backwards
    compatibility.
    """

    if stage and env_prefix.upper() == "LLM":
        return f"--{stage.replace('_', '-')}-max-output-tokens"
    return "--max-output-tokens"


def resolve_route(
    stage: str | None = None,
    explicit: Mapping[str, Any] | Any | None = None,
    env: Mapping[str, str] | None = None,
    defaults: Mapping[str, Any] | None = None,
    *,
    stage_overrides: Mapping[str, Any] | Any | None = None,
    env_prefix: str = "LLM",
    global_env_prefix: str = "LLM",
    allow_generic_api_key: bool = True,
) -> RouteSettings:
    """Resolve one route using stage-before-global precedence.

    The order is stage explicit, stage environment, generic explicit, generic
    environment, and defaults.  ``env_prefix='LLM_MESSAGE_TREE'`` gives the
    Message Tree route its own ``LLM_MESSAGE_TREE_*`` environment namespace,
    while still permitting the shared ``LLM_*`` defaults.  Stage-specific SA1
    credentials are never considered for a Message Tree route.
    """

    values = _mapping(explicit)
    stage_values = _mapping(stage_overrides)
    environment = os.environ if env is None else env
    fallback = dict(DEFAULT_ROUTE_VALUES)
    fallback.update(_mapping(defaults))
    sources: dict[str, str] = {}

    dedicated_prefix = env_prefix.rstrip("_")
    global_prefix = global_env_prefix.rstrip("_")
    dedicated_is_stage = bool(stage and dedicated_prefix.upper().endswith(stage.upper()))

    resolved: dict[str, Any] = {}
    for field in ROUTE_FIELDS:
        candidates: list[tuple[Any, str]] = []
        if field in stage_values:
            candidates.append((stage_values[field], "stage-explicit"))

        stage_env_name = _stage_env_name(field, stage, dedicated_prefix, dedicated_is_stage)
        if stage_env_name:
            candidates.append((environment.get(stage_env_name), f"env:{stage_env_name}"))

        if field in values:
            candidates.append((values[field], "explicit"))

        if field == "api_key" and not allow_generic_api_key:
            generic_env_name = None
        else:
            generic_env_name = f"{global_prefix}_{_ENV_NAMES[field]}"
        if generic_env_name:
            candidates.append((environment.get(generic_env_name), f"env:{generic_env_name}"))

        if field in fallback:
            candidates.append((fallback[field], "default"))

        for value, source in candidates:
            if _is_present(field, value):
                resolved[field] = _coerce(field, value)
                sources[field] = source
                break

    # The dedicated route may use a generic model/API default, but it must not
    # inherit a stage credential from another SA1 phase.
    if "api_key" not in resolved:
        resolved["api_key"] = ""
    return RouteSettings(**resolved, sources=sources)


def _stage_env_name(field: str, stage: str | None, prefix: str, dedicated_is_stage: bool) -> str | None:
    if not stage:
        return None
    suffix = _ENV_NAMES[field]
    if dedicated_is_stage:
        return f"{prefix}_{suffix}"
    return f"{prefix}_{stage.upper()}_{suffix}"


def _mapping(value: Mapping[str, Any] | Any | None) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return {key: value[key] for key in ROUTE_FIELDS if key in value}
    return {key: getattr(value, key) for key in ROUTE_FIELDS if hasattr(value, key)}


def _coerce(field: str, value: Any) -> Any:
    if field == "max_output_tokens":
        if isinstance(value, bool) or (not isinstance(value, int) and
                                        not (isinstance(value, str) and value.strip().isdigit())):
            raise ValueError("max_output_tokens must be a positive integer")
        result = int(value)
        if result < 1:
            raise ValueError("max_output_tokens must be a positive integer")
        return result
    if field == "retry_attempts":
        if isinstance(value, bool) or (not isinstance(value, int) and
                                        not (isinstance(value, str) and value.strip().isdigit())):
            raise ValueError("retry_attempts must be a positive integer")
        result = int(value)
        if result < 1:
            raise ValueError("retry_attempts must be a positive integer")
        return result
    if field == "timeout":
        result = float(value)
        if not isfinite(result) or result <= 0:
            raise ValueError("timeout must be a positive number")
        return result
    return value


def _is_present(field: str, value: Any) -> bool:
    # Existing SA1 configuration treats an empty stage key as absent and then
    # falls back to the generic key.  Keep that behavior for every route.
    return value is not None and not (field == "api_key" and value == "")


__all__ = ["DEFAULT_ROUTE_VALUES", "ROUTE_FIELDS", "RouteSettings", "max_output_tokens_flag", "resolve_route"]


def prepare_route(
    settings: Mapping[str, Any],
    *,
    stage: str | None = None,
    base_url: str = "",
    api_key: str = "",
    metadata_lookup=None,
    discovered: dict[tuple[str, str, str], Any] | None = None,
    env_prefix: str = "LLM",
) -> dict[str, Any]:
    """Validate provider fields and fill protocol-specific output settings.

    ``metadata_lookup`` is injected by the caller for Anthropic model limits,
    keeping provider metadata access outside this shared, business-neutral
    module.  ``discovered`` lets concurrent SA1 stages reuse one lookup per
    base URL, model, and credential tuple.
    """

    route = dict(settings)
    api = route.get("api")
    model = route.get("model")
    limit = route.get("max_output_tokens")
    if limit is not None:
        route["max_output_tokens"] = _coerce("max_output_tokens", limit)
        route["max_output_tokens_source"] = "configured"
    elif api == "anthropic-messages":
        if metadata_lookup is None:
            raise ValueError(f"{stage or 'global'} ({model}): missing model metadata lookup; "
                             f"specify {max_output_tokens_flag(stage, env_prefix=env_prefix)} manually")
        key = (base_url, model or "", api_key)
        try:
            if not (base_url.strip() and str(api_key).strip() and str(model or "").strip()):
                raise ValueError("missing model, base URL or API key")
            if discovered is not None and key in discovered:
                detected = discovered[key]
            else:
                detected = metadata_lookup(base_url, model, api_key)
                if discovered is not None:
                    discovered[key] = detected
        except ValueError as exc:
            raise ValueError(f"{stage or 'global'} ({model}): {exc}; specify "
                             f"{max_output_tokens_flag(stage, env_prefix=env_prefix)} manually") from None
        route["max_output_tokens"] = _coerce("max_output_tokens", detected)
        route["max_output_tokens_source"] = "gateway_model_metadata"
    if api == "openai-chat" and route.get("max_output_tokens") is not None:
        field = route.get("chat_output_token_field", "max_completion_tokens")
        if field not in ("max_completion_tokens", "max_tokens"):
            raise ValueError("chat_output_token_field must be one of ('max_completion_tokens', 'max_tokens')")
        route["chat_output_token_field"] = field
    else:
        route.pop("chat_output_token_field", None)
    return route


__all__.append("prepare_route")
