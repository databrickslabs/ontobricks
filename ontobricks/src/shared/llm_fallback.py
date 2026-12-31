"""Fallback for optional LLM request parameters an endpoint rejects.

Endpoints such as Claude 5.x behind the AI Gateway answer a 400 when a request
carries an optional OpenAI-style parameter they do not implement, and name one
parameter per response. Callers drop the rejected field and retry so a single
unsupported option cannot fail the whole call.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import requests

from back.core.logging import get_logger

logger = get_logger(__name__)

# Optional parameters an endpoint may reject with a 400. Each entry lists
# extra phrasings that identify the parameter without naming it: the gateway
# refuses structured output with "Structured output is not supported for this
# model ...", a body that never mentions `response_format`, so matching on the
# parameter name alone misses it.
DROPPABLE_LLM_PARAMS: dict[str, tuple] = {
    "temperature": (),
    "response_format": ("structured output",),
}

# An endpoint that rejects an optional parameter rejects it on every call, so
# the ban is cached per endpoint and later calls omit the field up front
# instead of re-discovering the same 400.
_UNSUPPORTED_PARAMS: dict[str, set] = {}


def _banned_params(endpoint_name: str) -> set:
    return _UNSUPPORTED_PARAMS.setdefault(endpoint_name, set())


def apply_banned_llm_params(payload: dict[str, Any], endpoint_name: str) -> None:
    """Drop in place the optional parameters this endpoint has already rejected."""
    for param in _banned_params(endpoint_name):
        payload.pop(param, None)


def looks_unsupported_param(body_text: str, param: str) -> bool:
    """Report whether a 400 body rejects *param* in particular.

    A body only counts as rejecting a parameter it actually names, either by
    the parameter's own name or by one of its known aliases, so one endpoint
    error never strips more than the field it complains about.
    """
    low = (body_text or "").lower()
    if f"does not support the {param} parameter" in low:
        return True
    if "unsupported" in low and param in low:
        return True
    rejected = "not supported" in low or "unsupported" in low
    aliases = DROPPABLE_LLM_PARAMS.get(param, ())
    return rejected and any(alias in low for alias in aliases)


def _params_rejected_by_400(
    exc: requests.exceptions.HTTPError, payload: dict[str, Any]
) -> list[str]:
    response = exc.response
    if response is None or response.status_code != 400:
        return []
    body_text = response.text or ""
    return [
        param
        for param in DROPPABLE_LLM_PARAMS
        if param in payload and looks_unsupported_param(body_text, param)
    ]


def post_llm_request(
    post: Callable[[str, dict[str, str], dict[str, Any]], requests.Response],
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    *,
    endpoint_name: str,
    log_context: str = "LLM",
) -> requests.Response:
    """POST an LLM request, dropping the optional parameters it rejects.

    ``post`` is the caller's own transport, so each layer keeps its retry and
    logging behaviour. An endpoint names one rejected parameter per 400, so
    this allows one retry per droppable parameter — at most
    ``len(DROPPABLE_LLM_PARAMS) + 1`` attempts — and re-raises as soon as a 400
    names nothing droppable. Every dropped parameter is cached per endpoint.

    Args:
        log_context: Prefix for the retry warning, so the caller's own trace
            or component name stays in the log line.
    """
    apply_banned_llm_params(payload, endpoint_name)
    banned = _banned_params(endpoint_name)

    for _ in range(len(DROPPABLE_LLM_PARAMS)):
        try:
            return post(url, headers, payload)
        except requests.exceptions.HTTPError as exc:
            dropped = _params_rejected_by_400(exc, payload)
            if not dropped:
                raise
            for param in dropped:
                banned.add(param)
                payload.pop(param, None)
            logger.warning(
                "%s: endpoint %s rejected unsupported parameter(s) %s " "— retrying without them",
                log_context,
                endpoint_name,
                dropped,
            )

    return post(url, headers, payload)
