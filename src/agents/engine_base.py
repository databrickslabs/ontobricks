"""
Shared infrastructure for OntoBricks agent engines.

Provides the common ``AgentStep`` dataclass and reusable helpers for LLM
serving-endpoint calls, tool dispatch, response content extraction, and
token usage accumulation.  Each concrete agent engine imports what it needs
and focuses exclusively on its own ``AgentResult``, system prompt, and
``run_agent`` loop.
"""

import json
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from back.core.logging import get_logger
from agents.llm_utils import call_llm_with_retry
from agents.tracing import trace_llm
from shared.llm_fallback import apply_banned_llm_params, post_llm_request
from shared.llm_target import build_llm_request

logger = get_logger(__name__)


# =====================================================
# Shared data class
# =====================================================


@dataclass
class AgentStep:
    """One observable step of the agent's execution."""

    step_type: str  # tool_call | tool_result | output
    content: str
    tool_name: str = ""
    duration_ms: int = 0


# =====================================================
# LLM call helper
# =====================================================


@trace_llm("agent:llm")
def call_serving_endpoint(
    host: str,
    token: str,
    endpoint_name: str,
    messages: List[dict],
    *,
    tools: Optional[List[dict]] = None,
    response_format: Optional[dict] = None,
    max_tokens: int = 2048,
    temperature: float = 0.1,
    timeout: int = 180,
    trace_name: str = "agent:llm",
    endpoint_kind: str = "",
) -> dict:
    """Call a Databricks serving endpoint (OpenAI-compatible chat completions).

    Builds the URL, headers, and payload, then delegates to
    :func:`call_llm_with_retry` for retry/backoff logic.

    ``response_format`` is an opt-in OpenAI/Databricks-style structured-
    output directive (e.g. ``{"type": "json_schema", "json_schema": {...}}``)
    for transport-level schema enforcement — see
    :func:`shared.llm_target.build_llm_request` for the ``tools`` +
    ``response_format`` mutual-exclusion guard. Optional parameters an
    endpoint rejects with a 400 are stripped and the request retried by
    :func:`shared.llm_fallback.post_llm_request`, which caches each ban per
    endpoint so later calls skip the field proactively.

    Args:
        trace_name: Used for MLflow span naming via ``@trace_llm``.
    """
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    url, payload = build_llm_request(
        host,
        endpoint_name,
        endpoint_kind,
        messages,
        max_tokens=max_tokens,
        temperature=temperature,
        tools=tools,
        response_format=response_format,
    )
    apply_banned_llm_params(payload, endpoint_name)

    logger.info(
        "%s: POST %s — %d messages, %d tool defs, response_format=%s, "
        "max_tokens=%d, temperature=%s",
        trace_name,
        endpoint_name,
        len(messages),
        len(tools) if tools else 0,
        bool(payload.get("response_format")),
        max_tokens,
        payload.get("temperature", "<skipped>"),
    )

    resp = post_llm_request(
        lambda target, hdrs, body: call_llm_with_retry(
            target, hdrs, body, timeout=timeout
        ),
        url,
        headers,
        payload,
        endpoint_name=endpoint_name,
        log_context=trace_name,
    )
    return resp.json()


# =====================================================
# Tool dispatch helper
# =====================================================


def dispatch_tool(
    handlers: Dict[str, Callable],
    ctx: Any,
    tool_name: str,
    arguments: dict,
    *,
    trace_name: str = "agent:tool",
) -> str:
    """Dispatch a tool call and return the JSON result string.

    Handles unknown tools and exceptions uniformly across agents.
    """
    handler = handlers.get(tool_name)
    if not handler:
        logger.warning(
            "%s: unknown tool '%s' — available: %s",
            trace_name,
            tool_name,
            list(handlers.keys()),
        )
        return json.dumps({"error": f"Unknown tool: {tool_name}"})
    try:
        t0 = time.time()
        result = handler(ctx, **arguments)
        elapsed = int((time.time() - t0) * 1000)
        logger.info(
            "%s: '%s' completed in %dms, returned %d chars",
            trace_name,
            tool_name,
            elapsed,
            len(result),
        )
        return result
    except Exception as exc:
        logger.exception("%s: '%s' raised exception: %s", trace_name, tool_name, exc)
        return json.dumps({"error": f"Tool execution failed: {exc}"})


# =====================================================
# Response content extraction
# =====================================================


def extract_message_content(llm_response: dict) -> str:
    """Extract text content from an OpenAI-style or predictions-style LLM response."""
    choices = llm_response.get("choices", [])
    if choices:
        content = choices[0].get("message", {}).get("content") or ""
        # Claude endpoints return content as a list of blocks, not a string
        if isinstance(content, list):
            content = "".join(
                b if isinstance(b, str) else b.get("text", "") for b in content
            )
        return content
    preds = llm_response.get("predictions", [])
    if preds:
        return preds[0] if isinstance(preds[0], str) else str(preds[0])
    logger.warning(
        "extract_message_content: no choices or predictions, keys=%s",
        list(llm_response.keys()),
    )
    return ""


UNREADABLE_REPLY = "I couldn't display that answer. Please try again."


def _extract_reply_text(content: object) -> list[str]:
    """Recursively extract user-visible text from model content blocks."""
    if isinstance(content, str):
        return [content] if content.strip() else []
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            parts.extend(_extract_reply_text(item))
        return parts
    if isinstance(content, dict):
        block_type = content.get("type")
        if block_type and block_type not in ("text", "output_text"):
            return []
        for key in ("text", "content", "value"):
            if key in content:
                return _extract_reply_text(content[key])
    return []


def normalize_reply_content(content: object) -> str:
    """Return readable Markdown for a model response content payload.

    Some endpoints (Claude, Responses-style) return ``message.content`` as a
    list of blocks instead of a string; serialising that raw list to the UI
    renders as ``[object Object]``.
    """
    if isinstance(content, str) and content.strip():
        return content
    parts = [part.strip() for part in _extract_reply_text(content) if part.strip()]
    return "\n\n".join(parts) if parts else UNREADABLE_REPLY


# =====================================================
# Token usage accumulation
# =====================================================


def accumulate_usage(total: Dict[str, int], usage_block: dict) -> None:
    """Add prompt/completion token counts from *usage_block* into *total* in-place."""
    total["prompt_tokens"] = total.get("prompt_tokens", 0) + usage_block.get(
        "prompt_tokens", 0
    )
    total["completion_tokens"] = total.get("completion_tokens", 0) + usage_block.get(
        "completion_tokens", 0
    )
