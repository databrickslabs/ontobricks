"""Contract tests for ``POST /ontology/assistant/chat/stream`` (Server-Sent Events).

The agent runs in a worker thread and reports each step through ``on_event``;
the endpoint must forward those steps live, keep the connection alive during a
long model call, and finish with the same payload as the blocking endpoint.
"""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from api.routers.internal import ontology
from back.core.errors import ValidationError


def _domain():
    domain = MagicMock()
    domain.ontology = {}
    domain.get_classes.return_value = []
    domain.get_properties.return_value = []
    return domain


def _request(message: str = "Review my ontology"):
    request = MagicMock()
    request.json = AsyncMock(return_value={"message": message, "history": []})
    return request


async def _collect_frames(response) -> list[str]:
    chunks: list[str] = []
    async for chunk in response.body_iterator:
        chunks.append(chunk if isinstance(chunk, str) else chunk.decode("utf-8"))
    return chunks


def _data_events(chunks: list[str]) -> list[dict]:
    events = []
    for chunk in chunks:
        for part in chunk.split("\n\n"):
            part = part.strip()
            if part.startswith("data:"):
                events.append(json.loads(part[5:].strip()))
    return events


def _slow_agent(*, on_event=None, **_kwargs):
    """Fake agent: one model call (slow enough to need a keep-alive), then one tool."""
    from agents.engine_base import AgentStep

    on_event(AgentStep(
        step_type="model_request",
        content=json.dumps({"iteration": 1, "messages": 2, "tools": 5}),
    ))
    time.sleep(0.08)
    on_event(AgentStep(
        step_type="model_response",
        content=json.dumps({"iteration": 1, "finish_reason": "tool_calls", "tool_calls": 1,
                            "has_text": False, "usage": {"prompt_tokens": 9, "completion_tokens": 4}}),
        duration_ms=80,
    ))
    on_event(AgentStep(step_type="tool_call", tool_name="get_ontology_classes", content="{}"))
    on_event(AgentStep(
        step_type="tool_result", tool_name="get_ontology_classes", content="[]", duration_ms=2,
    ))
    return SimpleNamespace(
        success=True,
        reply="The model has no classes.",
        ontology_changed=False,
        options=None,
        steps=[],
        error="",
        classes=[],
        properties=[],
    )


@pytest.mark.asyncio
async def test_stream_forwards_steps_then_done_payload(monkeypatch):
    monkeypatch.setattr(ontology, "_ASSISTANT_KEEPALIVE_S", 0.02)
    with patch.object(ontology, "get_domain", return_value=_domain()), patch.object(
        ontology,
        "require_domain_llm",
        return_value=("https://h", "t", "main.ai.saved", "ai_gateway"),
    ), patch("agents.agent_ontology_assistant.run_agent", side_effect=_slow_agent) as run:
        response = await ontology.ontology_assistant_chat_stream(
            _request(), MagicMock(), MagicMock()
        )
        chunks = await _collect_frames(response)

    events = _data_events(chunks)
    assert [e["type"] for e in events] == ["step", "step", "step", "step", "done"]
    assert [e["step_type"] for e in events[:4]] == [
        "model_request", "model_response", "tool_call", "tool_result",
    ]
    assert events[1]["duration_ms"] == 80
    assert events[3]["tool_name"] == "get_ontology_classes"
    done = events[-1]
    assert done["success"] is True
    assert done["reply"] == "The model has no classes."
    assert done["ontology_changed"] is False
    assert done["steps"] == []
    assert run.call_args.kwargs["endpoint_kind"] == "ai_gateway"
    assert callable(run.call_args.kwargs["on_event"])


@pytest.mark.asyncio
async def test_stream_sends_keep_alive_during_long_model_call(monkeypatch):
    monkeypatch.setattr(ontology, "_ASSISTANT_KEEPALIVE_S", 0.02)
    with patch.object(ontology, "get_domain", return_value=_domain()), patch.object(
        ontology,
        "require_domain_llm",
        return_value=("https://h", "t", "main.ai.saved", "ai_gateway"),
    ), patch("agents.agent_ontology_assistant.run_agent", side_effect=_slow_agent):
        response = await ontology.ontology_assistant_chat_stream(
            _request(), MagicMock(), MagicMock()
        )
        chunks = await _collect_frames(response)

    assert any(chunk.startswith(": keep-alive") for chunk in chunks)


@pytest.mark.asyncio
async def test_stream_reports_failed_turn_as_error_event():
    def _failing_agent(**_kwargs):
        return SimpleNamespace(success=False, error="LLM endpoint unreachable", reply="")

    with patch.object(ontology, "get_domain", return_value=_domain()), patch.object(
        ontology,
        "require_domain_llm",
        return_value=("https://h", "t", "main.ai.saved", "ai_gateway"),
    ), patch("agents.agent_ontology_assistant.run_agent", side_effect=_failing_agent):
        response = await ontology.ontology_assistant_chat_stream(
            _request(), MagicMock(), MagicMock()
        )
        events = _data_events(await _collect_frames(response))

    assert events == [{"type": "error", "message": "LLM endpoint unreachable"}]


@pytest.mark.asyncio
async def test_stream_rejects_empty_message_before_streaming():
    request = MagicMock()
    request.json = AsyncMock(return_value={"message": "   "})
    with patch.object(ontology, "get_domain", return_value=_domain()):
        with pytest.raises(ValidationError):
            await ontology.ontology_assistant_chat_stream(request, MagicMock(), MagicMock())


def test_stream_route_is_registered_next_to_blocking_chat():
    paths = {route.path for route in ontology.router.routes if "POST" in getattr(route, "methods", set())}
    assert "/ontology/assistant/chat" in paths
    assert "/ontology/assistant/chat/stream" in paths
