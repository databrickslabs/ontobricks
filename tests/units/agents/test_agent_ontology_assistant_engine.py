"""Unit tests for ``agents.agent_ontology_assistant.engine`` and ``tools``.

Verifies that SYSTEM_PROMPT is assembled correctly at import time and that
the mutation/read tools remain registered after the pitfalls tool was removed.
"""

from __future__ import annotations


def test_system_prompt_contains_core_sections():
    """SYSTEM_PROMPT must still contain the standard agent sections."""
    from agents.agent_ontology_assistant.engine import SYSTEM_PROMPT

    for section in ("TOOLS", "WORKFLOW", "RULES", "FORMATTING"):
        assert section in SYSTEM_PROMPT, f"SYSTEM_PROMPT is missing section: {section}"


def test_system_prompt_does_not_reference_check_pitfalls():
    from agents.agent_ontology_assistant.engine import SYSTEM_PROMPT

    assert "check_pitfalls" not in SYSTEM_PROMPT


def test_check_pitfalls_tool_is_not_registered():
    from agents.agent_ontology_assistant.tools import TOOL_DEFINITIONS, TOOL_HANDLERS

    names = [td["function"]["name"] for td in TOOL_DEFINITIONS]
    assert "check_pitfalls" not in names
    assert "check_pitfalls" not in TOOL_HANDLERS


def test_run_agent_forwards_domain_endpoint_kind(monkeypatch):
    """The assistant must invoke the exact LLM target selected by the domain."""
    import agents.agent_ontology_assistant.engine as engine_mod

    calls = []

    def _call_llm(*args, **kwargs):
        calls.append(kwargs)
        return {
            "choices": [{"message": {"content": "Done"}}],
            "usage": {},
        }

    monkeypatch.setattr(engine_mod, "call_serving_endpoint", _call_llm)

    result = engine_mod.run_agent(
        host="https://workspace",
        token="token",
        endpoint_name="main.ai.custom",
        endpoint_kind="ai_gateway",
        classes=[],
        properties=[],
        base_uri="https://example.com/",
        user_message="List the ontology",
    )

    assert result.success is True
    assert calls[0]["endpoint_kind"] == "ai_gateway"


def test_system_prompt_requires_explaining_findings_before_options():
    from agents.agent_ontology_assistant.engine import SYSTEM_PROMPT

    assert "REASONING — MANDATORY IN EVERY REPLY" in SYSTEM_PROMPT
    for step in ("What I checked", "What I found", "Why it matters", "The question or the options"):
        assert step in SYSTEM_PROMPT


def test_reply_falls_back_to_reasoning_written_next_to_tool_calls(monkeypatch):
    import json
    import agents.agent_ontology_assistant.engine as engine_mod

    responses = iter([
        {"choices": [{"message": {
            "role": "assistant",
            "content": "I checked the other contexts: Organization exists in CRM v2.",
            "tool_calls": [{"id": "c1", "function": {
                "name": "find_entity_matches", "arguments": json.dumps({"name": "Organization"}),
            }}],
        }}], "usage": {}},
        {"choices": [{"message": {"role": "assistant", "content": ""}}], "usage": {}},
    ])
    monkeypatch.setattr(engine_mod, "call_serving_endpoint", lambda *a, **kw: next(responses))

    result = engine_mod.run_agent(
        host="https://workspace", token="token", endpoint_name="ep",
        classes=[], properties=[], base_uri="https://example.com/",
        user_message="Create Organization",
        entity_match_finder=lambda n: [{"domain": "CRM", "version": "2", "name": "Organization"}],
    )
    assert result.success is True
    assert "Organization exists in CRM v2" in result.reply
    assert result.reply.strip() != ""


def test_run_agent_handles_list_content_blocks(monkeypatch):
    """Models like Claude Sonnet 5 return message.content as a list of blocks."""
    import json
    import agents.agent_ontology_assistant.engine as engine_mod

    responses = iter([
        {"choices": [{"message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "Checking other contexts."}],
            "tool_calls": [{"id": "c1", "function": {
                "name": "find_entity_matches", "arguments": json.dumps({"name": "Organization"}),
            }}],
        }}], "usage": {}},
        {"choices": [{"message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "Found Organization in CRM v2."}],
        }}], "usage": {}},
    ])
    monkeypatch.setattr(engine_mod, "call_serving_endpoint", lambda *a, **kw: next(responses))

    result = engine_mod.run_agent(
        host="https://workspace", token="token", endpoint_name="ep",
        classes=[], properties=[], base_uri="https://example.com/",
        user_message="Create Organization",
        entity_match_finder=lambda n: [{"domain": "CRM", "version": "2", "name": "Organization"}],
    )
    assert result.success is True
    assert "Checking other contexts." in result.reply
    assert "Found Organization in CRM v2." in result.reply


def test_reasoning_only_content_blocks_do_not_leak_unreadable_placeholder(monkeypatch):
    """Tool-call turns whose content only contains reasoning blocks must not emit UNREADABLE_REPLY."""
    import json
    import agents.agent_ontology_assistant.engine as engine_mod
    from agents.engine_base import UNREADABLE_REPLY

    responses = iter([
        {"choices": [{"message": {
            "role": "assistant",
            "content": [{"type": "reasoning", "summary": [{"type": "summary_text", "text": "thinking"}]}],
            "tool_calls": [{"id": "c1", "function": {
                "name": "get_ontology_classes", "arguments": json.dumps({}),
            }}],
        }}], "usage": {}},
        {"choices": [{"message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "Would you like to create Organization as an entity or an attribute?"}],
        }}], "usage": {}},
    ])
    monkeypatch.setattr(engine_mod, "call_serving_endpoint", lambda *a, **kw: next(responses))

    result = engine_mod.run_agent(
        host="https://workspace", token="token", endpoint_name="ep",
        classes=[], properties=[], base_uri="https://example.com/",
        user_message="create organization",
    )
    assert result.success is True
    assert UNREADABLE_REPLY not in result.reply
    assert "entity or an attribute" in result.reply


def test_find_entity_matches_groups_other_contexts_and_checks_local():
    import json
    from agents.tools.context import ToolContext
    from agents.agent_ontology_assistant.tools import tool_find_entity_matches

    ctx = ToolContext(
        host="https://w",
        token="t",
        ontology_classes=[{"name": "Order", "label": "Order"}],
        entity_match_finder=lambda name: [
            {"domain": "CRM", "version": "2", "name": "Organization", "attributes": 5, "emoji": "🏢"},
            {"domain": "CRM", "version": "1", "name": "Organization", "attributes": 3, "emoji": "🏢"},
            {"domain": "Sales", "version": "1", "name": "Organization", "attributes": 4, "emoji": "🏛️"},
        ],
    )
    data = json.loads(tool_find_entity_matches(ctx, name="organization"))
    assert data["exists_locally"] is False
    assert data["match_count"] == 3
    assert [c["domain"] for c in data["other_contexts"]] == ["CRM", "Sales"]
    assert [v["version"] for v in data["other_contexts"][0]["versions"]] == ["2", "1"]

    local = json.loads(tool_find_entity_matches(ctx, name="order"))
    assert local["exists_locally"] is True
    assert local["local_name"] == "Order"


def test_link_and_copy_entity_from_context_sync_ontology_state():
    import json
    from agents.tools.context import ToolContext
    from agents.agent_ontology_assistant.tools import (
        tool_copy_entity_from_context,
        tool_link_entity_from_context,
    )

    calls = []

    def fake_importer(action, dom, ver, name, new_name=""):
        calls.append((action, dom, ver, name, new_name))
        cls = {"name": new_name or name, "reference": action == "link"}
        return {
            "imported": [] if action == "link" else [new_name or name],
            "linked": [name] if action == "link" else [],
            "skipped": [],
            "relationships": [],
            "classes": [cls],
            "properties": [],
        }

    ctx = ToolContext(
        host="https://w",
        token="t",
        ontology_classes=[],
        ontology_properties=[],
        entity_importer=fake_importer,
    )
    res_link = json.loads(
        tool_link_entity_from_context(
            ctx, source_domain="CRM", source_version="2", entity_name="Organization"
        )
    )
    assert res_link["success"] is True
    assert ctx.ontology_dirty is True
    assert ctx.ontology_classes[0]["reference"] is True

    res_copy = json.loads(
        tool_copy_entity_from_context(
            ctx, source_domain="CRM", source_version="2", entity_name="Organization", new_name="PartnerOrg"
        )
    )
    assert res_copy["success"] is True
    assert ctx.ontology_classes[0]["name"] == "PartnerOrg"
    assert calls == [
        ("link", "CRM", "2", "Organization", ""),
        ("copy", "CRM", "2", "Organization", "PartnerOrg"),
    ]


def test_run_agent_returns_proposed_options_and_does_not_mutate_on_proposal(monkeypatch):
    import json
    import agents.agent_ontology_assistant.engine as engine_mod

    responses = iter([
        {
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "function": {
                                "name": "find_entity_matches",
                                "arguments": json.dumps({"name": "Organization"}),
                            },
                        },
                        {
                            "id": "call_2",
                            "function": {
                                "name": "propose_options",
                                "arguments": json.dumps({
                                    "question": "How would you like to add Organization?",
                                    "options": ["Link from CRM v2", "Copy from CRM v2", "Create new here anyway", "Cancel"],
                                }),
                            },
                        },
                    ],
                }
            }],
            "usage": {},
        },
        {
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "**Organization** already exists in **CRM** (v2). Choose how to proceed.",
                }
            }],
            "usage": {},
        },
    ])
    monkeypatch.setattr(engine_mod, "call_serving_endpoint", lambda *a, **kw: next(responses))

    result = engine_mod.run_agent(
        host="https://workspace",
        token="token",
        endpoint_name="ep",
        classes=[],
        properties=[],
        base_uri="https://example.com/",
        user_message="Add Organization",
        entity_match_finder=lambda n: [
            {"domain": "CRM", "version": "2", "name": "Organization", "attributes": 5}
        ],
    )
    assert result.success is True
    assert result.ontology_changed is False
    assert result.options == {
        "question": "How would you like to add Organization?",
        "options": ["Link from CRM v2", "Copy from CRM v2", "Create new here anyway", "Cancel"],
        "multi": False,
    }


def test_empty_reply_without_options_does_not_claim_options_exist(monkeypatch):
    """Reasoning models hitting max_tokens with no options must not say 'choose one of the options below'."""
    import agents.agent_ontology_assistant.engine as engine_mod

    seen_max_tokens = []

    def _call_llm(*args, **kwargs):
        seen_max_tokens.append(kwargs.get("max_tokens"))
        return {
            "choices": [{
                "finish_reason": "length",
                "message": {
                    "role": "assistant",
                    "content": [{"type": "reasoning", "summary": "thinking..."}],
                },
            }],
            "usage": {},
        }

    monkeypatch.setattr(engine_mod, "call_serving_endpoint", _call_llm)

    result = engine_mod.run_agent(
        host="https://workspace",
        token="token",
        endpoint_name="ep",
        classes=[],
        properties=[],
        base_uri="https://example.com/",
        user_message="Review my ontology and suggest improvements",
    )

    assert seen_max_tokens == [engine_mod.MAX_TOKENS]
    assert engine_mod.MAX_TOKENS >= 8192
    assert result.options is None
    assert "options below" not in result.reply.lower()
    assert "token limit" in result.reply.lower()



def test_run_agent_emits_live_steps_in_order(monkeypatch):
    """on_event receives model_request → model_response → tool_call → tool_result → model_request → model_response."""
    import json
    import agents.agent_ontology_assistant.engine as engine_mod

    responses = iter([
        {"choices": [{"finish_reason": "tool_calls", "message": {
            "role": "assistant",
            "content": "",
            "tool_calls": [{"id": "c1", "function": {
                "name": "get_ontology_classes", "arguments": "{}",
            }}],
        }}], "usage": {"prompt_tokens": 10, "completion_tokens": 3}},
        {"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "The model has one class.",
        }}], "usage": {"prompt_tokens": 20, "completion_tokens": 7}},
    ])

    def _fake_llm(*args, **kwargs):
        return next(responses)

    monkeypatch.setattr(engine_mod, "call_serving_endpoint", _fake_llm)

    events = []
    result = engine_mod.run_agent(
        host="https://workspace", token="token", endpoint_name="ep",
        classes=[{"name": "Order", "label": "Order"}], properties=[],
        base_uri="https://example.com/",
        user_message="List the entities",
        on_event=events.append,
    )

    assert result.success is True
    assert [e.step_type for e in events] == [
        "model_request", "model_response", "tool_call", "tool_result",
        "model_request", "model_response",
    ]
    first_request = json.loads(events[0].content)
    assert first_request["iteration"] == 1
    assert first_request["tools"] > 0
    first_response = json.loads(events[1].content)
    assert first_response["finish_reason"] == "tool_calls"
    assert first_response["tool_calls"] == 1
    assert first_response["usage"] == {"prompt_tokens": 10, "completion_tokens": 3}
    assert events[1].duration_ms >= 0
    assert events[2].tool_name == "get_ontology_classes"
    assert events[3].tool_name == "get_ontology_classes"
    last_response = json.loads(events[5].content)
    assert last_response["has_text"] is True
    assert last_response["tool_calls"] == 0
    # Live-only events must not change the steps kept on the result.
    assert [s.step_type for s in result.steps] == ["tool_call", "tool_result", "output"]


def test_run_agent_without_on_event_is_unchanged(monkeypatch):
    import agents.agent_ontology_assistant.engine as engine_mod

    monkeypatch.setattr(
        engine_mod,
        "call_serving_endpoint",
        lambda *a, **kw: {"choices": [{"message": {"content": "Done"}}], "usage": {}},
    )
    result = engine_mod.run_agent(
        host="https://workspace", token="token", endpoint_name="ep",
        classes=[], properties=[], base_uri="https://example.com/",
        user_message="Hi",
    )
    assert result.success is True
    assert result.reply == "Done"
