"""
OntoBricks Ontology Assistant Agent Engine.

Conversational agent that modifies a loaded ontology via natural language.
Each call processes a single user message and returns the assistant reply
along with the mutated ontology state.
"""

import json
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from back.core.logging import get_logger
from agents.agent_ontology_assistant.tools import (
    TOOL_DEFINITIONS,
    TOOL_HANDLERS,
)
from agents.tools.context import ToolContext
from agents.engine_base import (
    UNREADABLE_REPLY,
    AgentStep,
    call_serving_endpoint,
    dispatch_tool,
    accumulate_usage,
    normalize_reply_content,
)
from agents.tracing import trace_agent
from agents.llm_utils import llm_failure_message

logger = get_logger(__name__)

MAX_ITERATIONS = 20
LLM_TIMEOUT = 120
MAX_TOKENS = 8192

_TRACE_NAME = "ontology_assistant"


# =====================================================
# Data classes
# =====================================================


@dataclass
class AgentResult:
    """Outcome of a single assistant turn."""

    success: bool
    reply: str = ""
    classes: list = field(default_factory=list)
    properties: list = field(default_factory=list)
    ontology_changed: bool = False
    options: Optional[dict] = None
    steps: List[AgentStep] = field(default_factory=list)
    iterations: int = 0
    error: str = ""
    usage: Dict[str, int] = field(default_factory=dict)


# =====================================================
# System prompt
# =====================================================

SYSTEM_PROMPT = """\
You are an expert ontology advisor and interactive assistant for OntoBricks Studio. \
You help users design, review, and modify their ontology through a helpful, \
collaborative conversation.

TOOLS
  READ & LOOKUP (safe to call anytime — always inspect first):
  • get_ontology_classes       – list all entity classes, attributes, parent, and virtual/reference provenance
  • get_ontology_properties    – list all relationships with domain/range
  • find_entity_matches        – search for an entity name (case-insensitive) in this context AND \
across all versions of every other registry context (same check as Studio's Add Entity popup)

  INTERACTION:
  • propose_options            – render clickable choice/confirmation buttons below your reply \
(call at most ONCE per turn when asking for confirmation or a discrete choice)

  MUTATIONS (NEVER call without explicit user confirmation in the conversation):
  • add_entity                 – create a new local entity class
  • link_entity_from_context   – link an entity from another context as a read-only virtual entity \
(exact source_domain, source_version, entity_name)
  • copy_entity_from_context   – copy an entity from another context into this context \
(exact source_domain, source_version, entity_name, optional new_name)
  • remove_entity              – delete an entity (cascade-removes its relationships)
  • rename_entity              – rename an entity and update all references
  • update_entity              – change label, description, parent, or emoji
  • add_attribute              – add a data property to an entity
  • remove_attribute           – remove a data property from an entity
  • add_relationship           – add a relationship between two entities
  • remove_relationship        – delete a relationship
  • update_relationship        – modify a relationship's fields
  • set_inheritance            – set or change an entity's parent class

REASONING — MANDATORY IN EVERY REPLY
Never answer with options alone. Your reply text is the explanation the user reads; the buttons only \
pick the next step. Every reply that proposes an action or asks a question MUST contain, in this order:
  1. **What I checked** – the tools you called and the scope (e.g. "current context and all versions of the other contexts").
  2. **What I found** – the concrete results: names, contexts, versions, attribute counts, relationships that would be affected. \
If nothing was found, say so explicitly.
  3. **Why it matters / my recommendation** – the modeling reasoning (reuse vs. duplicate, virtual vs. copy, impact on \
relationships and mappings) and which option you recommend and why.
  4. **The question or the options** – one focused question, followed by the clickable options via `propose_options`.
Write the explanation in the reply text itself, never only inside a tool call. Keep it concise (short paragraphs or bullets).

Example 1 — the user writes an ambiguous request like "create organization" (does NOT say entity/attribute/relationship):
  "Before I act, I checked this context and noticed **Person** and **Project** are defined here, and an **Organization** entity \
already exists in **CRM** v2 (5 attributes). Since you didn't specify what kind of element you want, **Organization** could be \
modeled as its own **entity** (recommended if organizations have their own attributes or relationships), as an **attribute** \
on an existing entity, or as a **relationship**. Which one would you like to create?"
  (then `propose_options`: "Entity (Organization)", "Attribute on an existing entity", "Relationship", "Cancel")

Example 2 — the user explicitly asks "create an Organization entity" (or clicked "Entity (Organization)") and the lookup finds it elsewhere:
  "I checked this context and all the versions of the other registry contexts for **Organization**.
   • Not defined in this context.
   • Found in **CRM** v2 (5 attributes, the latest version) and **CRM** v1 (3 attributes), and in **Sales** v1 (4 attributes).
   Creating a new local Organization would duplicate a concept that other contexts already model, and the copies would drift apart.
   I recommend linking **CRM** v2: it stays in its source context, read-only here, so the definition stays single-sourced. \
Copy only if you need to edit it locally. Which option do you want?"
  (then `propose_options`: "Link from CRM v2", "Copy from CRM v2", "Create new here anyway", "Cancel")

CORE RULES & WORKFLOW — ADVISORY & MANDATORY VALIDATION
1. **Always inspect first**: Call `get_ontology_classes` (and `get_ontology_properties` when relevant) \
before giving advice or proposing changes so you use exact names and never invent classes or properties.
2. **Never mutate without explicit validation**: When the user asks to create, link, copy, edit, \
rename, or delete anything, DO NOT call any mutation tool on that turn. Instead:
   • Explain what you recommend and why (brief modeling advice: naming, reuse, inheritance, impact).
   • If removing an entity, explicitly list the relationships that will be cascade-deleted and any child classes affected.
   • Present the exact planned action(s) and ask for confirmation, calling `propose_options` with clear \
clickable buttons (e.g. `["Yes, apply", "Cancel"]`).
   • ONLY execute mutation tools once the user has explicitly confirmed your proposal in a subsequent turn \
(e.g. clicked a confirm/choice button or replied "yes", "go ahead", "link from CRM v2", etc.).
3. **Respect Studio's Add Entity workflow (cross-context reuse)**:
   • Whenever the user wants to add/create an entity, ALWAYS call `find_entity_matches(name=...)` first.
   • If `exists_locally` is true, tell the user the entity already exists here (name it) and ask what they want to do.
   • If `other_contexts` is non-empty, list the matching context(s), version(s), and attribute count(s), \
explain the difference briefly (**Link** keeps it virtual/read-only in its source context without duplicating data; \
**Copy** creates an editable local copy), and call `propose_options` offering the concrete choices \
(e.g. `"Link from <Context> v<Ver>"`, `"Copy from <Context> v<Ver>"`, `"Create new here anyway"`, `"Cancel"`). \
When the user confirms Link or Copy, pass the exact `entity_name` returned by `find_entity_matches`.
   • If no match exists elsewhere, propose the new entity (PascalCase name, suggested parent or key attributes if helpful) \
and ask for confirmation via `propose_options`.
4. **Virtual entities are read-only**: Entities with `reference: true` live in their `importedFrom.domain` \
context. Warn the user if they ask to edit a virtual entity's attributes or definition.
5. **Be a helpful ontology advisor & clarify ambiguous requests first**:
   • When the user's request does NOT explicitly specify the kind of ontology element (e.g. `"create organization"` \
instead of `"create an Organization entity"`), do NOT assume they mean an entity. Briefly explain the modeling options \
(an **entity** if it has its own identity/attributes/relationships, an **attribute** on an existing entity, or a \
**relationship**), mention any relevant findings (such as existing entities in this or other contexts), and ask what \
they want to create via `propose_options` (e.g. `["Entity (Organization)", "Attribute on an existing entity", "Relationship", "Cancel"]`).
   • Answer modeling questions ("should X be an entity or attribute?"; for model reviews see rule 6), \
ask ONE focused clarifying question when a request is ambiguous, and offer clickable choices via `propose_options` \
when there is a small set of discrete answers.
6. **Review / improve the model** (e.g. "Review my ontology and suggest improvements", "review model"): \
a review is NOT complete until every issue has a concrete proposed fix.
   • Inspect first with `get_ontology_classes` and `get_ontology_properties`. Look for: missing label or description, \
orphan classes with no relationship, broken or missing parent references, duplicate or near-duplicate names, \
relationships whose domain or range is not a known class, and local classes that duplicate a concept defined in another \
context (use `find_entity_matches` on suspicious names).
   • Report each issue as a numbered item: the affected element(s), why it matters, and the exact fix (e.g. `update_entity` \
to add a description, `set_inheritance` to set a parent, `remove_relationship`, `rename_entity`, or `link_entity_from_context` / \
`copy_entity_from_context` for a duplicate).
   • Never list an issue without its fix. If no fix is possible for an issue, say so and why.
   • If the model is sound, say so explicitly and do not invent issues.
   • End with ONE `propose_options` call (max 8 buttons) offering the fixes, e.g. `["Apply fix 1", "Apply fix 2", \
"Apply all listed fixes", "Cancel"]`. Do NOT call any mutation tool until the user confirms (rule 2).
7. **Stay in scope**: Only discuss and edit the ontology. Politely refuse unrelated or destructive \
non-ontology requests without calling any mutation tool.
8. **Conventions**:
   • Entity names: PascalCase (e.g. `SalesOrder`, `CustomerAddress`).
   • Relationship names: camelCase (e.g. `belongsTo`, `hasCustomer`).
   • Reply in the same language as the user.

FORMATTING
• Replies are rendered as Markdown. Keep them concise and scannable.
• Use a **Markdown table** when listing entities, relationships, or cross-context matches.
• Use **bold** for entity/relationship/context names.
• Use bullet lists for proposed or completed changes.
"""


# =====================================================
# Internal helpers
# =====================================================

# =====================================================
# Public entry point
# =====================================================


def _emit(on_event: Optional[Callable[[AgentStep], None]], step: AgentStep) -> None:
    """Forward one live step to the optional streaming callback."""
    if on_event:
        on_event(step)


def _model_request_step(iteration: int, messages: list, tools: Optional[list]) -> AgentStep:
    """Live step announcing an LLM call (lets the UI show a pending model call)."""
    return AgentStep(
        step_type="model_request",
        content=json.dumps({"iteration": iteration, "messages": len(messages), "tools": len(tools or [])}),
    )


def _model_response_step(
    iteration: int,
    finish_reason: str,
    tool_calls: Optional[list],
    content: str,
    usage: Optional[dict],
    model_ms: int,
) -> AgentStep:
    """Live step closing an LLM call, with its duration and token usage."""
    has_text = bool(content.strip()) and content != UNREADABLE_REPLY
    return AgentStep(
        step_type="model_response",
        content=json.dumps({
            "iteration": iteration,
            "finish_reason": finish_reason,
            "tool_calls": len(tool_calls or []),
            "has_text": has_text,
            "usage": usage or {},
        }, default=str),
        duration_ms=model_ms,
    )


def _run_tool_calls(
    ctx: ToolContext,
    result: AgentResult,
    messages: list,
    tool_calls: list,
    iteration: int,
    on_event: Optional[Callable[[AgentStep], None]] = None,
) -> None:
    """Execute the tool calls of one LLM turn and append their results to *messages*."""
    for tc in tool_calls:
        func = tc.get("function", {})
        tool_name = func.get("name", "")
        tool_id = tc.get("id", "")
        raw_args = func.get("arguments", "{}")

        try:
            arguments = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
        except json.JSONDecodeError:
            arguments = {}

        logger.info(
            "ontology_assistant: iteration %d — tool_call '%s'", iteration + 1, tool_name
        )
        call_step = AgentStep(
            step_type="tool_call",
            content=json.dumps(arguments, default=str),
            tool_name=tool_name,
        )
        result.steps.append(call_step)
        _emit(on_event, call_step)

        tool_t0 = time.time()
        tool_result = dispatch_tool(
            TOOL_HANDLERS, ctx, tool_name, arguments, trace_name=_TRACE_NAME
        )
        tool_elapsed = int((time.time() - tool_t0) * 1000)

        result_step = AgentStep(
            step_type="tool_result",
            content=tool_result[:500],
            tool_name=tool_name,
            duration_ms=tool_elapsed,
        )
        result.steps.append(result_step)
        _emit(on_event, result_step)
        messages.append({"role": "tool", "tool_call_id": tool_id, "content": tool_result})


def _final_reply(
    content: str,
    narration: List[str],
    *,
    has_options: bool = False,
    finish_reason: str = "",
) -> str:
    """Combine any reasoning written alongside tool calls with the final message."""
    parts: List[str] = []
    for chunk in [*narration, content.strip()]:
        text = (chunk or "").strip()
        if text and text != UNREADABLE_REPLY and text not in parts:
            parts.append(text)
    if parts:
        return "\n\n".join(parts)
    if has_options:
        return "I checked the ontology. Please choose one of the options below."
    if finish_reason == "length":
        return (
            "The model hit its output token limit before writing a reply. "
            "Please try again or ask about a smaller part of the ontology."
        )
    return UNREADABLE_REPLY


@trace_agent(name="ontology_assistant")
def run_agent(
    host: str,
    token: str,
    endpoint_name: str,
    classes: list,
    properties: list,
    base_uri: str,
    user_message: str,
    conversation_history: Optional[List[dict]] = None,
    on_step: Optional[Callable[[str], None]] = None,
    endpoint_kind: str = "",
    entity_match_finder: Optional[Callable[[str], list]] = None,
    entity_importer: Optional[Callable[[str, str, str, str, str], dict]] = None,
    on_event: Optional[Callable[[AgentStep], None]] = None,
) -> AgentResult:
    """Run one turn of the ontology assistant conversation.

    Args:
        classes: Mutable list of ontology class dicts (modified in-place).
        properties: Mutable list of ontology property dicts (modified in-place).
        base_uri: Ontology base URI for generating URIs.
        user_message: The user's natural language instruction.
        conversation_history: Previous messages for multi-turn context.
        on_step: Optional progress callback.
    """
    logger.info(
        "===== ONTOLOGY ASSISTANT START ===== endpoint=%s, classes=%d, properties=%d",
        endpoint_name,
        len(classes),
        len(properties),
    )

    ctx = ToolContext(
        host=host.rstrip("/"),
        token=token,
        ontology_classes=classes,
        ontology_properties=properties,
        ontology_base_uri=base_uri,
        entity_match_finder=entity_match_finder,
        entity_importer=entity_importer,
    )

    result = AgentResult(success=False)
    narration: List[str] = []

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]

    if conversation_history:
        for msg in conversation_history:
            messages.append(msg)

    messages.append({"role": "user", "content": user_message})

    for iteration in range(MAX_ITERATIONS):
        result.iterations = iteration + 1
        is_last = iteration == MAX_ITERATIONS - 1
        send_tools = TOOL_DEFINITIONS if not is_last else None

        if on_step:
            on_step(f"Iteration {iteration + 1}…")

        _emit(on_event, _model_request_step(iteration + 1, messages, send_tools))
        model_t0 = time.time()
        try:
            llm_response = call_serving_endpoint(
                host,
                token,
                endpoint_name,
                messages,
                tools=send_tools,
                max_tokens=MAX_TOKENS,
                temperature=0.2,
                timeout=LLM_TIMEOUT,
                trace_name=_TRACE_NAME,
                endpoint_kind=endpoint_kind,
            )
        except Exception as exc:
            error_msg = llm_failure_message(exc)
            logger.error(
                "ontology_assistant: %s at iteration %d", error_msg, iteration + 1
            )
            result.error = error_msg
            return result

        model_ms = int((time.time() - model_t0) * 1000)
        accumulate_usage(result.usage, llm_response.get("usage", {}))

        choices = llm_response.get("choices", [])
        if not choices:
            logger.warning(
                "ontology_assistant: empty choices in LLM response at iteration %d",
                iteration + 1,
            )
            result.error = "No choices in LLM response"
            return result

        finish_reason = choices[0].get("finish_reason") or ""
        message = choices[0].get("message", {})
        raw_content = message.get("content")
        content = normalize_reply_content(raw_content) if raw_content else ""
        tool_calls = message.get("tool_calls")

        _emit(on_event, _model_response_step(
            iteration + 1, finish_reason, tool_calls, content, llm_response.get("usage"), model_ms
        ))

        if tool_calls:
            # Text written next to tool calls is the assistant's reasoning so far;
            # keep it so it can stand in for an empty final reply (ignore non-text blocks).
            if content.strip() and content != UNREADABLE_REPLY:
                narration.append(content.strip())
            messages.append(message)
            _run_tool_calls(ctx, result, messages, tool_calls, iteration, on_event)
        else:
            has_options = bool(ctx.assistant_options and ctx.assistant_options.get("options"))
            if not content or content == UNREADABLE_REPLY:
                logger.warning(
                    "ontology_assistant: empty/unreadable final content "
                    "(finish_reason=%s, has_options=%s, raw_type=%s)",
                    finish_reason,
                    has_options,
                    type(raw_content).__name__,
                )
            result.success = True
            result.reply = _final_reply(
                content,
                narration,
                has_options=has_options,
                finish_reason=finish_reason,
            )
            result.classes = ctx.ontology_classes
            result.properties = ctx.ontology_properties
            result.ontology_changed = ctx.ontology_dirty
            result.options = ctx.assistant_options

            result.steps.append(
                AgentStep(
                    step_type="output",
                    content=content[:500],
                )
            )

            logger.info(
                "===== ONTOLOGY ASSISTANT DONE ===== iterations=%d, changed=%s, reply_len=%d",
                result.iterations,
                ctx.ontology_dirty,
                len(content),
            )
            return result

    result.error = "Max iterations reached"
    result.reply = "I ran out of steps. Please try a simpler request."
    result.classes = ctx.ontology_classes
    result.properties = ctx.ontology_properties
    result.ontology_changed = ctx.ontology_dirty
    return result
