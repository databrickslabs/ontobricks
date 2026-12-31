"""Staged orchestrator for the three-stage ontology Generate workflow.

Public entry points (design:
``docs/superpowers/specs/2026-09-20-three-stage-ontology-generate-design.md``;
SPEC: ``.planning/agents/agent_owl_generator/SPEC.md`` §2/§3/§3a/§6a):

* :func:`detect_entities` — **Stage 1**. Reads the selected metadata and the
  READY parsed-document corpus (through the existing no-reparse tools), the
  guidelines/options, and the current ontology's locked anchors, and returns a
  bounded set of structured candidate entities (with evidence/provenance),
  deduplicated against the anchors. Never designs relations/attributes/axioms.
* :func:`infer_relations` / :func:`infer_attributes` / :func:`infer_axioms` —
  **Stage 3**, in that strict order. Each consumes ONLY the persisted,
  validated draft contract (locked anchors + included candidates, addressed by
  stable id — plus prior substage results), never a document tool, and emits
  structured output that references only those ids. An out-of-closure
  reference is **rejected** (reject-only), never fed back to the LLM for an
  in-request rewrite.

Checkpoint *persistence*, the async workflow, and the API routes are Task 4
(:mod:`back.objects.ontology.generate.GenerateWorkflow` +
:mod:`api.routers.internal.ontology`'s ``/wizard/generate/*`` routes) — these
functions validate ordering by inspecting the passed draft's checkpoints but
do not write them themselves. The deprecated one-shot bridge lives in
:mod:`agents.agent_owl_generator.engine`; it is intentionally NOT imported or
reachable from this module (or from any production caller as of Task 4), so
a staged path can never fall back to one-shot generation.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import requests

from back.core.logging import get_logger
from back.objects.ontology.generate.DraftValidationError import DraftValidationError
from back.objects.ontology.generate.GenerateDraft import (
    CHECKPOINT_DONE,
    GenerateDraft,
    GenerateEntity,
    SUBSTAGE_ATTRIBUTES,
    SUBSTAGE_AXIOMS,
    SUBSTAGE_RELATIONS,
    _SUBSTAGE_ORDER,
)
from agents.agent_owl_generator import prompts
from agents.agent_owl_generator import schemas
from agents.agent_owl_generator.TableGrouper import TableGrouper
from agents.agent_owl_generator.tools import (
    TOOL_DEFINITIONS,
    TOOL_HANDLERS,
    ToolContext,
)
from agents.tools.documents import BOUNDED_DOCUMENT_TOOL_DEFINITIONS
from agents.tools.metadata import BOUNDED_METADATA_TOOL_DEFINITIONS
from agents.engine_base import (
    AgentStep,
    accumulate_usage,
    call_serving_endpoint,
    dispatch_tool,
    extract_message_content,
)
from agents.tracing import trace_agent, trace_tool

logger = get_logger(__name__)

# Output-token budget per call (Databricks endpoint output ceiling); shared
# with the deprecated bridge's value so truncation behaviour is identical.
_GEN_MAX_TOKENS = 8192
LLM_TIMEOUT = 180
_TEMPERATURE = 0.0  # deterministic for eval (SPEC §2)

# Stage-1 detection's bounded tool-GATHERING phase (see `detect_entities`'s
# two-phase docstring) may take a few turns before the model stops asking for
# more tools; keep it bounded. The schema-enforced FINALIZATION call that
# follows is always exactly one additional call — never part of this budget.
_MAX_GATHERING_ITERATIONS = 8
# Stage-3 completion is a paged structured exchange. A truncated PAGE gets at
# most this many "smaller page" retries (a truncated page's partial JSON is
# unusable); the counter resets on every accepted page. This is never a
# validation rewrite loop.
_MAX_PAGE_TRUNCATION_RETRIES = 1
# Paged completion (issue #173): each page is a bounded slice of the substage
# answer flagged with ``has_more``. The page budget bounds total completion
# output (~16 × the per-call output cap) so a model that never stops paging
# fails clearly instead of looping forever. Overridable via
# options["max_completion_pages"]; <= 0 falls back to the default.
_MAX_COMPLETION_PAGES = 16
# A ``has_more`` page contributing zero NEW items is tolerated — then the
# substage fails (review on #173: silently treating it as done would drop
# the items the model still claims to have). The continuation already
# lists every emitted key, so a repeat after it is a malfunction.
_MAX_DUPLICATE_PAGES = 2
# Candidate over-generation guard (mirrors the class cap). Overridable via
# options["max_classes"]; <= 0 disables.
_DEFAULT_MAX_CANDIDATES = 40
# Detection at scale (issue #173). A selection larger than one group runs one
# detection pass per group of related tables, so each pass reads a bounded
# slice of the schema (the maintainer workaround was 8-15 related tables).
# Defaults; overridable per run via options["detect_group_max_tables"] and
# options["detect_group_max_columns"] (<= 0 falls back to the default).
DETECT_GROUP_MAX_TABLES = 15
DETECT_GROUP_MAX_COLUMNS = 300
# Tool-result characters one pass may gather before it must finalize
# (~30k tokens): bounds the finalization input whatever the model reads.
_MAX_GATHERED_CHARS = 120_000
# Detection finalization pages per pass (40 candidates fit in ~1-2 pages).
_MAX_DETECTION_PAGES = 4
# Source-grounded attributes (issue #173 c): columns per attribute call. Each
# call maps one entity's column slice, so input AND output stay bounded no
# matter how wide the table is. Overridable via
# options["attribute_column_chunk_size"]; <= 0 falls back to the default.
_ATTRIBUTE_COLUMN_CHUNK = 40


# =====================================================
# Result data classes
# =====================================================


@dataclass
class DetectionResult:
    """Outcome of Stage-1 :func:`detect_entities`."""

    success: bool
    candidate_entities: List[GenerateEntity] = field(default_factory=list)
    steps: List[AgentStep] = field(default_factory=list)
    usage: Dict[str, int] = field(default_factory=dict)
    error: str = ""
    rejected: bool = False
    # Orchestrator-authored, user-safe failure reason (truncated or
    # over-budget detection pages: "selection too large: reduce to …").
    # ``error`` is stripped in production, as for CompletionResult.
    user_message: str = ""
    # Per-candidate source hints (issue #173 c): ``{entity_id: {"tables":
    # [...], "prefixes": [...]}}`` from the detection answer, resolved into
    # ``GenerateEntity.source_columns`` against the selected metadata before
    # the result is returned.
    source_hints: Dict[str, Dict[str, List[str]]] = field(default_factory=dict)
    # Columns of the referenced source tables that matched no detected
    # entity's prefixes (issue #173 c review): surfaced so nothing is silently
    # dropped. ``{"table", "column"}`` per unassigned column.
    unassigned_source_columns: List[Dict[str, str]] = field(default_factory=list)


@dataclass
class CompletionResult:
    """Outcome of one Stage-3 substage (relations/attributes/axioms).

    ``rejected`` marks a reject-only outcome — a schema/closure/ordering
    violation reported for the user to retry, never silently rewritten. The
    caller (Task 4) is responsible for checkpoint persistence; this result
    never mutates or persists the draft.
    """

    success: bool
    substage: str = ""
    result: Dict[str, Any] = field(default_factory=dict)
    steps: List[AgentStep] = field(default_factory=list)
    usage: Dict[str, int] = field(default_factory=dict)
    error: str = ""
    rejected: bool = False
    rejection_reason: str = ""
    # Orchestrator-authored, user-safe failure reason (paging truncation,
    # stall, page budget — never raw model/HTTP text). ``error`` is only
    # kept as stripped-in-production detail, so without this the user saw
    # a bare "inference failed" (review on #173).
    user_message: str = ""


# =====================================================
# Shared helpers
# =====================================================


def _notify(on_step: Optional[Callable[[str], None]], msg: str) -> None:
    if on_step:
        on_step(msg)


def _new_usage() -> Dict[str, int]:
    return {"prompt_tokens": 0, "completion_tokens": 0}


def _select_tables(
    metadata: Optional[dict], selected_tables: Optional[Sequence[str]]
) -> dict:
    """Restrict *metadata* to the selected tables (all tables when the
    selection matches none)."""
    md = metadata or {}
    if selected_tables and md.get("tables"):
        wanted = set(selected_tables)
        filtered = [t for t in md["tables"] if (t.get("full_name") or t.get("name")) in wanted]
        if filtered:
            md = {**md, "tables": filtered}
    return md


def _build_context(
    *,
    host: str,
    token: str,
    registry: Optional[dict],
    metadata: Optional[dict],
    domain_name: Optional[str],
    domain_folder: Optional[str],
    domain_version: Optional[str],
    warehouse_id: Optional[str],
    selected_tables: Optional[Sequence[str]],
) -> ToolContext:
    md = _select_tables(metadata, selected_tables)
    return ToolContext(
        host=host.rstrip("/"),
        token=token,
        registry=registry or {},
        domain_name=domain_name or "",
        domain_folder=domain_folder or "",
        domain_version=domain_version or "1",
        warehouse_id=warehouse_id or "",
        metadata=md,
    )


@trace_tool()
def _dispatch_detection_tool(
    ctx: ToolContext, tool_name: str, arguments: dict, *, trace_name: str
) -> str:
    """Dispatch one Stage-1 tool call with a per-tool MLflow TOOL span.

    ``dispatch_tool`` (``agents.engine_base``) is shared by ~10 other agent
    engines' ReAct loops; adding a span inside it would change every one of
    their traces. ``trace_tool`` is otherwise applied statically per-handler
    (e.g. ``agent_graph_interpreter.tools.tool_get_entity_details``), which
    does not fit a tool name chosen dynamically per LLM tool call. This local
    wrapper applies the same ``trace_tool`` decorator — scoped to just the
    staged detection tool-dispatch call — with no change to ``dispatch_tool``
    or the shared tool handlers themselves. The positional call signature
    ``(ctx, tool_name, arguments)`` matches ``trace_tool``'s argument-index
    contract exactly.
    """
    return dispatch_tool(TOOL_HANDLERS, ctx, tool_name, arguments, trace_name=trace_name)


# =====================================================
# Stage 1 — detection
# =====================================================


@dataclass
class _DetectionPass:
    """One bounded detection exchange: a table group and/or documents."""

    tables: List[dict]
    docs: List[str]
    tools: List[dict]
    index: int = 1
    count: int = 1


def _group_budgets(options: Optional[dict] = None) -> Tuple[int, int]:
    """``(max_tables, max_columns)`` per detection group: the module
    defaults unless ``options`` sets a positive override."""
    options = options or {}

    def pick(key: str, default: int) -> int:
        try:
            value = int(options.get(key) or 0)
        except (TypeError, ValueError):
            value = 0
        return value if value > 0 else default

    return (
        pick("detect_group_max_tables", DETECT_GROUP_MAX_TABLES),
        pick("detect_group_max_columns", DETECT_GROUP_MAX_COLUMNS),
    )


def _fits_one_pass(tables: Sequence[dict], max_tables: int, max_columns: int) -> bool:
    columns = sum(TableGrouper.column_weight(t) for t in tables)
    return len(tables) <= max_tables and (len(tables) <= 1 or columns <= max_columns)


def _plan_detection_passes(
    tables: Sequence[dict],
    selected_docs: Optional[Sequence[str]],
    options: Optional[dict] = None,
) -> List[_DetectionPass]:
    """Split the selection into bounded detection passes (issue #173).

    A selection that fits one group keeps today's single pass with the full
    tool set. A larger one runs one pass per group of related tables
    (``TableGrouper.group``; metadata tools only), plus one
    documents pass (document tools only) when documents are selected — so no
    pass reads more than one group's schema or re-reads the documents.
    Group budgets come from :func:`_group_budgets`."""
    max_tables, max_columns = _group_budgets(options)
    selected_docs = list(selected_docs or [])
    if _fits_one_pass(tables, max_tables, max_columns):
        return [_DetectionPass(list(tables), list(selected_docs), TOOL_DEFINITIONS)]
    groups = TableGrouper.group(
        tables,
        max_tables=max_tables,
        max_columns=max_columns,
    )
    passes = [
        _DetectionPass(group, [], BOUNDED_METADATA_TOOL_DEFINITIONS) for group in groups
    ]
    if selected_docs:
        passes.append(
            _DetectionPass([], list(selected_docs), BOUNDED_DOCUMENT_TOOL_DEFINITIONS)
        )
    for i, detection_pass in enumerate(passes, start=1):
        detection_pass.index, detection_pass.count = i, len(passes)
    return passes


def _selection_too_large_message(detection_pass: _DetectionPass) -> str:
    """User-safe, actionable failure text for a detection pass whose answer
    does not fit (issue #173) — halving the sources is the concrete ask."""
    targets = []
    sources = (
        (len(detection_pass.tables), "table"),
        (len(detection_pass.docs), "document"),
    )
    for count, noun in sources:
        if count:
            half = max(1, count // 2)
            targets.append(f"{half} {noun}{'' if half == 1 else 's'}")
    target = " / ".join(targets) or "fewer sources"
    return (
        "Entity detection output was truncated: selection too large. Reduce it "
        f"to {target} (or shorten the guidelines and attached documents), run "
        "Generate again, and append the rest in a later run."
    )


def _detection_paging_error(detection_pass: _DetectionPass, *, dup_streak: int, pages: int) -> str:
    """Stall / page-budget failure for paged detection, or ``""`` to go on."""
    if dup_streak >= _MAX_DUPLICATE_PAGES:
        return (
            f"Entity detection stalled: {_MAX_DUPLICATE_PAGES} consecutive pages "
            "contributed no new candidates while 'has_more' stayed true; reduce "
            "the selection or retry."
        )
    if pages >= _MAX_DETECTION_PAGES:
        return (
            f"Entity detection did not finish within {_MAX_DETECTION_PAGES} pages. "
            + _selection_too_large_message(detection_pass)
        )
    return ""


def _set_detection_page_request(messages: List[dict], base: List[dict], tail: str) -> None:
    """Make the next finalization request ``base + continuation``.

    The gathered tool context in ``base`` is the detection input, so it is
    kept; the continuation REPLACES the previous one (constant-size history,
    as in Stage-3 paging) and is merged into a trailing user turn instead of
    adding a second consecutive one."""
    messages[:] = base
    last = messages[-1]
    if last.get("role") == "user":
        messages[-1] = {**last, "content": f"{last.get('content') or ''}\n\n{tail}"}
    else:
        messages.append({"role": "user", "content": tail})


def _run_detection_tool_call(
    ctx: ToolContext, tool_call: dict, messages: List[dict], steps: List[AgentStep]
) -> int:
    """Dispatch one gathering tool call; returns the result size in chars."""
    func = tool_call.get("function", {})
    tool_name = func.get("name", "")
    try:
        arguments = json.loads(func.get("arguments", "{}") or "{}")
    except json.JSONDecodeError:
        arguments = {}
    steps.append(
        AgentStep(step_type="tool_call", content=json.dumps(arguments), tool_name=tool_name)
    )
    t0 = time.time()
    tool_result = _dispatch_detection_tool(
        ctx, tool_name, arguments, trace_name="owl_generator.detect"
    )
    steps.append(
        AgentStep(
            step_type="tool_result",
            content=tool_result[:500],
            tool_name=tool_name,
            duration_ms=int((time.time() - t0) * 1000),
        )
    )
    messages.append(
        {"role": "tool", "tool_call_id": tool_call.get("id", ""), "content": tool_result}
    )
    return len(tool_result)


def _gather_detection_context(
    messages: List[dict],
    ctx: ToolContext,
    tools: List[dict],
    llm: Callable[..., Dict[str, Any]],
    usage: Dict[str, int],
    steps: List[AgentStep],
    on_step: Optional[Callable[[str], None]],
) -> str:
    """Phase 1 — bounded tool GATHERING; returns a request error or ``""``.

    ``tools=`` is always set here, never ``response_format`` (the endpoint
    rejects the combination — see ``shared.llm_target.build_llm_request``).
    A turn with no tool calls ends gathering; its content is discarded,
    never parsed. Gathering also ends once the tool results reach
    ``_MAX_GATHERED_CHARS`` so the finalization input stays bounded."""
    gathered = 0
    for _iteration in range(_MAX_GATHERING_ITERATIONS):
        try:
            resp = llm(messages, tools=tools)
        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status in (400, 422):
                # Endpoint rejects `tools` outright — skip straight to the
                # schema-enforced finalization (no unstructured fallback).
                _notify(
                    on_step,
                    "Endpoint does not support tools — proceeding to "
                    "schema-enforced detection…",
                )
                return ""
            return str(exc)
        except requests.exceptions.RequestException as exc:
            return str(exc)

        accumulate_usage(usage, resp.get("usage", {}))
        message = resp.get("choices", [{}])[0].get("message", {})
        tool_calls = message.get("tool_calls", [])
        if not tool_calls:
            return ""
        messages.append(message)
        for tool_call in tool_calls:
            gathered += _run_detection_tool_call(ctx, tool_call, messages, steps)
        if gathered >= _MAX_GATHERED_CHARS:
            _notify(on_step, "Detection context budget reached — finalizing…")
            return ""
    return ""


def _finalize_detection(
    messages: List[dict],
    detection_pass: _DetectionPass,
    llm: Callable[..., Dict[str, Any]],
    *,
    dedupe_against: Sequence[GenerateEntity],
    max_candidates: Optional[int],
    usage: Dict[str, int],
    steps: List[AgentStep],
    on_step: Optional[Callable[[str], None]],
) -> DetectionResult:
    """Phase 2 — schema-enforced FINALIZATION, paged with ``has_more``.

    ``tools=None`` always; ``response_format=`` the strict detection schema.
    Each page is parsed reject-only and deduped against the anchors, earlier
    passes and earlier pages. A length-truncated page fails with an
    actionable "selection too large" message and is never retried; a
    malformed page is rejected, never re-prompted."""
    base = list(messages)
    found: List[GenerateEntity] = []
    source_hints: Dict[str, Dict[str, List[str]]] = {}
    pages = dup_streak = 0
    while True:
        try:
            resp = llm(
                list(messages), tools=None, response_format=schemas.DETECTION_RESPONSE_FORMAT
            )
        except requests.exceptions.RequestException as exc:
            return DetectionResult(success=False, steps=steps, usage=usage, error=str(exc))
        accumulate_usage(usage, resp.get("usage", {}))
        finish_reason = resp.get("choices", [{}])[0].get("finish_reason", "?")
        content = extract_message_content(resp)
        steps.append(AgentStep(step_type="output", content=content[:200]))

        if finish_reason == "length":
            message = _selection_too_large_message(detection_pass)
            return DetectionResult(
                success=False,
                steps=steps,
                usage=usage,
                error=f"Detection output was truncated and could not be completed. {message}",
                user_message=message,
            )
        try:
            page = schemas.parse_detection_page(
                content,
                existing_anchors=[*dedupe_against, *found],
                max_candidates=max_candidates - len(found) if max_candidates else None,
            )
        except schemas.SchemaValidationError as exc:
            return DetectionResult(
                success=False, steps=steps, usage=usage, error=str(exc), rejected=True
            )
        found.extend(page["candidate_entities"])
        source_hints.update(page.get("source_hints") or {})
        if not page["has_more"]:
            break
        if max_candidates and len(found) >= max_candidates:
            _notify(on_step, f"Candidate cap ({max_candidates}) reached — detection stops here.")
            break
        pages += 1
        dup_streak = 0 if page["candidate_entities"] else dup_streak + 1
        error = _detection_paging_error(detection_pass, dup_streak=dup_streak, pages=pages)
        if error:
            return DetectionResult(
                success=False, steps=steps, usage=usage, error=error, user_message=error
            )
        _notify(on_step, f"Finalizing detected entities… ({len(found)} so far)")
        _set_detection_page_request(
            messages,
            base,
            prompts.build_continuation_user_prompt(
                "candidate_entities", [c.canonical_label for c in found]
            ),
        )
    return DetectionResult(
        success=True,
        candidate_entities=found,
        steps=steps,
        usage=usage,
        source_hints=source_hints,
    )


def _collect_detection_passes(
    *,
    passes: Sequence[_DetectionPass],
    llm: Callable[..., Dict[str, Any]],
    host: str,
    token: str,
    registry: Optional[dict],
    md: dict,
    domain_name: Optional[str],
    domain_folder: Optional[str],
    domain_version: Optional[str],
    warehouse_id: Optional[str],
    guidelines: str,
    existing_anchors: Sequence[GenerateEntity],
    selected_tables: List[str],
    max_candidates: Optional[int],
    on_step: Optional[Callable[[str], None]],
) -> DetectionResult:
    """Run every planned detection pass and merge the candidates."""
    run = DetectionResult(success=True, usage=_new_usage())
    _notify(on_step, "Detecting candidate entities…")
    for detection_pass in passes:
        remaining = max_candidates - len(run.candidate_entities) if max_candidates else None
        if not _announce_detection_pass(detection_pass, remaining, max_candidates, on_step):
            break
        ctx = _build_context(
            host=host,
            token=token,
            registry=registry,
            metadata={**md, "tables": detection_pass.tables},
            domain_name=domain_name,
            domain_folder=domain_folder,
            domain_version=domain_version,
            warehouse_id=warehouse_id,
            selected_tables=None,
        )
        outcome = _run_detection_pass(
            detection_pass,
            ctx,
            llm,
            guidelines=guidelines,
            existing_anchors=existing_anchors,
            selected_tables=selected_tables,
            found=run.candidate_entities,
            max_candidates=remaining,
            budget_hint=max_candidates,
            usage=run.usage,
            steps=run.steps,
            on_step=on_step,
        )
        if not outcome.success:
            return outcome
        run.candidate_entities.extend(outcome.candidate_entities)
        run.source_hints.update(outcome.source_hints)
    return run


@trace_agent(name="owl_generator.detect", stage="detect")
def detect_entities(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    metadata: Optional[dict] = None,
    guidelines: str = "",
    options: Optional[dict] = None,
    existing_anchors: Sequence[GenerateEntity] = (),
    selected_tables: Optional[List[str]] = None,
    selected_docs: Optional[List[str]] = None,
    registry: Optional[dict] = None,
    domain_name: Optional[str] = None,
    domain_folder: Optional[str] = None,
    domain_version: Optional[str] = None,
    warehouse_id: Optional[str] = None,
    draft_id: Optional[str] = None,
    draft_revision: Optional[int] = None,
    on_step: Optional[Callable[[str], None]] = None,
) -> DetectionResult:
    """Detect candidate entities from metadata + ready corpus + anchors.

    Returns a :class:`DetectionResult` whose ``candidate_entities`` default to
    ``included=true`` / ``origin=detected`` and are deduplicated against the
    locked ``existing_anchors``. Reads documents only through the no-reparse
    tools; never triggers ``ai_parse_document``.

    **Two-phase transport architecture (live-reliability fix)**: a
    prompt-only "JSON only" instruction cannot force a compliant model to
    skip a visible reasoning preamble, and the endpoint contract rejects
    combining ``tools`` and ``response_format`` in one request. Each
    detection pass is therefore a bounded tool-GATHERING phase
    (:func:`_gather_detection_context`, ``tools=`` only, content discarded)
    followed by a schema-enforced FINALIZATION (:func:`_finalize_detection`,
    ``response_format=`` only) — the only content ever parsed. Validation is
    reject-only: a malformed answer fails, it is never re-prompted.

    **Detection at scale (issue #173)**: tool results are bounded, the
    finalization is paged with ``has_more`` (a truncated page fails with a
    "selection too large" message, never a retry), and a large selection runs
    one pass per group of related tables plus one documents pass, merged and
    deduped, capped at ``options["max_classes"]`` (default 40).
    """
    options = options or {}
    max_candidates = int(options.get("max_classes", _DEFAULT_MAX_CANDIDATES))
    max_candidates = max_candidates if max_candidates > 0 else None

    def llm(messages: List[dict], **kwargs: Any) -> Dict[str, Any]:
        return call_serving_endpoint(
            host,
            token,
            endpoint_name,
            messages,
            max_tokens=_GEN_MAX_TOKENS,
            temperature=_TEMPERATURE,
            timeout=LLM_TIMEOUT,
            trace_name="owl_generator.detect",
            **kwargs,
        )

    md = _select_tables(metadata, selected_tables)
    passes = _plan_detection_passes(md.get("tables") or [], selected_docs, options)
    run = _collect_detection_passes(
        passes=passes,
        llm=llm,
        host=host,
        token=token,
        registry=registry,
        md=md,
        domain_name=domain_name,
        domain_folder=domain_folder,
        domain_version=domain_version,
        warehouse_id=warehouse_id,
        guidelines=guidelines,
        existing_anchors=existing_anchors,
        selected_tables=selected_tables or [],
        max_candidates=max_candidates,
        on_step=on_step,
    )
    if not run.success:
        return run

    run.candidate_entities, run.unassigned_source_columns = _resolve_source_columns(
        run.candidate_entities, run.source_hints, md
    )
    _notify(on_step, f"Detected {len(run.candidate_entities)} candidate ent(y/ies).")
    if run.unassigned_source_columns:
        _notify_unassigned_columns(run.unassigned_source_columns, on_step)
    return run


def _notify_unassigned_columns(
    unassigned: List[Dict[str, str]], on_step: Optional[Callable[[str], None]]
) -> None:
    """Surface columns that matched no detected entity (issue #173 c review):
    a user-visible warning plus a server log, so nothing is silently dropped.
    The full list stays on ``DetectionResult.unassigned_source_columns``."""
    count = len(unassigned)
    examples = ", ".join(
        f"{c['table']}.{c['column']}" for c in unassigned[:5]
    ) + (" …" if count > 5 else "")
    logger.warning(
        "detect_entities: %d source column(s) matched no detected entity: %s",
        count,
        examples,
    )
    _notify(
        on_step,
        f"{count} source column(s) matched no detected entity and were not "
        f"mapped: {examples}. Add an entity for them or re-run detection if "
        "they should be modelled.",
    )


def _announce_detection_pass(
    detection_pass: _DetectionPass,
    remaining: Optional[int],
    max_candidates: Optional[int],
    on_step: Optional[Callable[[str], None]],
) -> bool:
    """Report the pass about to run; return ``False`` once the cap is reached."""
    if remaining is not None and remaining <= 0:
        skipped = detection_pass.count - detection_pass.index + 1
        logger.warning("detect_entities: candidate cap reached, %d pass(es) skipped", skipped)
        _notify(
            on_step,
            f"Candidate cap ({max_candidates}) reached; {skipped} remaining detection "
            "pass(es) were not run — generate them in a later run and append.",
        )
        return False
    if detection_pass.count > 1:
        _notify(
            on_step,
            f"Detecting candidate entities… (pass {detection_pass.index} of "
            f"{detection_pass.count})",
        )
    return True


def _run_detection_pass(
    detection_pass: _DetectionPass,
    ctx: ToolContext,
    llm: Callable[..., Dict[str, Any]],
    *,
    guidelines: str,
    existing_anchors: Sequence[GenerateEntity],
    selected_tables: Sequence[str],
    found: Sequence[GenerateEntity],
    max_candidates: Optional[int],
    budget_hint: Optional[int],
    usage: Dict[str, int],
    steps: List[AgentStep],
    on_step: Optional[Callable[[str], None]],
) -> DetectionResult:
    """Gather + finalize one detection pass over its own bounded sources."""
    multi = detection_pass.count > 1
    table_names = (
        [t.get("full_name") or t.get("name") for t in detection_pass.tables]
        if multi
        else list(selected_tables)
    )
    budget = -(-budget_hint // detection_pass.count) if multi and budget_hint else None
    messages: List[dict] = [
        {
            "role": "system",
            "content": prompts.build_detection_system_prompt(existing_anchors=existing_anchors),
        },
        {
            "role": "user",
            "content": prompts.build_detection_user_prompt(
                guidelines=guidelines,
                selected_tables=table_names,
                selected_docs=detection_pass.docs,
                pass_index=detection_pass.index,
                pass_count=detection_pass.count,
                already_detected=[c.canonical_label for c in found],
                candidate_budget=max(5, budget) if budget else None,
            ),
        },
    ]
    error = _gather_detection_context(
        messages, ctx, detection_pass.tools, llm, usage, steps, on_step
    )
    if error:
        return DetectionResult(success=False, steps=steps, usage=usage, error=error)
    _notify(on_step, "Finalizing detected entities…")
    return _finalize_detection(
        messages,
        detection_pass,
        llm,
        dedupe_against=[*existing_anchors, *found],
        max_candidates=max_candidates,
        usage=usage,
        steps=steps,
        on_step=on_step,
    )


# =====================================================
# Stage 1 — source-column resolution (issue #173 c)
# =====================================================

# Comments are clipped to the same bound the detection tools use, so a
# resolved source column carries exactly what the model saw.
_SOURCE_COMMENT_CHARS = 200


def _resolve_source_columns(
    candidates: List[GenerateEntity],
    source_hints: Dict[str, Dict[str, List[str]]],
    metadata: dict,
) -> Tuple[List[GenerateEntity], List[Dict[str, str]]]:
    """Attach platform-resolved ``source_columns`` to each candidate.

    The detection answer names only tables and optional column-name prefixes
    (bounded output); the actual columns come from the selected metadata, so
    they are ground truth the model never invents. A candidate with no hint
    (document-only, or a model that omitted ``source_tables``) keeps empty
    ``source_columns`` and falls back to description-inferred attributes.

    Returns ``(resolved_candidates, unassigned_columns)``. ``unassigned_columns``
    (``{table, column}``) lists columns of the referenced source tables that
    matched no detected entity's prefixes — surfaced so nothing is silently
    dropped (issue #173 c review: the platform owns completeness).
    """
    tables_by_name: Dict[str, dict] = {}
    for table in metadata.get("tables") or []:
        for key in (table.get("full_name"), table.get("name")):
            if key:
                tables_by_name[key] = table

    # The grounded universe: every column of every table a candidate named.
    universe: set = set()
    for hint in source_hints.values():
        for table_name in hint.get("tables") or []:
            table = tables_by_name.get(table_name)
            if table is None:
                continue
            full_name = table.get("full_name") or table.get("name")
            for column in table.get("columns") or []:
                if column.get("name"):
                    universe.add((full_name, column["name"]))

    resolved: List[GenerateEntity] = []
    assigned: set = set()
    for candidate in candidates:
        hint = source_hints.get(candidate.id)
        if not hint:
            resolved.append(candidate)
            continue
        prefixes = [p.casefold() for p in hint.get("prefixes") or [] if p]
        columns: List[Dict[str, str]] = []
        seen: set = set()
        for table_name in hint.get("tables") or []:
            table = tables_by_name.get(table_name)
            if table is None:
                logger.warning(
                    "detect_entities: source table %r not in selected metadata",
                    table_name,
                )
                continue
            full_name = table.get("full_name") or table.get("name")
            for column in table.get("columns") or []:
                name = column.get("name")
                if not name or name in seen:
                    continue
                if prefixes and not any(
                    name.casefold().startswith(p) for p in prefixes
                ):
                    continue
                seen.add(name)
                assigned.add((full_name, name))
                columns.append(
                    {
                        "table": full_name,
                        "column": name,
                        "type": str(column.get("type") or ""),
                        "comment": str(column.get("comment") or "")[
                            :_SOURCE_COMMENT_CHARS
                        ],
                    }
                )
        resolved.append(
            candidate.with_updates(source_columns=columns) if columns else candidate
        )
    unassigned = [
        {"table": table, "column": column}
        for table, column in sorted(universe - assigned)
    ]
    return resolved, unassigned


# =====================================================
# Stage 3 — completion (relations -> attributes -> axioms)
# =====================================================


def _completion_response_format(
    builder: Callable[[Any], Dict[str, Any]], draft: GenerateDraft
) -> Optional[Dict[str, Any]]:
    """Build a substage's enum-constrained ``response_format`` from the
    draft's own closed entity set (live-bug fix — see the module note in
    ``schemas.py``'s "Transport-level structured output for Stage 3"
    section). Returns ``None`` when the closed set is empty (an edge case
    ``ensure_ready_for_completion`` already prevents in the production
    workflow path) rather than building a schema with an impossible empty
    ``enum`` — completion then relies on the strengthened bare-id prompt
    (``prompts.py``) plus the unconditional ``validate_references`` check.
    """
    closed_ids = draft.closed_entity_ids()
    if not closed_ids:
        return None
    return builder(closed_ids)


def _ordering_error(draft: GenerateDraft, substage: str) -> str:
    """Return a non-empty reason string when *substage* may not start yet."""
    idx = _SUBSTAGE_ORDER.index(substage)
    for predecessor in _SUBSTAGE_ORDER[:idx]:
        status = (draft.completion_checkpoints.get(predecessor) or {}).get("status")
        if status != CHECKPOINT_DONE:
            return (
                f"Cannot start {substage!r} before {predecessor!r} is done "
                f"(current status: {status!r})."
            )
    return ""


def _accept_completion_page(
    content: str,
    *,
    substage: str,
    draft: GenerateDraft,
    items_key: str,
    key_fn: Callable[[Dict[str, Any]], Any],
    parse_fn: Callable[[str], Dict[str, Any]],
    refs_fn: Callable[[Dict[str, Any]], set],
    items: List[Dict[str, Any]],
    seen: set,
) -> tuple[bool, str]:
    """Parse, closure-check, and merge one completion page.

    Returns ``(has_more, error)`` — a non-empty ``error`` is a reject-only
    validation failure (malformed JSON or an out-of-closure entity id),
    never a rewrite prompt. Otherwise the page's NEW items (by ``key_fn``)
    are appended to ``items`` and recorded in ``seen``.
    """
    try:
        page_result = parse_fn(content)
    except schemas.SchemaValidationError as exc:
        return False, str(exc)

    page_items = page_result.get(items_key) or []

    # Entity-closure check on every page (reject-only). A reference outside
    # the locked anchors ∪ included candidates — including an excluded
    # candidate id — is rejected outright; the output is never checkpointed,
    # merged, or re-sent to the LLM for a rewrite.
    try:
        draft.validate_references(
            refs_fn({items_key: page_items}), context=substage
        )
    except DraftValidationError as exc:
        return False, str(exc)

    new_items = [it for it in page_items if key_fn(it) not in seen]
    for it in new_items:
        seen.add(key_fn(it))
    items.extend(new_items)
    return bool(page_result.get("has_more")), ""


def _call_completion_page(
    host: str,
    token: str,
    endpoint_name: str,
    messages: List[dict],
    response_format: Optional[Dict[str, Any]],
    trace_name: str,
) -> Dict[str, Any]:
    """One paged-completion LLM call — ``tools=None`` always (completion
    never reads documents/metadata)."""
    return call_serving_endpoint(
        host,
        token,
        endpoint_name,
        messages,
        tools=None,
        response_format=response_format,
        max_tokens=_GEN_MAX_TOKENS,
        temperature=_TEMPERATURE,
        timeout=LLM_TIMEOUT,
        trace_name=trace_name,
    )


def _run_completion(
    *,
    substage: str,
    host: str,
    token: str,
    endpoint_name: str,
    draft: GenerateDraft,
    system_prompt: str,
    user_prompt: str,
    items_key: str,
    key_fn: Callable[[Dict[str, Any]], Any],
    label_fn: Callable[[Dict[str, Any]], str],
    parse_fn: Callable[[str], Dict[str, Any]],
    refs_fn: Callable[[Dict[str, Any]], set],
    response_format: Optional[Dict[str, Any]],
    on_step: Optional[Callable[[str], None]],
    finalize_fn: Optional[Callable[[List[Dict[str, Any]]], List[Dict[str, Any]]]] = None,
    options: Optional[Dict[str, Any]] = None,
) -> CompletionResult:
    """Run one Stage-3 completion substage as a paged structured call.

    Each response is ONE bounded page carrying ``has_more`` (issue #173),
    merged/deduped by ``key_fn``; continuations carry a compact emitted-key
    list — raw page JSON is never re-injected (16 x ~8k tokens of history
    would die on the input cap too). ``options["max_completion_pages"]``
    bounds the total. Reject-only: ``validate_references`` on every page.
    """
    # Strict ordering gate — fail fast, before any LLM call.
    ordering_reason = _ordering_error(draft, substage)
    if ordering_reason:
        return CompletionResult(
            success=False,
            substage=substage,
            error=ordering_reason,
            rejected=True,
            rejection_reason=ordering_reason,
        )

    options = options or {}
    max_pages = int(options.get("max_completion_pages") or 0)
    if max_pages <= 0:
        max_pages = _MAX_COMPLETION_PAGES

    messages: List[dict] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]
    usage = _new_usage()
    steps: List[AgentStep] = []
    trace_name = f"owl_generator.{substage}"
    items: List[Dict[str, Any]] = []
    seen: set = set()

    _notify(on_step, f"Inferring {substage}…")

    page = page_trunc_retries = dup_streak = 0
    while True:
        content, finish_reason, req_err = _completion_call(
            host, token, endpoint_name, messages, response_format,
            trace_name, usage, steps,
        )
        if req_err is not None:
            return _completion_failure(substage, steps, usage, req_err)

        if finish_reason == "length":
            # A page that ignored the bounded-page contract gets ONE retry
            # asking for a smaller page — then the substage fails clearly.
            if page_trunc_retries < _MAX_PAGE_TRUNCATION_RETRIES:
                page_trunc_retries += 1
                _request_page(messages, user_prompt, substage, items, label_fn, retry=True)
                continue
            return _completion_failure(
                substage, steps, usage,
                f"{substage} output page was truncated and could not be "
                "completed; reduce the entity set or retry."
                + _gathered_note(items, items_key, page), safe=True,
            )
        page_trunc_retries = 0
        count_before = len(items)
        has_more, error = _accept_completion_page(
            content,
            substage=substage,
            draft=draft,
            items_key=items_key,
            key_fn=key_fn,
            parse_fn=parse_fn,
            refs_fn=refs_fn,
            items=items,
            seen=seen,
        )
        if error:
            return _completion_failure(
                substage, steps, usage,
                error + _gathered_note(items, items_key, page), rejected=True,
            )

        if not has_more:
            break
        page += 1
        dup_streak = 0 if len(items) > count_before else dup_streak + 1
        cont_err = _continuation_error(
            substage, dup_streak=dup_streak, page=page, max_pages=max_pages
        )
        if cont_err:
            return _completion_failure(
                substage, steps, usage,
                cont_err + _gathered_note(items, items_key, page), safe=True,
            )
        _notify(on_step, f"Inferring {substage}… ({len(items)} items so far)")
        _request_page(messages, user_prompt, substage, items, label_fn)

    merged = finalize_fn(items) if finalize_fn else items
    return CompletionResult(
        success=True,
        substage=substage,
        result={items_key: merged},
        steps=steps,
        usage=usage,
    )


def _completion_failure(
    substage: str,
    steps: List[AgentStep],
    usage: Dict[str, int],
    error: str,
    *,
    rejected: bool = False,
    safe: bool = False,
) -> CompletionResult:
    """``safe`` marks orchestrator-authored text that may be shown to the
    user verbatim (``user_message``); raw HTTP/model errors never are."""
    return CompletionResult(
        success=False, substage=substage, steps=steps, usage=usage,
        error=error, rejected=rejected,
        rejection_reason=error if rejected else "",
        user_message=error if safe else "",
    )


def _gathered_note(
    items: List[Dict[str, Any]], items_key: str, pages: int
) -> str:
    """How much paid work a mid-substage failure throws away (review on
    #173: pages are intentionally not checkpointed — say so in the error
    instead of losing up to ``_MAX_COMPLETION_PAGES`` LLM calls invisibly).
    """
    if not items:
        return ""
    return (
        f" ({len(items)} {items_key} gathered over {pages} accepted page(s) "
        "are not checkpointed — the whole substage must be re-run.)"
    )


def _completion_call(
    host: str,
    token: str,
    endpoint_name: str,
    messages: List[dict],
    response_format: Optional[Dict[str, Any]],
    trace_name: str,
    usage: Dict[str, int],
    steps: List[AgentStep],
) -> Tuple[Optional[str], str, Optional[str]]:
    """One paged-completion call: ``(content, finish_reason, request_error)``
    — bookkeeping (usage accumulation, step record, HTTP failure) lives here
    so the loop body stays a page-state machine."""
    try:
        resp = _call_completion_page(
            host, token, endpoint_name, messages, response_format, trace_name
        )
    except requests.exceptions.RequestException as exc:
        return None, "", str(exc)
    accumulate_usage(usage, resp.get("usage", {}))
    choice = resp.get("choices", [{}])[0]
    content = extract_message_content(resp)
    steps.append(AgentStep(step_type="output", content=content[:200]))
    return content, str(choice.get("finish_reason", "?")), None


def _continuation_error(
    substage: str, *, dup_streak: int, page: int, max_pages: int
) -> str:
    """End-of-loop failure reason, or ``""`` to keep paging.

    A ``has_more`` page contributing zero NEW items is tolerated —
    consecutive duplicates despite the emitted-key list mean a stalled
    model (review on #173: silently stopping would drop items the model
    still claims to have)."""
    if dup_streak >= _MAX_DUPLICATE_PAGES:
        return (
            f"{substage} stalled: {_MAX_DUPLICATE_PAGES} consecutive pages "
            "contributed no new items while 'has_more' stayed true; reduce "
            "the entity set or retry."
        )
    if page >= max_pages:
        return (
            f"{substage} did not finish within the {max_pages}-page "
            "completion budget; reduce the entity set or retry."
        )
    return ""


def _request_page(
    messages: List[dict],
    user_prompt: str,
    substage: str,
    items: List[Dict[str, Any]],
    label_fn: Callable[[Dict[str, Any]], str],
    *,
    retry: bool = False,
) -> None:
    """Queue the next page request — a smaller-page retry after truncation
    (``retry=True``) or the next-page continuation — listing the keys
    emitted so far."""
    build = (
        prompts.build_truncated_page_retry_prompt
        if retry
        else prompts.build_continuation_user_prompt
    )
    keys = [label_fn(it) for it in items]
    _set_page_request(messages, user_prompt, build(substage, keys))


def _set_page_request(messages: List[dict], user_prompt: str, tail: str) -> None:
    """Make the next request ``[system, user_prompt + tail]``.

    Every page is a stateless single-turn request: the continuation /
    smaller-page instruction (with the emitted-key list) REPLACES the
    previous one instead of being appended. History therefore stays at one
    key list — never raw page JSON, never one key list per page — and roles
    stay strictly system/user (no consecutive user turns, which some
    gateway-served models reject). Review on #173.
    """
    del messages[1:]
    messages.append({"role": "user", "content": f"{user_prompt}\n\n{tail}"})


@trace_agent(name="owl_generator.relations", stage="relations")
def infer_relations(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    draft: GenerateDraft,
    options: Optional[dict] = None,
    draft_id: Optional[str] = None,
    draft_revision: Optional[int] = None,
    on_step: Optional[Callable[[str], None]] = None,
) -> CompletionResult:
    """Stage 3a: infer object-property relations over the closed entity set.

    ``options["existing_relations"]`` (``{label, domain, range}`` over anchor
    ids) are shown to the model and any restatement of them is dropped.
    """
    existing = list((options or {}).get("existing_relations") or [])
    return _run_completion(
        substage=SUBSTAGE_RELATIONS,
        host=host,
        token=token,
        endpoint_name=endpoint_name,
        draft=draft,
        system_prompt=prompts.build_relations_system_prompt(),
        user_prompt=prompts.build_relations_user_prompt(draft, existing),
        items_key="relations",
        key_fn=lambda rel: (
            str(rel.get("label") or "").casefold(),
            str(rel.get("domain") or ""),
            str(rel.get("range") or ""),
        ),
        label_fn=lambda rel: (
            f"{rel.get('domain')} --{rel.get('label')}--> {rel.get('range')}"
        ),
        parse_fn=lambda text: schemas.parse_relations_payload(text, existing),
        refs_fn=schemas.relations_referenced_ids,
        response_format=_completion_response_format(
            schemas.build_relations_response_format, draft
        ),
        finalize_fn=lambda items: schemas.drop_inverse_relations(items, existing),
        options=options,
        on_step=on_step,
    )


@trace_agent(name="owl_generator.attributes", stage="attributes")
def infer_attributes(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    draft: GenerateDraft,
    options: Optional[dict] = None,
    draft_id: Optional[str] = None,
    draft_revision: Optional[int] = None,
    on_step: Optional[Callable[[str], None]] = None,
) -> CompletionResult:
    """Stage 3b: infer datatype attributes (requires relations done).

    **Source-grounded (issue #173 c).** Entities carrying platform-resolved
    ``source_columns`` are mapped per entity in bounded column chunks
    (:func:`_run_grounded_attributes`): the model maps each real column to an
    attribute or explicitly skips it, and the platform checks full coverage —
    a 450-column table never overflows one completion and no attribute is
    invented from a description. Entities without source columns (locked
    anchors, document-only/manual candidates) keep the paged description-
    inferred path (issue #173 a), restricted to their own ids.
    """
    ordering_reason = _ordering_error(draft, SUBSTAGE_ATTRIBUTES)
    if ordering_reason:
        return CompletionResult(
            success=False,
            substage=SUBSTAGE_ATTRIBUTES,
            error=ordering_reason,
            rejected=True,
            rejection_reason=ordering_reason,
        )

    closed = [
        e
        for e in (*draft.existing_anchors, *draft.candidate_entities)
        if e.included
    ]
    grounded = [e for e in closed if e.source_columns]
    ungrounded = [e for e in closed if not e.source_columns]

    parts: List[CompletionResult] = []
    if grounded:
        grounded_result = _run_grounded_attributes(
            host=host,
            token=token,
            endpoint_name=endpoint_name,
            draft=draft,
            entities=grounded,
            options=options,
            on_step=on_step,
        )
        if not grounded_result.success:
            return grounded_result
        parts.append(grounded_result)
    if ungrounded:
        ungrounded_ids = [e.id for e in ungrounded]
        legacy = _run_completion(
            substage=SUBSTAGE_ATTRIBUTES,
            host=host,
            token=token,
            endpoint_name=endpoint_name,
            draft=draft,
            system_prompt=prompts.build_attributes_system_prompt(),
            user_prompt=prompts.build_attributes_user_prompt(draft, ungrounded),
            items_key="attributes",
            key_fn=lambda attr: (
                str(attr.get("label") or "").casefold(),
                str(attr.get("domain") or ""),
            ),
            label_fn=lambda attr: f"{attr.get('domain')}.{attr.get('label')}",
            parse_fn=schemas.parse_attributes_payload,
            refs_fn=schemas.attributes_referenced_ids,
            response_format=schemas.build_attributes_response_format(ungrounded_ids),
            options=options,
            on_step=on_step,
        )
        if not legacy.success:
            return legacy
        parts.append(legacy)

    return _combine_attribute_results(draft, parts, grounded)


def _combine_attribute_results(
    draft: GenerateDraft,
    parts: Sequence[CompletionResult],
    grounded: Sequence[GenerateEntity],
) -> CompletionResult:
    """Merge grounded and description-inferred attribute pages.

    Every attribute on a column-grounded entity must map one of its real
    source columns. The per-chunk check already guarantees this for the
    grounded path; this re-check also catches a stray description-inferred
    attribute the legacy pass might emit for a grounded entity.
    """
    attributes: List[Dict[str, Any]] = []
    seen: set = set()
    steps: List[AgentStep] = []
    usage = _new_usage()
    coverage: Dict[str, Any] = {}
    for part in parts:
        for attr in part.result.get("attributes", []):
            key = (
                str(attr.get("label") or "").casefold(),
                str(attr.get("domain") or ""),
            )
            if key not in seen:
                seen.add(key)
                attributes.append(attr)
        steps.extend(part.steps)
        accumulate_usage(usage, part.usage)
        if part.result.get("coverage"):
            coverage = part.result["coverage"]

    try:
        draft.validate_references(
            schemas.attributes_referenced_ids({"attributes": attributes}),
            context=SUBSTAGE_ATTRIBUTES,
        )
    except DraftValidationError as exc:
        return _completion_failure(
            SUBSTAGE_ATTRIBUTES, steps, usage, str(exc), rejected=True
        )

    grounded_names = {e.id: e.active_source_column_names() for e in grounded}
    for attr in attributes:
        domain = str(attr.get("domain") or "")
        if domain in grounded_names:
            source = str(attr.get("source_column") or "")
            if source not in grounded_names[domain]:
                return _completion_failure(
                    SUBSTAGE_ATTRIBUTES, steps, usage,
                    f"attributes: attribute {attr.get('label')!r} on grounded "
                    f"entity {domain!r} does not map one of its source columns",
                    rejected=True,
                )

    result: Dict[str, Any] = {"attributes": attributes}
    if coverage:
        result["coverage"] = coverage
    return CompletionResult(
        success=True,
        substage=SUBSTAGE_ATTRIBUTES,
        result=result,
        steps=steps,
        usage=usage,
    )


def _grounded_coverage_error(
    chunk: Sequence[Dict[str, str]], page: Dict[str, Any]
) -> str:
    """Reject-only coverage check for one source-grounded attribute chunk.

    Every column in the slice must be either an attribute's ``source_column``
    or an explicitly skipped ``column`` — never both, never neither, and no
    reference to a column outside the slice. This is the platform-owned
    completeness guarantee that replaces trusting a model ``has_more`` flag
    (issue #173 c). Returns a non-empty reason on violation, else ``""``.
    """
    chunk_names = {str(c.get("column") or "") for c in chunk}
    attr_cols = {str(a.get("source_column") or "") for a in page["attributes"]}
    skip_cols = {str(s.get("column") or "") for s in page["skipped_columns"]}
    unknown = sorted((attr_cols | skip_cols) - chunk_names)
    if unknown:
        return (
            "attributes: references column(s) outside the entity's source "
            "slice: " + ", ".join(unknown)
        )
    both = sorted(attr_cols & skip_cols)
    if both:
        return (
            "attributes: column(s) both mapped and skipped: " + ", ".join(both)
        )
    missing = sorted(chunk_names - attr_cols - skip_cols)
    if missing:
        shown = ", ".join(missing[:10]) + (" …" if len(missing) > 10 else "")
        return (
            f"attributes: {len(missing)} source column(s) were neither mapped "
            f"to an attribute nor explicitly skipped: {shown}. Every source "
            "column must be covered or skipped."
        )
    return ""


def _fetch_grounded_attribute_page(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    messages: List[dict],
    response_format: Dict[str, Any],
    trace_name: str,
    usage: Dict[str, int],
    steps: List[AgentStep],
    user_prompt: str,
    accepted_labels: Sequence[str],
    chunk: Sequence[Dict[str, str]],
) -> Tuple[Optional[CompletionResult], Optional[Dict[str, Any]]]:
    """One grounded-attribute chunk, with a single truncation retry.

    Returns ``(failure, None)`` or ``(None, page)``.
    """
    trunc_retries = 0
    while True:
        content, finish_reason, req_err = _completion_call(
            host, token, endpoint_name, messages, response_format,
            trace_name, usage, steps,
        )
        if req_err is not None:
            return _completion_failure(SUBSTAGE_ATTRIBUTES, steps, usage, req_err), None
        if finish_reason == "length":
            if trunc_retries < _MAX_PAGE_TRUNCATION_RETRIES:
                trunc_retries += 1
                messages[-1]["content"] = (
                    user_prompt
                    + "\n\n"
                    + prompts.build_truncated_page_retry_prompt(
                        SUBSTAGE_ATTRIBUTES, accepted_labels
                    )
                )
                continue
            return (
                _completion_failure(
                    SUBSTAGE_ATTRIBUTES, steps, usage,
                    "attributes output was truncated and could not be "
                    "completed; reduce the column chunk size or retry.",
                    safe=True,
                ),
                None,
            )
        try:
            page = schemas.parse_grounded_attributes_payload(content)
        except schemas.SchemaValidationError as exc:
            return (
                _completion_failure(
                    SUBSTAGE_ATTRIBUTES, steps, usage, str(exc), rejected=True
                ),
                None,
            )
        coverage_error = _grounded_coverage_error(chunk, page)
        if coverage_error:
            return (
                _completion_failure(
                    SUBSTAGE_ATTRIBUTES, steps, usage, coverage_error, rejected=True
                ),
                None,
            )
        return None, page


def _run_grounded_attributes(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    draft: GenerateDraft,
    entities: Sequence[GenerateEntity],
    options: Optional[dict],
    on_step: Optional[Callable[[str], None]],
) -> CompletionResult:
    """Map each grounded entity's source columns to attributes, in chunks.

    One bounded LLM call per column chunk; the platform injects the entity id
    as ``domain`` and enforces full column coverage per chunk. A truncated
    chunk gets the same single smaller-page retry as paged completion, then
    fails with a user-safe message. Reject-only throughout.
    """
    options = options or {}
    try:
        chunk_size = int(options.get("attribute_column_chunk_size") or 0)
    except (TypeError, ValueError):
        chunk_size = 0
    if chunk_size <= 0:
        chunk_size = _ATTRIBUTE_COLUMN_CHUNK

    system_prompt = prompts.build_grounded_attributes_system_prompt()
    response_format = schemas.build_grounded_attributes_response_format()
    usage = _new_usage()
    steps: List[AgentStep] = []
    attributes: List[Dict[str, Any]] = []
    seen: set = set()
    total = covered = skipped = 0
    trace_name = "owl_generator.attributes"

    _notify(on_step, "Inferring attributes from source columns…")
    for entity in entities:
        # Review-step exclusions (issue #173 c) are dropped before any LLM
        # call and count as explicitly skipped; only active columns are sent.
        columns = entity.active_source_columns()
        excluded_count = len(entity.source_columns) - len(columns)
        total += excluded_count
        skipped += excluded_count
        accepted_labels: List[str] = []
        n_chunks = -(-len(columns) // chunk_size)
        for chunk_index, start in enumerate(range(0, len(columns), chunk_size), start=1):
            chunk = columns[start : start + chunk_size]
            user_prompt = prompts.build_grounded_attributes_user_prompt(
                entity, chunk, accepted_labels
            )
            messages: List[dict] = [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ]
            _notify(
                on_step,
                f"Inferring attributes… {entity.canonical_label} "
                f"(chunk {chunk_index}/{n_chunks})",
            )
            failure, page = _fetch_grounded_attribute_page(
                host=host,
                token=token,
                endpoint_name=endpoint_name,
                messages=messages,
                response_format=response_format,
                trace_name=trace_name,
                usage=usage,
                steps=steps,
                user_prompt=user_prompt,
                accepted_labels=accepted_labels,
                chunk=chunk,
            )
            if failure is not None:
                return failure
            for attr in page["attributes"]:
                attr = {**attr, "domain": entity.id}
                key = (str(attr.get("label") or "").casefold(), entity.id)
                if key not in seen:
                    seen.add(key)
                    attributes.append(attr)
                    accepted_labels.append(str(attr.get("label") or ""))
            total += len(chunk)
            covered += len({a["source_column"] for a in page["attributes"]})
            skipped += len({s["column"] for s in page["skipped_columns"]})

    return CompletionResult(
        success=True,
        substage=SUBSTAGE_ATTRIBUTES,
        result={
            "attributes": attributes,
            "coverage": {
                "grounded_entities": len(entities),
                "source_columns_total": total,
                "covered": covered,
                "skipped": skipped,
            },
        },
        steps=steps,
        usage=usage,
    )


@trace_agent(name="owl_generator.axioms", stage="axioms")
def infer_axioms(
    *,
    host: str,
    token: str,
    endpoint_name: str,
    draft: GenerateDraft,
    options: Optional[dict] = None,
    draft_id: Optional[str] = None,
    draft_revision: Optional[int] = None,
    on_step: Optional[Callable[[str], None]] = None,
) -> CompletionResult:
    """Stage 3c: infer lightweight axioms (requires attributes done)."""
    return _run_completion(
        substage=SUBSTAGE_AXIOMS,
        host=host,
        token=token,
        endpoint_name=endpoint_name,
        draft=draft,
        system_prompt=prompts.build_axioms_system_prompt(),
        user_prompt=prompts.build_axioms_user_prompt(draft),
        items_key="axioms",
        key_fn=lambda ax: (
            str(ax.get("kind") or ""),
            str(ax.get("subject") or ""),
            str(ax.get("object") or ""),
        ),
        label_fn=lambda ax: (
            f"{ax.get('subject')} --{ax.get('kind')}--> {ax.get('object')}"
        ),
        parse_fn=lambda text: schemas.parse_axioms_payload(
            text, existing_parents=draft.existing_parents()
        ),
        refs_fn=schemas.axioms_referenced_ids,
        response_format=_completion_response_format(
            schemas.build_axioms_response_format, draft
        ),
        finalize_fn=lambda items: schemas.drop_multi_parent_subclass_axioms(
            items, draft.existing_parents()
        ),
        options=options,
        on_step=on_step,
    )
