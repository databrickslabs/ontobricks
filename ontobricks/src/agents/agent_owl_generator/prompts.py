"""Prompt-first stage prompts for the staged owl-generator.

Naming rules, orphan avoidance, domain/range completeness, and class-count
guidance are stated **up front** in each stage's system prompt. Deterministic
validation still runs afterwards but is reject-only (see
:mod:`agents.agent_owl_generator.schemas` and
:meth:`GenerateDraft.validate_references`).

Every prompt is JSON-output only — the staged agent produces bounded
structured records addressed by stable entity id, never free-text Turtle.
"""

from __future__ import annotations

from typing import List, Optional, Sequence

from back.objects.ontology.generate.GenerateDraft import GenerateDraft, GenerateEntity

# Explicit zero-new-candidate contract (live-bug fix): stated unconditionally
# and prominently in Stage 1's system prompt, right after the anchors listing.
# Root cause of the live failure this fixes: a session whose every selected
# table's core entity was already a locked anchor gave the model NO new
# grounded candidate. The prompt said "JSON only" but never defined what to
# return in that case, so the model replied with prose/refusal instead of a
# structured answer, and detect_entities correctly rejected it as malformed
# JSON — a confusing failure for a case that should always succeed. This is a
# prompt-only fix: the reject-only architecture and the schema (which already
# accepts `{"candidate_entities": []}`) are unchanged — no post-validation
# rewrite/re-prompt loop is introduced.
_ZERO_CANDIDATE_CONTRACT = """\
# ZERO-NEW-CANDIDATE CONTRACT (CRITICAL — READ BEFORE ANSWERING)
Existing ontology entities (listed above, if any) are valid CONTEXT for your
reasoning — they are NOT candidates and must never be re-emitted. If, after
reviewing the metadata and any ready document, every real-world entity the
domain needs is already one of those locked anchors — or no genuinely NEW
grounded entity exists at all — that is a normal, SUCCESSFUL outcome, not an
error. In that case you MUST return exactly:
{"candidate_entities": []}
Do NOT explain why the list is empty. Do NOT refuse or apologize. Do NOT
write prose, a summary, or a markdown code fence — the empty JSON object
above, verbatim, is the entire (and complete) answer."""

# Shared naming constraints, stated once and injected into every stage prompt.
_NAMING_RULES = """\
# NAMING RULES (CRITICAL — NO EXCEPTIONS)
• Classes: PascalCase (Customer, SalesOrder).
• Object/data properties: lowerCamelCase (placesOrder, orderDate).
• No spaces, underscores, hyphens, or escapes in local names.
• NEVER embed the domain or range class name inside a property name
  (❌ hasPersonName / orderContainsItem — ✅ hasName / contains)."""


# ---------------------------------------------------------------------------
# Stage 1 — detection
# ---------------------------------------------------------------------------

# Detection at scale (issue #173): every metadata/document tool result is
# bounded, so the model must know how to reach the rest of a wide table or a
# large document instead of assuming the first page is everything.
_LARGE_SOURCES_RULE = """\
# READING LARGE SOURCES (BOUNDED TOOL RESULTS)
• get_metadata returns an OUTLINE: per table its column_count and only the
  first column names. When column_count is larger than the names shown, read
  the rest with get_table_columns(table_name, offset, limit) until has_more is
  false — a wide table often holds several entities (customer_*, order_*, …).
• read_document returns a large document's OUTLINE (section titles with
  character offsets) and its first characters. Read the sections that name
  business entities with read_document_chunk(filename, offset, limit).
• Every tool result states what it shows ("N of M"); never assume the first
  page is the whole source."""

# Paged detection finalization (issue #173) — same contract as the Stage-3
# completion pages (`_PAGINATION_RULE`).
_DETECTION_PAGINATION_RULE = """\
# PAGED OUTPUT (BOUNDED — CRITICAL)
The full candidate list may not fit in one response. Emit a bounded page of
COMPLETE candidates (keep descriptions and evidence excerpts short) and set
"has_more": true when more candidates remain — you will be asked for the next
page. Never cut a candidate mid-record. Set "has_more": false on the last
page. Do not re-emit candidates you already returned."""

# Source-grounded attributes (issue #173 c): the model names each candidate's
# source table(s) and optional column-name prefixes; the platform resolves the
# actual columns from the selected metadata. Bounded output — never a column
# list, so a 450-column table cannot overflow the completion.
_SOURCE_GROUNDING_RULE = """\
# SOURCE GROUNDING (CRITICAL FOR THE NEXT STAGE)
For every candidate grounded in one or more tables, set "source_tables" to the
FULL table name(s) (catalog.schema.table) it comes from. A later stage maps
that entity's real columns to attributes, so this is how it knows which
columns belong to the entity.
• When a wide table holds SEVERAL entities (customer_*, order_*, invoice_*, …),
  also set "column_prefixes" to the column-name prefixes that identify THIS
  entity's columns (e.g. ["customer"] for customer_id, customer_name, …). Only
  columns starting with one of those prefixes are attached to the entity.
• When the whole table describes ONE entity, omit "column_prefixes" (all its
  columns are attached).
• A candidate grounded only in a document (no table) has "source_tables": [].
Never list column names yourself — name the tables and prefixes only."""


def _anchor_lines(existing_anchors: Sequence[GenerateEntity]) -> str:
    lines = []
    for anchor in existing_anchors:
        alt = ", ".join(anchor.alternate_labels)
        suffix = f" (also known as: {alt})" if alt else ""
        lines.append(f"  • {anchor.canonical_label} [{anchor.id}]{suffix}")
    return "\n".join(lines)


def build_detection_system_prompt(
    *, existing_anchors: Sequence[GenerateEntity] = ()
) -> str:
    """System prompt for Stage 1 candidate-entity detection.

    Lists the locked anchors (canonical + alternate labels) so the model
    deduplicates against them and never re-proposes an existing entity.
    """
    anchors_block = _anchor_lines(existing_anchors)
    if anchors_block:
        anchors_section = (
            "# EXISTING ONTOLOGY ENTITIES (LOCKED ANCHORS — DO NOT RE-PROPOSE)\n"
            "These already exist. Never return any of them (or any of their "
            "alternate labels) as a NEW candidate:\n"
            f"{anchors_block}\n"
        )
    else:
        anchors_section = (
            "# EXISTING ONTOLOGY ENTITIES\nThe ontology is currently empty.\n"
        )

    return f"""\
You are an ontology engineer performing ENTITY DETECTION only.

Read the selected table, view, and Unity Catalog metric-view metadata and
the READY parsed documents (use your tools) and propose the real-world
ENTITIES (classes) the domain needs. You do
NOT design relations, attributes, or axioms — that happens in a later, human-
reviewed stage. Propose one class per real-world entity; never a class per
column or per attribute value.

# UNITY CATALOG METRIC VIEWS
A source with object_kind "metric_view" is a semantic metric view, not a
flat table. Columns carry role "dimension" or "measure":
• Dimensions (region, customer_id, store, month, …) identify real-world
  entities. Propose a candidate class for each distinct business entity a
  dimension represents, unless it is already a locked anchor.
• Measures (revenue, order_count, total_sales, …) are numeric facts ABOUT
  those entities. NEVER propose a class named after a measure.
• Do not skip a metric view or treat it as empty schema. An empty
  candidate_entities list is valid only when every dimension entity is already
  an anchor.

{anchors_section}
{_ZERO_CANDIDATE_CONTRACT}

# SYNONYMS
Any synonym you find in metadata comments or document text (e.g. "Client" for
"Customer") is an ALTERNATE LABEL of a single candidate — put it in
`alternate_labels`, NEVER as a separate candidate entity and NEVER only in the
description prose.

{_NAMING_RULES}

{_LARGE_SOURCES_RULE}

{_SOURCE_GROUNDING_RULE}

{_DETECTION_PAGINATION_RULE}

# OUTPUT (JSON ONLY — NO PROSE, NO CODE FENCES)
Your ENTIRE reply is ONLY the JSON object below. The FIRST CHARACTER of your
reply MUST be `{{`. Never precede it with an analysis section, step-by-step
reasoning, a "Here is my answer" preamble, or any other sentence — even
after you finish gathering context with tools, go straight to the JSON.
Return a single JSON object:
{{"candidate_entities": [
  {{"canonical_label": "Carrier",
    "description": "Company that ships an Order to a Customer.",
    "type_hint": "class",
    "evidence": [{{"source": "spec.pdf", "excerpt": "Order ships via Carrier."}}],
    "alternate_labels": ["Shipper", "Freight Company"],
    "source_tables": ["main.sales.shipment"],
    "column_prefixes": ["carrier"]}}
], "has_more": false}}
Prefer 8–25 candidates for a typical domain; hard cap 40. Ground every
candidate in the metadata or a ready document. If nothing new is grounded
(see the ZERO-NEW-CANDIDATE CONTRACT above), return
{{"candidate_entities": []}} instead — an empty list is a complete, valid
answer, never an error to explain."""


def _detection_pass_block(
    pass_index: int,
    pass_count: int,
    already_detected: Sequence[str],
    candidate_budget: Optional[int],
) -> List[str]:
    """Header for one pass of a multi-pass detection run (issue #173): the
    selection is split into table groups (plus one documents pass), and
    candidates from earlier passes are context, never re-proposed."""
    parts = [
        f"DETECTION PASS {pass_index} of {pass_count}: the selection is too large "
        "for one pass, so it is split into related table groups (documents are "
        "read in their own pass). Detect the entities grounded in THIS pass's "
        "sources only."
    ]
    if candidate_budget:
        parts.append(f"Propose at most {candidate_budget} NEW candidates in this pass.")
    if already_detected:
        parts.append(
            "Already detected in earlier passes (context only — do NOT re-propose "
            "them or their synonyms): " + ", ".join(already_detected)
        )
    return parts


def build_detection_user_prompt(
    *,
    guidelines: str,
    selected_tables: Sequence[str],
    selected_docs: Sequence[str],
    pass_index: int = 1,
    pass_count: int = 1,
    already_detected: Sequence[str] = (),
    candidate_budget: Optional[int] = None,
) -> str:
    parts = []
    if pass_count > 1:
        parts += _detection_pass_block(
            pass_index, pass_count, already_detected, candidate_budget
        )
    if selected_tables:
        parts.append(f"Selected tables: {', '.join(selected_tables)}")
    if selected_docs:
        parts.append(f"Selected documents: {', '.join(selected_docs)}")
    parts.append(
        "Guidelines: "
        + (guidelines or "Detect the core entities of the domain.")
    )
    parts.append(
        "Use get_metadata (outline) / get_table_columns / get_table_detail to "
        "inspect tables, views, and metric views (object_kind + column roles) and "
        "list_documents / read_document / read_document_chunk to read READY "
        "documents, then return the candidate_entities JSON."
    )
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# Stage 3 — completion (relations / attributes / axioms)
# ---------------------------------------------------------------------------


def _entity_catalog(
    draft: GenerateDraft, entities: Optional[Sequence[GenerateEntity]] = None
) -> str:
    """The closed, id-addressed entity set completion may reference.

    Only locked anchors and *included* candidates appear — excluded
    candidates are deliberately absent (they are outside the closure and any
    reference to them is rejected). Alternate labels are surfaced as lexical
    evidence for naming heuristics. ``entities`` overrides the set (used by
    the source-grounded attribute path to show only the entities that still
    need description-inferred attributes).

    **Bare-id rendering (live-bug fix).** The id is rendered as a plain
    ``id: <value>`` field, never bracketed (``[<value>]``) or quoted. A
    bracketed id (e.g. ``[Agent]``) previously caused a live failure: the
    old catalog rendered ``  • [Agent] Agent`` and the closure rule said
    "reference entities ONLY by the ids listed above" — the model copied the
    bracketed token verbatim as the `domain`/`range` value, and
    :meth:`GenerateDraft.validate_references` (which compares against the
    bare id from :meth:`GenerateDraft.closed_entity_ids`) rejected every
    single reference. There is nothing left in this rendering a model could
    mistake for part of the id value itself.
    """
    lines = []
    pool = (
        entities
        if entities is not None
        else (*draft.existing_anchors, *draft.candidate_entities)
    )
    for entity in pool:
        if not entity.included:
            continue
        alt = ", ".join(entity.alternate_labels)
        alt_suffix = f" | alt: {alt}" if alt else ""
        desc = f" — {entity.description}" if entity.description else ""
        parent_line = f"\n  parent: {entity.parent}" if entity.parent else ""
        lines.append(
            f"- id: {entity.id}\n  label: {entity.canonical_label}"
            f"{alt_suffix}{desc}{parent_line}"
        )
    return "\n".join(lines)


_CLOSURE_RULE = (
    "You MUST reference entities ONLY by the exact bare id value shown "
    "after `id:` in the closed entity set below — copy that value exactly, "
    "character for character, with NO brackets and NO quotes around it, "
    "and NEVER substitute the label text instead. For example, if the "
    "catalog shows `id: Agent` / `label: Agent`, the value you must use is "
    "Agent — never [Agent], never \"Agent\", and never a paraphrase of the "
    "label. NEVER invent a new entity or a new id. Any output referencing "
    "an id not listed above — including a bracketed or quoted form of a "
    "valid id — will be rejected."
)


# Paged-output contract (issue #173): a substage's full answer can exceed the
# endpoint's ~8k-token output budget (a wide table's attributes, a large
# draft's relations). The model emits one bounded page and sets ``has_more``
# when items remain; the orchestrator asks for the next page until it is
# false. Shared by the three completion system prompts.
_PAGINATION_RULE = """\
# PAGED OUTPUT (BOUNDED — CRITICAL)
The COMPLETE answer may not fit in one response. Emit a bounded page of
COMPLETE items and set "has_more": true when more items remain — you will be
asked for the next page. Never cut an item mid-record. Set "has_more": false
on the last page (or when nothing remains). Do not re-emit items you already
returned on an earlier page."""


_MAX_EMITTED_KEYS = 1000


def _emitted_keys_block(emitted_keys: Sequence[str]) -> str:
    """Compact already-emitted key list for continuation/retry prompts.

    The raw page JSON is deliberately NOT re-injected (review of issue #173:
    16 pages x ~8k tokens of history would die on the input cap the same
    way the single-shot answer died on the output cap). One short key per
    item gives the model exactly what it must not repeat.

    ~1000 keys is roughly 7k input tokens, so a 40-entity draft (~600
    attributes) fits whole; past the cap the most recent keys are kept and
    the cross-page dedupe is the backstop."""
    keys = list(emitted_keys)
    lines = []
    if len(keys) > _MAX_EMITTED_KEYS:
        lines.append(f"  - … {len(keys) - _MAX_EMITTED_KEYS} earlier items")
        keys = keys[-_MAX_EMITTED_KEYS:]
    return "\n".join(lines + [f"  - {k}" for k in keys])


def build_continuation_user_prompt(
    substage: str, emitted_keys: Sequence[str]
) -> str:
    """Continuation turn asking for the next page of a completion substage.

    Carries the compact emitted-key list (never the raw prior pages) so the
    model knows what NOT to re-emit without dying on the input cap."""
    return (
        f"Earlier pages of {substage} were already received. Emit the NEXT "
        "page — only NEW items. "
        "Items already emitted (do NOT re-emit any of them):\n"
        f"{_emitted_keys_block(emitted_keys)}\n"
        'Same JSON shape; set "has_more": true only if more items remain '
        "after this page."
    )


def build_truncated_page_retry_prompt(
    substage: str, emitted_keys: Sequence[str] = ()
) -> str:
    """Re-ask for the current page with fewer items after a length truncation.

    The truncated output is discarded and NOT shown to the model (same
    input-cap rationale as the continuation path), so the prompt says so
    instead of referring to a page the model cannot see."""
    done = (
        "Items already emitted (do NOT re-emit any of them):\n"
        f"{_emitted_keys_block(emitted_keys)}\n"
        if emitted_keys
        else ""
    )
    return (
        f"Your last page of {substage} exceeded the output limit and was "
        "discarded. Emit that page again with FEWER items — a smaller page "
        f'is fine; set "has_more": true if items remain.\n{done}JSON only.'
    )


def build_relations_system_prompt() -> str:
    return f"""\
You are an ontology engineer inferring OBJECT-PROPERTY RELATIONS between a
fixed, closed set of entities.

{_CLOSURE_RULE}

{_NAMING_RULES}
• One fact = ONE relation. Never emit a relation AND its inverse
  (handles vs handled, settles vs settledBy, owns vs ownedBy, hasX vs isXOf),
  and never a paraphrase of the same fact in either direction (settledBy
  and isSettledBy are the same relation). Use the active voice (settles,
  not isSettledBy).
• Distinct business facts between the same two entities are allowed
  (Customer places Order AND Customer cancels Order).
• Never restate a relation listed under EXISTING OBJECT PROPERTIES, in
  either direction or as a paraphrase — only add genuinely new facts.

{_PAGINATION_RULE}

# OUTPUT (JSON ONLY — NO PROSE, NO CODE FENCES)
{{"relations": [
  {{"label": "placesOrder", "domain": "<entity_id>", "range": "<entity_id>",
    "evidence": "short justification"}}
], "has_more": false}}"""


def build_attributes_system_prompt() -> str:
    return f"""\
You are an ontology engineer inferring DATATYPE ATTRIBUTES for a fixed, closed
set of entities.

{_CLOSURE_RULE}

{_NAMING_RULES}
• Each attribute has an xsd datatype (xsd:string, xsd:integer, xsd:date, …).
• Exclude surrogate keys, audit columns, and foreign keys already carried by
  relations.

{_PAGINATION_RULE}

# OUTPUT (JSON ONLY — NO PROSE, NO CODE FENCES)
{{"attributes": [
  {{"label": "orderDate", "domain": "<entity_id>", "datatype": "xsd:date",
    "evidence": "short justification"}}
], "has_more": false}}"""


def build_axioms_system_prompt() -> str:
    return f"""\
You are an ontology engineer inferring lightweight OWL AXIOMS over a fixed,
closed set of entities.

{_CLOSURE_RULE}

# RULES
• kind ∈ {{subClassOf, disjointWith, equivalentClass}}.
• Prefer OWL 2 EL-like modelling; add an axiom only when justified.
• Never make a class disjoint from its own subclass.
• Single inheritance only: each class may have at most ONE subClassOf parent.
• If an entity already lists a parent in the closed entity set (or under
  EXISTING SUBCLASS AXIOMS), do NOT emit a subClassOf axiom for that
  subject — neither a second parent nor a restatement. The ontology model
  cannot represent multiple inheritance.
• Never emit two subClassOf axioms with the same subject.

{_PAGINATION_RULE}

# OUTPUT (JSON ONLY — NO PROSE, NO CODE FENCES)
{{"axioms": [
  {{"kind": "subClassOf", "subject": "<entity_id>", "object": "<entity_id>"}}
], "has_more": false}}"""


# Prior substage results are shown to later substages as context. Past this
# many items the full dict is replaced by a count summary (issue #173 review):
# embedding e.g. 449 attributes verbatim pushed the axioms input to ~67k chars.
# The closed entity set already carries every id; the prior items only need to
# be restated when few enough to fit comfortably.
_PRIOR_RESULTS_MAX_ITEMS = 60


def _prior_results_block(draft: GenerateDraft, substages: Sequence[str]) -> str:
    lines = []
    for substage in substages:
        checkpoint = draft.completion_checkpoints.get(substage) or {}
        result = checkpoint.get("result")
        if checkpoint.get("status") != "done" or not result:
            continue
        items = result.get(substage) if isinstance(result, dict) else None
        if isinstance(items, list) and len(items) > _PRIOR_RESULTS_MAX_ITEMS:
            lines.append(
                f"Already computed {substage}: {len(items)} items (summary only "
                "— too many to list; reference the closed entity set, do not "
                "restate them)."
            )
        else:
            lines.append(f"Already computed {substage}: {result}")
    return "\n".join(lines)


# Trailing instruction wording (live-verification finding, this revision).
# Live probing of `databricks-claude-sonnet-5` while verifying the
# id-bracketing fix surfaced a SEPARATE quirk this same revision exposes:
# once a completion substage sends `response_format` (it never did before
# this fix), a trailing user-turn instruction phrased "Return the <X>
# JSON." sometimes makes the model double-encode its answer — it puts a
# JSON *string* containing the real answer as the value of the top-level
# array key instead of the array itself (e.g.
# ``{"relations": "{\"relations\": [...]}"}"``), which fails
# `parse_relations_payload`'s `'relations' must be a list` check. Reworded
# to "Now infer and provide the <x>." (verified live to answer correctly,
# repeatably) — a wording-only prompt change, not a parsing workaround: no
# lenient/tolerant parsing was added for the double-encoded shape, and
# `validate_references`/reject-only stay unweakened either way.
def _existing_relations_block(existing_relations: Sequence[dict]) -> str:
    lines = [
        f"- {rel.get('domain')} --{rel.get('label')}--> {rel.get('range')}"
        for rel in existing_relations
    ]
    if not lines:
        return ""
    return (
        "EXISTING OBJECT PROPERTIES (already in the ontology — do not "
        "restate, invert, or paraphrase):\n" + "\n".join(lines) + "\n\n"
    )


def build_relations_user_prompt(
    draft: GenerateDraft, existing_relations: Sequence[dict] = ()
) -> str:
    return (
        "Closed entity set (reference ONLY these ids):\n"
        f"{_entity_catalog(draft)}\n\n"
        f"{_existing_relations_block(existing_relations)}"
        "Now infer and provide the relations."
    )


def build_attributes_user_prompt(
    draft: GenerateDraft, entities: Optional[Sequence[GenerateEntity]] = None
) -> str:
    prior = _prior_results_block(draft, ("relations",))
    prior_section = f"\n{prior}\n" if prior else "\n"
    return (
        "Closed entity set (reference ONLY these ids):\n"
        f"{_entity_catalog(draft, entities)}\n"
        f"{prior_section}"
        "\nNow infer and provide the attributes."
    )


# ---------------------------------------------------------------------------
# Stage 3 — source-grounded attributes (issue #173 c)
# ---------------------------------------------------------------------------
#
# One entity, one chunk of its platform-resolved source columns per call. The
# model maps each column to a datatype attribute or explicitly skips it; the
# platform injects the entity id and checks full column coverage afterwards.
# Input and output are both bounded by the chunk size, so a 450-column table
# never overflows a single completion.

_GROUNDED_ATTRIBUTES_RULES = """\
# COLUMN MAPPING (CRITICAL)
You are given ONE entity and a slice of its real source columns. For EVERY
column in the slice, do exactly one of:
• Map it to a datatype attribute: emit {"label", "datatype", "source_column"}
  where "source_column" is the column name EXACTLY as shown. Derive the
  attribute label from the column (lowerCamelCase, drop the entity prefix),
  and the xsd datatype from the column type (string→xsd:string, int/bigint→
  xsd:integer, decimal/double/float→xsd:decimal, date→xsd:date, timestamp→
  xsd:dateTime, boolean→xsd:boolean).
• OR explicitly skip it: emit {"column", "reason"} in "skipped_columns".
  Skip surrogate keys, audit columns (created_at/updated_at/…), and foreign
  keys already carried by a relation — give a short reason.
Every column in the slice MUST appear exactly once, as an attribute's
"source_column" or as a skipped "column". Never invent an attribute without a
source column, never reference a column that is not in the slice, and never
re-emit an attribute already listed under ACCEPTED ATTRIBUTES."""


def build_grounded_attributes_system_prompt() -> str:
    return f"""\
You are an ontology engineer mapping ONE entity's real source columns to
DATATYPE ATTRIBUTES. The entity id is fixed — every attribute you emit belongs
to it (the platform sets the domain; do not emit a domain field).

{_NAMING_RULES}
• Each attribute has an xsd datatype (xsd:string, xsd:integer, xsd:date, …).

{_GROUNDED_ATTRIBUTES_RULES}

# OUTPUT (JSON ONLY — NO PROSE, NO CODE FENCES)
{{"attributes": [
  {{"label": "orderDate", "datatype": "xsd:date",
    "source_column": "order_start_date", "evidence": "short justification"}}
],
"skipped_columns": [
  {{"column": "order_id", "reason": "surrogate key"}}
]}}"""


def _grounded_column_lines(columns: Sequence[dict]) -> str:
    return "\n".join(
        f"- column: {c.get('column')} | type: {c.get('type') or 'string'}"
        + (f" | comment: {c['comment']}" if c.get("comment") else "")
        for c in columns
    )


def build_grounded_attributes_user_prompt(
    entity: GenerateEntity,
    columns: Sequence[dict],
    accepted_labels: Sequence[str] = (),
) -> str:
    """One bounded attribute call: the entity, its column slice, and the
    attribute labels already accepted for it (so chunks never repeat)."""
    accepted = (
        "ACCEPTED ATTRIBUTES (do NOT re-emit any of them):\n"
        + "\n".join(f"  - {label}" for label in accepted_labels)
        + "\n\n"
        if accepted_labels
        else ""
    )
    desc = f"\n  description: {entity.description}" if entity.description else ""
    return (
        f"Entity:\n- id: {entity.id}\n  label: {entity.canonical_label}{desc}\n\n"
        f"{accepted}"
        f"SOURCE COLUMNS ({len(columns)} — map or skip EVERY one):\n"
        f"{_grounded_column_lines(columns)}\n\n"
        "Now map these columns to attributes (or skip them)."
    )


def _existing_subclass_block(draft: GenerateDraft) -> str:
    lines = [
        f"- {subject} subClassOf {parent}"
        for subject, parent in draft.existing_parents().items()
    ]
    if not lines:
        return ""
    return (
        "EXISTING SUBCLASS AXIOMS (already in the ontology — do not add "
        "another parent for these subjects; single inheritance only):\n"
        + "\n".join(lines)
        + "\n\n"
    )


def build_axioms_user_prompt(draft: GenerateDraft) -> str:
    prior = _prior_results_block(draft, ("relations", "attributes"))
    prior_section = f"\n{prior}\n" if prior else "\n"
    return (
        "Closed entity set (reference ONLY these ids):\n"
        f"{_entity_catalog(draft)}\n"
        f"{prior_section}"
        f"{_existing_subclass_block(draft)}"
        "\nNow infer and provide the axioms."
    )
