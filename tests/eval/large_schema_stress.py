"""Large-schema stress harness for the staged ontology Generate flow (#173).

Issue #173 reports Generate failing on wide tables (164 / 360 / 400+
columns) and on 100+ tables. This harness runs the REAL production entry
points — ``staged.detect_entities`` followed by ``infer_relations`` ->
``infer_attributes`` -> ``infer_axioms``, chained through draft checkpoints
exactly like ``GenerateWorkflow.run_completion`` — on synthetic schemas of
those shapes, and reports per stage where (and why) a run stops.

The LLM call is only *observed*, never altered: every
``staged.call_serving_endpoint`` call is wrapped to record its stage, input
size, ``finish_reason`` and token usage. That answers the question the
offline contract cannot: on a real endpoint, which stage fails first, and
does the paged completion actually page?

Live (needs a Databricks Foundation Model endpoint)::

    uv run --frozen python tests/eval/large_schema_stress.py \\
        --host "$DATABRICKS_HOST" --token "$DATABRICKS_TOKEN" \\
        --endpoint databricks-claude-sonnet-4 [--scenario wide_table_360] \\
        [--mlflow-experiment /Shared/ontobricks/agents/owl_generator]

With ``--mlflow-experiment`` the per-scenario metrics and the full JSON
report are logged to one MLflow run whose URI is printed — the evidence
the AI-feature eval gate asks for. The host and token are never logged.

Offline, :func:`run_scenario` accepts an ``llm`` callable in place of the
real endpoint (see ``tests/eval/test_large_schema_stress.py``).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from agents.agent_owl_generator import staged  # noqa: E402
from back.objects.ontology.generate.GenerateDraft import (  # noqa: E402
    CHECKPOINT_DONE,
    GenerateDraft,
)

# name -> (table count, columns per table). Shapes taken from #173; the
# acceptance list for the detection-at-scale fix adds wide_table_450 and
# doc_only_large (0 tables + one comprehensive attached document).
SCENARIOS: Dict[str, tuple] = {
    "wide_table_164": (1, 164),
    "wide_table_360": (1, 360),
    "wide_table_450": (1, 450),
    "many_tables_100x18": (100, 18),
    "doc_only_large": (0, 0),
}
# name -> characters of the synthetic business document attached to the run.
DOCUMENT_SCENARIOS: Dict[str, int] = {"doc_only_large": 300_000}
_DOCUMENT_NAME = "business_spec.md"

_ENTITY_BASES = [
    "customer",
    "order",
    "order_line",
    "invoice",
    "payment",
    "shipment",
    "carrier",
    "warehouse",
    "product",
    "supplier",
    "contract",
    "claim",
    "policy",
    "agent",
    "branch",
    "employee",
    "department",
    "account",
    "transaction",
    "vehicle",
    "route",
    "port",
    "container",
    "insurer",
    "region",
]
_TABLE_SUFFIXES = ["", "_history", "_snapshot", "_audit"]
_COLUMN_STEMS = [
    "code",
    "name",
    "status",
    "type",
    "category",
    "amount",
    "currency",
    "quantity",
    "weight",
    "volume",
    "start_date",
    "end_date",
    "created_at",
    "updated_at",
    "country",
    "city",
    "postal_code",
    "score",
    "rate",
    "flag",
]
_COLUMN_TYPES = [
    "string",
    "string",
    "string",
    "string",
    "string",
    "decimal(18,2)",
    "string",
    "int",
    "double",
    "double",
    "date",
    "date",
    "timestamp",
    "timestamp",
    "string",
    "string",
    "string",
    "double",
    "double",
    "boolean",
]

_SUBSTAGES = (
    ("relations", staged.infer_relations),
    ("attributes", staged.infer_attributes),
    ("axioms", staged.infer_axioms),
)


def _columns(table: str, count: int, peers: List[str]) -> List[Dict[str, str]]:
    """``count`` plausible columns: a key, FKs to peer tables, then
    ``<subject>_<stem>`` columns cycling through the entity vocabulary so a
    wide table reads like a real denormalised fact table."""
    cols = [{"name": f"{table}_id", "type": "bigint", "comment": "Primary key"}]
    cols += [
        {"name": f"{peer}_id", "type": "bigint", "comment": f"FK to {peer}"}
        for peer in peers
    ]
    i = 0
    while len(cols) < count:
        subject = _ENTITY_BASES[(i // len(_COLUMN_STEMS)) % len(_ENTITY_BASES)]
        stem_idx = i % len(_COLUMN_STEMS)
        name = f"{subject}_{_COLUMN_STEMS[stem_idx]}"
        if i >= len(_ENTITY_BASES) * len(_COLUMN_STEMS):
            name = f"{name}_{i // (len(_ENTITY_BASES) * len(_COLUMN_STEMS))}"
        cols.append({"name": name, "type": _COLUMN_TYPES[stem_idx], "comment": ""})
        i += 1
    return cols[:count]


def synthetic_metadata(n_tables: int, n_cols: int) -> Dict[str, Any]:
    """Domain metadata in the shape ``agents.tools.metadata`` reads."""
    names = [f"{base}{suffix}" for suffix in _TABLE_SUFFIXES for base in _ENTITY_BASES][
        :n_tables
    ]
    if n_tables == 1:
        names = ["shipment_fact"]
    tables = []
    for idx, name in enumerate(names):
        peers = (
            [names[(idx + k) % len(names)] for k in (1, 2)] if len(names) > 2 else []
        )
        tables.append(
            {
                "name": name,
                "full_name": f"main.stress.{name}",
                "comment": f"Synthetic {name} table ({n_cols} columns)",
                "columns": _columns(name, n_cols, peers),
            }
        )
    return {"tables": tables}


class _CallRecorder:
    """Wraps ``call_serving_endpoint``: forwards every call unchanged and
    records, per ``trace_name`` stage, the input size and the response's
    ``finish_reason`` / usage."""

    def __init__(self, target: Callable[..., Dict[str, Any]]):
        self._target = target
        self.calls: List[Dict[str, Any]] = []

    def __call__(self, host, token, endpoint_name, messages, **kwargs):
        input_chars = sum(len(str(m.get("content") or "")) for m in messages)
        resp = self._target(host, token, endpoint_name, messages, **kwargs)
        choice = (resp.get("choices") or [{}])[0]
        usage = resp.get("usage") or {}
        self.calls.append(
            {
                "stage": str(kwargs.get("trace_name", "")).rsplit(".", 1)[-1],
                "input_chars": input_chars,
                "messages": len(messages),
                "finish_reason": choice.get("finish_reason"),
                "prompt_tokens": int(usage.get("prompt_tokens") or 0),
                "completion_tokens": int(usage.get("completion_tokens") or 0),
            }
        )
        return resp

    def stage_stats(self, stage: str) -> Dict[str, int]:
        calls = [c for c in self.calls if c["stage"] == stage]
        return {
            "llm_calls": len(calls),
            "truncated_calls": sum(c["finish_reason"] == "length" for c in calls),
            "max_input_chars": max((c["input_chars"] for c in calls), default=0),
            "max_messages": max((c["messages"] for c in calls), default=0),
            "prompt_tokens": sum(c["prompt_tokens"] for c in calls),
            "completion_tokens": sum(c["completion_tokens"] for c in calls),
        }


def synthetic_document(chars: int) -> str:
    """A long business specification: numbered sections, one per entity,
    padded with descriptive text to ``chars`` characters — the "0 tables +
    a very comprehensive document" report from #173."""
    sections = []
    for i, base in enumerate(_ENTITY_BASES, start=1):
        label = "".join(w.capitalize() for w in base.split("_"))
        body = (
            f"A {label} is a core business object. Each {label} has a code, a "
            f"status and a lifecycle; operations reference the {label} when an "
            "Order ships, an Invoice is paid or a Claim is filed. "
        )
        sections.append(f"## {i // 10 + 1}.{i % 10 + 1} {label}\n\n{body * 4}\n")
    text = "# Business specification\n\n" + "\n".join(sections)
    filler = "\n\n## Appendix\n\n" + (
        "Operational notes without new entities. " * 50 + "\n"
    )
    while len(text) < chars:
        text += filler
    return text[:chars]


class _DocumentService:
    """In-memory stand-in for ``DocumentParseService`` (read-only surface the
    detection document tools use), so document scenarios run without a
    registry — offline and live alike; only the LLM is ever remote."""

    def __init__(self, documents: Dict[str, str]):
        self._documents = documents

    def list_documents(self, _folder: str, _version: str) -> List[Dict[str, Any]]:
        return [
            {
                "filename": name,
                "size_bytes": len(text),
                "parse_status": "ready",
                "parser": "stub",
            }
            for name, text in self._documents.items()
        ]

    def read_document(
        self, _folder, _version, filename, max_chars=None
    ) -> Dict[str, Any]:
        text = self._documents.get(filename, "")
        content = text if max_chars is None else text[:max_chars]
        return {
            "filename": filename,
            "content": content,
            "size": len(text),
            "truncated": len(content) < len(text),
            "parsed_with": "stub",
            "parse_status": "ready",
        }


def _document_patch(documents: Dict[str, str]):
    from agents.tools import documents as document_tools

    service = _DocumentService(documents)
    return patch.object(
        document_tools, "_document_scope", return_value=(service, "stress", "1")
    )


def detection_visibility(
    metadata: Dict[str, Any], documents: Dict[str, str]
) -> Dict[str, int]:
    """What Stage-1 detection is shown, measured with the REAL bounded tools
    and pass planner (deterministic — no LLM).

    ``silent_truncations`` counts tables/columns hidden from the outline
    WITHOUT a note naming the tool that reads them: it must be 0 (#173:
    "never truncate silently"). Every column stays reachable through
    ``get_table_columns``, so ``columns_reachable == columns_total``."""
    from agents.tools.context import ToolContext
    from agents.tools.documents import tool_read_document_bounded
    from agents.tools.metadata import tool_get_metadata_outline, tool_get_table_columns

    ctx = ToolContext(host="", token="", metadata=metadata)
    tables = metadata.get("tables") or []
    outline_raw = tool_get_metadata_outline(ctx) if tables else "{}"
    outline = json.loads(outline_raw)
    shown = outline.get("tables") or []
    silent = 0 if len(shown) == len(tables) or outline.get("has_more") else 1
    silent += sum(
        1 for t in shown if t["column_count"] > len(t["columns"]) and "_note" not in t
    )
    widest = max(tables, key=lambda t: len(t.get("columns") or []), default=None)
    column_page = (
        tool_get_table_columns(ctx, table_name=widest["full_name"]) if widest else ""
    )
    passes = staged._plan_detection_passes(tables, list(documents))
    with _document_patch(documents):
        first_reads = [
            tool_read_document_bounded(ctx, filename=name) for name in documents
        ]
    return {
        "tables_total": len(tables),
        "tables_in_outline": len(shown),
        "columns_total": sum(len(t.get("columns") or []) for t in tables),
        "column_names_in_outline": sum(len(t["columns"]) for t in shown),
        "columns_reachable": sum(len(t.get("columns") or []) for t in tables),
        "silent_truncations": silent,
        "metadata_tool_chars": len(outline_raw) if tables else 0,
        "max_column_page_chars": len(column_page),
        "detection_passes": len(passes),
        "max_pass_tables": max((len(p.tables) for p in passes), default=0),
        "document_chars": sum(len(text) for text in documents.values()),
        "max_document_read_chars": max((len(r) for r in first_reads), default=0),
    }


# ---------------------------------------------------------------------------
# Offline fake endpoint (``--fake``)
# ---------------------------------------------------------------------------

_HEADING_LABEL_RE = re.compile(r"^#+\s*[\d.]*\s*([A-Za-z][A-Za-z ]+)$")
_EMITTED_RE = re.compile(r"^  - (.+)$", re.MULTILINE)
_ALREADY_RE = re.compile(
    r"Already detected in earlier passes[^:]*: (.+)$", re.MULTILINE
)


def _response(content: str = "", finish_reason: str = "stop", tool_calls=None) -> dict:
    message: Dict[str, Any] = {"content": content}
    if tool_calls:
        message = {"content": None, "tool_calls": tool_calls}
        finish_reason = "tool_calls"
    return {
        "choices": [{"finish_reason": finish_reason, "message": message}],
        "usage": {"prompt_tokens": 100, "completion_tokens": 50},
    }


def _pascal(text: str) -> str:
    return "".join(w.capitalize() for w in re.findall(r"[A-Za-z]+", text))


class FakeEndpoint:
    """Deterministic offline stand-in for a Foundation Model endpoint.

    It follows the bounded-tool contract the way a diligent model should:
    reads the metadata outline, pages every wide table with
    ``get_table_columns``, reads each document's outline plus a few chunks,
    then proposes one candidate per column subject / section heading it SAW,
    ``page_size`` per page with ``has_more``. Completion stages answer small
    valid pages. ``truncate_stage`` makes every call of that stage hit the
    output cap. No network, no cost — it proves the orchestration and the
    tools, not model quality (that needs a live run)."""

    def __init__(
        self, page_size: int = 8, doc_chunks: int = 3, truncate_stage: str = ""
    ):
        self.page_size = page_size
        self.doc_chunks = doc_chunks
        self.truncate_stage = truncate_stage

    def __call__(self, host, token, endpoint, messages, **kwargs):
        stage = str(kwargs.get("trace_name", "")).rsplit(".", 1)[-1]
        # Only answers that are parsed (never tool-gathering turns) are cut.
        if stage == self.truncate_stage and not kwargs.get("tools"):
            return _response('{"cut', "length")
        if stage == "detect":
            if kwargs.get("tools"):
                return self._gather(messages, kwargs["tools"])
            return self._finalize(messages)
        return self._complete(stage, messages)

    @staticmethod
    def _results(messages) -> List[Dict[str, Any]]:
        out = []
        for m in messages:
            if m.get("role") == "tool":
                try:
                    out.append(json.loads(m.get("content") or "{}"))
                except ValueError:
                    pass
        return out

    def _wanted_calls(self, results, names) -> List[tuple]:
        wanted = [("get_metadata", {})] if "get_metadata" in names else []
        if "list_documents" in names:
            wanted.append(("list_documents", {}))
        chunks: Dict[str, int] = {}
        for r in results:
            for t in r.get("tables") or []:
                if t["column_count"] > len(t["columns"]):
                    wanted.append(
                        (
                            "get_table_columns",
                            {"table_name": t["full_name"], "offset": len(t["columns"])},
                        )
                    )
            if "columns" in r and r.get("next_offset"):
                wanted.append(
                    (
                        "get_table_columns",
                        {"table_name": r["full_name"], "offset": r["next_offset"]},
                    )
                )
            for f in r.get("files") or []:
                wanted.append(("read_document", {"filename": f["name"]}))
            name = r.get("filename")
            if name and r.get("next_offset") and chunks.get(name, 0) < self.doc_chunks:
                chunks[name] = chunks.get(name, 0) + 1
                wanted.append(
                    (
                        "read_document_chunk",
                        {"filename": name, "offset": r["next_offset"]},
                    )
                )
        return wanted

    def _gather(self, messages, tools):
        names = {t["function"]["name"] for t in tools}
        made = {
            (tc["function"]["name"], tc["function"]["arguments"])
            for m in messages
            for tc in m.get("tool_calls") or []
        }
        pending, seen = [], set()
        for name, args in self._wanted_calls(self._results(messages), names):
            key = (name, json.dumps(args, sort_keys=True))
            if key not in made and key not in seen:
                seen.add(key)
                pending.append(key)
        if not pending:
            return _response("")
        calls = [
            {"id": f"tc-{len(made) + i}", "function": {"name": n, "arguments": a}}
            for i, (n, a) in enumerate(pending)
        ]
        return _response(tool_calls=calls)

    def _labels_seen(self, messages) -> Dict[str, Dict[str, list]]:
        """Labels the model SAW, with source provenance (issue #173 c): the
        table(s) and column-name prefix each column-subject label came from,
        so detection can emit ``source_tables`` / ``column_prefixes`` and the
        platform resolves real columns. Document-section labels have no
        table."""
        labels: Dict[str, Dict[str, list]] = {}

        def note(label: str, table: str = "", prefix: str = "") -> None:
            entry = labels.setdefault(label, {"tables": [], "prefixes": []})
            if table and table not in entry["tables"]:
                entry["tables"].append(table)
            if prefix and prefix not in entry["prefixes"]:
                entry["prefixes"].append(prefix)

        def note_column(name: str, table: str) -> None:
            subject = name.split("_")[0]
            if subject and subject != "id":
                note(_pascal(subject), table, subject)

        for r in self._results(messages):
            for t in r.get("tables") or []:
                for col in t.get("columns") or []:
                    name = col if isinstance(col, str) else col.get("name", "")
                    note_column(name, t.get("full_name", ""))
            if r.get("full_name") and "columns" in r:
                for c in r.get("columns") or []:
                    name = c if isinstance(c, str) else c.get("name", "")
                    note_column(name, r["full_name"])
            sections = (r.get("outline") or {}).get("sections") or []
            texts = [s["title"] for s in sections] + (
                r.get("content") or ""
            ).splitlines()
            for text in texts:
                match = _HEADING_LABEL_RE.match(text.strip()) or re.match(
                    r"^[\d.]+\s+([A-Za-z][A-Za-z ]+)$", text.strip()
                )
                if match and match.group(1).strip() not in (
                    "Appendix",
                    "Business specification",
                ):
                    note(_pascal(match.group(1)))
        return labels

    def _finalize(self, messages):
        prompt = "\n".join(
            str(m.get("content") or "") for m in messages if m.get("role") == "user"
        )
        emitted = set(_EMITTED_RE.findall(prompt))
        for line in _ALREADY_RE.findall(prompt):
            emitted.update(x.strip() for x in line.split(","))
        seen = self._labels_seen(messages)
        todo = [label for label in seen if label not in emitted]
        page = todo[: self.page_size]
        candidates = []
        for label in page:
            info = seen[label]
            entry = {
                "canonical_label": label,
                "description": f"{label} seen in the selected sources.",
                "type_hint": "class",
                "evidence": [{"source": "fake", "excerpt": label}],
                "alternate_labels": [],
                "source_tables": info["tables"],
            }
            if info["prefixes"]:
                entry["column_prefixes"] = info["prefixes"]
            candidates.append(entry)
        return _response(
            json.dumps(
                {"candidate_entities": candidates, "has_more": len(todo) > len(page)}
            )
        )

    def _complete(self, stage, messages):
        if stage == "attributes" and "SOURCE COLUMNS" in messages[-1]["content"]:
            # Source-grounded chunk (issue #173 c): map every non-key column,
            # explicitly skip keys/FKs — full coverage of the chunk.
            cols = re.findall(r"^- column: (\S+)", messages[-1]["content"], re.MULTILINE)
            attrs, skips = [], []
            for name in cols:
                if name.endswith("_id"):
                    skips.append({"column": name, "reason": "key or FK"})
                else:
                    attrs.append(
                        {
                            "label": name,
                            "datatype": "xsd:string",
                            "source_column": name,
                            "evidence": None,
                        }
                    )
            return _response(
                json.dumps({"attributes": attrs, "skipped_columns": skips})
            )
        ids = re.findall(r"id: ([\w-]+)", messages[1]["content"])
        continuation = "Items already emitted" in messages[-1]["content"]
        if stage == "relations":
            rels = (
                [
                    {
                        "label": "relatesTo",
                        "domain": ids[1],
                        "range": ids[0],
                        "evidence": None,
                    }
                ]
                if len(ids) > 1
                else []
            )
            return _response(json.dumps({"relations": rels, "has_more": False}))
        if stage == "attributes":
            half = ids[len(ids) // 2 :] if continuation else ids[: len(ids) // 2]
            attrs = [
                {
                    "label": "code",
                    "domain": i,
                    "datatype": "xsd:string",
                    "evidence": None,
                }
                for i in half
            ]
            return _response(
                json.dumps({"attributes": attrs, "has_more": not continuation})
            )
        return _response(json.dumps({"axioms": [], "has_more": False}))


def _failure(report: Dict[str, Any], stage: str, result: Any) -> Dict[str, Any]:
    steps = getattr(result, "steps", None) or []
    last_output = ""
    for step in reversed(steps):
        if getattr(step, "step_type", None) == "output":
            last_output = str(getattr(step, "content", ""))[:200]
            break
    report.update(
        stage_reached=stage,
        success=False,
        rejected=bool(getattr(result, "rejected", False)),
        error=str(getattr(result, "error", ""))[:500],
        user_message=str(getattr(result, "user_message", ""))[:500],
        last_output=last_output,
    )
    return report


def run_scenario(
    name: str,
    *,
    host: str,
    token: str,
    endpoint: str,
    llm: Optional[Callable[..., Dict[str, Any]]] = None,
    max_candidates: int = 0,
) -> Dict[str, Any]:
    """Run detect -> relations -> attributes -> axioms for one scenario.

    Stops at the first stage that does not succeed (completion ordering is
    strict) and returns a JSON-serialisable report. ``llm`` replaces the
    real endpoint (offline tests, ``--fake``); by default the real
    ``staged.call_serving_endpoint`` is called. Document scenarios read
    their synthetic document through the real bounded document tools.
    """
    n_tables, n_cols = SCENARIOS[name]
    metadata = synthetic_metadata(n_tables, n_cols)
    documents = (
        {_DOCUMENT_NAME: synthetic_document(DOCUMENT_SCENARIOS[name])}
        if name in DOCUMENT_SCENARIOS
        else {}
    )
    recorder = _CallRecorder(llm or staged.call_serving_endpoint)
    report: Dict[str, Any] = {
        "scenario": name,
        "tables": n_tables,
        "columns_per_table": n_cols,
        "detect_visibility": detection_visibility(metadata, documents),
        "stages": {},
    }
    options = {"max_classes": max_candidates} if max_candidates else None
    with (
        patch.object(staged, "call_serving_endpoint", side_effect=recorder),
        _document_patch(documents),
    ):
        detection = staged.detect_entities(
            host=host,
            token=token,
            endpoint_name=endpoint,
            metadata=metadata,
            guidelines="Build a domain ontology for this logistics/insurance schema.",
            options=options,
            selected_tables=[t["full_name"] for t in metadata["tables"]],
            selected_docs=list(documents),
            registry={},
        )
        report["stages"]["detect"] = {
            **recorder.stage_stats("detect"),
            "items": len(detection.candidate_entities),
            "success": detection.success,
            "grounded_candidates": sum(
                1 for c in detection.candidate_entities if c.source_columns
            ),
            "source_columns_total": sum(
                len(c.source_columns) for c in detection.candidate_entities
            ),
            "unassigned_source_columns": len(detection.unassigned_source_columns),
        }
        if not detection.success:
            return _failure(report, "detect", detection)

        draft = GenerateDraft.new(
            source_fingerprint=f"sha256:stress-{name}",
            existing_anchors=[],
            candidate_entities=detection.candidate_entities,
        )
        for substage, fn in _SUBSTAGES:
            result = fn(host=host, token=token, endpoint_name=endpoint, draft=draft)
            items = (result.result or {}).get(substage) or []
            report["stages"][substage] = {
                **recorder.stage_stats(substage),
                "items": len(items),
                "success": result.success,
            }
            if substage == "attributes":
                report["stages"][substage]["coverage"] = (
                    (result.result or {}).get("coverage") or {}
                )
            if not result.success:
                return _failure(report, substage, result)
            draft = draft.with_checkpoint(
                substage, CHECKPOINT_DONE, result=result.result
            )

    report.update(
        stage_reached="done", success=True, rejected=False, error="", user_message=""
    )
    return report


def _print_report(report: Dict[str, Any]) -> None:
    state = "PASS" if report["success"] else f"FAIL at {report['stage_reached']}"
    print(f"\n[STRESS] {report['scenario']} — {state}")
    vis = report["detect_visibility"]
    print(
        f"  detect outline shows {vis['tables_in_outline']}/{vis['tables_total']} tables, "
        f"{vis['column_names_in_outline']}/{vis['columns_total']} column names "
        f"({vis['metadata_tool_chars']} chars; all {vis['columns_reachable']} reachable "
        f"in pages of <= {vis['max_column_page_chars']} chars); "
        f"{vis['detection_passes']} detection pass(es); "
        f"silent truncations={vis['silent_truncations']}"
    )
    if vis["document_chars"]:
        print(
            f"  document {vis['document_chars']} chars, first read "
            f"{vis['max_document_read_chars']} chars (outline + head)"
        )
    for stage, stats in report["stages"].items():
        print(
            f"  {stage:<10} ok={stats['success']!s:<5} items={stats['items']:<4} "
            f"calls={stats['llm_calls']:<3} truncated={stats['truncated_calls']:<2} "
            f"max_input_chars={stats['max_input_chars']:<7} "
            f"tokens(in/out)={stats['prompt_tokens']}/{stats['completion_tokens']}"
        )
        if stage == "detect":
            print(
                f"             grounded={stats.get('grounded_candidates', 0)}/"
                f"{stats['items']} candidates, "
                f"{stats.get('source_columns_total', 0)} source columns resolved, "
                f"{stats.get('unassigned_source_columns', 0)} unassigned"
            )
        coverage = stats.get("coverage") or {}
        if coverage:
            print(
                f"             coverage: {coverage.get('covered', 0)} mapped + "
                f"{coverage.get('skipped', 0)} skipped = "
                f"{coverage.get('source_columns_total', 0)} source columns "
                f"({coverage.get('grounded_entities', 0)} grounded entities)"
            )
    if not report["success"]:
        print(f"  error: {report['error']}")
        if report.get("last_output"):
            print(f"  last_output: {report['last_output']!r}")
        if report["user_message"]:
            print(f"  user sees: {report['user_message']}")


def _log_mlflow(
    reports: List[Dict[str, Any]], experiment: str, tracking_uri: str
) -> str:
    import mlflow

    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment)
    with mlflow.start_run(run_name="large_schema_stress_issue_173") as run:
        for report in reports:
            prefix = report["scenario"]
            mlflow.log_metric(f"{prefix}.success", 1.0 if report["success"] else 0.0)
            for key, value in report["detect_visibility"].items():
                mlflow.log_metric(f"{prefix}.detect_visibility.{key}", float(value))
            for stage, stats in report["stages"].items():
                for key in (
                    "items",
                    "llm_calls",
                    "truncated_calls",
                    "max_input_chars",
                    "prompt_tokens",
                    "completion_tokens",
                    "grounded_candidates",
                    "source_columns_total",
                ):
                    if key in stats:
                        mlflow.log_metric(f"{prefix}.{stage}.{key}", float(stats[key]))
                for key, value in (stats.get("coverage") or {}).items():
                    mlflow.log_metric(f"{prefix}.{stage}.coverage.{key}", float(value))
        mlflow.log_dict({"reports": reports}, "large_schema_stress.json")
        return f"runs:/{run.info.run_id}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--host", default=os.getenv("DATABRICKS_HOST"))
    parser.add_argument("--token", default=os.getenv("DATABRICKS_TOKEN"))
    parser.add_argument("--endpoint", default=os.getenv("ONTOBRICKS_LLM_ENDPOINT"))
    parser.add_argument("--scenario", choices=sorted(SCENARIOS), action="append")
    parser.add_argument("--max-candidates", type=int, default=0)
    parser.add_argument("--mlflow-experiment", default="")
    parser.add_argument(
        "--mlflow-tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI", "databricks")
    )
    parser.add_argument("--json-out", default="")
    parser.add_argument(
        "--fake",
        action="store_true",
        help="offline: answer with the deterministic FakeEndpoint (no network, no cost)",
    )
    args = parser.parse_args()
    if not args.fake and not (args.host and args.token and args.endpoint):
        parser.error(
            "requires --host, --token and --endpoint (or the env vars), or --fake"
        )

    reports = []
    for name in args.scenario or sorted(SCENARIOS):
        report = run_scenario(
            name,
            host=args.host or "fake",
            token=args.token or "fake",
            endpoint=args.endpoint or "fake",
            llm=FakeEndpoint() if args.fake else None,
            max_candidates=args.max_candidates,
        )
        _print_report(report)
        reports.append(report)
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(reports, indent=2), encoding="utf-8")
    if args.mlflow_experiment:
        uri = _log_mlflow(reports, args.mlflow_experiment, args.mlflow_tracking_uri)
        print(f"\n[STRESS] MLflow run: {uri}")
    sys.exit(0 if all(r["success"] for r in reports) else 1)


if __name__ == "__main__":
    main()
