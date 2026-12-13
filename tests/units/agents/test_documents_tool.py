"""Agent document tools read only the Lakebase Knowledge Store corpus."""

from __future__ import annotations

import json

import pytest

from agents.tools import documents as docs
from agents.tools.context import ToolContext
from back.core.databricks import DocumentParseService
from tests.fixtures.factories.registry import FakeDocumentStore

FOLDER, VERSION = "dom", "1"


def _ctx(documents=None) -> ToolContext:
    return ToolContext(
        host="https://test.databricks.com",
        token="test-token",
        registry={"catalog": "main", "schema": "ob", "volume": "docs"},
        domain_folder=FOLDER,
        domain_version=VERSION,
        documents=list(documents or []),
    )


def _service_with(*rows) -> DocumentParseService:
    store = FakeDocumentStore()
    for filename, status, parsed_text in rows:
        store.upsert_document(
            FOLDER,
            VERSION,
            filename=filename,
            source_hash="h",
            parser="ai_parse_document",
            status="pending",
            size_bytes=12,
            source_bytes=b"%PDF",
        )
        if status == "ready":
            store.set_document_ready(FOLDER, VERSION, filename, parsed_text=parsed_text)
        elif status == "failed":
            store.set_document_failed(
                FOLDER, VERSION, filename, error="Document parsing is not ready"
            )
    return DocumentParseService(store)


def _use(monkeypatch, service):
    monkeypatch.setattr(
        docs, "_document_scope", lambda _ctx: (service, FOLDER, VERSION)
    )


def test_read_ready_pdf_returns_parsed_text(monkeypatch):
    service = _service_with(("spec.pdf", "ready", "Page one\n\nPage two"))
    _use(monkeypatch, service)

    out = json.loads(docs.tool_read_document(_ctx(), filename="spec.pdf"))

    assert out["content"] == "Page one\n\nPage two"
    assert out["parse_status"] == "ready"


@pytest.mark.parametrize("status", ["pending", "failed"])
def test_unavailable_pdf_returns_structured_status(monkeypatch, status):
    service = _service_with(("spec.pdf", status, ""))
    _use(monkeypatch, service)

    out = json.loads(docs.tool_read_document(_ctx(), filename="spec.pdf"))

    assert out["parse_status"] == status
    assert "content" not in out or out.get("content") == ""


def test_list_documents_reports_status(monkeypatch):
    service = _service_with(("spec.pdf", "ready", "x"))
    _use(monkeypatch, service)

    out = json.loads(docs.tool_list_documents(_ctx()))

    assert out["files"] == [
        {
            "name": "spec.pdf",
            "size": 12,
            "parse_status": "ready",
            "parser": "ai_parse_document",
        }
    ]


def test_no_registry_returns_error(monkeypatch):
    monkeypatch.setattr(docs, "_document_scope", lambda _ctx: None)
    out = json.loads(docs.tool_list_documents(_ctx()))
    assert "error" in out


def test_documents_context_separates_unavailable_documents():
    ctx = _ctx(
        [
            {"name": "terms.md", "content": "Asset has Location", "parse_status": "ready"},
            {
                "name": "manual.pdf",
                "content": "",
                "parse_status": "pending",
                "error": "Document parsing is not ready",
            },
        ]
    )

    out = json.loads(docs.tool_get_documents_context(ctx))

    assert [item["name"] for item in out["documents"]] == ["terms.md"]
    assert out["unavailable_documents"] == [
        {
            "name": "manual.pdf",
            "parse_status": "pending",
            "error": "Document parsing is not ready",
        }
    ]


# ---------------------------------------------------------------------------
# Bounded document tools for Stage-1 detection (issue #173)
# ---------------------------------------------------------------------------


def _large_doc(sections: int = 40, chars: int = 200_000) -> str:
    text = "# Spec\n\n" + "".join(
        f"## {i}.1 Entity{i}\n\nEntity{i} body text. " * 3 + "\n" for i in range(sections)
    )
    return (text + "filler " * chars)[:chars]


def test_bounded_read_returns_small_document_whole(monkeypatch):
    _use(monkeypatch, _service_with(("terms.md", "ready", "Asset has Location")))

    out = json.loads(docs.tool_read_document_bounded(_ctx(), filename="terms.md"))

    assert out["content"] == "Asset has Location"
    assert out["has_more"] is False and out["truncated"] is False
    assert "outline" not in out


def test_bounded_read_returns_outline_and_head_for_large_document(monkeypatch):
    text = _large_doc()
    _use(monkeypatch, _service_with(("spec.md", "ready", text)))

    raw = docs.tool_read_document_bounded(_ctx(), filename="spec.md")
    out = json.loads(raw)

    assert out["size"] == len(text)
    assert out["content"] == text[: docs._DOC_OUTLINE_HEAD_CHARS]
    assert out["has_more"] is True and out["next_offset"] == docs._DOC_OUTLINE_HEAD_CHARS
    titles = [s["title"] for s in out["outline"]["sections"]]
    assert titles[:3] == ["Spec", "0.1 Entity0", "1.1 Entity1"]
    assert out["outline"]["sections_total"] == 41
    assert "read_document_chunk" in out["_message"]
    # Bounded whatever the document size (#173: cap each tool result).
    assert len(raw) < docs._DOC_CHUNK_MAX_CHARS


def test_outline_offsets_point_at_their_sections(monkeypatch):
    text = _large_doc()
    _use(monkeypatch, _service_with(("spec.md", "ready", text)))
    outline = json.loads(docs.tool_read_document_bounded(_ctx(), filename="spec.md"))["outline"]
    section = outline["sections"][5]

    chunk = json.loads(
        docs.tool_read_document_chunk(_ctx(), filename="spec.md", offset=section["offset"], limit=40)
    )

    assert chunk["content"].lstrip("# ").startswith(section["title"])


def test_outline_lists_at_most_the_cap_and_reports_the_total():
    text = "".join(f"## Section {i}\nbody\n" for i in range(200))
    outline = docs.document_outline(text)
    assert len(outline["sections"]) == docs._DOC_OUTLINE_MAX_SECTIONS
    assert outline["sections_total"] == 200


def test_outline_skips_long_numbered_sentences():
    text = "1 Customer\n2 " + "Customers place orders and pay invoices " * 5 + "\n"
    titles = [s["title"] for s in docs.document_outline(text)["sections"]]
    assert titles == ["1 Customer"]


def test_chunks_read_the_whole_document_in_capped_pages(monkeypatch):
    text = _large_doc(chars=50_000)
    _use(monkeypatch, _service_with(("spec.md", "ready", text)))
    parts, offset = [], 0
    while True:
        chunk = json.loads(
            docs.tool_read_document_chunk(_ctx(), filename="spec.md", offset=offset, limit=10**9)
        )
        assert chunk["returned"] <= docs._DOC_CHUNK_MAX_CHARS
        parts.append(chunk["content"])
        if not chunk["has_more"]:
            break
        offset = chunk["next_offset"]
    assert "".join(parts) == text


@pytest.mark.parametrize("status", ["pending", "failed"])
def test_bounded_tools_report_unready_documents(monkeypatch, status):
    _use(monkeypatch, _service_with(("spec.pdf", status, "")))
    for tool in (docs.tool_read_document_bounded, docs.tool_read_document_chunk):
        out = json.loads(tool(_ctx(), filename="spec.pdf"))
        assert out["parse_status"] == status
        assert "content" not in out


def test_bounded_tools_require_registry_and_filename(monkeypatch):
    monkeypatch.setattr(docs, "_document_scope", lambda _ctx: None)
    assert "registry" in json.loads(docs.tool_read_document_chunk(_ctx(), filename="a"))["error"]
    assert json.loads(docs.tool_read_document_bounded(_ctx()))["error"] == "filename is required"


def test_shared_document_tools_are_unchanged_for_other_agents():
    names = [d["function"]["name"] for d in docs.DOCUMENT_TOOL_DEFINITIONS]
    assert names == ["list_documents", "read_document"]
    assert docs.DOCUMENT_TOOL_HANDLERS["read_document"] is docs.tool_read_document
    bounded = [d["function"]["name"] for d in docs.BOUNDED_DOCUMENT_TOOL_DEFINITIONS]
    assert bounded == ["list_documents", "read_document", "read_document_chunk"]
