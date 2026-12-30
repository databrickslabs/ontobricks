"""
Document tools – used by the OWL generator agent.

Provides tools to list and read the domain's parsed documents from the
Lakebase Knowledge Store (no Unity Catalog Volume).

Ontology Generate's Stage-1 detection uses the bounded variants
(``BOUNDED_DOCUMENT_TOOL_*``, issue #173): ``read_document`` returns a
document outline (section titles with offsets plus the first characters)
when the document is larger than one chunk, and ``read_document_chunk``
reads the rest in capped pages, so no tool result grows with document size.
"""

import json
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

from back.core.logging import get_logger
from back.core.databricks import DocumentParseService
from agents.tools.context import ToolContext

logger = get_logger(__name__)

_MAX_DOC_CHARS = 80_000  # Increased to allow more context for mapping decisions

# Bounded reads for detection (#173): at most one chunk of text per result.
_DOC_CHUNK_MAX_CHARS = 12_000
_DOC_OUTLINE_HEAD_CHARS = 4_000
_DOC_OUTLINE_MAX_SECTIONS = 80
_DOC_SECTION_TITLE_CHARS = 120
# Markdown headings, numbered headings ("3.2 Carrier", "4) Billing") and
# short ALL-CAPS lines — the section markers parsed corpora usually keep.
_HEADING_RE = re.compile(
    r"^[ \t]*(?:#{1,6}[ \t]+\S.*"  # markdown heading
    r"|\d+(?:\.\d+)*[.)]?[ \t]+[A-Z].*"  # numbered heading
    r"|[A-Z][A-Z0-9 &/,'()-]{3,79})[ \t]*$",  # short ALL-CAPS line
    re.MULTILINE,
)


def _document_scope(
    ctx: ToolContext,
) -> Optional[Tuple[DocumentParseService, str, str]]:
    """Resolve ``(service, folder, version)`` for the agent's Knowledge Store.

    Returns ``None`` when the domain is not saved to a registry yet.
    """
    reg = ctx.registry
    if not reg or not reg.get("catalog"):
        logger.debug("_document_scope: missing registry fields — reg=%s", reg)
        return None
    from back.objects.registry import RegistryCfg
    from back.objects.registry.store import RegistryFactory

    cfg = RegistryCfg.from_dict(reg)
    folder = ctx.domain_folder or ""
    if not folder:
        from back.objects.session.DomainSession import sanitize_domain_folder

        folder = sanitize_domain_folder(ctx.domain_name or "untitled_domain")
    version = ctx.domain_version or "1"
    store = RegistryFactory.from_cfg(cfg)
    return DocumentParseService(store), folder, version


# =====================================================
# Tool implementations
# =====================================================


def tool_list_documents(ctx: ToolContext, **_kwargs) -> str:
    """List documents available in the domain's Knowledge Store."""
    logger.info("tool_list_documents: listing Knowledge Store documents")
    scope = _document_scope(ctx)
    if scope is None:
        logger.info("tool_list_documents: no registry configured — returning error")
        return json.dumps({"error": "Domain not saved to the registry"})

    service, folder, version = scope
    try:
        rows = service.list_documents(folder, version)
        files = []
        for row in rows:
            name = row.get("filename") or ""
            if not name:
                continue
            item = {
                "name": name,
                "size": row.get("size_bytes"),
                "parse_status": row.get("parse_status"),
                "parser": row.get("parser"),
            }
            if row.get("error"):
                item["parse_error"] = row.get("error")
            files.append(item)
        logger.info("tool_list_documents: found %d file(s)", len(files))
        return json.dumps({"files": files, "count": len(files)})
    except Exception as exc:
        logger.error("tool_list_documents: request failed: %s", exc)
        return json.dumps({"error": str(exc)})


def tool_read_document(ctx: ToolContext, *, filename: str = "", **_kwargs) -> str:
    """Read one ready document from the Knowledge Store parsed corpus."""
    logger.info("tool_read_document: reading '%s'", filename)
    if not filename:
        logger.warning("tool_read_document: called without filename parameter")
        return json.dumps({"error": "filename is required"})

    scope = _document_scope(ctx)
    if scope is None:
        logger.info("tool_read_document: no registry configured — returning error")
        return json.dumps({"error": "Domain not saved to the registry"})

    service, folder, version = scope
    try:
        payload = service.read_document(
            folder,
            version,
            filename,
            max_chars=_MAX_DOC_CHARS,
        )
        return json.dumps(payload)
    except Exception as exc:
        # Catch-all on purpose: an agent tool must answer the model, never raise.
        # A bad filename, a registry-store error or a driver error all become a
        # logged error result the agent can read and recover from, instead of an
        # exception that aborts the whole generation run.
        logger.error("tool_read_document: unexpected error for '%s': %s", filename, exc)
        return json.dumps({"filename": filename, "error": str(exc)})


def document_outline(text: str) -> Dict[str, Any]:
    """Section titles (with their character offsets) found in *text*.

    Deterministic and parser-agnostic: markdown, numbered and ALL-CAPS
    heading lines. At most ``_DOC_OUTLINE_MAX_SECTIONS`` are listed;
    ``sections_total`` says how many were found so a cut is never silent.
    """
    sections = []
    for match in _HEADING_RE.finditer(text or ""):
        raw = match.group(0).strip()
        title = raw.lstrip("#").strip()
        # A long numbered line is a sentence, not a heading; a long markdown
        # heading is still a heading (its title is clipped below).
        if not title or (
            len(raw) > _DOC_SECTION_TITLE_CHARS and not raw.startswith("#")
        ):
            continue
        sections.append(
            {"title": title[:_DOC_SECTION_TITLE_CHARS], "offset": match.start()}
        )
    return {
        "sections": sections[:_DOC_OUTLINE_MAX_SECTIONS],
        "sections_total": len(sections),
    }


def _ready_document_text(ctx: ToolContext, filename: str) -> Tuple[Optional[dict], str]:
    """``(None, text)`` for a READY document, else ``(error_payload, "")``.

    Reads the parsed corpus only — never starts parsing."""
    if not filename:
        return {"error": "filename is required"}, ""
    scope = _document_scope(ctx)
    if scope is None:
        return {"error": "Domain not saved to the registry"}, ""
    service, folder, version = scope
    try:
        payload = service.read_document(folder, version, filename)
    except Exception as exc:
        # Catch-all on purpose, as in ``tool_read_document``: the bounded tools
        # return this as an error result to the model rather than abort the run.
        logger.error(
            "_ready_document_text: unexpected error for '%s': %s", filename, exc
        )
        return {"filename": filename, "error": str(exc)}, ""
    if payload.get("parse_status") != "ready" or "content" not in payload:
        return payload, ""
    return None, payload.get("content") or ""


def _chunk_payload(filename: str, text: str, offset: int, limit: int) -> Dict[str, Any]:
    chunk = text[offset : offset + limit]
    end = offset + len(chunk)
    out: Dict[str, Any] = {
        "filename": filename,
        "parse_status": "ready",
        "size": len(text),
        "offset": offset,
        "returned": len(chunk),
        "has_more": end < len(text),
        "content": chunk,
        "_message": (
            f"Characters {offset}-{end} of {len(text)} shown."
            if chunk
            else f"Offset {offset} is past the end ({len(text)} characters)."
        ),
    }
    if out["has_more"]:
        out["next_offset"] = end
        out[
            "_message"
        ] += f" Call read_document_chunk('{filename}', offset={end}) for more."
    return out


def tool_read_document_bounded(
    ctx: ToolContext, *, filename: str = "", **_kwargs
) -> str:
    """Read a READY document with a capped result size (issue #173).

    A document that fits one chunk is returned whole. A larger one returns
    its outline (section titles + offsets) and its first
    ``_DOC_OUTLINE_HEAD_CHARS`` characters; ``read_document_chunk`` reads
    the rest."""
    error, text = _ready_document_text(ctx, filename)
    if error is not None:
        return json.dumps(error)
    if len(text) <= _DOC_CHUNK_MAX_CHARS:
        out = _chunk_payload(filename, text, 0, _DOC_CHUNK_MAX_CHARS)
        out.pop("_message")
        out["truncated"] = False
        return json.dumps(out)
    out = _chunk_payload(filename, text, 0, _DOC_OUTLINE_HEAD_CHARS)
    outline = document_outline(text)
    out["outline"] = outline
    out["_message"] = (
        f"Large document ({len(text)} characters): showing its outline "
        f"({len(outline['sections'])} of {outline['sections_total']} section titles, "
        f"with offsets) and the first {out['returned']} characters. Read more with "
        f"read_document_chunk('{filename}', offset, limit<={_DOC_CHUNK_MAX_CHARS})."
    )
    logger.info(
        "tool_read_document_bounded: '%s' outline (%d chars, %d sections)",
        filename,
        len(text),
        outline["sections_total"],
    )
    return json.dumps(out)


def tool_read_document_chunk(
    ctx: ToolContext,
    *,
    filename: str = "",
    offset: Any = 0,
    limit: Any = _DOC_CHUNK_MAX_CHARS,
    **_kwargs,
) -> str:
    """Read ``limit`` (<= ``_DOC_CHUNK_MAX_CHARS``) characters from ``offset``."""
    error, text = _ready_document_text(ctx, filename)
    if error is not None:
        return json.dumps(error)
    try:
        offset_i = max(0, int(offset))
    except (TypeError, ValueError):
        offset_i = 0
    try:
        limit_i = min(_DOC_CHUNK_MAX_CHARS, max(1, int(limit)))
    except (TypeError, ValueError):
        limit_i = _DOC_CHUNK_MAX_CHARS
    return json.dumps(_chunk_payload(filename, text, offset_i, limit_i))


_MAX_DOCS_IN_CONTEXT = 10
_MAX_TOTAL_DOC_CHARS = 150_000


def tool_get_documents_context(ctx: ToolContext, **_kwargs) -> str:
    """Return pre-loaded document content from imported domain documents.
    Does NOT query Unity Catalog — uses documents loaded at agent start.
    Limited to avoid context overflow when many/large documents are loaded."""
    logger.info(
        "tool_get_documents_context: returning %d pre-loaded document(s)",
        len(ctx.documents),
    )
    if not ctx.documents:
        return json.dumps(
            {
                "documents": [],
                "message": "No documents were loaded. Upload documents in Context → Documents to enrich mapping context.",
            }
        )
    result = []
    unavailable = []
    total_chars = 0
    for d in ctx.documents[:_MAX_DOCS_IN_CONTEXT]:
        status = d.get("parse_status", "ready")
        if status != "ready":
            unavailable.append(
                {
                    "name": d.get("name", "?"),
                    "parse_status": status,
                    "error": d.get("error") or "Document parsing is not ready",
                }
            )
            continue
        content = d.get("content", "")
        if total_chars + len(content) > _MAX_TOTAL_DOC_CHARS:
            remaining = _MAX_TOTAL_DOC_CHARS - total_chars
            if remaining > 5000:
                content = (
                    content[:remaining]
                    + f"\n\n[…truncated, document has {len(d.get('content', ''))} chars total]"
                )
                result.append(
                    {
                        "name": d.get("name", "?"),
                        "content": content,
                        "size": len(content),
                    }
                )
                total_chars = _MAX_TOTAL_DOC_CHARS
            break
        result.append(
            {"name": d.get("name", "?"), "content": content, "size": len(content)}
        )
        total_chars += len(content)
    truncated = len(ctx.documents) > len(result) or total_chars < sum(
        len(d.get("content", "")) for d in ctx.documents
    )
    out = {"documents": result, "count": len(result), "total_chars": total_chars}
    if unavailable:
        out["unavailable_documents"] = unavailable
    if truncated:
        out["_message"] = (
            f"Showing first {len(result)} document(s), {total_chars} chars total (limit to avoid context overflow)."
        )
    logger.info(
        "tool_get_documents_context: returning %d doc(s), %d total chars%s",
        len(result),
        total_chars,
        " (truncated)" if truncated else "",
    )
    return json.dumps(out)


# =====================================================
# OpenAI function-calling definitions
# =====================================================

GET_DOCUMENTS_CONTEXT_DEF = {
    "type": "function",
    "function": {
        "name": "get_documents_context",
        "description": (
            "Get the domain's imported documents (context loaded at agent start). "
            "Use this to enrich domain knowledge for mapping decisions. "
            "Does NOT query Unity Catalog."
        ),
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
}

DOCUMENT_TOOL_DEFINITIONS: List[dict] = [
    {
        "type": "function",
        "function": {
            "name": "list_documents",
            "description": (
                "List all documents in the domain's Knowledge Store. "
                "Call this first to discover available documents before reading them."
            ),
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_document",
            "description": (
                "Read a ready document from the domain's Knowledge Store corpus. "
                "Returns parse_status=pending or failed when text is unavailable. "
                "This tool never starts document parsing."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "filename": {
                        "type": "string",
                        "description": "File name to read, e.g. 'business_rules.txt'",
                    }
                },
                "required": ["filename"],
            },
        },
    },
]

DOCUMENT_TOOL_HANDLERS: Dict[str, Callable] = {
    "list_documents": tool_list_documents,
    "read_document": tool_read_document,
    "get_documents_context": tool_get_documents_context,
}

# Bounded document tools for ontology Generate's Stage-1 detection (#173).
BOUNDED_DOCUMENT_TOOL_DEFINITIONS: List[dict] = [
    DOCUMENT_TOOL_DEFINITIONS[0],
    {
        "type": "function",
        "function": {
            "name": "read_document",
            "description": (
                "Read a ready document from the domain's Knowledge Store corpus. "
                f"Documents up to {_DOC_CHUNK_MAX_CHARS} characters are returned "
                "whole; a larger one returns its outline (section titles with "
                "character offsets) and its first characters — read more with "
                "read_document_chunk. Returns parse_status=pending or failed when "
                "text is unavailable. This tool never starts document parsing."
            ),
            "parameters": DOCUMENT_TOOL_DEFINITIONS[1]["function"]["parameters"],
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_document_chunk",
            "description": (
                "Read part of a ready document: `limit` characters (at most "
                f"{_DOC_CHUNK_MAX_CHARS}) starting at character `offset`. Use the "
                "section offsets from read_document's outline."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "filename": {"type": "string", "description": "File name to read"},
                    "offset": {
                        "type": "integer",
                        "description": "First character to return (0-based).",
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Characters to return.",
                    },
                },
                "required": ["filename"],
            },
        },
    },
]

BOUNDED_DOCUMENT_TOOL_HANDLERS: Dict[str, Callable] = {
    "list_documents": tool_list_documents,
    "read_document": tool_read_document_bounded,
    "read_document_chunk": tool_read_document_chunk,
}
