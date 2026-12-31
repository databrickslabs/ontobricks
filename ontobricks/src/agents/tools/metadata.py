"""
Metadata tools – shared across agents.

Provides tools to retrieve domain table metadata from the ToolContext.
All metadata is read from imported metadata for the current domain only — no direct
Unity Catalog queries. Metadata must be loaded in Domain settings first.

Limits are applied to avoid exceeding LLM context size when there are
many tables or columns. Use get_table_detail for full schema of a specific table.

Ontology Generate's Stage-1 detection uses the bounded variants instead
(issue #173): ``get_metadata`` there is a compact outline
(:func:`tool_get_metadata_outline`) and wide tables are read in pages with
``get_table_columns``. Every truncation is stated in the tool result
("N of M shown") together with the tool that reads the rest.
"""

import json
from typing import Any, Callable, Dict, List, Optional, Tuple

from back.core.logging import get_logger
from agents.tools.context import ToolContext

logger = get_logger(__name__)

# Limits to avoid "too many" context overflow in auto-assign
_MAX_TABLES_IN_METADATA = 50
_MAX_COLUMNS_PER_TABLE = 80

# Detection outline (issue #173): one short entry per table, so a 450-column
# table or a 100-table selection still fits one tool result.
_OUTLINE_COLUMN_NAMES = 10
_OUTLINE_DEFAULT_TABLES = 50
_OUTLINE_MAX_TABLES = 100
_OUTLINE_COMMENT_CHARS = 300
# Upper bound on the columns any single detection tool result carries.
_MAX_COLUMN_PAGE = 100
_COLUMN_COMMENT_CHARS = 200


# =====================================================
# Tool implementations
# =====================================================


def tool_get_metadata(ctx: ToolContext, **_kwargs) -> str:
    """Return domain table metadata from imported metadata only.
    Does NOT query Unity Catalog — uses pre-loaded metadata from Domain settings.
    When there are many tables/columns, results are limited to avoid context overflow.
    Use get_table_detail for full schema of a specific table."""
    logger.info("tool_get_metadata: retrieving domain metadata")
    tables = ctx.metadata.get("tables", [])
    if not tables:
        logger.info("tool_get_metadata: no tables in metadata")
        return json.dumps({"error": "No metadata loaded", "tables": []})

    total_tables = len(tables)
    tables = tables[:_MAX_TABLES_IN_METADATA]
    truncated_tables = total_tables > len(tables)

    logger.debug(
        "tool_get_metadata: processing %d table(s)%s",
        len(tables),
        f" (showing first {len(tables)} of {total_tables})" if truncated_tables else "",
    )

    result: List[dict] = []
    total_cols = 0
    for t in tables:
        cols = [
            {
                "name": c.get("name"),
                "type": c.get("type"),
                "comment": (c.get("comment") or "")[:200],
                "role": c.get("role") or "dimension",
            }
            for c in t.get("columns", [])[:_MAX_COLUMNS_PER_TABLE]
        ]
        original_col_count = len(t.get("columns", []))
        truncated_cols = original_col_count > len(cols)
        total_cols += len(cols)
        entry = {
            "name": t.get("name"),
            "full_name": t.get("full_name", t.get("name")),
            "object_kind": t.get("object_kind") or "table",
            "comment": (t.get("comment") or "")[:500],
            "column_count": len(cols),
            "columns": cols,
        }
        if truncated_cols:
            entry["_note"] = (
                f"Showing first {len(cols)} of {original_col_count} columns. Use get_table_detail('{entry['full_name']}') for full schema."
            )
        result.append(entry)
        logger.debug(
            "tool_get_metadata: table '%s' — %d columns",
            entry["full_name"],
            len(cols),
        )

    out = {
        "tables": result,
        "table_count": len(result),
    }
    if truncated_tables:
        out["_truncated"] = True
        out["_message"] = (
            f"Showing first {len(result)} of {total_tables} tables to avoid context overflow. Use get_table_detail(table_name) for any table's full schema."
        )

    logger.info(
        "tool_get_metadata: returning %d table(s), %d total column(s)%s",
        len(result),
        total_cols,
        " (truncated)" if truncated_tables else "",
    )
    return json.dumps(out)


def _clip(text: Any, limit: int) -> str:
    """Shorten *text* to *limit* chars, marking the cut (never silent)."""
    text = str(text or "")
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _int_arg(value: Any, default: int) -> int:
    """Tool arguments arrive from the model and may be strings or junk."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _page_bounds(
    offset: Any, limit: Any, default: int, maximum: int
) -> Tuple[int, int]:
    """Clamp a model-supplied ``(offset, limit)`` to ``0 <= offset`` and
    ``1 <= limit <= maximum``."""
    offset = max(0, _int_arg(offset, 0))
    limit = min(maximum, max(1, _int_arg(limit, default)))
    return offset, limit


def _find_table(ctx: ToolContext, table_name: str) -> Optional[dict]:
    for t in ctx.metadata.get("tables", []):
        if table_name in (t.get("full_name"), t.get("name")):
            return t
    return None


def _column_entry(column: dict) -> dict:
    return {
        "name": column.get("name"),
        "type": column.get("type"),
        "comment": _clip(column.get("comment"), _COLUMN_COMMENT_CHARS),
        "role": column.get("role") or "dimension",
    }


def _outline_entry(table: dict) -> dict:
    columns = table.get("columns") or []
    full_name = table.get("full_name") or table.get("name")
    names = [c.get("name") for c in columns[:_OUTLINE_COLUMN_NAMES]]
    entry = {
        "name": table.get("name"),
        "full_name": full_name,
        "object_kind": table.get("object_kind") or "table",
        "comment": _clip(table.get("comment"), _OUTLINE_COMMENT_CHARS),
        "column_count": len(columns),
        "columns": names,
    }
    if len(columns) > len(names):
        entry["_note"] = (
            f"{len(names)} of {len(columns)} column names shown. Read the rest with "
            f"get_table_columns('{full_name}', offset={len(names)}, "
            f"limit={_MAX_COLUMN_PAGE}) or get_table_detail('{full_name}')."
        )
    return entry


def tool_get_metadata_outline(
    ctx: ToolContext,
    *,
    offset: Any = 0,
    limit: Any = _OUTLINE_DEFAULT_TABLES,
    **_kwargs,
) -> str:
    """Return a compact, paged outline of the domain tables (issue #173).

    Per table: name, comment, ``column_count`` and the first
    ``_OUTLINE_COLUMN_NAMES`` column names — never the full column list, so
    the result stays small for wide tables and large selections. Nothing is
    dropped silently: ``_message`` says how many tables are shown out of how
    many, and every table with more columns names the tool that reads them.
    """
    tables = ctx.metadata.get("tables", [])
    if not tables:
        logger.info("tool_get_metadata_outline: no tables in metadata")
        return json.dumps({"error": "No metadata loaded", "tables": []})

    offset, limit = _page_bounds(
        offset, limit, _OUTLINE_DEFAULT_TABLES, _OUTLINE_MAX_TABLES
    )
    entries = [_outline_entry(t) for t in tables[offset : offset + limit]]
    end = offset + len(entries)
    message = (
        f"{len(entries)} of {len(tables)} tables shown (tables {offset + 1}-{end}). "
        if entries
        else f"0 of {len(tables)} tables shown (offset {offset} is past the end). "
    )
    if end < len(tables):
        message += f"Call get_metadata(offset={end}) for the next tables. "
    message += (
        "Each entry lists at most "
        f"{_OUTLINE_COLUMN_NAMES} column names; use get_table_columns or "
        "get_table_detail for column types, comments and roles."
    )
    logger.info(
        "tool_get_metadata_outline: %d of %d table(s) from offset %d",
        len(entries),
        len(tables),
        offset,
    )
    return json.dumps(
        {
            "tables": entries,
            "table_count": len(tables),
            "offset": offset,
            "returned": len(entries),
            "has_more": end < len(tables),
            "_message": message,
        }
    )


def tool_get_table_columns(
    ctx: ToolContext,
    *,
    table_name: str = "",
    offset: Any = 0,
    limit: Any = _MAX_COLUMN_PAGE,
    **_kwargs,
) -> str:
    """Return one page (at most ``_MAX_COLUMN_PAGE``) of a table's columns."""
    if not table_name:
        return json.dumps({"error": "table_name is required"})
    table = _find_table(ctx, table_name)
    if table is None:
        logger.warning("tool_get_table_columns: table '%s' not found", table_name)
        return json.dumps({"error": f"Table '{table_name}' not found"})

    columns = table.get("columns") or []
    offset, limit = _page_bounds(offset, limit, _MAX_COLUMN_PAGE, _MAX_COLUMN_PAGE)
    page = [_column_entry(c) for c in columns[offset : offset + limit]]
    end = offset + len(page)
    out = {
        "name": table.get("name"),
        "full_name": table.get("full_name") or table.get("name"),
        "object_kind": table.get("object_kind") or "table",
        "column_count": len(columns),
        "offset": offset,
        "returned": len(page),
        "has_more": end < len(columns),
        "columns": page,
        "_message": (
            f"Columns {offset + 1}-{end} of {len(columns)} shown."
            if page
            else f"0 of {len(columns)} columns shown (offset {offset} is past the end)."
        ),
    }
    if out["has_more"]:
        out["next_offset"] = end
        out["_message"] += f" Call again with offset={end} for the next columns."
    logger.info(
        "tool_get_table_columns: '%s' columns %d-%d of %d",
        out["full_name"],
        offset,
        end,
        len(columns),
    )
    return json.dumps(out)


def tool_get_table_detail(ctx: ToolContext, *, table_name: str = "", **_kwargs) -> str:
    """Return detailed metadata for one specific table."""
    logger.info("tool_get_table_detail: looking up '%s'", table_name)
    if not table_name:
        logger.warning("tool_get_table_detail: called without table_name parameter")
        return json.dumps({"error": "table_name is required"})

    available_tables = ctx.metadata.get("tables", [])
    logger.debug(
        "tool_get_table_detail: searching '%s' in %d table(s): [%s]",
        table_name,
        len(available_tables),
        ", ".join(t.get("full_name", t.get("name", "?")) for t in available_tables),
    )
    for t in available_tables:
        name = t.get("full_name", t.get("name", ""))
        if name == table_name or t.get("name") == table_name:
            cols = [
                {
                    "name": c.get("name"),
                    "type": c.get("type"),
                    "comment": c.get("comment", ""),
                    "role": c.get("role") or "dimension",
                }
                for c in t.get("columns", [])
            ]
            logger.info(
                "tool_get_table_detail: found '%s' — %d column(s)", name, len(cols)
            )
            logger.debug(
                "tool_get_table_detail: '%s' columns: [%s]",
                name,
                ", ".join(f"{c['name']}:{c['type']}" for c in cols),
            )
            return json.dumps(
                {
                    "name": t.get("name"),
                    "full_name": t.get("full_name"),
                    "object_kind": t.get("object_kind") or "table",
                    "comment": t.get("comment", ""),
                    "columns": cols,
                    "column_count": len(cols),
                }
            )
    logger.warning(
        "tool_get_table_detail: table '%s' not found in %d available table(s)",
        table_name,
        len(available_tables),
    )
    return json.dumps({"error": f"Table '{table_name}' not found"})


def tool_get_table_detail_bounded(
    ctx: ToolContext, *, table_name: str = "", **_kwargs
) -> str:
    """Bounded :func:`tool_get_table_detail` for ontology Generate's detection.

    At most ``_MAX_COLUMN_PAGE`` columns are returned; a wider table says how
    many are shown and points to ``get_table_columns`` for the rest (#173).
    """
    logger.info("tool_get_table_detail: looking up '%s'", table_name)
    if not table_name:
        logger.warning("tool_get_table_detail: called without table_name parameter")
        return json.dumps({"error": "table_name is required"})

    table = _find_table(ctx, table_name)
    if table is None:
        logger.warning(
            "tool_get_table_detail: table '%s' not found in %d available table(s)",
            table_name,
            len(ctx.metadata.get("tables", [])),
        )
        return json.dumps({"error": f"Table '{table_name}' not found"})

    columns = table.get("columns") or []
    cols = [_column_entry(c) for c in columns[:_MAX_COLUMN_PAGE]]
    full_name = table.get("full_name") or table.get("name")
    logger.info(
        "tool_get_table_detail: found '%s' — %d column(s)", full_name, len(columns)
    )
    out = {
        "name": table.get("name"),
        "full_name": table.get("full_name"),
        "object_kind": table.get("object_kind") or "table",
        "comment": table.get("comment", ""),
        "columns": cols,
        "column_count": len(columns),
    }
    if len(columns) > len(cols):
        out["has_more"] = True
        out["_note"] = (
            f"{len(cols)} of {len(columns)} columns shown. Read the rest with "
            f"get_table_columns('{full_name}', offset={len(cols)}, limit={_MAX_COLUMN_PAGE})."
        )
    return json.dumps(out)


# =====================================================
# OpenAI function-calling definitions
# =====================================================

GET_METADATA_DEF: dict = {
    "type": "function",
    "function": {
        "name": "get_metadata",
        "description": (
            "Get the domain's database source metadata: table/view/metric-view "
            "names (full catalog.schema.table), object_kind, column names, "
            "data types, column roles (dimension vs measure on metric views), "
            "and descriptions. Call this first to understand the available data."
        ),
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
}

METADATA_TOOL_DEFINITIONS: List[dict] = [
    {
        "type": "function",
        "function": {
            "name": "get_metadata",
            "description": (
                "Get the domain's database source metadata: table/view/metric-view "
                "names (full catalog.schema.table), object_kind, column names, "
                "data types, column roles (dimension vs measure on metric views), "
                "and descriptions. Call this first to understand the available data."
            ),
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_table_detail",
            "description": (
                "Get detailed metadata for a single table, view, or metric view, "
                "including object_kind and per-column role."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "table_name": {
                        "type": "string",
                        "description": "Full (catalog.schema.table) or short table name",
                    }
                },
                "required": ["table_name"],
            },
        },
    },
]

METADATA_TOOL_HANDLERS: Dict[str, Callable] = {
    "get_metadata": tool_get_metadata,
    "get_table_detail": tool_get_table_detail,
}

_PAGE_PARAMS = {
    "offset": {"type": "integer", "description": "First item to return (0-based)."},
    "limit": {"type": "integer", "description": "Maximum items to return."},
}

# Bounded metadata tools, used only by ontology Generate's Stage-1 detection
# (issue #173). The shared lists above and ``tool_get_metadata`` are
# unchanged for the other agents.
BOUNDED_METADATA_TOOL_DEFINITIONS: List[dict] = [
    {
        "type": "function",
        "function": {
            "name": "get_metadata",
            "description": (
                "Get a compact outline of the domain's tables, views and metric "
                "views: full name, object_kind, comment, column_count and the "
                f"first {_OUTLINE_COLUMN_NAMES} column names per table. Paged "
                f"(at most {_OUTLINE_MAX_TABLES} tables per call); the result "
                "says how many tables are shown. Call this first."
            ),
            "parameters": {
                "type": "object",
                "properties": _PAGE_PARAMS,
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_table_columns",
            "description": (
                "Read one page of a table's columns (name, type, comment, role). "
                f"limit <= {_MAX_COLUMN_PAGE}. Use it to read a wide table in pages "
                "until has_more is false."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "table_name": {
                        "type": "string",
                        "description": "Full (catalog.schema.table) or short table name",
                    },
                    **_PAGE_PARAMS,
                },
                "required": ["table_name"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_table_detail",
            "description": (
                "Get detailed metadata for a single table, view, or metric view, "
                f"including object_kind and per-column role (first {_MAX_COLUMN_PAGE} "
                "columns; page wider tables with get_table_columns)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "table_name": {
                        "type": "string",
                        "description": "Full (catalog.schema.table) or short table name",
                    }
                },
                "required": ["table_name"],
            },
        },
    },
]

BOUNDED_METADATA_TOOL_HANDLERS: Dict[str, Callable] = {
    "get_metadata": tool_get_metadata_outline,
    "get_table_columns": tool_get_table_columns,
    "get_table_detail": tool_get_table_detail_bounded,
}
