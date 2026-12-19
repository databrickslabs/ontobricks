"""Shared property-companion SQL for Lakehouse and Lakebase."""

from __future__ import annotations

from typing import Any, Callable, Mapping, Optional

from back.core.graphdb.constants import RDF_TYPE
from back.core.logging import get_logger

logger = get_logger(__name__)

ExecuteQuery = Callable[[str], list[dict[str, Any]]]
_missing_props_tables: set[str] = set()

__all__ = [
    "execute_expand_with_props_fallback",
    "forget_missing_props",
    "is_missing_props_error",
    "known_missing_props",
    "props_page_sql",
    "props_select",
    "remember_missing_props",
    "reset_missing_props_cache",
]


def remember_missing_props(props_table: str) -> None:
    """Remember that a property companion is unavailable in this process."""
    if props_table:
        _missing_props_tables.add(props_table)


def known_missing_props(props_table: str) -> bool:
    """Whether a property companion previously returned a missing-table error."""
    return bool(props_table) and props_table in _missing_props_tables


def forget_missing_props(props_table: str) -> None:
    """Forget a stale negative after a successful companion rebuild."""
    _missing_props_tables.discard(props_table)


def reset_missing_props_cache() -> None:
    """Clear property companion negatives."""
    _missing_props_tables.clear()


def is_missing_props_error(exc: Exception, props_table: str) -> bool:
    """Whether *exc* reports that the attempted property table is missing."""
    # Databricks quotes each name part: `cat`.`schema`.`table_props`.
    message = str(exc).lower().replace("`", "")
    return props_table.lower() in message and any(
        marker in message
        for marker in (
            "table_or_view_not_found",
            "does not exist",
            "undefined table",
        )
    )


def execute_expand_with_props_fallback(
    *,
    execute_query: ExecuteQuery,
    sql: str,
    props_table: str,
    fallback_sql: str,
) -> list[dict[str, Any]]:
    """Execute property-backed expansion, remembering a missing companion."""
    if not props_table:
        return execute_query(sql) or []
    if known_missing_props(props_table):
        return execute_query(fallback_sql) or []
    try:
        return execute_query(sql) or []
    except Exception as exc:  # noqa: BLE001
        if not is_missing_props_error(exc, props_table):
            raise
        remember_missing_props(props_table)
        logger.info(
            "Property table is unavailable; using SPO expansion fallback: %s",
            exc,
        )
        return execute_query(fallback_sql) or []


def props_select(spo: str, subjects: str = "") -> str:
    """Return all outgoing triples whose subject is a typed instance.

    *subjects* (a SQL relation or list of URIs) limits the rows to those subjects.
    """
    only = f" AND subject IN {subjects}" if subjects else ""
    scoped = f" WHERE t.subject IN {subjects}" if subjects else ""
    return (
        f"SELECT t.subject, t.predicate, t.object "
        f"FROM {spo} t "
        f"INNER JOIN ("
        f"SELECT DISTINCT subject FROM {spo} "
        f"WHERE predicate = '{RDF_TYPE}'{only}"
        f") typed ON typed.subject = t.subject{scoped}"
    )


def _level_case_sql(
    uris: list[str],
    levels: Mapping[str, int],
    escape: Callable[[str], str],
) -> str:
    """Return a CASE expression mapping each subject to its BFS level.

    URIs without a level sort after the deepest known level. The largest
    bucket becomes the ELSE branch so the longest URI list is not repeated.
    Returns "" when every URI has the same level: there is nothing to order
    by, and CASE needs at least one WHEN.
    """
    unknown = max(levels.values(), default=-1) + 1
    buckets: dict[int, list[str]] = {}
    for uri in uris:
        buckets.setdefault(int(levels.get(uri, unknown)), []).append(uri)
    default = max(buckets, key=lambda level: (len(buckets[level]), level))
    whens = "".join(
        f"WHEN subject IN ({_literals(members, escape)}) THEN {level} "
        for level, members in sorted(buckets.items())
        if level != default
    )
    if not whens:
        return ""
    return f"CASE {whens}ELSE {default} END AS _ob_lvl"


def _literals(uris: list[str], escape: Callable[[str], str]) -> str:
    """Return *uris* as a comma-separated list of quoted SQL literals."""
    return ", ".join(f"'{escape(uri)}'" for uri in uris)


def props_page_sql(
    *,
    payload_relation: str,
    uris: list[str],
    limit: int,
    offset: int,
    escape: Callable[[str], str],
    levels: Optional[Mapping[str, int]] = None,
) -> str:
    """Return deterministic page SQL with exact count metadata.

    With *levels* (subject URI -> BFS level) the page is ordered by level
    first, so the matching entities (level 0) come before their neighbours.
    """
    if not uris:
        raise ValueError("At least one URI is required")
    distinct_uris = list(dict.fromkeys(uris))
    page_limit = int(limit)
    page_offset = int(offset)
    level_column = level_select = ""
    order = "subject, predicate, object"
    level_case = _level_case_sql(distinct_uris, levels, escape) if levels is not None else ""
    if level_case:
        level_column = f", {level_case}"
        level_select = ", _ob_lvl"
        order = f"_ob_lvl, {order}"
    outer_order = ", ".join(f"page.{column}" for column in order.split(", "))
    return (
        "WITH base AS ("
        f" SELECT DISTINCT subject, predicate, object{level_column} "
        f"FROM {payload_relation} "
        f"WHERE subject IN ({_literals(distinct_uris, escape)})"
        "), stats AS ("
        " SELECT COUNT(*) AS _ob_total FROM base"
        "), page AS ("
        f" SELECT subject, predicate, object{level_select} FROM base "
        f"ORDER BY {order} "
        f"LIMIT {page_limit} OFFSET {page_offset}"
        ") "
        "SELECT page.subject, page.predicate, page.object, stats._ob_total "
        "FROM stats LEFT JOIN page ON TRUE "
        f"ORDER BY {outer_order}"
    )
