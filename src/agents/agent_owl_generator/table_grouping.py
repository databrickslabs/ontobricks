"""Table grouping for Stage-1 detection at scale (issue #173).

Detection over a large selection runs once per *group* of related tables so
that every detection call reads a bounded slice of the schema. A grouper is
a single function with this interface::

    group_tables(tables, *, max_tables, max_columns) -> list[list[table]]

``tables`` are metadata table dicts (``name``, ``full_name``, ``comment``,
``columns``) in selection order. The result must be a partition: every
table lands in exactly one group, no table is dropped or duplicated, each
group holds at most ``max_tables`` tables and at most ``max_columns``
columns — except a single table wider than ``max_columns``, which forms a
group of its own (it is then read in column pages).

:func:`group_tables` is the entry point the detection orchestrator calls.
It uses the optional ``schemagate`` implementation
(:mod:`agents.agent_owl_generator.schemagate_grouping`) when that library is
installed, and the built-in deterministic grouper
(:func:`group_tables_builtin`) otherwise — or whenever the optional grouper
fails or returns something that is not a valid partition. Completeness is
always checked here, never trusted.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, List, Sequence, Set

from back.core.logging import get_logger

logger = get_logger(__name__)

Table = Dict[str, Any]
TableGroups = List[List[Table]]
TableGrouper = Callable[..., TableGroups]

# Relative weights of the three affinity signals between two tables.
_JOIN_WEIGHT = 3.0
_NAME_WEIGHT = 2.0
_COMMENT_WEIGHT = 1.0
# Tokens that say nothing about the subject of a table.
_STOP_TOKENS = frozenset(
    {
        "a",
        "an",
        "and",
        "the",
        "of",
        "for",
        "to",
        "in",
        "on",
        "by",
        "with",
        "tbl",
        "table",
        "tables",
        "view",
        "vw",
        "v",
        "fact",
        "fct",
        "dim",
        "stg",
        "raw",
        "src",
        "history",
        "hist",
        "snapshot",
        "audit",
        "log",
        "column",
        "columns",
        "data",
        "info",
        "details",
    }
)
# Column-name suffixes that mark a join key to another table (``customer_id``).
_JOIN_KEY_RE = re.compile(r"^(?P<stem>[a-z0-9_]+?)_?(?:id|key|fk)$")
_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")


def _tokens(text: Any) -> List[str]:
    words = re.findall(r"[a-z0-9]+", _CAMEL_RE.sub(" ", str(text or "")).lower())
    return [_singular(w) for w in words if len(w) > 1 and w not in _STOP_TOKENS]


def _singular(word: str) -> str:
    if len(word) > 4 and word.endswith("ies"):
        return word[:-3] + "y"
    if len(word) > 3 and word.endswith("s") and not word.endswith("ss"):
        return word[:-1]
    return word


def _short_name(table: Table) -> str:
    return str(table.get("name") or table.get("full_name") or "").rsplit(".", 1)[-1]


def column_weight(table: Table) -> int:
    return max(1, len(table.get("columns") or []))


def _frequent_tokens(token_sets: Sequence[Set[str]]) -> Set[str]:
    """Tokens shared by more than half of the tables carry no grouping signal
    (a common prefix, boilerplate comments) — drop them."""
    if len(token_sets) < 4:
        return set()
    counts: Dict[str, int] = {}
    for tokens in token_sets:
        for tok in tokens:
            counts[tok] = counts.get(tok, 0) + 1
    return {tok for tok, n in counts.items() if n > len(token_sets) / 2}


def _jaccard(a: Set[str], b: Set[str]) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


def _join_edges(tables: Sequence[Table]) -> Dict[int, Set[int]]:
    """Join hints from column names: ``<stem>_id`` points at a table whose
    subject tokens spell ``<stem>`` (``customer_id`` -> ``customer``,
    ``customer_history``). Metadata carries no declared foreign keys today,
    so naming is the only join signal available offline."""
    by_stem: Dict[str, List[int]] = {}
    for i, table in enumerate(tables):
        stem = "_".join(_tokens(_short_name(table)))
        if stem:
            by_stem.setdefault(stem, []).append(i)
    edges: Dict[int, Set[int]] = {i: set() for i in range(len(tables))}
    for i, table in enumerate(tables):
        for column in table.get("columns") or []:
            match = _JOIN_KEY_RE.match(str(column.get("name") or "").lower())
            if not match:
                continue
            stem = "_".join(_tokens(match.group("stem")))
            for j in by_stem.get(stem, ()):
                if j != i:
                    edges[i].add(j)
                    edges[j].add(i)
    return edges


def _affinities(tables: Sequence[Table]) -> List[Dict[int, float]]:
    """Sparse symmetric affinity matrix: join hints, name-token and
    comment-token similarity."""
    names = [set(_tokens(_short_name(t))) for t in tables]
    comments = [set(_tokens(t.get("comment"))) for t in tables]
    noisy_names, noisy_comments = _frequent_tokens(names), _frequent_tokens(comments)
    names = [n - noisy_names for n in names]
    comments = [c - noisy_comments for c in comments]
    edges = _join_edges(tables)
    aff: List[Dict[int, float]] = [{} for _ in tables]
    for i in range(len(tables)):
        for j in range(i + 1, len(tables)):
            score = (
                _JOIN_WEIGHT * (j in edges[i])
                + _NAME_WEIGHT * _jaccard(names[i], names[j])
                + _COMMENT_WEIGHT * _jaccard(comments[i], comments[j])
            )
            if score > 0:
                aff[i][j] = aff[j][i] = score
    return aff


def _grow_group(
    seed: int,
    aff: List[Dict[int, float]],
    weights: List[int],
    assigned: Set[int],
    *,
    max_tables: int,
    max_columns: int,
) -> List[int]:
    """Greedily add the unassigned table most related to the group so far,
    while it stays within both budgets and is related at all."""
    group, columns = [seed], weights[seed]
    assigned.add(seed)
    pull: Dict[int, float] = {j: s for j, s in aff[seed].items() if j not in assigned}
    while len(group) < max_tables and pull:
        fitting = [j for j in pull if columns + weights[j] <= max_columns]
        if not fitting:
            break
        best = max(fitting, key=lambda j: (pull[j], -j))
        group.append(best)
        columns += weights[best]
        assigned.add(best)
        del pull[best]
        for j, s in aff[best].items():
            if j not in assigned:
                pull[j] = pull.get(j, 0.0) + s
    return sorted(group)


def pack_groups(
    groups: List[List[int]], weights: List[int], *, max_tables: int, max_columns: int
):
    """Merge small groups (first-fit decreasing) so unrelated leftovers do
    not each cost a detection call; budgets still hold."""
    bins: List[List[int]] = []
    for group in sorted(groups, key=lambda g: (-sum(weights[i] for i in g), g[0])):
        cols = sum(weights[i] for i in group)
        for b in bins:
            if (
                len(b) + len(group) <= max_tables
                and sum(weights[i] for i in b) + cols <= max_columns
            ):
                b.extend(group)
                break
        else:
            bins.append(list(group))
    return sorted((sorted(b) for b in bins), key=lambda b: b[0])


def group_tables_builtin(
    tables: Sequence[Table], *, max_tables: int, max_columns: int
) -> TableGroups:
    """Deterministic built-in grouper (no third-party dependency).

    Tables are linked by join hints (``<table>_id`` columns), name-token and
    comment-token similarity. Groups are grown greedily from the most
    connected (then widest) table, bounded by ``max_tables`` and
    ``max_columns``, then small leftovers are packed together.
    """
    tables = list(tables)
    if not tables:
        return []
    max_tables, max_columns = max(1, int(max_tables)), max(1, int(max_columns))
    weights = [column_weight(t) for t in tables]
    aff = _affinities(tables)
    order = sorted(
        range(len(tables)), key=lambda i: (-sum(aff[i].values()), -weights[i], i)
    )
    assigned: Set[int] = set()
    groups = [
        _grow_group(
            i, aff, weights, assigned, max_tables=max_tables, max_columns=max_columns
        )
        for i in order
        if i not in assigned
    ]
    packed = pack_groups(
        groups, weights, max_tables=max_tables, max_columns=max_columns
    )
    return [[tables[i] for i in group] for group in packed]


def _table_key(table: Table) -> str:
    return str(table.get("full_name") or table.get("name") or "")


def is_valid_partition(
    tables: Sequence[Table], groups: TableGroups, *, max_tables: int, max_columns: int
) -> bool:
    """Every table exactly once, no group empty, both budgets respected (a
    single over-wide table may form its own group)."""
    expected = sorted(_table_key(t) for t in tables)
    got = sorted(_table_key(t) for group in groups for t in group)
    if got != expected or any(not group for group in groups):
        return False
    for group in groups:
        if len(group) > max_tables:
            return False
        if len(group) > 1 and sum(column_weight(t) for t in group) > max_columns:
            return False
    return True


def group_tables(
    tables: Sequence[Table], *, max_tables: int, max_columns: int
) -> TableGroups:
    """Group *tables* for detection: optional ``schemagate`` grouper when
    installed, else (or on any failure) the built-in grouper."""
    tables = list(tables)
    try:
        from agents.agent_owl_generator import schemagate_grouping

        groups = schemagate_grouping.group_tables(
            tables, max_tables=max_tables, max_columns=max_columns
        )
    except ImportError:
        groups = None
    except Exception:  # noqa: BLE001 — optional grouper; the built-in one always works
        logger.debug(
            "schemagate table grouping failed; using the built-in grouper",
            exc_info=True,
        )
        groups = None
    if groups is not None and is_valid_partition(
        tables, groups, max_tables=max(1, max_tables), max_columns=max(1, max_columns)
    ):
        return groups
    if groups is not None:
        logger.debug(
            "schemagate table grouping returned an invalid partition; using the built-in grouper"
        )
    return group_tables_builtin(tables, max_tables=max_tables, max_columns=max_columns)
