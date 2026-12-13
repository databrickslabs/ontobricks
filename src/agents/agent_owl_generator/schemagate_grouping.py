"""Optional table grouper backed by the ``schemagate`` library (issue #173).

Same interface as :func:`agents.agent_owl_generator.table_grouping.group_tables_builtin`::

    group_tables(tables, *, max_tables, max_columns) -> list[list[table]]

``schemagate`` (Apache-2.0, ``pip install "schemagate[select]"``) is never a
required dependency: it is imported lazily, and
:func:`agents.agent_owl_generator.table_grouping.group_tables` falls back to
the built-in grouper when it is missing, raises, or returns anything that is
not a complete partition.

How: a schemagate catalog is built in memory from the same metadata dicts
(no database connection), its implied joins are inferred from column names,
and each not-yet-grouped table — widest first — seeds a group with the
tables schemagate selects for a question made of the seed's name and
comment, within the ``max_tables`` / ``max_columns`` budget. Everything runs
in-process: a hashing embedder, no reranking model, and the process
environment is ignored when choosing the selector, so no schema text is sent
anywhere.
"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence, Tuple

from agents.agent_owl_generator.table_grouping import (
    Table,
    TableGroups,
    column_weight,
    pack_groups,
)


def _object_key(schema: Any, name: Any) -> Tuple[str, str]:
    return str(schema or ""), str(name or "")


def _build_catalog(tables: Sequence[Table]):
    """In-memory schemagate catalog for *tables*; returns ``(catalog, keys)``
    where ``keys[i]`` identifies table ``i`` in selection hits."""
    from schemagate import Catalog, Column, HashingEmbedder, ObjectDoc
    from schemagate.service import selector_from_env

    # No shadow-table collapsing: every selected table must stay groupable.
    catalog = Catalog(
        embedder=HashingEmbedder(), shadow_suffixes=(), shadow_prefixes=()
    )
    # An empty environment: the in-process compiled selector when installed,
    # never a remote selection service configured through env vars.
    catalog.selector = selector_from_env({})
    keys: List[Tuple[str, str]] = []
    docs = []
    for table in tables:
        full_name = str(table.get("full_name") or table.get("name") or "")
        schema, _, name = full_name.rpartition(".")
        keys.append(_object_key(schema, name))
        docs.append(
            ObjectDoc(
                name=name,
                schema=schema or None,
                kind=(
                    "VIEW"
                    if (table.get("object_kind") or "table") != "table"
                    else "TABLE"
                ),
                description=table.get("comment") or None,
                columns=[
                    Column(
                        name=str(c.get("name") or ""),
                        type=str(c.get("type") or ""),
                        comment=c.get("comment") or None,
                    )
                    for c in table.get("columns") or []
                    if c.get("name")
                ],
            )
        )
    catalog.add_all(docs)
    catalog.infer_foreign_keys()
    catalog.index()
    return catalog, keys


def group_tables(
    tables: Sequence[Table], *, max_tables: int, max_columns: int
) -> TableGroups:
    """Group *tables* with schemagate selections (see module docstring)."""
    tables = list(tables)
    if not tables:
        return []
    max_tables, max_columns = max(1, int(max_tables)), max(1, int(max_columns))
    catalog, keys = _build_catalog(tables)
    index: Dict[Tuple[str, str], int] = {key: i for i, key in enumerate(keys)}
    weights = [column_weight(t) for t in tables]
    order = sorted(range(len(tables)), key=lambda i: (-weights[i], i))
    assigned: set = set()
    groups: List[List[int]] = []
    for seed in order:
        if seed in assigned:
            continue
        group, columns = [seed], weights[seed]
        assigned.add(seed)
        question = f"{keys[seed][1]}: {tables[seed].get('comment') or ''}".strip()
        selection = catalog.select(question, top_k=max_tables, reranker=False)
        for hit in selection.hits:
            if len(group) >= max_tables:
                break
            j = index.get(_object_key(hit.doc.schema, hit.doc.name))
            if j is None or j in assigned or columns + weights[j] > max_columns:
                continue
            group.append(j)
            columns += weights[j]
            assigned.add(j)
        groups.append(sorted(group))
    packed = pack_groups(
        groups, weights, max_tables=max_tables, max_columns=max_columns
    )
    return [[tables[i] for i in group] for group in packed]
