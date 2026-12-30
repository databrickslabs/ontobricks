"""Rebuild the search-cache companions of one Lakebase graph version.

Two families are rebuilt together, in one transaction per family:

* certified (union view): ``_adj_out`` / ``_adj_in`` / ``_entity_search`` / ``_props``
* asserted (``…_asserted`` view, no derived rows): ``_entity_search_asserted``
  and ``_asserted_adj_out`` / ``_asserted_adj_in`` / ``_asserted_props``

The Original Graph reads only the asserted family, so it never walks
adjacency built from reasoning, cohort or community triples.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List

from back.core.graphdb.constants import RDF_TYPE
from back.core.graphdb.lakebase import _adjacency_ddl
from back.core.graphdb.props import forget_missing_props
from back.core.helpers import validate_table_name


def _companion_ids(store: Any, table_name: str) -> Dict[str, Any]:
    asserted_spo = store.synced_table_name(table_name)
    # Asserted companions are named from the asserted relation, so these ids
    # belong to the ``…_asserted_*`` family even when *asserted_spo* is the
    # ``_sync`` fallback.
    return {
        "union_view": store._sql_relation(table_name),
        "adj": store.adjacency_table_ids(table_name),
        "search": store.entity_search_table_id(table_name),
        "search_asserted": store.entity_search_asserted_table_id(table_name),
        "props": store.props_table_id(table_name),
        "asserted_spo": asserted_spo,
        "asserted_adj": store.adjacency_table_ids(asserted_spo),
        "asserted_props": store.props_table_id(asserted_spo),
    }


def companion_tables(store: Any, table_name: str) -> List[str]:
    """Physical names of every search-cache companion of *table_name*."""
    ids = _companion_ids(store, table_name)
    return [
        *ids["adj"],
        *ids["asserted_adj"],
        ids["search"],
        ids["search_asserted"],
        ids["props"],
        ids["asserted_props"],
    ]


def scoped_cache_keys(triples: Iterable[Dict[str, str]]) -> Dict[str, bool]:
    """``{subject: retyped}`` for the subjects of *triples*.

    A companion row only depends on its subject's triples and on whether its
    neighbour is typed, so refreshing these subjects (plus the incoming edges of
    a subject whose ``rdf:type`` changed) is equivalent to a full rebuild.
    """
    keys: Dict[str, bool] = {}
    for t in triples:
        subject = t.get("subject") or ""
        if subject:
            keys[subject] = keys.get(subject, False) or t.get("predicate") == RDF_TYPE
    return keys


def refresh_graph_companions_for(
    store: Any, table_name: str, triples: Iterable[Dict[str, str]]
) -> int:
    """Update the companions for the subjects *triples* touch; returns their count.

    The companions must already exist and match the graph before the change.
    """
    validate_table_name(table_name)
    keys = scoped_cache_keys(triples)
    if not keys:
        return 0
    ids = _companion_ids(store, table_name)
    retyped = any(keys.values())
    with store._txn_cursor() as (_, cur):
        _adjacency_ddl.stage_cache_keys(cur, keys)
        for spo, (adj_out, adj_in), props in (
            (ids["union_view"], ids["adj"], ids["props"]),
            (ids["asserted_spo"], ids["asserted_adj"], ids["asserted_props"]),
        ):
            _adjacency_ddl.refresh_adjacency_for_keys(
                cur, spo, adj_out, adj_in, retyped=retyped
            )
            _adjacency_ddl.refresh_props_for_keys(cur, spo, props)
        _adjacency_ddl.refresh_entity_search_for_keys(
            cur, ids["union_view"], ids["search"]
        )
        _adjacency_ddl.refresh_entity_search_for_keys(
            cur, ids["asserted_spo"], ids["search_asserted"]
        )
    return len(keys)


def rebuild_graph_companions(store: Any, table_name: str) -> None:
    """Materialise every search-cache companion of *table_name* on *store*."""
    validate_table_name(table_name)
    ids = _companion_ids(store, table_name)
    union_view = ids["union_view"]
    adj_out, adj_in = ids["adj"]
    search = ids["search"]
    search_asserted = ids["search_asserted"]
    asserted_spo = ids["asserted_spo"]
    props = ids["props"]
    asserted_adj_out, asserted_adj_in = ids["asserted_adj"]
    asserted_props = ids["asserted_props"]

    with store._cursor() as cur:
        _adjacency_ddl.ensure_adjacency_tables(cur, adj_out, adj_in)
        _adjacency_ddl.ensure_adjacency_tables(cur, asserted_adj_out, asserted_adj_in)
        _adjacency_ddl.ensure_entity_search_table(cur, search)
        _adjacency_ddl.ensure_entity_search_table(cur, search_asserted)
        _adjacency_ddl.ensure_props_table(cur, props)
        _adjacency_ddl.ensure_props_table(cur, asserted_props)
    with store._txn_cursor() as (_, cur):
        _adjacency_ddl.rebuild_adjacency_data(cur, union_view, adj_out, adj_in)
        _adjacency_ddl.rebuild_adjacency_data(
            cur, asserted_spo, asserted_adj_out, asserted_adj_in
        )
        _adjacency_ddl.rebuild_entity_search_data(cur, union_view, search)
        _adjacency_ddl.rebuild_entity_search_data(cur, asserted_spo, search_asserted)
        _adjacency_ddl.rebuild_props_data(cur, union_view, props)
        _adjacency_ddl.rebuild_props_data(cur, asserted_spo, asserted_props)
    with store._cursor() as cur:
        _adjacency_ddl.analyze_adjacency_tables(cur, adj_out, adj_in)
        _adjacency_ddl.analyze_adjacency_tables(cur, asserted_adj_out, asserted_adj_in)
        _adjacency_ddl.analyze_entity_search_table(cur, search)
        _adjacency_ddl.analyze_entity_search_table(cur, search_asserted)
        _adjacency_ddl.analyze_props_table(cur, props)
        _adjacency_ddl.analyze_props_table(cur, asserted_props)
    forget_missing_props(props)
    forget_missing_props(asserted_props)
