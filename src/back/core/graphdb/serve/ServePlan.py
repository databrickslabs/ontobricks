"""Objects the next Serve of a context version will create (Publication → Serve).

A pure, read-only *preview*: it derives the physical names from the context
name / version and the persisted serve target (backend + non-secret overrides),
without opening any connection to the backend. The groups use the same shape as
the Graph objects inventory (``key`` / ``title`` / ``location`` / ``items``) so
the page renders both the same way. Items carry ``kind`` (``table`` | ``view`` |
``sync`` | ``graph``), ``name`` and a short ``detail``.

What each backend creates when serving:

* ``lakehouse`` — served in place: nothing is copied unless the
  ``materialization`` override asks for a Delta table; the search companions are
  rebuilt when the search cache is on.
* ``lakebase`` — the ``…_served`` pivot (Unity Catalog), the served table
  (Lakeflow synced table or app-managed copy), the reader views and, with the
  search cache on, the Postgres companions.
* ``neo4j`` — the ``…_served`` pivot (Unity Catalog) and the graph loaded in the
  chosen Neo4j connection.
"""

from __future__ import annotations

from typing import Any, Dict, List

from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.graphdb.SearchCachePolicy import SearchCachePolicy
from back.core.graphdb.delta import _table_naming as naming
from back.core.graphdb.engine_config import (
    apply_serve_overrides,
    resolve_neo4j_connection,
)
from back.core.graphdb.serve_config import serve_materialization
from back.core.helpers import effective_graph_name
from back.core.logging import get_logger

logger = get_logger(__name__)

_SEARCH_CACHE = "Search cache"
# Delta companions of the search cache, in the order the Cache tab lists them.
_DELTA_COMPANIONS = (
    naming.adj_out_fqn,
    naming.adj_in_fqn,
    naming.props_fqn,
    naming.entity_search_fqn,
    naming.asserted_adj_out_fqn,
    naming.asserted_adj_in_fqn,
    naming.asserted_props_fqn,
    naming.entity_search_asserted_fqn,
)


class ServePlan:
    """Preview of the objects one Serve creates for a context version."""

    @classmethod
    def for_domain(cls, domain: Any, settings: Any) -> Dict[str, Any]:
        """Return ``{backend, graph_name, groups, message}`` for *domain*."""
        backend, overrides = GraphDBFactory.resolve_serve_target(domain)
        out: Dict[str, Any] = {
            "success": True,
            "backend": backend,
            "graph_name": effective_graph_name(domain),
            "groups": [],
            "message": "",
        }
        if GraphDBFactory.resolve_build_mode(domain) == "none" or backend == "none":
            out["message"] = "An ontology-only context creates no graph objects."
            return out

        builders = {
            "lakehouse": cls._lakehouse,
            "lakebase": cls._lakebase,
            "neo4j": cls._neo4j,
        }
        build = builders.get(backend)
        if build is None:
            out["message"] = f"Unknown serve backend {backend!r}."
            return out
        cache_on = cls._search_cache_on(domain, overrides)
        out["groups"] = [g for g in build(domain, settings, overrides, cache_on) if g["items"]]
        if backend == "lakehouse" and not out["groups"]:
            out["message"] = (
                "Served in place: the Lakehouse graph is read as is, no extra object is created."
            )
        return out

    # ------------------------------------------------------------------
    # Backends
    # ------------------------------------------------------------------

    @classmethod
    def _lakehouse(cls, domain, settings, overrides, cache_on) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        if serve_materialization({"overrides": overrides}) == "table":
            items.append(
                cls._item("table", naming.data_table_fqn(domain, settings),
                          "Graph copied into a Delta table")
            )
        if cache_on:
            items += [cls._item("table", fn(domain, settings), _SEARCH_CACHE) for fn in _DELTA_COMPANIONS]
        return [cls._uc_group(domain, settings, items)]

    @classmethod
    def _lakebase(cls, domain, settings, overrides, cache_on) -> List[Dict[str, Any]]:
        from back.core.graphdb.lakebase import _adjacency_ddl as adj
        from back.core.graphdb.lakebase import _companion_ddl as ddl

        cfg = cls._engine_section("lakebase", domain, settings, overrides)
        graph = effective_graph_name(domain)
        managed = str(cfg.get("sync_mode") or "").strip() == "managed_synced"
        pg_schema = cls._lakebase_schema(domain, settings, cfg)

        uc_items = [cls._pivot(domain, settings, "Graph snapshot handed to Lakebase")]
        pg_items: List[Dict[str, Any]] = []
        served_name = ddl.synced_phy(graph)
        if managed:
            catalog = str(cfg.get("sync_uc_catalog") or "").strip() or cls._delta_catalog(domain)
            uc_schema = str(cfg.get("sync_uc_schema") or "").strip() or pg_schema
            uc_items.append(
                cls._item("sync", ".".join(p for p in (catalog, uc_schema, served_name) if p),
                          "Lakeflow synced table")
            )
            pg_items.append(cls._item("table", served_name, "Synced from Unity Catalog"))
        else:
            pg_items.append(cls._item("table", served_name, "Served triples (copy, atomic swap)"))
        pg_items += [
            cls._item("view", ddl.view_phy(graph), "Reader view (all triples)"),
            cls._item("view", ddl.asserted_phy(graph), "Reader view (asserted only)"),
        ]
        if cache_on:
            pg_items += [
                cls._item("table", name, _SEARCH_CACHE)
                for name in (
                    adj.adj_out_phy(graph), adj.adj_in_phy(graph), adj.props_phy(graph),
                    adj.entity_search_phy(graph), adj.asserted_adj_out_phy(graph),
                    adj.asserted_adj_in_phy(graph), adj.asserted_props_phy(graph),
                    adj.entity_search_asserted_phy(graph),
                )
            ]
        return [
            cls._uc_group(domain, settings, uc_items),
            cls._group("postgres", "Lakebase (Postgres)", pg_schema, pg_items),
        ]

    @classmethod
    def _neo4j(cls, domain, settings, overrides, cache_on) -> List[Dict[str, Any]]:
        section = cls._engine_section("neo4j", domain, settings, overrides)
        connection = str(overrides.get("connection") or "").strip()
        profile = resolve_neo4j_connection(section, connection) or resolve_neo4j_connection(
            {"neo4j": section}, connection
        )
        database = str(overrides.get("database") or profile.get("database") or "").strip()
        detail = "Nodes and relationships loaded from the snapshot"
        if connection:
            detail += f" (connection {connection})"
        return [
            cls._uc_group(
                domain, settings, [cls._pivot(domain, settings, "Graph snapshot handed to Neo4j")]
            ),
            cls._group(
                "neo4j", "Neo4j", database, [cls._item("graph", effective_graph_name(domain), detail)]
            ),
        ]

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _search_cache_on(domain: Any, overrides: Dict[str, Any]) -> bool:
        """Companion switch: the Serve override wins over the domain's (like ``ServeContext``)."""
        raw = overrides.get("search_cache")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return SearchCachePolicy.graph_cache_rebuild_allowed(domain)
        return SearchCachePolicy.normalize_graph_cache_enabled(raw)

    @staticmethod
    def _engine_section(backend: str, domain: Any, settings: Any, overrides: Dict[str, Any]) -> Dict[str, Any]:
        """Per-backend config: global ``Settings → Back end`` merged with *overrides*."""
        try:
            global_cfg = GraphDBFactory._resolve_graph_engine_config(domain, settings) or {}
        except Exception as exc:  # noqa: BLE001 - a preview must never fail the page
            logger.warning("serve plan: global backend config unavailable: %s", exc)
            global_cfg = {}
        return apply_serve_overrides(backend, global_cfg, overrides)

    @staticmethod
    def _lakebase_schema(domain: Any, settings: Any, cfg: Dict[str, Any]) -> str:
        from back.core.graphdb.lakebase.FlatStore import resolve_lakebase_graph_schema

        try:
            return resolve_lakebase_graph_schema(domain, settings, str(cfg.get("schema") or ""))
        except Exception as exc:  # noqa: BLE001
            logger.warning("serve plan: Lakebase schema unresolved: %s", exc)
            return ""

    @staticmethod
    def _delta_catalog(domain: Any) -> str:
        return str((getattr(domain, "delta", None) or {}).get("catalog") or "").strip()

    @classmethod
    def _pivot(cls, domain: Any, settings: Any, detail: str) -> Dict[str, Any]:
        return cls._item("table", naming.served_table_fqn(domain, settings), detail)

    @classmethod
    def _uc_group(cls, domain: Any, settings: Any, items: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Unity Catalog group; items in the group location keep only their leaf name."""
        location = ""
        leafs: List[Dict[str, Any]] = []
        for item in items:
            parts = item["name"].split(".")
            if len(parts) == 3:
                prefix = ".".join(parts[:2])
                location = location or prefix
                if prefix == location:
                    item = {**item, "name": parts[2]}
            if item["name"]:
                leafs.append(item)
        return cls._group("unity_catalog", "Unity Catalog", location, leafs)

    @staticmethod
    def _item(kind: str, name: str, detail: str) -> Dict[str, Any]:
        return {"kind": kind, "name": name, "detail": detail}

    @staticmethod
    def _group(key: str, title: str, location: str, items: List[Dict[str, Any]]) -> Dict[str, Any]:
        return {"key": key, "title": title, "location": location, "items": items}
