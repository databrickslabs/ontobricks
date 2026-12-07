"""SPARQL evaluated in memory over a sandbox snapshot or a served graph."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from rdflib import Graph, Literal, URIRef
from rdflib.term import BNode

from back.core.errors import ValidationError
from back.core.graphdb import get_graphdb
from back.core.w3c import sparql as sparql_mod
from back.objects.digitaltwin.TwinGraphAccess import TwinGraphAccess
from back.objects.intelligence import Simulation


class TwinSandboxSparql:
    """Run a read-only SPARQL query against a ready sandbox table or a served graph.

    The physical sandbox (not the Explorer union view) is loaded into RDFLib
    so SELECT queries see hypothetical facts. Large snapshots are refused.
    """

    MAX_TRIPLES = 20000

    def __init__(self, domain: Any, settings: Any) -> None:
        self._domain = domain
        self._settings = settings

    def execute(
        self,
        query: str,
        limit: Optional[int],
        simulation_id: str,
    ) -> Dict[str, Any]:
        sid = TwinGraphAccess.sandbox_id(simulation_id)
        if not sid:
            raise ValidationError("simulation_id is required for sandbox SPARQL")
        query = sparql_mod.require_read_only_sparql(query)
        store = self._require_store()
        table = Simulation(self._domain, self._settings).sandbox_relation(
            sid, store=store
        )
        result = self._run_on_table(store, table, query, limit, "sandbox")
        result["simulation_id"] = sid
        return result

    def execute_served(
        self,
        query: str,
        limit: Optional[int],
        include_inferred: bool = True,
    ) -> Dict[str, Any]:
        """Run *query* over the graph a PUBLISHED version serves (Lakebase / Neo4j).

        The served graph cannot be reached through the R2RML → Spark SQL path
        (that compiles against the prepared Lakehouse graph), so it is loaded
        from the serve store and evaluated in memory. Large graphs are refused.
        """
        query = sparql_mod.require_read_only_sparql(query)
        store = self._require_store()
        table = TwinGraphAccess.graph_query_table(
            self._domain, self._settings, store, include_inferred=include_inferred
        )
        return self._run_on_table(store, table, query, limit, "served")

    def _require_store(self) -> Any:
        store = get_graphdb(self._domain, self._settings)
        if store is None:
            raise ValidationError("Graph backend not configured")
        return store

    def _run_on_table(
        self,
        store: Any,
        table: str,
        query: str,
        limit: Optional[int],
        label: str,
    ) -> Dict[str, Any]:
        total = store.paginated_count(table, [])
        if total > self.MAX_TRIPLES:
            raise ValidationError(
                f"This {label} graph is too large for SPARQL in-memory. "
                "Use GraphQL, or GET /api/v1/digitaltwin/triples."
            )
        graph = self._load(store, table, total)
        rows, columns = self._run(graph, query, limit)
        return {
            "success": True,
            "results": rows,
            "columns": columns,
            "count": len(rows),
            "engine": label,
            "generated_sql": f"-- SPARQL on {label} table {table} ({total} triples)",
        }

    def _load(self, store: Any, table: str, total: int) -> Graph:
        graph = Graph()
        for row in store.paginated_triples(table, [], max(total, 1), 0):
            graph.add(self._triple(row))
        return graph

    @staticmethod
    def _triple(row: dict) -> tuple:
        subject = TwinSandboxSparql._term(row.get("subject") or "")
        predicate = TwinSandboxSparql._term(row.get("predicate") or "")
        obj = TwinSandboxSparql._term(row.get("object") or "")
        return (subject, predicate, obj)

    @staticmethod
    def _term(raw: str):
        text = str(raw or "")
        if text.startswith("_:"):
            return BNode(text[2:])
        if text.startswith("http://") or text.startswith("https://") or text.startswith("urn:"):
            return URIRef(text)
        return Literal(text)

    @staticmethod
    def _run(graph: Graph, query: str, limit: Optional[int]) -> tuple[List[dict], List[str]]:
        result = graph.query(query)
        vars_ = list(result.vars or [])
        names = [str(v).lstrip("?") for v in vars_]
        rows: List[dict] = []
        cap = int(limit) if limit else None
        for binding in result:
            if cap is not None and len(rows) >= cap:
                break
            if names:
                rows.append(
                    {
                        name: TwinSandboxSparql._n3(binding[var])
                        for name, var in zip(names, vars_)
                    }
                )
            else:
                rows.append({"value": TwinSandboxSparql._n3(binding)})
        return rows, names or ["value"]

    @staticmethod
    def _n3(term: Any) -> str:
        if term is None:
            return ""
        to_n3 = getattr(term, "n3", None)
        if callable(to_n3):
            return str(term)
        return str(term)
