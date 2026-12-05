"""Physical objects a simulation creates for the active graph backend."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.helpers import effective_graph_name

_ROLE_SANDBOX = "sandbox"
_ROLE_BEFORE = "before_picture"
_ROLE_ORIGIN = "origin"
_ROLE_INFERRED = "explorer_inferred"


class Artifacts:
    """Name and count the sandbox table/view (or Neo4j graph) of one scenario."""

    @classmethod
    def describe(cls, domain: Any, row: Dict[str, Any]) -> Dict[str, Any]:
        """Catalog for the workbench: planned or created objects plus run counts."""
        backend = GraphDBFactory._resolve_graph_backend(domain)
        graph_name = effective_graph_name(domain)
        sim_id = str(row.get("id") or "")
        summary = row.get("diff_summary") or {}
        objects = summary.get("artifacts") or cls.expected(
            backend, graph_name, sim_id, sandbox_table=summary.get("sandbox_table")
        )
        return {
            "status": row.get("status") or "draft",
            "backend": backend,
            "objects": objects,
            "counts": cls.counts(summary) if row.get("status") == "ready" else {},
        }

    @classmethod
    def from_sandbox(cls, sandbox: Any, backend: str) -> List[Dict[str, str]]:
        """Exact names after a run, including the Explorer overlay view."""
        from back.objects.intelligence.overlay import before_relation, origin_relation

        kind = "graph" if backend == "neo4j" else "table"
        table = getattr(sandbox, "table", "") or ""
        objects = [cls._object(kind, _ROLE_SANDBOX, table)]
        before = before_relation(table)
        origin = origin_relation(table)
        if before:
            objects.append(cls._object(kind, _ROLE_BEFORE, before))
        if origin:
            objects.append(cls._object(kind, _ROLE_ORIGIN, origin))
        if backend == "neo4j":
            return objects
        view_name = getattr(sandbox, "_view_name", None)
        if callable(view_name):
            objects.append(cls._object("view", _ROLE_INFERRED, view_name()))
        return objects

    @classmethod
    def expected(
        cls,
        backend: str,
        graph_name: str,
        sim_id: str,
        *,
        sandbox_table: Optional[str] = None,
    ) -> List[Dict[str, str]]:
        """Names this scenario will allocate (draft) or has allocated (ready)."""
        if not sim_id:
            return []
        from back.objects.intelligence.overlay import before_relation, origin_relation

        if backend == "neo4j":
            name = sandbox_table or cls._tokenised(graph_name, sim_id)
            objects = [cls._object("graph", _ROLE_SANDBOX, name)]
            before = before_relation(name)
            origin = origin_relation(name)
            if before:
                objects.append(cls._object("graph", _ROLE_BEFORE, before))
            if origin:
                objects.append(cls._object("graph", _ROLE_ORIGIN, origin))
            return objects
        # Lakehouse build: every non-Neo4j scenario (including legacy
        # ``lakebase`` rows) is named like a Delta sandbox.
        name = sandbox_table or cls._tokenised(graph_name, sim_id)
        objects = [
            cls._object("table", _ROLE_SANDBOX, name),
            cls._object("table", _ROLE_BEFORE, before_relation(name)),
            cls._object("table", _ROLE_ORIGIN, origin_relation(name)),
            cls._object("view", _ROLE_INFERRED, name.replace("__sim_", "__smu_")),
        ]
        return [o for o in objects if o.get("name")]

    @staticmethod
    def counts(summary: Dict[str, Any]) -> Dict[str, int]:
        inferred = summary.get("added_inferred_count")
        if inferred is None:
            inferred = summary.get("inferred_total") or 0
        return {
            "entities": int(summary.get("entity_count") or 0),
            "triples": int(summary.get("after_count") or 0),
            "triples_before": int(summary.get("before_count") or 0),
            "added": int(summary.get("added_count") or 0),
            "removed": int(summary.get("removed_count") or 0),
            "inferred": int(inferred or 0),
            "touched": int(summary.get("touched_entity_count") or 0),
        }

    @staticmethod
    def _tokenised(graph_name: str, sim_id: str) -> str:
        token = re.sub(r"[^a-zA-Z0-9_]", "_", graph_name or "")
        sid = re.sub(r"[^a-zA-Z0-9_]", "_", sim_id or "")
        stem = token.strip("_") or "simulation"
        return f"{stem}__sim_{sid.strip('_') or 'simulation'}"

    @staticmethod
    def _object(kind: str, role: str, name: str) -> Dict[str, str]:
        return {"kind": kind, "role": role, "name": name}
