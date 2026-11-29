"""Materialise inferred triples to Delta and/or the graph store.

Extracted from ``api.routers.internal.dtwin.materialize_inferred``.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List

from back.core.errors import NotFoundError, ValidationError
from back.core.helpers import is_uri
from back.core.logging import get_logger
from back.core.reasoning import InferredTriple, ReasoningResult, ReasoningService
from back.objects.digitaltwin.models import DomainSnapshot

logger = get_logger(__name__)


class TwinInferredMaterialize:
    """Apply a completed inference task's triples to Delta and/or the graph."""

    @staticmethod
    def uri_triples(raw_triples: list) -> List[dict]:
        """Keep triples that are valid to persist.

        Subject and predicate must be absolute URIs; the object may be a URI or
        a literal (rule consequents set datatype attributes, e.g. ``greatWine
        "true"``) but must be non-empty. See databrickslabs/ontobricks#236.
        """
        return [
            t
            for t in raw_triples
            if is_uri(t.get("subject", ""))
            and is_uri(t.get("predicate", ""))
            and str(t.get("object") or "").strip()
        ]

    @staticmethod
    def from_inferred(inferred_triples: list) -> List[dict]:
        """Convert ``InferredTriple`` objects to dicts and apply :meth:`uri_triples`."""
        return TwinInferredMaterialize.uri_triples(
            [
                {"subject": t.subject, "predicate": t.predicate, "object": t.object}
                for t in inferred_triples
            ]
        )

    @staticmethod
    def run(
        domain,
        settings,
        *,
        task_id: str,
        do_delta: bool,
        do_graph: bool,
        mat_table: str,
        get_task,
        get_store: Callable,
        get_client: Callable,
    ) -> Dict[str, Any]:
        if not task_id:
            raise ValidationError("Missing task_id")
        if not do_delta and not do_graph:
            raise ValidationError("Select at least one materialisation target")

        task = get_task(task_id)
        if not task or not task.result:
            raise NotFoundError("Inference results were not found for this task")

        raw_triples = task.result.get("inferred_triples", [])
        if not raw_triples:
            raise ValidationError("There are no inferred triples to materialise")

        uri_triples = TwinInferredMaterialize.uri_triples(raw_triples)
        domain.ensure_generated_content()
        domain_snap = DomainSnapshot(domain)
        result: Dict[str, Any] = {}

        svc = None
        if do_graph and uri_triples:
            try:
                store = get_store(domain_snap, settings, for_write=True)
                if store is None:
                    result["materialize_graph_error"] = "Graph store not available"
                else:
                    svc = ReasoningService(domain_snap, store)
            except Exception as exc:
                logger.exception("Materialise to graph failed: %s", exc)
                result["materialize_graph_error"] = "Materialise to graph failed"

        # Lakehouse backend: the graph store's inferred table IS the Delta
        # target, so running both sinks would write every triple twice. Collapse
        # to one replace-write through the graph path (it also rebuilds the
        # adjacency index) and report it under the Delta keys too.
        delta_ok = bool(do_delta and mat_table and len(mat_table.split(".")) == 3)
        collapse = (
            delta_ok
            and svc is not None
            and svc.shares_inferred_table(mat_table) is True
        )

        if delta_ok and not collapse and uri_triples:
            try:
                client = get_client(domain_snap, settings)
                if client is None:
                    result["materialize_error"] = "Databricks credentials not configured"
                else:
                    count = ReasoningService.materialize_to_delta(
                        client, mat_table, uri_triples
                    )
                    result["materialize_count"] = count
                    result["materialize_table"] = mat_table
            except Exception as exc:
                logger.exception("Materialise to Delta failed: %s", exc)
                result["materialize_error"] = "Materialise to Delta failed"
                result["materialize_table"] = mat_table

        if svc is not None:
            try:
                inferred = [
                    InferredTriple(
                        subject=t.get("subject", ""),
                        predicate=t.get("predicate", ""),
                        object=t.get("object", ""),
                        provenance=t.get("provenance", ""),
                    )
                    for t in uri_triples
                ]
                count = svc.materialize_inferred(
                    ReasoningResult(inferred_triples=inferred), replace=collapse
                )
                result["materialize_graph_count"] = count
                if collapse:
                    result["materialize_count"] = count
                    result["materialize_table"] = mat_table
            except Exception as exc:
                logger.exception("Materialise to graph failed: %s", exc)
                result["materialize_graph_error"] = "Materialise to graph failed"

        result["success"] = True
        return result
