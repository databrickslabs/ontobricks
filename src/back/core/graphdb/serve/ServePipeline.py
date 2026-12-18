"""Project a PUBLISHED version's Lakehouse graph to its serving backend.

Steps: materialize the ``…_served`` pivot on the build warehouse, then hand it
to the backend's target. ``lakehouse`` serves in place (the pivot is skipped).
The pipeline never touches governance status — callers stamp the serve state
around :meth:`run`.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from back.core.errors import InfrastructureError, ValidationError
from back.core.graphdb.serve.LakebaseServeTarget import LakebaseServeTarget
from back.core.graphdb.serve.Neo4jServeTarget import Neo4jServeTarget
from back.core.graphdb.serve.ServeContext import ServeContext
from back.core.graphdb.serve.serve_steps import (
    STEP_CHECK,
    STEP_COMPANIONS,
    STEP_PIVOT,
    STEP_SHAPE,
)
from back.core.graphdb.serve_config import (
    serve_business_rules,
    serve_materialization,
)
from back.core.graphdb.serve._companions import rebuild_companions
from back.core.graphdb.serve._rules import apply_serve_rules
from back.core.logging import get_logger

logger = get_logger(__name__)

_EXTERNAL_TARGETS = {
    "lakebase": LakebaseServeTarget,
    "neo4j": Neo4jServeTarget,
}


class ServePipeline:
    """Run one Serve for *domain* against ``(backend, overrides)``."""

    def __init__(
        self,
        domain: Any,
        settings: Any,
        *,
        backend: str,
        overrides: Optional[Dict[str, Any]] = None,
        business_rules: Optional[Dict[str, List[str]]] = None,
        progress: Optional[Callable[[int, str], None]] = None,
        cancel_check: Optional[Callable[[], bool]] = None,
        client: Any = None,
        store: Any = None,
    ) -> None:
        self._domain = domain
        self._settings = settings
        self._backend = backend
        self._overrides = dict(overrides or {})
        if business_rules is None:
            info = getattr(domain, "info", None) or {}
            self._business_rules = serve_business_rules(info.get("serve_config") or {})
        else:
            self._business_rules = serve_business_rules({"business_rules": business_rules})
        self._progress = progress
        self._cancel_check = cancel_check
        self._client = client
        self._store = store

    def run(self) -> Dict[str, Any]:
        """Serve the version; returns a small result dict. Raises on failure."""
        ctx, builder = self._context()
        ctx.check_cancelled()

        if self._backend == "lakehouse":
            return self._serve_in_place(ctx, builder)

        target = _EXTERNAL_TARGETS[self._backend]()
        ctx.store = self._serve_store()
        ctx.report(5, "Preparing the served pivot on the Lakehouse…", step=STEP_PIVOT)
        ctx.served_fqn = builder.materialize_served(merge=target.merges_pivot(ctx.store))
        ctx.check_cancelled()

        result = target.serve(ctx)
        steps, duration_s = ctx.finalize_steps("completed")
        ctx.report(100, "Serve complete")
        return {
            "backend": self._backend,
            "graph_name": ctx.graph_name,
            "duration_s": duration_s,
            "steps": steps,
            **ctx.stats,
            **result,
        }

    def refresh_plan(self) -> Dict[str, Any]:
        """What a Refresh serve would sync, without writing anything.

        ``incremental`` is False unless the target is a ``triggered`` Lakebase
        synced table; then the previous Serve's MERGE counts are included.
        """
        if self._backend != "lakebase":
            return {"incremental": False}
        ctx, builder = self._context()
        ctx.store = self._serve_store()
        ctx.served_fqn = builder.served_table_fqn()
        return LakebaseServeTarget.refresh_plan(ctx)

    def _context(self) -> tuple[ServeContext, Any]:
        """Validate the request and build the shared context and Delta builder."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory
        from back.core.helpers import effective_graph_name

        if self._backend not in ("lakehouse", *_EXTERNAL_TARGETS):
            raise ValidationError(f"Cannot serve from backend {self._backend!r}")
        if GraphDBFactory.resolve_build_mode(self._domain) == "none":
            raise ValidationError("An ontology-only version has no graph to serve")

        builder = GraphDBFactory.get_builder(
            self._domain, self._settings, engine="delta", client=self._client
        )
        if not builder.has_client():
            raise InfrastructureError(
                "No SQL warehouse is configured for the Lakehouse build"
            )
        ctx = ServeContext(
            domain=self._domain,
            settings=self._settings,
            backend=self._backend,
            overrides=self._overrides,
            graph_name=effective_graph_name(self._domain),
            served_fqn="",
            client=builder._get_client(),
            progress=self._progress,
            cancel_check=self._cancel_check,
            business_rules=self._business_rules,
        )
        return ctx, builder

    def _serve_store(self) -> Any:
        """The Lakebase / Neo4j store the pivot is projected to."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        store = self._store or GraphDBFactory().get_serve_store(
            self._domain, self._settings
        )
        if store is None:
            raise InfrastructureError(
                f"Could not open the {self._backend} serve store — check "
                "Settings → Back end and the Serve overrides"
            )
        return store

    def _serve_in_place(self, ctx: ServeContext, builder: Any) -> Dict[str, Any]:
        """The Lakehouse graph is already the served graph: verify and refresh."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        ctx.report(20, "Checking the Lakehouse graph…", step=STEP_CHECK)
        store = self._store or GraphDBFactory().get_build_store(
            self._domain, self._settings, for_write=True
        )
        if store is None:
            raise InfrastructureError("The Lakehouse graph store is not available")
        graph_view = builder.graph_view_fqn()
        if not graph_view or not store.table_exists(graph_view):
            raise ValidationError("The Lakehouse graph has not been built yet — run Prepare first")
        ctx.store = store

        materialization = serve_materialization({"overrides": self._overrides})
        ctx.report(
            30,
            "Materializing the graph into a Delta table…"
            if materialization == "table"
            else "Keeping the graph virtual (no copy)…",
            step=STEP_SHAPE,
        )
        builder.shape_data_relation(materialization)
        builder.clear_overrides()
        ctx.check_cancelled()

        try:
            count_fn = getattr(store, "count_triples", None)
            if callable(count_fn):
                cnt = count_fn(graph_view)
                if isinstance(cnt, int):
                    ctx.stats["triple_count"] = cnt
        except Exception:  # noqa: BLE001 — telemetry only
            pass

        rules_summary = apply_serve_rules(ctx, progress_pct=55)
        ctx.check_cancelled()

        ctx.report(80, "Refreshing search companions…", step=STEP_COMPANIONS)
        rebuilt = rebuild_companions(ctx)
        steps, duration_s = ctx.finalize_steps("completed")
        ctx.report(100, "Serve complete")
        return {
            "backend": "lakehouse",
            "graph_name": ctx.graph_name,
            "materialization": materialization,
            "duration_s": duration_s,
            "steps": steps,
            **ctx.stats,
            "rules": rules_summary,
            "companions_rebuilt": rebuilt,
        }
