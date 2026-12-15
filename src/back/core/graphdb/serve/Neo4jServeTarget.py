"""Serve a Delta ``…_served`` pivot from Neo4j."""

from __future__ import annotations

from typing import Any, Dict, Iterator, List

from back.core.errors import InfrastructureError
from back.core.graphdb.overrides import SERVED_ORIGIN_ASSERTED, SERVED_ORIGIN_DERIVED
from back.core.graphdb.serve._rules import apply_serve_rules
from back.core.graphdb.serve.ServeContext import ServeContext
from back.core.graphdb.serve.serve_steps import STEP_PROJECT
from back.core.logging import get_logger

logger = get_logger(__name__)

_BATCH = 5000


class Neo4jServeTarget:
    """Bulk-load the pivot into a fresh Neo4j graph, stamping ``_derived``."""

    @staticmethod
    def merges_pivot(store: Any) -> bool:
        """Neo4j reloads the whole pivot, so it is always rebuilt (CTAS)."""
        del store
        return False

    def serve(self, ctx: ServeContext) -> Dict[str, Any]:
        store = ctx.store
        if store is None:
            raise InfrastructureError("Neo4j serve store is not available")
        total = self._count_rows(ctx)
        ctx.report(30, f"Loading {total} triples into Neo4j…", step=STEP_PROJECT)
        ctx.check_cancelled()
        store.reset_for_rebuild(ctx.graph_name)

        written = 0
        for origin, derived in (
            (SERVED_ORIGIN_ASSERTED, False),
            (SERVED_ORIGIN_DERIVED, True),
        ):
            batch: List[Dict[str, str]] = []
            for row in self._iter_origin(ctx, origin):
                batch.append(row)
                if len(batch) >= _BATCH:
                    written += self._flush(ctx, batch, derived, written, total)
                    batch = []
            if batch:
                written += self._flush(ctx, batch, derived, written, total)
        ctx.stats["triple_count"] = written
        rules_summary = apply_serve_rules(ctx, progress_pct=90)
        return {"triple_count": written, "rules": rules_summary}

    @staticmethod
    def _flush(
        ctx: ServeContext,
        batch: List[Dict[str, str]],
        derived: bool,
        written: int,
        total: int,
    ) -> int:
        ctx.check_cancelled()
        ctx.store.insert_triples(
            ctx.graph_name, batch, batch_size=len(batch), derived=derived
        )
        done = written + len(batch)
        denom = total or done or 1
        ctx.report(30 + int(min(done / denom, 1.0) * 65), f"Loaded {done}/{denom} triples…")
        return len(batch)

    @staticmethod
    def _iter_origin(ctx: ServeContext, origin: str) -> Iterator[Dict[str, str]]:
        return ctx.client.iter_rows(
            "SELECT subject, predicate, object FROM "
            f"{ctx.served_fqn} WHERE origin = '{origin}'",
            batch_size=_BATCH,
        )

    @staticmethod
    def _count_rows(ctx: ServeContext) -> int:
        rows = ctx.client.execute_query(f"SELECT count(*) AS n FROM {ctx.served_fqn}")
        try:
            return int((rows or [{}])[0].get("n") or 0)
        except (TypeError, ValueError, AttributeError):
            return 0
