"""Serve a Delta ``…_served`` pivot from Lakebase."""

from __future__ import annotations

from typing import Any, Dict, Iterator

from back.core.errors import InfrastructureError
from back.core.graphdb.serve._companions import rebuild_companions
from back.core.graphdb.serve._rules import apply_serve_rules
from back.core.graphdb.serve.ServeContext import ServeContext
from back.core.graphdb.serve.serve_steps import (
    STEP_COMPANIONS,
    STEP_PROJECT,
    STEP_VIEWS,
)
from back.core.logging import get_logger

logger = get_logger(__name__)

_SYNC_STATE_LABELS = {
    "PROVISIONING": "provisioning pipeline…",
    "PROVISIONING_PIPELINE_RESOURCES": "provisioning pipeline resources…",
    "PROVISIONING_INITIAL_SNAPSHOT": "initial snapshot in progress…",
    "ONLINE_TRIGGERED_UPDATE": "triggered update running…",
    "ONLINE_CONTINUOUS_UPDATE": "continuous update running…",
    "ONLINE_PIPELINE_FAILED": "pipeline error — retrying…",
    "OFFLINE": "pipeline offline — waiting…",
}


class LakebaseServeTarget:
    """``managed_synced`` (Lakeflow) or ``app_managed`` (COPY + swap) projection."""

    @staticmethod
    def merges_pivot(store: Any) -> bool:
        """True when *store* syncs incrementally, so the pivot must be MERGEd.

        A ``triggered`` Lakeflow synced table applies the pivot's change feed;
        a CTAS would put every row in it.
        """
        from back.core.graphdb.lakebase.Base import SYNC_TABLE_TRIGGERED

        return bool(getattr(store, "is_synced", False)) and (
            getattr(store, "sync_table_mode", "") == SYNC_TABLE_TRIGGERED
        )

    @staticmethod
    def refresh_plan(ctx: ServeContext) -> Dict[str, Any]:
        """What the next Refresh serve would sync, for its refresh-choice dialog."""
        from back.core.graphdb.lakebase.SyncRefresh import SyncRefresh

        if not LakebaseServeTarget.merges_pivot(ctx.store):
            return {"incremental": False}
        summary = SyncRefresh(ctx.client, ctx.served_fqn).last_serve_summary()
        return {"incremental": True, **summary}

    def serve(self, ctx: ServeContext) -> Dict[str, Any]:
        store = ctx.store
        if store is None:
            raise InfrastructureError("Lakebase serve store is not available")
        if store.is_synced:
            self._serve_managed(ctx)
        else:
            self._serve_app_managed(ctx)
        rules_summary = apply_serve_rules(ctx, progress_pct=91)
        ctx.check_cancelled()
        ctx.report(
            95,
            "Rebuilding search companions…"
            if ctx.search_cache_enabled()
            else "Search cache is off — no companions to rebuild",
            step=STEP_COMPANIONS,
        )
        rebuilt = rebuild_companions(ctx)
        return {
            "mode": store.sync_mode,
            "rules": rules_summary,
            "companions_rebuilt": rebuilt,
        }

    # -- managed_synced ----------------------------------------------------
    def _serve_managed(self, ctx: ServeContext) -> None:
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        store = ctx.store
        builder = GraphDBFactory.get_builder(
            ctx.domain, ctx.settings, engine="lakebase"
        )
        mgr = store.synced_manager()
        fallback = builder.resolve_sync_uc_fallback_catalog(
            getattr(ctx.domain, "delta", None)
        )
        synced_uc = store.synced_uc_name(ctx.graph_name, fallback_catalog=fallback)

        ctx.report(30, f"Ensuring UC schema for {synced_uc}…", step=STEP_PROJECT)
        builder.ensure_uc_schema_for_synced(ctx.client, synced_uc)
        ctx.check_cancelled()

        ctx.report(40, "Registering the synced table in Unity Catalog…")
        synced_obj = mgr.ensure(
            synced_uc,
            source_table_full_name=ctx.served_fqn,
            primary_key_columns=builder.lakeflow_primary_key(),
            sync_mode=store.sync_table_mode,
        )
        # ensure() may register under a fallback name (ghost control-plane state).
        actual_uc = getattr(synced_obj, "name", None) or synced_uc
        if actual_uc != synced_uc:
            logger.warning(
                "Synced table registered under fallback UC name %s (requested %s)",
                actual_uc,
                synced_uc,
            )
        ctx.check_cancelled()

        if store.drop_app_owned_sync_artifacts_if_present(ctx.graph_name):
            logger.info(
                "Removed app-owned _sync artifacts for %s before Lakeflow sync",
                ctx.graph_name,
            )

        def _on_state(state: str) -> None:
            label = _SYNC_STATE_LABELS.get(state, state.lower().replace("_", " "))
            ctx.report(55, f"Lakebase sync — {label}")

        full_refresh, how = self._refresh_kind(ctx)
        ctx.report(50, f"Syncing the served graph from Delta (Lakeflow, {how})…")
        mgr.trigger_and_wait(
            actual_uc,
            timeout_s=store.sync_timeout_s,
            full_refresh=full_refresh,
            cancel_check=ctx.cancel_check,
            on_state_change=_on_state,
        )

        ctx.report(85, "Creating the graph reader views…", step=STEP_VIEWS)
        override = actual_uc.split(".")[-1] if actual_uc != synced_uc else ""
        store.ensure_served_views(ctx.graph_name, synced_phy_override=override)
        ctx.stats["triple_count"] = self._count_rows(ctx)

    @staticmethod
    def _refresh_kind(ctx: ServeContext) -> tuple[bool, str]:
        """``(full_refresh, label)`` of this Serve's Lakeflow refresh.

        Snapshot tables always recopy. Triggered tables follow the Serve's
        ``sync_refresh`` choice and the counts of the MERGE that just ran.
        """
        from back.core.graphdb.lakebase.SyncRefresh import SyncRefresh

        if not LakebaseServeTarget.merges_pivot(ctx.store):
            return True, "snapshot"
        refresh = SyncRefresh(ctx.client, ctx.served_fqn, ctx.overrides.get("sync_refresh"))
        refresh.load_changes()
        ctx.stats["sync_refresh"] = refresh.as_stats()
        logger.info("Lakeflow refresh of %s: %s", ctx.served_fqn, refresh.label)
        return refresh.full_refresh, refresh.label

    # -- app_managed -------------------------------------------------------
    def _serve_app_managed(self, ctx: ServeContext) -> None:
        total = self._count_rows(ctx)
        ctx.report(30, f"Loading {total} triples into Lakebase…", step=STEP_PROJECT)

        def _on_progress(written: int, _total: int) -> None:
            ctx.check_cancelled()
            denom = total or written or 1
            ctx.report(30 + int(min(written / denom, 1.0) * 55), f"Loaded {written}/{denom} triples…")

        rows = self._iter_rows(ctx)
        written = ctx.store.serve_app_managed(
            ctx.graph_name, rows, on_progress=_on_progress
        )
        ctx.stats["triple_count"] = written
        # The swap above already recreated the reader views.
        ctx.report(90, "Graph reader views are in place", step=STEP_VIEWS)

    @staticmethod
    def _iter_rows(ctx: ServeContext) -> Iterator[Dict[str, Any]]:
        return ctx.client.iter_rows(
            f"SELECT subject, predicate, object, origin FROM {ctx.served_fqn}",
            batch_size=5000,
        )

    @staticmethod
    def _count_rows(ctx: ServeContext) -> int:
        rows = ctx.client.execute_query(f"SELECT count(*) AS n FROM {ctx.served_fqn}")
        try:
            return int((rows or [{}])[0].get("n") or 0)
        except (TypeError, ValueError, AttributeError):
            return 0
