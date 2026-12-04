"""Hints for the Knowledge Graph build dialog: how the Lakebase sync can refresh."""

from __future__ import annotations

from typing import Any, Callable, Dict

from back.core.databricks import DatabricksClient
from back.core.graphdb.engine_config import lakebase_section
from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.logging import get_logger
from shared.config.constants import DEFAULT_BASE_URI

logger = get_logger(__name__)


class TwinSyncRefreshPlan:
    """Describes the refresh choices of the next build and what the last one did."""

    @staticmethod
    def for_domain(
        domain: Any,
        settings: Any,
        *,
        view_table_fn: Callable,
        get_credentials: Callable,
    ) -> Dict[str, Any]:
        """Return the build-dialog payload for *domain*.

        ``applicable`` is False unless the graph engine is Lakebase with an
        incremental (``triggered``) managed sync; the dialog is skipped then.
        Otherwise the payload carries the choices, the recommended one, the
        auto threshold and what the previous build left in ``<view>_cdf``.
        """
        engine = GraphDBFactory._resolve_graph_engine(domain, settings, force=True)
        cfg = lakebase_section(
            GraphDBFactory._resolve_graph_engine_config(domain, settings, force=True)
            or {}
        )
        if engine != "lakebase" or cfg.get("sync_mode") != "managed_synced":
            return {"applicable": False}
        builder = GraphDBFactory.get_builder(domain, settings, engine="lakebase")
        if builder is None:
            return {"applicable": False}

        host, token, warehouse_id = get_credentials(domain, settings)
        client = DatabricksClient(host=host, token=token, warehouse_id=warehouse_id)
        return builder.sync_refresh_plan(
            client,
            view_table_fn(domain),
            cfg.get("sync_table_mode"),
            TwinSyncRefreshPlan._current_fingerprint(builder, domain),
        )

    @staticmethod
    def _current_fingerprint(builder: Any, domain: Any) -> str:
        """Fingerprint of the mapping the next build will use ("" when unknown)."""
        try:
            domain.ensure_generated_content()
            r2rml = domain.get_r2rml() or ""
        except Exception as exc:  # noqa: BLE001 - the hint is optional
            logger.warning(
                "Could not read the R2RML mapping for the build hint: %s", exc
            )
            return ""
        if not r2rml:
            return ""
        base_uri = (domain.ontology or {}).get("base_uri", DEFAULT_BASE_URI)
        return builder.mapping_fingerprint(r2rml, base_uri)
