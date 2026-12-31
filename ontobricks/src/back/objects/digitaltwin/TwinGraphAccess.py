"""Graph table names, backend store, and cached analytics lookup.

Extracted from ``api.routers.internal.dtwin`` (Fowler Extract Class).
The route module keeps ``_graph_query_table`` aliases for tests that patch them.
"""

from __future__ import annotations

from typing import Any, Optional

from back.core.errors import ConflictError, InfrastructureError, ValidationError
from back.core.graphdb import GraphDBFactory, get_graphdb
from back.core.helpers import effective_graph_query_table, effective_view_table
from back.core.logging import get_logger

logger = get_logger(__name__)


class TwinGraphAccess:
    """Resolve query/DQ tables, require a graph store, load cached metrics."""

    # Explorer source-picker tokens. They are not simulation registry ids
    # (those are ``s`` + hex) and must never be looked up as sandboxes.
    LIVE_GRAPH_SENTINELS = frozenset({"live", "live:inferred"})

    @staticmethod
    def sandbox_id(raw: Optional[str]) -> Optional[str]:
        """Return a real sandbox id, or ``None`` for the Original Graph."""
        if not isinstance(raw, str):
            return None
        sid = raw.strip()
        if not sid or sid.lower() in TwinGraphAccess.LIVE_GRAPH_SENTINELS:
            return None
        return sid

    @staticmethod
    def assert_not_published(domain, feature: str) -> None:
        """Refuse a graph-compute action (data quality, business rules) on a published version.

        These actions run on the prepared Lakehouse graph, which a PUBLISHED
        version no longer exposes: its reads go to the serve backend. Reopen the
        version as a draft to run them.
        """
        if GraphDBFactory.is_published(domain):
            raise ConflictError(
                f"{feature} is not available while this version is published; "
                "reads are served from the serve backend. Reopen the version "
                "as a draft to use it."
            )

    @staticmethod
    def graph_query_table(
        domain,
        settings,
        store=None,
        *,
        include_inferred: bool = True,
        simulation_id: Optional[str] = None,
    ) -> str:
        """Resolve the physical graph table for read queries (Lakebase or Delta).

        When *simulation_id* is set, return the Explorer union view: live
        inferred graph with that scenario's sandbox after-picture on
        overlapping predicates. *include_inferred* only switches the live
        graph (union view vs synced bulk table).
        """
        sid = TwinGraphAccess.sandbox_id(simulation_id)
        if sid:
            read_backend = GraphDBFactory.resolve_read_backend(domain)
            if read_backend not in ("databricks", "none"):
                raise ValidationError(
                    "Simulation sandboxes live on the Lakehouse and cannot be "
                    f"read while this version is served from {read_backend}."
                )
            from back.objects.intelligence import Simulation

            return Simulation(domain, settings).explorer_relation(
                sid, store=store
            )
        return effective_graph_query_table(
            domain,
            settings,
            include_inferred=include_inferred,
            store=store,
        )

    @staticmethod
    def source_from_payload(data: Any) -> tuple[bool, Optional[str]]:
        """Parse include_inferred + simulation_id from a request body or mapping."""
        payload = data if isinstance(data, dict) else {}
        raw = payload.get("include_inferred", True)
        if raw is None:
            include_inferred = True
        elif isinstance(raw, str):
            include_inferred = raw.strip().lower() not in {"0", "false", "no", "off"}
        else:
            include_inferred = bool(raw)
        return include_inferred, TwinGraphAccess.sandbox_id(payload.get("simulation_id"))

    @staticmethod
    def dataquality_table(domain, settings, *, view_table_fn=None) -> str:
        """Resolve the VIEW used for SQL data-quality checks.

        Checks always compile to SQL and run against the triple-store VIEW.
        Reasoning triples live in the graph store and are out of scope.
        """
        lookup = view_table_fn or effective_view_table
        table = lookup(domain, settings).strip()
        if not table:
            raise ValidationError(
                "The triple-store VIEW is not available. "
                "Build the Knowledge Graph first."
            )
        return table

    @staticmethod
    def require_graph_store(domain, settings, *, get_store=None) -> Any:
        """Return the graph-backend triple store or raise InfrastructureError."""
        lookup = get_store or get_graphdb
        store = lookup(domain, settings)
        if not store:
            raise InfrastructureError("Graph backend is not configured")
        return store

    @staticmethod
    def load_stored_metrics(domain, settings) -> Optional[dict]:
        """Return the cached ``graph_analytics`` row, or ``None``. Never raises."""
        from back.objects.registry.RegistryService import RegistryService

        folder = getattr(domain, "uc_domain_folder", "") or ""
        version = str(getattr(domain, "current_version", "") or "")
        if not folder or not version:
            return None
        try:
            svc = RegistryService.from_context(domain, settings)
            return svc.load_graph_analytics(folder, version)
        except Exception as exc:  # noqa: BLE001
            logger.debug("load_graph_analytics failed: %s", exc)
            return None
