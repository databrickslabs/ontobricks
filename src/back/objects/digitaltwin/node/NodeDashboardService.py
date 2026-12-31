"""Resolve the dashboard linked to a node's class, bound to that node.

``dashboardParams`` maps each dashboard parameter to an ontology attribute, or
to ``__ID__`` for the entity's own ID. Attribute values are read from the graph
only when at least one parameter needs them.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from back.core.databricks import DatabricksClient
from back.core.databricks.DashboardService import DashboardService
from back.core.graphdb import get_graphdb
from back.core.helpers import (
    effective_graph_query_table,
    get_databricks_host_and_token,
    run_blocking,
)
from back.core.logging import get_logger
from back.objects.digitaltwin.DigitalTwin import DigitalTwin
from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService

logger = get_logger(__name__)

# Attribute name the ontology designer stores for "the entity's own ID".
ENTITY_ID_ATTRIBUTE = "__ID__"


class NodeDashboardService:
    """Entity-bound dashboard of an ontology class."""

    @staticmethod
    async def resolve(
        domain: Any, settings: Any, cls: Dict[str, Any], entity_uri: str
    ) -> Optional[Dict[str, Any]]:
        """Return the dashboard of *cls* bound to *entity_uri*, or ``None``.

        Graph and Databricks failures are logged and degrade the payload; they
        never fail the node context.
        """
        base_url = (cls.get("dashboard") or "").strip()
        if not base_url:
            return None

        params = cls.get("dashboardParams") or {}
        local_id = DigitalTwin.extract_local_id(entity_uri)
        attributes: Dict[str, str] = {}
        if any(
            NodeDashboardService._attribute_name(m) not in ("", ENTITY_ID_ATTRIBUTE)
            for m in params.values()
        ):
            attributes = await NodeDashboardService._attributes(
                domain, settings, entity_uri
            )
        values = NodeDashboardService.bind_parameters(params, local_id, attributes)
        dashboard_id = DashboardService.extract_dashboard_id(base_url)
        meta = await NodeDashboardService._metadata(domain, settings, dashboard_id)
        return {
            "id": dashboard_id,
            "name": meta.get("name") or None,
            "base_url": base_url,
            "embed_url": DashboardService.build_embed_url(base_url, local_id, values),
            "parameters": meta.get("parameters") or [],
            "datasets": meta.get("datasets") or [],
        }

    @staticmethod
    def bind_parameters(
        params: Dict[str, Any], local_id: str, attributes: Dict[str, str]
    ) -> Dict[str, Dict[str, str]]:
        """Resolve each mapped parameter to its value, dropping unresolved ones."""
        bound: Dict[str, Dict[str, str]] = {}
        for keyword, mapping in params.items():
            name = NodeDashboardService._attribute_name(mapping)
            value = (
                local_id
                if name == ENTITY_ID_ATTRIBUTE
                else NodeDashboardService._find_value(attributes, name)
            )
            if not value:
                logger.info("dashboard parameter %r has no value — skipped", keyword)
                continue
            ids = mapping if isinstance(mapping, dict) else {}
            bound[keyword] = {
                "value": value,
                "pageId": ids.get("pageId") or "",
                "widgetId": ids.get("widgetId") or "",
            }
        return bound

    @staticmethod
    def _attribute_name(mapping: Any) -> str:
        """Attribute of a mapping (legacy mappings are the bare attribute name)."""
        raw = mapping.get("attribute") if isinstance(mapping, dict) else mapping
        return str(raw or "").strip()

    @staticmethod
    def _find_value(attributes: Dict[str, str], name: str) -> Optional[str]:
        """Case-insensitive match, then ignoring ``_`` and ``-``.

        Substring matches are refused on purpose: they could filter the
        dashboard on the value of another attribute.
        """
        wanted = name.lower()
        if not wanted:
            return None
        for key, value in attributes.items():
            if key.lower() == wanted:
                return value
        wanted = wanted.replace("_", "").replace("-", "")
        for key, value in attributes.items():
            if key.lower().replace("_", "").replace("-", "") == wanted:
                return value
        return None

    @staticmethod
    async def _attributes(
        domain: Any, settings: Any, entity_uri: str
    ) -> Dict[str, str]:
        try:
            store = get_graphdb(domain, settings)
            if store is None:
                return {}
            table = effective_graph_query_table(domain, settings, store=store)
            if not table:
                return {}
            triples = await run_blocking(
                store.get_triples_for_subjects, table, [entity_uri]
            )
            return VirtualEntityService.literal_attributes(triples)
        except Exception as exc:  # noqa: BLE001 — degrade, never fail the context
            logger.warning("dashboard attributes unavailable for %s: %s", entity_uri, exc)
            return {}

    @staticmethod
    async def _metadata(
        domain: Any, settings: Any, dashboard_id: str
    ) -> Dict[str, Any]:
        if not dashboard_id:
            return {}
        try:
            host, token = get_databricks_host_and_token(domain, settings)
            if not host:
                return {}
            client = DatabricksClient(host=host, token=token)
            meta = await run_blocking(client.get_dashboard_parameters, dashboard_id)
        except Exception as exc:  # noqa: BLE001 — degrade, never fail the context
            logger.warning("dashboard metadata failed for %s: %s", dashboard_id, exc)
            return {}
        return {} if not meta or meta.get("error") else meta
