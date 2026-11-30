"""Attributes of a virtual (reference) entity, read from the context that maps it.

A virtual entity is mapped in its source context, so this context's graph holds
no triples for it and the Explorer shows it without attributes. On demand, this
service opens the source context's graph read-only and returns the literal
properties of the entity's exact IRI. Nothing is copied or stored here.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from back.core.errors import InfrastructureError, NotFoundError
from back.core.graphdb import get_graphdb
from back.core.helpers import (
    SAFE_SQL_IDENT,
    effective_graph_query_table,
    extract_local_name,
    run_blocking,
)
from back.core.logging import get_logger
from back.objects.digitaltwin.DigitalTwin import DigitalTwin
from back.objects.digitaltwin.constants import RDF_TYPE
from back.objects.ontology.ReferenceClass import ReferenceClass

logger = get_logger(__name__)


class VirtualEntityService:
    """Read the attribute values of a virtual entity in its source context."""

    @staticmethod
    def literal_attributes(triples: List[Dict[str, Any]]) -> Dict[str, str]:
        """``{attribute name: value}`` for the literal triples of one entity.

        Same rule as the Explorer's graph loader: an object that is not an
        ``http(s)`` URI is a literal, named after its predicate's local name;
        ``rdf:type`` is not an attribute.
        """
        attributes: Dict[str, str] = {}
        for row in triples or []:
            predicate = str(row.get("predicate") or "")
            value = row.get("object")
            if not predicate or predicate == RDF_TYPE or value in (None, ""):
                continue
            text = str(value)
            if text.startswith(("http://", "https://")):
                continue
            attributes[extract_local_name(predicate) or predicate] = text
        return attributes

    @staticmethod
    async def fetch_attributes(
        domain: Any,
        settings: Any,
        session_mgr: Any,
        *,
        entity_uri: str,
        authorize: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        """Return the attributes of *entity_uri* as stored in its source context.

        *authorize* receives the source context name before any of its data is
        read (the caller checks the user's role there, not only on the loaded
        context).

        Raises:
            NotFoundError: *entity_uri* does not belong to a reference class.
            InfrastructureError: the source context has no readable graph.
        """
        cls = ReferenceClass.for_instance_iri(domain.get_classes() or [], entity_uri)
        if cls is None:
            raise NotFoundError("This entity is not a virtual entity of this context")
        source = (cls.get("importedFrom") or {})["domain"]
        if authorize is not None:
            authorize(source)

        # Detached: reading the source must not switch the user's loaded context.
        target = await run_blocking(
            DigitalTwin.load_detached_domain,
            source,
            session_mgr,
            settings,
        )
        store = get_graphdb(target, settings)
        table = (
            effective_graph_query_table(target, settings, store=store) if store else None
        )
        if not table or not SAFE_SQL_IDENT.match(table):
            raise InfrastructureError(
                f"The graph of context '{source}' is not available; build it first"
            )

        triples = await run_blocking(store.get_triples_for_subjects, table, [entity_uri])
        attributes = VirtualEntityService.literal_attributes(triples)
        logger.info(
            "nodes/virtual-entity-attributes: entity=%s source=%s triples=%d attributes=%d",
            entity_uri,
            source,
            len(triples or []),
            len(attributes),
        )
        return {
            "success": True,
            "entity_uri": entity_uri,
            "domain": source,
            "class_name": cls.get("name", ""),
            "attributes": attributes,
            "message": (
                ""
                if triples
                else f"No data found for this entity in context '{source}'"
            ),
        }
