"""Attributes of a virtual (reference) entity, read from the context that maps it.

A virtual entity is mapped in its source context, so this context's graph holds
no triples for it. Prepare links them in the ``…_virtual`` view (a live view over
the source contexts' graphs); the Explorer reads the entity's literal properties
from it, or, when that view does not exist yet, from the source context's graph
directly. Nothing is copied or stored here.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Tuple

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
    def resolve_sources(
        domain: Any,
        settings: Any,
        *,
        load_source: Callable[[str], Any],
        authorize: Optional[Callable[[str], None]] = None,
    ) -> List[Dict[str, Any]]:
        """Group the context's virtual classes by source and resolve each graph view.

        Returns ``[{"source", "data_fqn", "overrides_fqn", "class_uris",
        "instance_prefixes", "data_ns"}]`` for ``…_virtual``: the source's physical
        relations, not its ``…_graph`` (which itself includes its virtual branch).
        ``instance_prefixes`` are the IRI prefixes of the referenced instances,
        from the ``importedFrom`` snapshot. ``data_ns`` is this context's
        data namespace: the predicates of the source are rewritten into it, so a
        business rule reads a virtual attribute under the same predicate as its own.
        *load_source* loads a source context read-only (the caller owns the
        registry access); *authorize* may refuse a source. A source that cannot
        be read or has no graph is skipped with a warning: it must not fail the
        Prepare run of this context.
        """
        from back.core.graphdb.GraphDBFactory import GraphDBFactory
        from back.core.reasoning.ReasoningService import ReasoningService

        data_ns, _sep = ReasoningService._namespace_parts(
            ((getattr(domain, "ontology", None) or {}).get("base_uri")) or ""
        )
        groups: Dict[str, List[str]] = {}
        prefixes: Dict[str, List[str]] = {}
        for cls in domain.get_classes() or []:
            if not cls.get("reference") or cls.get("excluded"):
                continue
            origin = cls.get("importedFrom") or {}
            source = origin.get("domain")
            if not source:
                continue
            # The source's instances are typed with the class URI of the source
            # ontology; this context's own URI is kept too.
            uris = groups.setdefault(source, [])
            for uri in (origin.get("uri"), cls.get("uri")):
                if uri and uri not in uris:
                    uris.append(uri)
            base, segment = origin.get("instance_base"), origin.get("segment")
            source_prefixes = prefixes.setdefault(source, [])
            if base and segment and f"{base}{segment}/" not in source_prefixes:
                source_prefixes.append(f"{base}{segment}/")

        sources: List[Dict[str, Any]] = []
        for source, uris in groups.items():
            try:
                if authorize is not None:
                    authorize(source)
                target = load_source(source)
                builder = GraphDBFactory.get_builder(target, settings, engine="delta")
                data, overrides = builder.data_table_fqn(), builder.overrides_fqn()
            except Exception as exc:  # noqa: BLE001
                logger.warning("virtual sources: context '%s' skipped: %s", source, exc)
                continue
            if not data or not overrides:
                logger.warning("virtual sources: context '%s' has no graph", source)
                continue
            sources.append(
                {
                    "source": source,
                    "data_fqn": data,
                    "overrides_fqn": overrides,
                    "class_uris": uris,
                    "instance_prefixes": prefixes[source],
                    "data_ns": data_ns,
                }
            )
        return sources

    @staticmethod
    def load_source_ontologies(
        domain: Any, settings: Any, pins: Any
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Ontology of each pinned ``(context, version)`` in *pins*, read at call time.

        Each virtual entity is read from the exact version it was imported from,
        never from the latest one. A pin that cannot be read is logged and left
        out: its attributes are then simply absent, and the caller carries on.
        """
        from back.objects.registry import RegistryService
        from back.objects.registry.read_version_selection import load_pinned_ontology

        svc = RegistryService.from_context(domain, settings)
        sources: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for name, version in sorted(pins):
            ok, ontology, msg = load_pinned_ontology(svc, name, version)
            if ok:
                sources[(name, version)] = ontology
            else:
                logger.warning(
                    "Virtual entities: source context '%s' version %s unreadable: %s",
                    name, version, msg,
                )
        return sources

    @staticmethod
    def rule_ontology(domain: Any, settings: Any) -> Dict[str, Any]:
        """The ontology the business rules read: the domain's, plus the live attributes
        of its virtual entities (read from the pinned source versions, never stored)."""
        ontology = getattr(domain, "ontology", None)
        if not isinstance(ontology, dict):
            ontology = (getattr(domain, "_data", None) or {}).get("ontology", {})
        from back.objects.ontology.EntityImport import EntityImport

        pins = EntityImport.reference_pins(ontology)
        if not pins:
            return ontology
        sources = VirtualEntityService.load_source_ontologies(domain, settings, pins)
        return EntityImport.with_virtual_attributes(ontology, sources)

    @staticmethod
    def _read_linked(domain: Any, settings: Any, entity_uri: str) -> List[Dict[str, Any]]:
        """Triples of *entity_uri* from this context's ``…_virtual`` view (may be empty)."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        try:
            view = GraphDBFactory.get_builder(
                domain, settings, engine="delta"
            ).virtual_view_fqn()
            store = GraphDBFactory.get_build_graphdb(domain, settings)
            if not view or store is None or not SAFE_SQL_IDENT.match(view):
                return []
            return store.get_triples_for_subjects(view, [entity_uri]) or []
        except Exception as exc:  # noqa: BLE001 — view not built yet: read the source
            logger.info("virtual-entity: linked view unavailable (%s)", exc)
            return []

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

        linked = await run_blocking(
            VirtualEntityService._read_linked, domain, settings, entity_uri
        )
        if linked:
            return VirtualEntityService._payload(entity_uri, source, cls, linked)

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
        return VirtualEntityService._payload(entity_uri, source, cls, triples)

    @staticmethod
    def _payload(
        entity_uri: str, source: str, cls: Dict[str, Any], triples: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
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
