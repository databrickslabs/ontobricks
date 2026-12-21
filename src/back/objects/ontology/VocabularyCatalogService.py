"""Bundled standard vocabularies (SKOS, DCTERMS, PROV-O) offered by Studio "Add Entity".

The Turtle files under ``src/resources/vocabularies/`` are parsed lazily with the
existing :class:`OntologyParser` / :class:`RDFSParser`, normalised into the shape of
a registry context's ontology, and cached in memory for the life of the process.
Callers always receive deep copies, so nothing can alter the cache. The catalog
returned to the UI is the one :meth:`EntityImport.build_catalog` builds, plus the
vocabulary's properties, prefix and source metadata. Original IRIs, labels and
comments are kept as published; nothing is minted under the context Base URI.
"""

from __future__ import annotations

import copy
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.collection import Collection
from rdflib.namespace import OWL, RDF, RDFS, XSD

from back.core.errors import InfrastructureError, NotFoundError, OntoBricksError
from back.core.logging import get_logger
from back.core.w3c.owl.OntologyParser import OntologyParser
from back.core.w3c.rdfs.RDFSParser import RDFSParser

logger = get_logger(__name__)

RESOURCE_DIR = Path(__file__).resolve().parents[3] / "resources" / "vocabularies"
DCAM_RANGE_INCLUDES = URIRef("http://purl.org/dc/dcam/rangeIncludes")
_LITERAL_TYPES = (RDFS.Literal, RDF.langString, RDF.PlainLiteral, RDF.XMLLiteral)


@dataclass(frozen=True)
class _BundledVocabulary:
    """One bundled vocabulary module and how to read it."""

    id: str
    label: str
    title: str
    description: str
    namespace: str
    prefix: str
    version: str
    source_url: str
    license: str
    file: str
    parser: str  # "owl" (OntologyParser) or "rdfs" (RDFSParser)


class VocabularyCatalogService:
    """Discover, parse once and serve the bundled read-only standard vocabularies."""

    VOCABULARIES: tuple[_BundledVocabulary, ...] = (
        _BundledVocabulary(
            id="skos",
            label="SKOS",
            title="Simple Knowledge Organization System",
            description="Concepts, concept schemes and their semantic and mapping relations.",
            namespace="http://www.w3.org/2004/02/skos/core#",
            prefix="skos",
            version="2009-08-18",
            source_url="https://www.w3.org/2009/08/skos-reference/skos.rdf",
            license="W3C Software and Document License",
            file="skos.ttl",
            parser="owl",
        ),
        _BundledVocabulary(
            id="dcterms",
            label="DCTERMS",
            title="DCMI Metadata Terms",
            description="Dublin Core metadata terms: creator, rights, licence, dates, formats and more.",
            namespace="http://purl.org/dc/terms/",
            prefix="dcterms",
            version="2020-01-20",
            source_url="https://www.dublincore.org/specifications/dublin-core/dcmi-terms/dublin_core_terms.ttl",
            license="CC BY 4.0",
            file="dcterms.ttl",
            parser="rdfs",
        ),
        _BundledVocabulary(
            id="provo",
            label="PROV-O",
            title="The PROV Ontology",
            description="Provenance: entities, activities, agents and how they influence each other.",
            namespace="http://www.w3.org/ns/prov#",
            prefix="prov",
            version="2013-04-30",
            source_url="https://www.w3.org/ns/prov-o.ttl",
            license="W3C Software and Document License",
            file="provo.ttl",
            parser="owl",
        ),
    )

    _cache: dict[str, dict[str, Any]] = {}
    _lock = threading.Lock()
    resource_dir: Path = RESOURCE_DIR

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @classmethod
    def sources(cls) -> list[dict[str, Any]]:
        """Metadata of every bundled vocabulary; nothing is parsed."""
        return [cls._source_meta(v) for v in cls.VOCABULARIES]

    @classmethod
    def ontology(cls, vocabulary_id: str) -> dict[str, Any]:
        """The vocabulary as an ontology dict (``base_uri``, ``classes``, ``properties``, ...)."""
        vocabulary = cls.get(vocabulary_id)
        with cls._lock:
            parsed = cls._cache.get(vocabulary.id)
            if parsed is None:
                parsed = cls._parse(vocabulary)
                cls._cache[vocabulary.id] = parsed
        return copy.deepcopy(parsed)

    @classmethod
    def catalog(
        cls,
        vocabulary_id: str,
        target: dict[str, Any],
        assignment: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Entity-import catalog of a vocabulary, flagged against the *target* ontology."""
        from back.objects.ontology.EntityImport import EntityImport

        source = cls.ontology(vocabulary_id)
        catalog = EntityImport.build_catalog(source, target, assignment)
        by_name = {c["name"]: c for c in source["classes"]}
        for entity in catalog["entities"]:
            entity["uri"] = by_name[entity["name"]]["uri"]
            entity["curie"] = f"{source['prefix']}:{entity['name']}"
        target_props = target.get("properties") or []
        target_uris = {p.get("uri") for p in target_props if p.get("uri")}
        target_names = {(p.get("name") or "").lower() for p in target_props if p.get("name")}
        terms = []
        for term in source["terms"]:
            row = dict(term)
            row["exists"] = term["uri"] in target_uris
            row["name_taken"] = not row["exists"] and term["name"].lower() in target_names
            terms.append(row)
        return {
            **catalog,
            "properties": terms,
            "prefixes": {source["prefix"]: source["base_uri"]},
            "source": cls._source_meta(cls.get(vocabulary_id)),
        }

    @classmethod
    def get(cls, vocabulary_id: str) -> _BundledVocabulary:
        """The bundled vocabulary called *vocabulary_id*; ``NotFoundError`` otherwise."""
        key = (vocabulary_id or "").strip().lower()
        for vocabulary in cls.VOCABULARIES:
            if vocabulary.id == key:
                return vocabulary
        raise NotFoundError(f'Unknown standard vocabulary "{vocabulary_id}"')

    @classmethod
    def clear_cache(cls) -> None:
        """Forget every parsed vocabulary (tests, asset refresh)."""
        with cls._lock:
            cls._cache.clear()

    # ------------------------------------------------------------------
    # Parsing and normalisation
    # ------------------------------------------------------------------

    @staticmethod
    def _source_meta(v: _BundledVocabulary) -> dict[str, Any]:
        return {
            "id": v.id,
            "kind": "vocabulary",
            "label": v.label,
            "title": v.title,
            "description": v.description,
            "namespace": v.namespace,
            "prefix": v.prefix,
            "version": v.version,
            "source_url": v.source_url,
            "license": v.license,
            "badge": "Bundled standard",
            "read_only": True,
            "versioned": False,
        }

    @classmethod
    def _parse(cls, v: _BundledVocabulary) -> dict[str, Any]:
        path = cls.resource_dir / v.file
        try:
            content = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise InfrastructureError(
                f"Bundled vocabulary {v.label} is not available", detail=f"{v.file}: {exc.strerror}"
            ) from exc
        try:
            parser = OntologyParser(content) if v.parser == "owl" else RDFSParser(content)
            raw_classes = parser.get_classes()
            raw_properties = parser.get_properties()
        except OntoBricksError as exc:
            raise InfrastructureError(
                f"Bundled vocabulary {v.label} could not be parsed",
                detail=f"{v.file}: {exc.message}",
            ) from exc
        graph = parser.graph
        classes = cls._classes(v, graph, raw_classes)
        class_names = {c["uri"]: c["name"] for c in classes}
        terms = [
            cls._term(v, graph, p, class_names)
            for p in raw_properties
            if str(p.get("uri") or "").startswith(v.namespace)
        ]
        if not classes and not terms:
            raise InfrastructureError(
                f"Bundled vocabulary {v.label} has no class or property", detail=v.file
            )
        logger.info(
            "Parsed bundled vocabulary %s: %d classes, %d properties",
            v.label,
            len(classes),
            len(terms),
        )
        return {
            "name": v.label,
            "base_uri": v.namespace,
            "prefix": v.prefix,
            "classes": classes,
            "properties": [
                cls._ontology_property(t) for t in terms if cls._modelled(t, class_names)
            ],
            "terms": sorted(terms, key=lambda t: t["name"].lower()),
        }

    @staticmethod
    def _local(uri: str, namespace: str) -> str:
        return (
            uri[len(namespace) :]
            if uri.startswith(namespace)
            else uri.rsplit("#", 1)[-1].rsplit("/", 1)[-1]
        )

    @classmethod
    def _classes(
        cls, v: _BundledVocabulary, graph: Graph, raw: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        own = [c for c in raw if str(c.get("uri") or "").startswith(v.namespace)]
        uris = {c["uri"] for c in own}
        classes = []
        for c in own:
            uri = c["uri"]
            name = cls._local(uri, v.namespace)
            comment = c.get("comment") or c.get("description") or ""
            parent_uri = next(
                (
                    str(p)
                    for p in sorted(graph.objects(URIRef(uri), RDFS.subClassOf))
                    if isinstance(p, URIRef) and str(p) in uris and str(p) != uri
                ),
                "",
            )
            classes.append(
                {
                    "uri": uri,
                    "name": name,
                    "localName": name,
                    "label": c.get("label") or name,
                    "label_lang": c.get("label_lang") or cls._lang(graph, uri, RDFS.label),
                    "comment": comment,
                    "comment_lang": c.get("comment_lang") or cls._lang(graph, uri, RDFS.comment),
                    "description": comment,
                    "emoji": "📘",
                    "parent": cls._local(parent_uri, v.namespace) if parent_uri else "",
                    "parent_uri": parent_uri,
                    "dataProperties": [],
                }
            )
        return sorted(classes, key=lambda c: c["name"].lower())

    @staticmethod
    def _lang(graph: Graph, uri: str, predicate: URIRef) -> str | None:
        value = next(iter(graph.objects(URIRef(uri), predicate)), None)
        return value.language if isinstance(value, Literal) else None

    @staticmethod
    def _named_and_union(graph: Graph, values) -> tuple[list[str], list[str]]:
        """Named IRIs and the members of ``owl:unionOf`` blank nodes among *values*."""
        named, members = [], []
        for value in values:
            if isinstance(value, URIRef):
                named.append(str(value))
            elif isinstance(value, BNode):
                union = graph.value(value, OWL.unionOf)
                if union is not None:
                    members.extend(
                        str(m) for m in Collection(graph, union) if isinstance(m, URIRef)
                    )
        return sorted(set(named)), sorted(set(members))

    @staticmethod
    def _is_literal_range(graph: Graph, uri: str) -> bool:
        ref = URIRef(uri)
        return (
            ref in _LITERAL_TYPES
            or uri.startswith(str(XSD))
            or (ref, RDF.type, RDFS.Datatype) in graph
        )

    @classmethod
    def _kind(cls, graph: Graph, uri: str, ranges: list[str]) -> str:
        types = set(graph.objects(URIRef(uri), RDF.type))
        if OWL.ObjectProperty in types:
            return "object"
        if OWL.DatatypeProperty in types:
            return "datatype"
        if OWL.AnnotationProperty in types:
            return "annotation"
        if any(cls._is_literal_range(graph, r) for r in ranges):
            return "datatype"
        if ranges:
            return "object"
        return "unspecified"

    @classmethod
    def _term(
        cls, v: _BundledVocabulary, graph: Graph, raw: dict[str, Any], class_names: dict[str, str]
    ) -> dict[str, Any]:
        uri = raw["uri"]
        ref = URIRef(uri)
        domains, domain_union = cls._named_and_union(graph, graph.objects(ref, RDFS.domain))
        ranges, range_union = cls._named_and_union(graph, graph.objects(ref, RDFS.range))
        range_hints = sorted(
            {str(r) for r in graph.objects(ref, DCAM_RANGE_INCLUDES) if isinstance(r, URIRef)}
        )
        kind = cls._kind(graph, uri, ranges or range_hints)
        domain_uri = domains[0] if len(domains) == 1 else ""
        range_uri = ranges[0] if len(ranges) == 1 else ""
        if kind == "datatype":
            # Only XSD datatypes have an attribute type here; rdfs:Literal & co. stay unset.
            range_name = range_uri[len(str(XSD)) :] if range_uri.startswith(str(XSD)) else ""
        else:
            range_name = class_names.get(range_uri, "")
        name = cls._local(uri, v.namespace)
        comment = raw.get("comment") or raw.get("description") or ""
        return {
            "uri": uri,
            "name": name,
            "curie": f"{v.prefix}:{name}",
            "label": raw.get("label") or name,
            "label_lang": raw.get("label_lang") or cls._lang(graph, uri, RDFS.label),
            "comment": comment,
            "comment_lang": raw.get("comment_lang") or cls._lang(graph, uri, RDFS.comment),
            "kind": kind,
            "importable": kind == "object",
            "domain": class_names.get(domain_uri, ""),
            "domain_uri": domain_uri,
            "range": range_name,
            "range_uri": range_uri,
            "domain_includes": sorted(
                set(domain_union) | set(domains[1:] if len(domains) > 1 else [])
            ),
            "range_includes": sorted(set(range_union) | set(range_hints)),
        }

    @staticmethod
    def _modelled(term: dict[str, Any], class_names: dict[str, str]) -> bool:
        """Object properties, and datatype properties scoped to a vocabulary class (attributes)."""
        return term["kind"] == "object" or (term["kind"] == "datatype" and bool(term["domain"]))

    @staticmethod
    def _ontology_property(term: dict[str, Any]) -> dict[str, Any]:
        """A term as a property dict of the ontology model (what a copy carries)."""
        return {
            "uri": term["uri"],
            "name": term["name"],
            "localName": term["name"],
            "label": term["label"],
            "label_lang": term["label_lang"],
            "comment": term["comment"],
            "comment_lang": term["comment_lang"],
            "description": term["comment"],
            "type": "ObjectProperty" if term["kind"] == "object" else "DatatypeProperty",
            "domain": term["domain"],
            "domain_uri": term["domain_uri"] if term["domain"] else "",
            "range": term["range"],
            "range_uri": term["range_uri"] if term["range"] else "",
        }
