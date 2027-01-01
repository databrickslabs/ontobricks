"""Parse SKOS concept schemes into flat code lists (#364).

Unlike :class:`back.core.w3c.rdfs.RDFSParser`, which maps ``skos:Concept`` to
ontology classes, this parser keeps each ``skos:ConceptScheme`` as a code list
whose concepts are the values an attribute can take.
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF, RDFS, SKOS

from back.core.errors import ValidationError
from back.core.logging import get_logger

logger = get_logger(__name__)


def _preferred_text(graph: Graph, subject: URIRef, predicate: URIRef) -> str:
    """Return one literal of *predicate*, preferring untagged, then English."""
    candidates = []
    for obj in graph.objects(subject, predicate):
        if isinstance(obj, Literal) and str(obj).strip():
            lang = obj.language or ""
            rank = 0 if not lang else (1 if lang.lower().startswith("en") else 2)
            candidates.append((rank, lang, str(obj).strip()))
    if not candidates:
        return ""
    return min(candidates)[2]


def _texts(graph: Graph, subject: URIRef, predicate: URIRef) -> List[str]:
    """Return every distinct non-empty literal of *predicate*, sorted."""
    values = {
        str(obj).strip()
        for obj in graph.objects(subject, predicate)
        if isinstance(obj, Literal) and str(obj).strip()
    }
    return sorted(values)


def _uris(graph: Graph, subject: URIRef, predicate: URIRef) -> List[str]:
    """Return every distinct URI object of *predicate*, sorted."""
    return sorted({str(obj) for obj in graph.objects(subject, predicate) if isinstance(obj, URIRef)})


def _concepts_of(graph: Graph, scheme: URIRef) -> List[URIRef]:
    """Return the URI concepts that belong to *scheme*, in a stable order."""
    found = set(graph.subjects(SKOS.inScheme, scheme))
    found.update(graph.subjects(SKOS.topConceptOf, scheme))
    found.update(graph.objects(scheme, SKOS.hasTopConcept))
    return sorted((c for c in found if isinstance(c, URIRef)), key=str)


class SkosCodeListParser:
    """Turn SKOS concept schemes into code-list dicts.

    The output shape matches :meth:`back.objects.semantic.CodeList.CodeList.normalize`.
    Only the flat list is kept: ``skos:broader`` links are stored on each
    concept but the hierarchy is not displayed in 0.11.0. Language tags are
    dropped; the preferred label is untagged, then English, then any language.
    """

    FORMATS = ("turtle", "xml", "n3", "nt", "json-ld")

    @staticmethod
    def parse(content: str, fmt: str = "turtle") -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
        """Return ``(code_lists, report)`` parsed from *content*.

        ``report`` counts ``code_lists``, ``concepts`` kept and
        ``skipped_concepts`` (no label and no notation, so no usable value).
        """
        if fmt not in SkosCodeListParser.FORMATS:
            raise ValidationError(f"Unsupported SKOS format: {fmt}")
        graph = Graph()
        try:
            graph.parse(data=content, format=fmt)
        except Exception as exc:
            raise ValidationError(f"Invalid SKOS {fmt} content: {exc}") from exc
        return SkosCodeListParser.parse_graph(graph)

    @staticmethod
    def parse_graph(graph: Graph) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
        """Return ``(code_lists, report)`` from an already parsed *graph*."""
        report = {"code_lists": 0, "concepts": 0, "skipped_concepts": 0}
        code_lists: List[Dict[str, Any]] = []
        schemes = sorted(
            (s for s in graph.subjects(RDF.type, SKOS.ConceptScheme) if isinstance(s, URIRef)),
            key=str,
        )
        for scheme in schemes:
            concepts = []
            for concept in _concepts_of(graph, scheme):
                item = SkosCodeListParser._concept(graph, concept)
                if not item["label"] and not item["notation"]:
                    report["skipped_concepts"] += 1
                    continue
                concepts.append(item)
            report["concepts"] += len(concepts)
            code_lists.append(
                {
                    "uri": str(scheme),
                    "label": _preferred_text(graph, scheme, SKOS.prefLabel)
                    or _preferred_text(graph, scheme, RDFS.label)
                    or str(scheme),
                    "description": _preferred_text(graph, scheme, SKOS.definition),
                    "concepts": concepts,
                }
            )
        report["code_lists"] = len(code_lists)
        logger.info(
            "SKOS parse: code_lists=%d concepts=%d skipped=%d",
            report["code_lists"], report["concepts"], report["skipped_concepts"],
        )
        return code_lists, report

    @staticmethod
    def _concept(graph: Graph, concept: URIRef) -> Dict[str, Any]:
        notations = _texts(graph, concept, SKOS.notation)
        return {
            "uri": str(concept),
            "label": _preferred_text(graph, concept, SKOS.prefLabel),
            "notation": notations[0] if notations else "",
            "altLabels": _texts(graph, concept, SKOS.altLabel),
            "definition": _preferred_text(graph, concept, SKOS.definition),
            "broader": _uris(graph, concept, SKOS.broader),
        }
