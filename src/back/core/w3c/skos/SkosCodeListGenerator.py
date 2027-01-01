"""Serialise code lists as SKOS concept schemes (#364)."""

from __future__ import annotations

from typing import Any, Dict, Iterable

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF, SKOS

from back.core.errors import ValidationError


class SkosCodeListGenerator:
    """Write code lists as ``skos:ConceptScheme`` / ``skos:Concept`` triples.

    Concepts without a broader link in their list are also linked with
    ``skos:hasTopConcept`` so that standard SKOS tools see the entry points.
    """

    FORMATS = ("turtle", "xml", "n3", "nt", "json-ld")

    @staticmethod
    def generate(code_lists: Iterable[Dict[str, Any]], fmt: str = "turtle") -> str:
        """Return the SKOS serialisation of *code_lists* in *fmt*."""
        if fmt not in SkosCodeListGenerator.FORMATS:
            raise ValidationError(f"Unsupported SKOS format: {fmt}")
        graph = Graph()
        graph.bind("skos", SKOS)
        SkosCodeListGenerator.add_to_graph(graph, code_lists)
        output = graph.serialize(format=fmt)
        return output.decode("utf-8") if isinstance(output, bytes) else output

    @staticmethod
    def add_to_graph(graph: Graph, code_lists: Iterable[Dict[str, Any]]) -> None:
        """Add the SKOS triples of *code_lists* to an existing *graph*."""
        for entry in code_lists or []:
            SkosCodeListGenerator._add_scheme(graph, entry)

    @staticmethod
    def _add_scheme(graph: Graph, entry: Dict[str, Any]) -> None:
        scheme = URIRef(entry["uri"])
        graph.add((scheme, RDF.type, SKOS.ConceptScheme))
        SkosCodeListGenerator._add_text(graph, scheme, SKOS.prefLabel, entry.get("label"))
        SkosCodeListGenerator._add_text(graph, scheme, SKOS.definition, entry.get("description"))
        for concept in entry.get("concepts") or []:
            node = URIRef(concept["uri"])
            graph.add((node, RDF.type, SKOS.Concept))
            graph.add((node, SKOS.inScheme, scheme))
            if not concept.get("broader"):
                graph.add((scheme, SKOS.hasTopConcept, node))
            SkosCodeListGenerator._add_text(graph, node, SKOS.prefLabel, concept.get("label"))
            SkosCodeListGenerator._add_text(graph, node, SKOS.notation, concept.get("notation"))
            SkosCodeListGenerator._add_text(graph, node, SKOS.definition, concept.get("definition"))
            for alt in concept.get("altLabels") or []:
                SkosCodeListGenerator._add_text(graph, node, SKOS.altLabel, alt)
            for parent in concept.get("broader") or []:
                graph.add((node, SKOS.broader, URIRef(parent)))

    @staticmethod
    def _add_text(graph: Graph, subject: URIRef, predicate: URIRef, value: Any) -> None:
        text = str(value).strip() if value is not None else ""
        if text:
            graph.add((subject, predicate, Literal(text)))
