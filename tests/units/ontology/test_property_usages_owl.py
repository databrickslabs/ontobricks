"""OWL export/import of reused relationships: locked IRI and several pairs (#286)."""

import pytest
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import OWL, RDF, RDFS

from back.core.w3c.owl import OntologyGenerator, OntologyParser

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
CREATOR = "http://purl.org/dc/terms/creator"
SCHEMA = "https://schema.org/"
DOC = {"domain": "Document", "range": "Person"}
DATA = {"domain": "Dataset", "range": "Agent"}


def _classes(**uris):
    return [
        {"name": n, "label": n, "uri": uris.get(n, BASE + n), "dataProperties": []}
        for n in ("Document", "Person", "Dataset", "Agent")
    ]


def _creator(**extra):
    return {"name": "creator", "label": "Creator", "uri": CREATOR, "type": "ObjectProperty",
            **DOC, **extra}


def _generate(prop, classes=None):
    return OntologyGenerator(
        base_uri=BASE, ontology_name="t", classes=classes or _classes(), properties=[prop]
    ).generate()


def _graph(ttl):
    return Graph().parse(data=ttl, format="turtle")


def _parsed(ttl):
    return next(p for p in OntologyParser(ttl).get_properties() if p["uri"] == CREATOR)


def _pairs(prop):
    return [(u["domain"], u["range"]) for u in prop.get("usages", [])]


def test_export_keeps_the_iri_of_a_renamed_reused_term():
    graph = _graph(_generate(
        _creator(name="author", domain="Report"),
        [{"name": "Report", "label": "Report", "uri": "http://purl.org/dc/terms/Document",
          "dataProperties": []}, *_classes()[1:]],
    ))
    assert (URIRef(CREATOR), RDF.type, OWL.ObjectProperty) in graph
    assert (URIRef(CREATOR), RDFS.domain, URIRef("http://purl.org/dc/terms/Document")) in graph
    assert not list(graph.triples((URIRef(BASE + "author"), None, None)))


def test_single_pair_keeps_rdfs_domain_and_range():
    graph = _graph(_generate(_creator()))
    assert (URIRef(CREATOR), RDFS.domain, URIRef(BASE + "Document")) in graph
    assert not list(graph.triples((None, URIRef(SCHEMA + "domainIncludes"), None)))


def test_several_pairs_are_hints_not_an_rdfs_intersection():
    graph = _graph(_generate(_creator(usages=[DOC, DATA])))
    subject = URIRef(CREATOR)
    assert not list(graph.objects(subject, RDFS.domain))
    assert not list(graph.objects(subject, RDFS.range))
    assert set(graph.objects(subject, URIRef(SCHEMA + "domainIncludes"))) == {
        URIRef(BASE + "Document"), URIRef(BASE + "Dataset")}
    assert set(graph.objects(subject, URIRef(SCHEMA + "rangeIncludes"))) == {
        URIRef(BASE + "Person"), URIRef(BASE + "Agent")}


def test_export_import_export_is_stable_and_keeps_the_exact_pairs():
    first = _generate(_creator(usages=[DATA, DOC], **DATA))
    prop = _parsed(first)
    assert _pairs(prop) == [("Dataset", "Agent"), ("Document", "Person")]
    assert (prop["domain"], prop["range"]) == ("Dataset", "Agent")
    assert set(_graph(_generate(prop))) == set(_graph(first))


def _external(domains, ranges, scheme="https", declared=True):
    graph = Graph()
    subject = URIRef(CREATOR)
    graph.add((subject, RDF.type, OWL.ObjectProperty))
    for name, values in (("domainIncludes", domains), ("rangeIncludes", ranges)):
        for value in values:
            graph.add((subject, URIRef(f"{scheme}://schema.org/{name}"), URIRef(BASE + value)))
            if declared:
                graph.add((URIRef(BASE + value), RDF.type, OWL.Class))
    return graph.serialize(format="turtle")


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_unambiguous_schema_hints_become_pairs(scheme):
    prop = _parsed(_external(["Document", "Dataset"], ["Agent"], scheme))
    assert _pairs(prop) == [("Dataset", "Agent"), ("Document", "Agent")]
    single = _parsed(_external(["Document"], ["Agent"], scheme))
    assert (single["domain"], single["range"]) == ("Document", "Agent")
    assert "usages" not in single


@pytest.mark.parametrize("ttl", [
    _external(["Document", "Dataset"], ["Person", "Agent"]),
    _external(["Document", "Dataset", "Report"], ["Agent"], declared=False),
], ids=["ambiguous", "undeclared-classes"])
def test_doubtful_schema_hints_are_not_guessed_and_stay_in_the_file(ttl):
    prop = _parsed(ttl)
    assert (prop["domain"], prop["range"]) == ("", "")
    assert "usages" not in prop
    kept = OntologyParser(ttl).get_rdf_extras()["triples"]
    assert len([t for t in kept if t["p"].endswith("Includes")]) == 4


def test_hints_read_as_pairs_are_not_kept_twice():
    ttl = _generate(_creator(usages=[DOC, DATA]))
    kept = OntologyParser(ttl).get_rdf_extras()["triples"]
    assert [t for t in kept if t["p"].endswith("Includes")] == []


def test_broken_annotation_is_ignored():
    graph = _graph(_generate(_creator(usages=[DOC, DATA])))
    predicate = next(p for p in graph.predicates(URIRef(CREATOR)) if str(p).endswith("usages"))
    graph.set((URIRef(CREATOR), predicate, Literal("{not json")))
    assert _parsed(graph.serialize(format="turtle"))["uri"] == CREATOR
