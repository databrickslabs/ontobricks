"""Bundled standard vocabularies (#287): the Turtle assets, licences and deploy sync."""

from pathlib import Path

import pytest
import yaml
from rdflib import BNode, Graph, URIRef
from rdflib.namespace import OWL, RDF, RDFS

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
VOCAB_DIR = ROOT / "src" / "resources" / "vocabularies"
ASSETS = {
    "skos.ttl": "http://www.w3.org/2004/02/skos/core#",
    "dcterms.ttl": "http://purl.org/dc/terms/",
    "provo.ttl": "http://www.w3.org/ns/prov#",
}
TERM_TYPES = (OWL.Class, RDFS.Class, RDF.Property, OWL.ObjectProperty, OWL.DatatypeProperty)


def _graph(name):
    graph = Graph()
    graph.parse(VOCAB_DIR / name, format="turtle")
    return graph


def _terms(graph, namespace):
    return sorted(
        {
            s
            for t in TERM_TYPES
            for s in graph.subjects(RDF.type, t)
            if isinstance(s, URIRef) and str(s).startswith(namespace)
        }
    )


@pytest.mark.parametrize("name", sorted(ASSETS))
def test_asset_parses_as_turtle(name):
    assert len(_graph(name)) > 100


@pytest.mark.parametrize("name,namespace", sorted(ASSETS.items()))
def test_every_class_and_property_has_a_label_and_a_comment(name, namespace):
    graph = _graph(name)
    missing = [
        str(t)
        for t in _terms(graph, namespace)
        if not any(str(v).strip() for v in graph.objects(t, RDFS.label))
        or not any(str(v).strip() for v in graph.objects(t, RDFS.comment))
    ]
    assert missing == []


@pytest.mark.parametrize(
    "name,namespace,expected",
    [
        (
            "skos.ttl",
            "http://www.w3.org/2004/02/skos/core#",
            ["Concept", "ConceptScheme", "broader", "prefLabel"],
        ),
        (
            "dcterms.ttl",
            "http://purl.org/dc/terms/",
            ["Agent", "LicenseDocument", "creator", "title", "license"],
        ),
        (
            "provo.ttl",
            "http://www.w3.org/ns/prov#",
            ["Activity", "Agent", "Entity", "wasGeneratedBy", "startedAtTime"],
        ),
    ],
)
def test_canonical_iris_are_declared(name, namespace, expected):
    graph = _graph(name)
    declared = {str(s) for s in graph.subjects(RDF.type, None)}
    assert {namespace + local for local in expected} <= declared


@pytest.mark.parametrize(
    "name,prefix,namespace",
    [
        ("skos.ttl", "skos", "http://www.w3.org/2004/02/skos/core#"),
        ("dcterms.ttl", "dcterms", "http://purl.org/dc/terms/"),
    ],
)
def test_canonical_prefix_is_bound(name, prefix, namespace):
    assert dict(_graph(name).namespaces())[prefix] == URIRef(namespace)


@pytest.mark.parametrize("name", sorted(ASSETS))
def test_header_names_source_checksum_and_license(name):
    head = (VOCAB_DIR / name).read_text(encoding="utf-8").split("\n\n", 1)[0]
    assert "# Source: https://" in head
    assert "# SHA-256 of the source file:" in head
    assert "# License:" in head
    assert "# Modification:" in head


def test_xsd_is_not_bundled_as_a_vocabulary():
    assert sorted(p.name for p in VOCAB_DIR.glob("*.ttl")) == sorted(ASSETS)


def test_derived_comments_name_their_source():
    text = (VOCAB_DIR / "provo.ttl").read_text(encoding="utf-8")
    additions = text.split("# ---- OntoBricks additions", 1)[1].splitlines()[1:]
    statements = [line for line in additions if line.startswith("<")]
    sources = [line for line in additions if line.startswith("# from ")]
    assert statements and len(statements) == len(sources)


def test_union_domains_stay_blank_nodes_in_the_asset():
    """PROV-O declares some domains as owl:unionOf: kept as published."""
    graph = _graph("provo.ttl")
    domain = next(graph.objects(URIRef("http://www.w3.org/ns/prov#atLocation"), RDFS.domain))
    assert isinstance(domain, BNode)


@pytest.mark.parametrize(
    "license_file",
    [
        "w3c-software-and-document-license-2023.txt",
        "dcterms-CC-BY-4.0-LICENSE.txt",
    ],
)
def test_license_files_exist(license_file):
    assert (ROOT / "licenses" / "vocabularies" / license_file).is_file()


def test_licenses_readme_lists_the_vocabularies():
    readme = (ROOT / "licenses" / "README.md").read_text(encoding="utf-8")
    for name in ("SKOS", "DCMI Metadata Terms", "PROV-O"):
        assert name in readme


def test_deploy_bundle_keeps_the_vocabularies():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert "src/resources/**" in bundle["sync"]["include"]
    ignore = (ROOT / ".databricksignore").read_text(encoding="utf-8").splitlines()
    assert "!src/resources/" in ignore
