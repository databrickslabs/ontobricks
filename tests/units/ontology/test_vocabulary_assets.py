"""Bundled standard vocabularies (#287): the Turtle assets, licences and deploy sync."""

import importlib.util
import re
import shutil
from pathlib import Path

import pathspec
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
W3C_LICENSE = "w3c-document-license-2023.txt"
DCTERMS_LICENSE = "dcterms-CC-BY-4.0-LICENSE.txt"
SHIPPED = (*ASSETS, W3C_LICENSE, DCTERMS_LICENSE)
# Prescribed by https://www.w3.org/copyright/document-license-2023/
W3C_NOTICE = (
    "Copyright © 2023 W3C®. This software or document includes material copied from "
    "or derived from {}."
)
W3C_DOCUMENTS = {
    "skos.ttl": "SKOS Simple Knowledge Organization System Reference, "
    "https://www.w3.org/TR/2009/REC-skos-reference-20090818/",
    "provo.ttl": "PROV-O: The PROV Ontology, https://www.w3.org/TR/2013/REC-prov-o-20130430/",
}
# Prescribed by the Schema Use Notice of https://www.dublincore.org/about/copyright/
DCMI_NOTICE = (
    "Portions of this software may use RDF schemas Copyright © 2011 DCMI, the Dublin Core™ "
    "Metadata Initiative. These are licensed under the Creative Commons 4.0 Attribution license."
)
TERM_TYPES = (OWL.Class, RDFS.Class, RDF.Property, OWL.ObjectProperty, OWL.DatatypeProperty)


def _graph(name):
    graph = Graph()
    graph.parse(VOCAB_DIR / name, format="turtle")
    return graph


def _header(name):
    return (VOCAB_DIR / name).read_text(encoding="utf-8").split("\n\n", 1)[0]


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
    head = _header(name)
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
    "name,license_file",
    [("skos.ttl", W3C_LICENSE), ("provo.ttl", W3C_LICENSE), ("dcterms.ttl", DCTERMS_LICENSE)],
)
def test_header_names_a_license_file_that_ships(name, license_file):
    paths = re.findall(r"full\s+text:\s+(\S+\.txt)\)", _header(name).replace("\n#", ""))
    assert paths == [f"src/resources/vocabularies/{license_file}"]
    assert (ROOT / paths[0]).is_file()


@pytest.mark.parametrize("name,document", sorted(W3C_DOCUMENTS.items()))
def test_w3c_document_license_notice(name, document):
    notice = W3C_NOTICE.format(document)
    head = _header(name)
    assert f"# {notice}" in head.splitlines()
    assert "W3C Document License (2023)" in head
    assert "Software and Document License" not in head
    assert notice in (VOCAB_DIR / W3C_LICENSE).read_text(encoding="utf-8")
    assert notice in (ROOT / "docs" / "user-guide.md").read_text(encoding="utf-8")


def test_w3c_license_text_is_the_document_license():
    text = " ".join((VOCAB_DIR / W3C_LICENSE).read_text(encoding="utf-8").split())
    assert "https://www.w3.org/copyright/document-license-2023/" in text
    assert "software-license-2023" not in text
    assert "No right to create modifications or derivatives of W3C documents is granted" in text
    assert W3C_NOTICE.format("[title and URI of the W3C document]") in text
    assert "COPYRIGHT HOLDERS WILL NOT BE LIABLE" in text


@pytest.mark.parametrize("path", ["NOTICE.txt", "docs/user-guide.md"])
def test_dcmi_schema_use_notice(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    assert DCMI_NOTICE in text
    assert "https://www.dublincore.org/" in text
    assert "https://creativecommons.org/licenses/by/4.0/" in text


def test_dcterms_header_does_not_claim_a_byte_copy():
    head = _header("dcterms.ttl")
    assert "byte for byte" not in head
    assert "upstream triples unchanged" in head


def test_licenses_readme_lists_the_vocabularies():
    readme = (ROOT / "licenses" / "README.md").read_text(encoding="utf-8")
    for name in ("SKOS", "DCMI Metadata Terms", "PROV-O"):
        assert name in readme


def test_deploy_bundle_keeps_the_vocabularies_and_licenses():
    """The CLI applies sync.exclude after sync.include, so exclude must not match them."""
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert "src/resources/**" in bundle["sync"]["include"]
    # Bundles join each pattern to the bundle root, which drops a leading slash.
    excluded = pathspec.GitIgnoreSpec.from_lines(p.lstrip("/") for p in bundle["sync"]["exclude"])
    dropped = [n for n in SHIPPED if excluded.match_file(f"src/resources/vocabularies/{n}")]
    assert dropped == []
    assert excluded.match_file("resources/graph_analytics.job.yml")
    ignore = (ROOT / ".databricksignore").read_text(encoding="utf-8").splitlines()
    assert "!src/resources/" in ignore


def test_marketplace_bundle_ships_the_vocabularies_and_licenses(tmp_path):
    spec = importlib.util.spec_from_file_location(
        "marketplace_assemble", ROOT / "scripts" / "marketplace" / "assemble.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    # A minimal repo with the real notices and vocabularies: copying all of src/ is slow.
    repo = tmp_path / "repo"
    for name in (*mod.ROOT_FILES, *(f"marketplace/{n}" for n in mod.MARKETPLACE_FILES)):
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, repo / name)
    (repo / mod.DOCS_DIR).mkdir()
    shutil.copytree(VOCAB_DIR, repo / "src" / "resources" / "vocabularies")
    target = mod.assemble(repo, tmp_path / "out")
    shipped = target / "src" / "resources" / "vocabularies"
    assert [n for n in SHIPPED if not (shipped / n).is_file()] == []
    assert DCMI_NOTICE in (target / "NOTICE.txt").read_text(encoding="utf-8")
