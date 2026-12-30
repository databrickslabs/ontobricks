"""Studio term picker (#285): reusing an existing term keeps its original IRI.

The picker never mints an IRI. A class only referenced by IRI is created carrying
that IRI (name = its local name), and an unbound relationship is bound in place.
These tests pin the backend behaviour the picker relies on.
"""

import copy
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from rdflib import Graph, URIRef
from rdflib.namespace import OWL, RDF, RDFS

from back.core.w3c.owl import OntologyGenerator
from back.objects.ontology import Ontology

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
FOAF_AGENT = "http://xmlns.com/foaf/0.1/Agent"
FIBO_HAS_PARTY = "https://spec.edmcouncil.org/fibo/ontology/FND/Parties/Parties/hasParty"

PERSON = {
    "uri": f"{BASE}Person",
    "name": "Person",
    "label": "Person",
    "parent": "Agent",
    "parent_uri": FOAF_AGENT,
    "dataProperties": [],
}
CONTRACT = {"uri": f"{BASE}Contract", "name": "Contract", "label": "Contract", "dataProperties": []}
HAS_PARTY = {
    "uri": FIBO_HAS_PARTY,
    "name": "hasParty",
    "localName": "hasParty",
    "label": "has party",
    "type": "ObjectProperty",
    "domain": "",
    "range": "",
}


def _config(classes, properties):
    return {"name": "t", "base_uri": BASE, "classes": classes, "properties": properties}


@pytest.fixture
def seeded(domain_session):
    domain_session.ontology.update(
        copy.deepcopy(_config([PERSON, CONTRACT], [HAS_PARTY]))
    )
    return domain_session


def test_save_keeps_iri_of_class_created_from_referenced_term(seeded):
    agent = {"name": "Agent", "localName": "Agent", "label": "Agent", "uri": FOAF_AGENT}
    cfg = _config([copy.deepcopy(PERSON), copy.deepcopy(CONTRACT), agent], [copy.deepcopy(HAS_PARTY)])

    out = Ontology(seeded).save_ontology_config_from_editor({"config": cfg})

    saved = {c["name"]: c["uri"] for c in seeded.ontology["classes"]}
    assert saved["Agent"] == FOAF_AGENT
    assert out["uri_renames"] == {"classes": {}, "properties": {}}


def test_save_keeps_iri_of_relationship_bound_in_place(seeded):
    bound = dict(HAS_PARTY, domain="Contract", range="Person")
    cfg = _config([copy.deepcopy(PERSON), copy.deepcopy(CONTRACT)], [bound])

    out = Ontology(seeded).save_ontology_config_from_editor({"config": cfg})

    (prop,) = seeded.ontology["properties"]
    assert (prop["uri"], prop["domain"], prop["range"]) == (FIBO_HAS_PARTY, "Contract", "Person")
    assert out["uri_renames"]["properties"] == {}


def _graph(classes, properties):
    ttl = OntologyGenerator(
        base_uri=BASE, ontology_name="t", classes=classes, properties=properties
    ).generate()
    return Graph().parse(data=ttl, format="turtle")


def test_generated_owl_uses_reused_class_iri_and_links_the_subclass():
    agent = {"name": "Agent", "localName": "Agent", "label": "Agent", "uri": FOAF_AGENT}
    g = _graph([PERSON, agent], [])
    assert (URIRef(FOAF_AGENT), RDF.type, OWL.Class) in g
    assert (URIRef(f"{BASE}Person"), RDFS.subClassOf, URIRef(FOAF_AGENT)) in g
    assert (URIRef(f"{BASE}Agent"), RDF.type, OWL.Class) not in g


def test_generated_owl_uses_reused_relationship_iri():
    bound = dict(HAS_PARTY, domain="Contract", range="Person")
    g = _graph([PERSON, CONTRACT], [bound])
    assert (URIRef(FIBO_HAS_PARTY), RDF.type, OWL.ObjectProperty) in g
    assert (URIRef(FIBO_HAS_PARTY), RDFS.domain, URIRef(f"{BASE}Contract")) in g


def test_generator_drops_stored_iri_when_name_differs_from_local_name():
    """Why the picker locks the name: a renamed term gets a <base><name> IRI."""
    renamed = {"name": "Actor", "label": "Actor", "uri": FOAF_AGENT}
    g = _graph([renamed], [])
    assert (URIRef(f"{BASE}Actor"), RDF.type, OWL.Class) in g
    assert (URIRef(FOAF_AGENT), RDF.type, OWL.Class) not in g


async def test_load_returns_imported_prefix_bindings(monkeypatch):
    from api.routers.internal import ontology as routes

    prefixes = {"foaf": "http://xmlns.com/foaf/0.1/"}
    domain = SimpleNamespace(
        ontology={"base_uri": BASE, "name": "t", "rdf_extras": {"prefixes": prefixes}},
        info={"name": "t"},
        get_classes=lambda: [],
        get_properties=lambda: [],
        save=MagicMock(),
    )
    monkeypatch.setattr(routes, "get_domain", lambda _manager: domain)

    result = await routes.load_ontology(session_mgr=None)

    assert result["config"]["prefixes"] == prefixes


async def test_load_returns_empty_prefixes_without_rdf_extras(monkeypatch):
    from api.routers.internal import ontology as routes

    domain = SimpleNamespace(
        ontology={"base_uri": BASE, "name": "t"},
        info={"name": "t"},
        get_classes=lambda: [],
        get_properties=lambda: [],
        save=MagicMock(),
    )
    monkeypatch.setattr(routes, "get_domain", lambda _manager: domain)

    result = await routes.load_ontology(session_mgr=None)

    assert result["config"]["prefixes"] == {}
