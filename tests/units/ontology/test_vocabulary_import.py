"""VocabularyImport (#287): copying bundled vocabulary terms keeps their IRIs and texts."""

import pytest
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import OWL, RDF, RDFS

from back.core.errors import NotFoundError, ValidationError
from back.core.w3c.owl import OntologyGenerator, OntologyParser
from back.objects.ontology import VocabularyCatalogService, VocabularyImport

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
PROV = "http://www.w3.org/ns/prov#"
DCT = "http://purl.org/dc/terms/"
SKOS = "http://www.w3.org/2004/02/skos/core#"


@pytest.fixture
def session(domain_session):
    VocabularyCatalogService.clear_cache()
    domain_session.ontology.update(
        {
            "name": "t",
            "base_uri": BASE,
            "classes": [
                {
                    "uri": f"{BASE}Document",
                    "name": "Document",
                    "label": "Document",
                    "dataProperties": [],
                }
            ],
            "properties": [],
        }
    )
    return domain_session


def _classes(session):
    return {c["name"]: c for c in session.get_classes()}


def _props(session):
    return {p["name"]: p for p in session.get_properties()}


def test_copied_classes_keep_canonical_iri_label_and_comment(session):
    result = VocabularyImport(session).import_terms("provo", ["Activity", "Entity"], [])
    assert set(result["imported"]) == {"Activity", "Entity"}
    activity = _classes(session)["Activity"]
    assert activity["uri"] == f"{PROV}Activity"
    assert activity["label"] == "Activity"
    assert activity["comment"].startswith(
        "An activity is something that occurs over a period of time"
    )


def test_relationships_between_selected_classes_come_along(session):
    VocabularyImport(session).import_terms("provo", ["Activity", "Entity"], [])
    generated_by = _props(session)["wasGeneratedBy"]
    assert (generated_by["uri"], generated_by["domain"], generated_by["range"]) == (
        f"{PROV}wasGeneratedBy",
        "Entity",
        "Activity",
    )


def test_datatype_properties_become_attributes_with_their_iri(session):
    VocabularyImport(session).import_terms("provo", ["Activity"], [])
    attrs = {a["name"]: a for a in _classes(session)["Activity"]["dataProperties"]}
    assert attrs["startedAtTime"]["uri"] == f"{PROV}startedAtTime"


def test_provenance_names_the_vocabulary_not_a_registry_context(session):
    VocabularyImport(session).import_terms("provo", ["Activity", "Entity"], [])
    assert _classes(session)["Activity"]["importedFrom"] == {
        "vocabulary": "provo",
        "vocabulary_label": "PROV-O",
        "version": "2013-04-30",
        "uri": f"{PROV}Activity",
    }
    assert _props(session)["wasGeneratedBy"]["importedFrom"]["vocabulary"] == "provo"
    assert "domain" not in _classes(session)["Activity"]["importedFrom"]


def test_standalone_object_property_is_copied_unbound_with_its_iri(session):
    result = VocabularyImport(session).import_terms("dcterms", [], ["creator"])
    assert result["relationships"] == ["creator"]
    creator = _props(session)["creator"]
    assert (creator["uri"], creator["type"], creator["domain"], creator["range"]) == (
        f"{DCT}creator",
        "ObjectProperty",
        "",
        "",
    )
    assert creator["comment"] == "An entity responsible for making the resource."


def test_declared_endpoint_is_bound_only_to_the_class_with_the_same_iri(session):
    session.ontology["classes"].append(
        {"uri": "http://other#Location", "name": "Location", "dataProperties": []}
    )
    VocabularyImport(session).import_terms("provo", [], ["atLocation"])
    assert _props(session)["atLocation"]["range"] == ""  # local Location is another IRI
    VocabularyImport(session).import_terms("skos", ["ConceptScheme"], ["inScheme"])
    assert _props(session)["inScheme"]["range"] == "ConceptScheme"


def test_existing_terms_are_skipped_not_duplicated(session):
    VocabularyImport(session).import_terms("dcterms", [], ["creator"])
    again = VocabularyImport(session).import_terms("dcterms", [], ["creator"])
    assert again["skipped_relationships"] == [{"name": "creator", "reason": "exists"}]
    assert [p["name"] for p in session.get_properties()].count("creator") == 1


def test_a_local_property_with_the_same_name_is_not_overwritten(session):
    session.ontology["properties"].append(
        {"uri": f"{BASE}creator", "name": "creator", "type": "ObjectProperty"}
    )
    result = VocabularyImport(session).import_terms("dcterms", [], ["creator"])
    assert result["skipped_relationships"] == [{"name": "creator", "reason": "name_exists"}]
    assert _props(session)["creator"]["uri"] == f"{BASE}creator"


def test_a_local_class_with_the_same_name_is_kept(session):
    session.ontology["classes"].append(
        {"uri": f"{BASE}Agent", "name": "Agent", "dataProperties": []}
    )
    result = VocabularyImport(session).import_terms("dcterms", ["Agent"], [])
    assert result["skipped"] == [{"name": "Agent", "reason": "exists"}]
    assert _classes(session)["Agent"]["uri"] == f"{BASE}Agent"


@pytest.mark.parametrize(
    "kwargs,message",
    [
        ({"links": ["Concept"]}, "only be copied"),
        ({"renames": {"Concept": "Idea"}}, "renaming would invent an IRI"),
    ],
)
def test_link_and_rename_are_refused(session, kwargs, message):
    with pytest.raises(ValidationError, match=message):
        VocabularyImport(session).import_terms("skos", ["Concept"], [], **kwargs)


def test_datatype_and_unknown_properties_are_refused(session):
    with pytest.raises(ValidationError, match="Only object properties"):
        VocabularyImport(session).import_terms("dcterms", [], ["title"])
    with pytest.raises(ValidationError, match="Unknown properties"):
        VocabularyImport(session).import_terms("dcterms", [], ["noSuchTerm"])


def test_empty_selection_and_unknown_vocabulary_are_refused(session):
    with pytest.raises(ValidationError):
        VocabularyImport(session).import_terms("skos", [], [])
    with pytest.raises(NotFoundError):
        VocabularyImport(session).import_terms("xsd", ["string"], [])


def test_prefix_is_bound_for_export_and_display(session):
    VocabularyImport(session).import_terms("skos", ["Concept"], [])
    assert session.ontology["rdf_extras"]["prefixes"]["skos"] == SKOS


def test_bundled_vocabulary_is_not_modified_by_an_import(session):
    before = VocabularyCatalogService.ontology("skos")
    VocabularyImport(session).import_terms("skos", ["Concept", "ConceptScheme"], ["broader"])
    session.get_classes()[-1]["label"] = "edited locally"
    assert VocabularyCatalogService.ontology("skos") == before


def test_owl_export_and_reimport_keep_iris_labels_and_comments(session):
    VocabularyImport(session).import_terms("provo", ["Activity", "Entity"], [])
    VocabularyImport(session).import_terms("dcterms", [], ["creator"])
    onto = session.ontology
    ttl = OntologyGenerator(
        base_uri=BASE,
        ontology_name="t",
        classes=onto["classes"],
        properties=onto["properties"],
        rdf_extras=onto.get("rdf_extras"),
    ).generate()
    graph = Graph().parse(data=ttl, format="turtle")
    assert (URIRef(f"{PROV}Activity"), RDF.type, OWL.Class) in graph
    assert (URIRef(f"{BASE}Activity"), RDF.type, OWL.Class) not in graph
    assert (URIRef(f"{DCT}creator"), RDF.type, OWL.ObjectProperty) in graph
    assert (URIRef(f"{DCT}creator"), RDFS.label, Literal("Creator", lang="en")) in graph
    reparsed = {c["uri"]: c for c in OntologyParser(ttl).get_classes()}
    assert reparsed[f"{PROV}Activity"]["comment"].startswith("An activity is something")
