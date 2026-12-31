"""VocabularyCatalogService (#287): metadata, catalog shape, classification and cache."""

import pytest

from back.core.errors import NotFoundError, ValidationError
from back.objects.ontology import VocabularyCatalogService
from tests.fixtures.vocabularies import VOCABULARY_FILES

pytestmark = pytest.mark.unit

SKOS = "http://www.w3.org/2004/02/skos/core#"
DCT = "http://purl.org/dc/terms/"
PROV = "http://www.w3.org/ns/prov#"
EMPTY = {"classes": [], "properties": []}


def _ontology(vocabulary_id):
    return VocabularyCatalogService.ontology(vocabulary_id, VOCABULARY_FILES[vocabulary_id])


def _catalog(vocabulary_id, target):
    return VocabularyCatalogService.catalog(vocabulary_id, VOCABULARY_FILES[vocabulary_id], target)


def _terms(vocabulary_id):
    return {t["name"]: t for t in _ontology(vocabulary_id)["terms"]}


def test_lists_the_three_vocabularies_as_not_loaded():
    sources = VocabularyCatalogService.sources({})
    assert [s["id"] for s in sources] == ["skos", "dcterms", "provo"]
    assert not any(s["available"] or s["verified"] for s in sources)
    assert all(s["read_only"] and not s["versioned"] for s in sources)


def test_every_source_has_an_official_url_a_checksum_and_a_license_link():
    for source in VocabularyCatalogService.sources({}):
        assert source["source_url"].startswith("https://")
        assert source["license_url"].startswith("https://")
        assert len(source["sha256"]) == 64


def test_a_file_that_is_not_the_official_one_is_loaded_but_not_verified():
    skos = VocabularyCatalogService.sources(VOCABULARY_FILES)[0]
    assert (skos["available"], skos["verified"]) == (True, False)
    assert skos["version"].startswith("sha256:")


def test_catalog_has_the_entity_import_shape_plus_properties_and_prefixes():
    catalog = _catalog("skos", EMPTY)
    assert {"entities", "relationships", "properties", "prefixes", "source"} <= set(catalog)
    assert catalog["prefixes"] == {"skos": SKOS}
    concept = next(e for e in catalog["entities"] if e["name"] == "Concept")
    assert (concept["uri"], concept["curie"], concept["exists"]) == (
        f"{SKOS}Concept",
        "skos:Concept",
        False,
    )


@pytest.mark.parametrize(
    "vocabulary_id,expected",
    [
        ("skos", {"Collection", "Concept", "ConceptScheme", "OrderedCollection"}),
        ("dcterms", {"Agent", "LicenseDocument"}),
        ("provo", {"Activity", "Agent", "Entity", "Location"}),
    ],
)
def test_classes_keep_their_canonical_iri_and_local_name(vocabulary_id, expected):
    classes = _ontology(vocabulary_id)["classes"]
    namespace = VocabularyCatalogService.get(vocabulary_id).namespace
    by_name = {c["name"]: c for c in classes}
    assert expected <= set(by_name)
    assert all(c["uri"] == namespace + c["name"] for c in classes)


def test_names_are_local_names_not_labels():
    names = {c["name"] for c in _ontology("dcterms")["classes"]}
    assert "LicenseDocument" in names and "License Document" not in names


def test_owl_thing_and_rdfs_datatypes_are_not_entities():
    prov = {c["uri"] for c in _ontology("provo")["classes"]}
    dct = {c["uri"] for c in _ontology("dcterms")["classes"]}
    assert "http://www.w3.org/2002/07/owl#Thing" not in prov
    assert f"{DCT}W3CDTF" not in dct


def test_labels_and_comments_are_the_published_ones():
    concept = next(c for c in _ontology("skos")["classes"] if c["name"] == "Concept")
    assert concept["label"] == "Concept"
    assert concept["comment"] == "Test: a concept."
    creator = _terms("dcterms")["creator"]
    assert (creator["label"], creator["comment"]) == (
        "Creator",
        "Test: who made it.",
    )


def test_object_properties_declared_by_owl_are_classified_as_object():
    terms = _terms("skos")
    assert terms["broader"]["kind"] == "object"
    assert terms["notation"]["kind"] == "datatype"


def test_dcterms_properties_are_classified_by_range():
    terms = _terms("dcterms")
    assert terms["creator"]["kind"] == "object"
    assert terms["creator"]["range_includes"] == [f"{DCT}Agent"]
    assert terms["creator"]["range"] == ""  # dcam:rangeIncludes is a hint, never asserted
    assert terms["title"]["kind"] == "datatype"
    assert terms["relation"]["kind"] == "unspecified"


def test_datatype_and_unspecified_properties_are_not_importable_relationships():
    terms = _terms("dcterms")
    assert not terms["title"]["importable"] and not terms["relation"]["importable"]
    assert terms["creator"]["importable"]
    catalog = _catalog("provo", EMPTY)
    relationships = {r["name"] for r in catalog["relationships"]}
    assert "startedAtTime" not in relationships and "wasGeneratedBy" in relationships


def test_xsd_never_appears_as_a_class_or_object_property():
    for vocabulary_id in ("skos", "dcterms", "provo"):
        onto = _ontology(vocabulary_id)
        xsd = "http://www.w3.org/2001/XMLSchema#"
        assert not [c for c in onto["classes"] if c["uri"].startswith(xsd)]
        assert not [
            t for t in onto["terms"] if t["kind"] == "object" and t["range_uri"].startswith(xsd)
        ]


def test_union_domains_become_hints_not_blank_node_ids():
    at_location = _terms("provo")["atLocation"]
    assert at_location["domain"] == "" and at_location["domain_uri"] == ""
    assert at_location["domain_includes"] == [
        f"{PROV}Activity",
        f"{PROV}Agent",
        f"{PROV}Entity",
    ]
    assert at_location["range"] == "Location"


def test_datatype_attributes_keep_their_xsd_type():
    started = _terms("provo")["startedAtTime"]
    assert (started["kind"], started["domain"], started["range"]) == (
        "datatype",
        "Activity",
        "dateTime",
    )


def test_catalog_flags_terms_that_exist_here():
    target = {
        "classes": [{"name": "Concept", "uri": "http://local#Concept"}],
        "properties": [
            {"name": "broader", "uri": f"{SKOS}broader"},
            {"name": "Narrower", "uri": "http://local#n"},
        ],
    }
    catalog = _catalog("skos", target)
    assert next(e for e in catalog["entities"] if e["name"] == "Concept")["exists"] is True
    props = {p["name"]: p for p in catalog["properties"]}
    assert props["broader"]["exists"] is True
    assert props["narrower"]["name_taken"] is True


def test_callers_cannot_mutate_the_cache():
    first = _ontology("skos")
    first["classes"].clear()
    first["terms"][0]["label"] = "changed"
    second = _ontology("skos")
    assert second["classes"] and second["terms"][0]["label"] != "changed"


def test_unknown_vocabulary_is_not_found():
    with pytest.raises(NotFoundError):
        VocabularyCatalogService.get("xsd")


def test_the_same_file_is_parsed_once():
    VocabularyCatalogService._parse.cache_clear()
    _catalog("skos", EMPTY)
    _ontology("skos")
    assert VocabularyCatalogService._parse.cache_info().misses == 1


def test_another_file_never_gets_the_cached_terms():
    _ontology("skos")
    trimmed = VOCABULARY_FILES["skos"].split("skos:broader a")[0]
    names = {t["name"] for t in VocabularyCatalogService.ontology("skos", trimmed)["terms"]}
    assert "broader" not in names


@pytest.mark.parametrize("vocabulary_id", ["skos", "dcterms", "provo"])
def test_every_term_has_a_description_without_changing_the_file(vocabulary_id):
    onto = _ontology(vocabulary_id)
    assert all(row["comment"] for row in onto["classes"] + onto["terms"])


def test_unreadable_file_is_a_validation_error():
    with pytest.raises(ValidationError, match="could not be read"):
        VocabularyCatalogService.ontology("skos", "this is { not turtle")


def test_file_of_another_vocabulary_is_refused():
    with pytest.raises(ValidationError, match="This file is not DCTERMS"):
        VocabularyCatalogService.ontology("dcterms", VOCABULARY_FILES["provo"])
