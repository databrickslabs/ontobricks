"""VocabularyCatalogService (#287): discovery, catalog shape, classification and cache."""

import shutil

import pytest

from back.core.errors import InfrastructureError, NotFoundError
from back.objects.ontology import VocabularyCatalogService

pytestmark = pytest.mark.unit

SKOS = "http://www.w3.org/2004/02/skos/core#"
DCT = "http://purl.org/dc/terms/"
PROV = "http://www.w3.org/ns/prov#"
EMPTY = {"classes": [], "properties": []}


@pytest.fixture(autouse=True)
def fresh_cache():
    VocabularyCatalogService.clear_cache()
    yield
    VocabularyCatalogService.clear_cache()


def _terms(vocabulary_id):
    return {t["name"]: t for t in VocabularyCatalogService.ontology(vocabulary_id)["terms"]}


def test_lists_the_three_bundled_sources_without_parsing(monkeypatch):
    monkeypatch.setattr(
        VocabularyCatalogService, "_parse", classmethod(lambda *_a: pytest.fail("parsed"))
    )
    sources = VocabularyCatalogService.sources()
    assert [s["id"] for s in sources] == ["skos", "dcterms", "provo"]
    assert [s["label"] for s in sources] == ["SKOS", "DCTERMS", "PROV-O"]
    assert all(
        s["read_only"] and not s["versioned"] and s["badge"] == "Bundled standard" for s in sources
    )
    assert all(s["kind"] == "vocabulary" for s in sources)


def test_sources_expose_no_file_system_path():
    assert "resources" not in repr(VocabularyCatalogService.sources())


def test_catalog_has_the_entity_import_shape_plus_properties_and_prefixes():
    catalog = VocabularyCatalogService.catalog("skos", EMPTY)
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
        ("dcterms", {"Agent", "AgentClass", "LicenseDocument", "BibliographicResource"}),
        ("provo", {"Activity", "Agent", "Entity", "Plan", "SoftwareAgent"}),
    ],
)
def test_classes_keep_their_canonical_iri_and_local_name(vocabulary_id, expected):
    classes = VocabularyCatalogService.ontology(vocabulary_id)["classes"]
    namespace = VocabularyCatalogService.get(vocabulary_id).namespace
    by_name = {c["name"]: c for c in classes}
    assert expected <= set(by_name)
    assert all(c["uri"] == namespace + c["name"] for c in classes)


def test_names_are_local_names_not_labels():
    names = {c["name"] for c in VocabularyCatalogService.ontology("dcterms")["classes"]}
    assert "LicenseDocument" in names and "License Document" not in names


def test_owl_thing_and_rdfs_datatypes_are_not_entities():
    prov = {c["uri"] for c in VocabularyCatalogService.ontology("provo")["classes"]}
    dct = {c["uri"] for c in VocabularyCatalogService.ontology("dcterms")["classes"]}
    assert "http://www.w3.org/2002/07/owl#Thing" not in prov
    assert f"{DCT}W3CDTF" not in dct and f"{DCT}LCSH" not in dct


@pytest.mark.parametrize("vocabulary_id", ["skos", "dcterms", "provo"])
def test_every_class_and_property_has_a_label_and_a_comment(vocabulary_id):
    onto = VocabularyCatalogService.ontology(vocabulary_id)
    assert all(c["label"] and c["comment"] for c in onto["classes"])
    assert all(t["label"] and t["comment"] for t in onto["terms"])


def test_labels_and_comments_are_the_published_ones():
    concept = next(
        c for c in VocabularyCatalogService.ontology("skos")["classes"] if c["name"] == "Concept"
    )
    assert concept["label"] == "Concept"
    assert concept["comment"] == "An idea or notion; a unit of thought."
    creator = _terms("dcterms")["creator"]
    assert (creator["label"], creator["comment"]) == (
        "Creator",
        "An entity responsible for making the resource.",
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
    catalog = VocabularyCatalogService.catalog("provo", EMPTY)
    relationships = {r["name"] for r in catalog["relationships"]}
    assert "startedAtTime" not in relationships and "wasGeneratedBy" in relationships


def test_xsd_never_appears_as_a_class_or_object_property():
    for vocabulary_id in ("skos", "dcterms", "provo"):
        onto = VocabularyCatalogService.ontology(vocabulary_id)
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
        f"{PROV}InstantaneousEvent",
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
    catalog = VocabularyCatalogService.catalog("skos", target)
    assert next(e for e in catalog["entities"] if e["name"] == "Concept")["exists"] is True
    props = {p["name"]: p for p in catalog["properties"]}
    assert props["broader"]["exists"] is True
    assert props["narrower"]["name_taken"] is True


def test_parses_lazily_and_once(monkeypatch):
    calls = []
    original = VocabularyCatalogService._parse.__func__

    def counting(cls, vocabulary):
        calls.append(vocabulary.id)
        return original(cls, vocabulary)

    monkeypatch.setattr(VocabularyCatalogService, "_parse", classmethod(counting))
    assert calls == []
    VocabularyCatalogService.catalog("skos", EMPTY)
    VocabularyCatalogService.ontology("skos")
    VocabularyCatalogService.catalog("skos", EMPTY)
    assert calls == ["skos"]


def test_callers_cannot_mutate_the_cache():
    first = VocabularyCatalogService.ontology("skos")
    first["classes"].clear()
    first["terms"][0]["label"] = "changed"
    second = VocabularyCatalogService.ontology("skos")
    assert second["classes"] and second["terms"][0]["label"] != "changed"


def test_unknown_vocabulary_is_not_found():
    with pytest.raises(NotFoundError):
        VocabularyCatalogService.ontology("xsd")


def test_missing_asset_is_an_explicit_infrastructure_error(tmp_path, monkeypatch):
    monkeypatch.setattr(VocabularyCatalogService, "resource_dir", tmp_path)
    with pytest.raises(InfrastructureError) as err:
        VocabularyCatalogService.ontology("skos")
    assert "SKOS" in err.value.message and "skos.ttl" in err.value.detail
    assert str(tmp_path) not in err.value.message


def test_malformed_asset_is_an_explicit_infrastructure_error(tmp_path, monkeypatch):
    shutil.copy(VocabularyCatalogService.resource_dir / "dcterms.ttl", tmp_path / "dcterms.ttl")
    (tmp_path / "skos.ttl").write_text("this is { not turtle", encoding="utf-8")
    monkeypatch.setattr(VocabularyCatalogService, "resource_dir", tmp_path)
    with pytest.raises(InfrastructureError) as err:
        VocabularyCatalogService.ontology("skos")
    assert "could not be parsed" in err.value.message
    assert VocabularyCatalogService.ontology("dcterms")["classes"]
