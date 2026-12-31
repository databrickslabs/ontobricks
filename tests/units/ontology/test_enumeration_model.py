"""Enumeration attributes: model, inheritance and OWL round trip (#261)."""

import pytest
from rdflib import Graph, Literal, URIRef
from rdflib.collection import Collection
from rdflib.namespace import OWL, RDF, RDFS, XSD

from back.core.errors import ValidationError
from back.core.w3c.enum_values import enum_values_error, normalize_enum_values
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.Enumeration import Enumeration
from back.objects.ontology.Owl import Owl

BASE = "http://test.org/ontology#"
STATUS = URIRef(BASE + "status")
VALUES = [
    {"value": "open", "label": "Open", "notation": "O", "definition": "Not shipped"},
    {"value": "in_progress"},
    {"value": 'say "hi", l\'été \\ ok'},
]


def _ontology(values=VALUES, **extra):
    return {
        "name": "Test",
        "base_uri": BASE,
        "classes": [
            {
                "name": "Order",
                "uri": BASE + "Order",
                "dataProperties": [{"name": "status", "enumValues": values}],
            }
        ],
        "properties": [],
        **extra,
    }


def _import(turtle):
    info, classes, properties = Owl.parse_owl(turtle, extract_advanced=False)
    return {
        "name": "Test",
        "base_uri": info["namespace"],
        "classes": classes,
        "properties": properties,
        "rdf_extras": info["rdf_extras"],
    }


def _attr(ontology, cls="Order", name="status"):
    found = next(c for c in ontology["classes"] if c["name"] == cls)
    return next(a for a in found["dataProperties"] if a["name"] == name)


def _owl_values(turtle):
    graph = Graph().parse(data=turtle, format="turtle")
    ranges = list(graph.objects(STATUS, RDFS.range))
    assert len(ranges) == 1
    if (ranges[0], RDF.type, RDFS.Datatype) not in graph:
        return ranges[0]
    return list(Collection(graph, graph.value(ranges[0], OWL.oneOf)))


class TestValues:
    def test_normalize_drops_blanks_and_repeats(self):
        assert normalize_enum_values(["a", "", " ", "a", {"value": "b", "label": " B "}]) == [
            {"value": "a"},
            {"value": "b", "label": "B"},
        ]

    @pytest.mark.parametrize("raw", [None, "open", 3, {}])
    def test_normalize_ignores_non_lists(self, raw):
        assert normalize_enum_values(raw) == []

    def test_values_are_case_sensitive(self):
        assert enum_values_error([{"value": "Open"}, {"value": "open"}]) == ""

    @pytest.mark.parametrize(
        "raw", [[{"value": ""}], [{"value": "a"}, {"value": "a"}], [{"value": 1}], "a"]
    )
    def test_invalid_lists_are_refused(self, raw):
        assert enum_values_error(raw)
        with pytest.raises(ValidationError):
            Enumeration.validate_classes(_ontology(raw)["classes"])


class TestOwlRoundTrip:
    def test_exported_as_one_of_datatype(self):
        assert _owl_values(Owl.generate_owl(_ontology())) == [
            Literal(v["value"]) for v in VALUES
        ]

    def test_values_and_metadata_survive_import(self):
        assert _attr(_import(Owl.generate_owl(_ontology())))["enumValues"] == VALUES

    def test_export_import_export_is_stable(self):
        first = Owl.generate_owl(_ontology())
        once = Owl.generate_owl(_import(first))
        twice = Owl.generate_owl(_import(once))
        assert _owl_values(once) == _owl_values(first)
        assert Graph().parse(data=once).isomorphic(Graph().parse(data=twice))

    def test_enumeration_is_not_a_class_expression(self):
        parsed = Owl.parse_owl(Owl.generate_owl(_ontology()))
        assert parsed[5] == [] and parsed[6] == []

    def test_property_range_is_the_base_type(self):
        prop = _import(Owl.generate_owl(_ontology()))["properties"][0]
        assert (prop["range"], prop["range_uri"]) == ("string", str(XSD.string))

    def test_plain_attribute_keeps_its_range(self):
        assert _owl_values(Owl.generate_owl(_ontology([]))) == XSD.string

    def test_non_text_list_is_not_converted(self):
        turtle = f"""@prefix : <{BASE}> . @prefix owl: <{OWL}> . @prefix rdfs: <{RDFS}> .
<http://test.org/ontology> a owl:Ontology . :Order a owl:Class .
:status a owl:DatatypeProperty ; rdfs:domain :Order ;
    rdfs:range [ a rdfs:Datatype ; owl:oneOf ( 1 2 ) ] ."""
        parsed = _import(turtle)
        assert "enumValues" not in _attr(parsed)
        assert parsed["properties"][0]["range"] == "integer"


class TestClassOwnsTheList:
    MIRROR = {
        "name": "status",
        "type": "DatatypeProperty",
        "domain": "Order",
        "range": "xsd:string",
    }

    def test_mirror_does_not_overwrite_the_list(self):
        turtle = Owl.generate_owl(_ontology(properties=[dict(self.MIRROR)]))
        assert len(_owl_values(turtle)) == len(VALUES)

    def test_cleared_list_does_not_come_back_from_the_mirror(self):
        mirror = {**self.MIRROR, "enumValues": VALUES}
        ontology = _ontology([], properties=[mirror])
        assert _owl_values(Owl.generate_owl(ontology)) == XSD.string
        ClassModel.mirror_enum_values(ontology)
        assert "enumValues" not in mirror

    def test_sync_restores_the_list_on_a_missing_attribute(self):
        ontology = _ontology(properties=[{**self.MIRROR, "enumValues": VALUES}])
        ontology["classes"][0]["dataProperties"] = []
        ClassModel.sync_class_data_properties(ontology)
        assert _attr(ontology)["enumValues"] == VALUES


class TestInheritance:
    def _with_child(self, child="ArchivedOrder"):
        ontology = _ontology()
        ontology["classes"].insert(
            0,
            {
                "name": child,
                "parent": "Order",
                "dataProperties": [
                    {"name": "status", "inherited": True, "inheritedFrom": "Order"}
                ],
            },
        )
        return ontology

    def test_child_reads_the_parent_list(self):
        found = {a.cls["name"]: a for a in Enumeration.attributes(self._with_child())}
        assert found["ArchivedOrder"].values == found["Order"].values
        assert found["ArchivedOrder"].inherited and not found["Order"].inherited

    def test_editing_the_parent_updates_the_child(self):
        ontology = self._with_child()
        _attr(ontology)["enumValues"] = ["new"]
        assert {tuple(a.values) for a in Enumeration.attributes(ontology)} == {("new",)}

    def test_child_sorted_first_does_not_lose_the_list(self):
        turtle = Owl.generate_owl(self._with_child())
        graph = Graph().parse(data=turtle)
        assert len(_owl_values(turtle)) == len(VALUES)
        assert list(graph.objects(STATUS, RDFS.domain)) == [URIRef(BASE + "Order")]

    def test_virtual_entities_are_skipped(self):
        ontology = _ontology()
        ontology["classes"][0]["reference"] = True
        assert list(Enumeration.attributes(ontology)) == []


class TestConflictCheck:
    def _run(self, second, uri=""):
        classes = _ontology()["classes"]
        attr = {"name": "status", "enumValues": second, "uri": uri}
        classes.append({"name": "Ticket", "dataProperties": [attr]})
        return [f for f in DesignChecks.run(classes)["findings"] if f["rule"] == "DC-W06"]

    def test_different_lists_on_one_uri_are_reported_once(self):
        findings = self._run([{"value": "other"}])
        assert len(findings) == 1
        assert findings[0]["domain"] == "Order"

    def test_same_list_is_fine(self):
        assert self._run(VALUES) == []

    def test_distinct_uris_are_fine(self):
        assert self._run([{"value": "x"}], uri="http://other.org/status") == []
