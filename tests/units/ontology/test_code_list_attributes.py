"""Code lists (#364): attributes that read their allowed values from a shared list."""

import pytest
from rdflib import Graph, URIRef
from rdflib.compare import isomorphic

from back.core.errors import ValidationError
from back.core.w3c.skos import SkosCodeListParser
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.CodeList import CodeList
from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.Enumeration import Enumeration
from back.objects.ontology.Owl import Owl

BASE = "http://test.org/ontology#"
LIST_URI = BASE + "CodeList/Order_status"
OTHER_URI = BASE + "CodeList/Colours"


def _code_list(label="Order status", uri=LIST_URI, concepts=None):
    return CodeList.normalize(
        {
            "uri": uri,
            "label": label,
            "concepts": concepts
            if concepts is not None
            else [
                {"label": "Open", "notation": "O"},
                {"label": "Closed", "notation": "C"},
                {"label": "Unnotated"},
            ],
        },
        base_uri=BASE,
    )


def _ontology(code_lists=None, **extra):
    """Two classes share the list through their ``status`` attributes."""
    ref = {"codeListUri": LIST_URI, "codeListValueField": "notation"}
    return {
        "name": "Sales",
        "base_uri": BASE,
        "classes": [
            {
                "name": "Order",
                "uri": BASE + "Order",
                "dataProperties": [{"name": "status", "uri": BASE + "status", **ref}],
            },
            {
                "name": "Invoice",
                "uri": BASE + "Invoice",
                "dataProperties": [
                    {"name": "state", "uri": BASE + "state", **ref},
                ],
            },
        ],
        "properties": [],
        "code_lists": [_code_list()] if code_lists is None else code_lists,
        **extra,
    }


def _attr(ontology, cls, name):
    found = next(c for c in ontology["classes"] if c["name"] == cls)
    return next(a for a in found["dataProperties"] if a["name"] == name)


class TestResolution:
    def test_notation_is_the_default_value_field(self):
        attr = {"codeListUri": LIST_URI}
        assert Enumeration.allowed_values(attr, _ontology()) == ["O", "C"]

    def test_label_field_reads_the_labels_and_skips_nothing_unlabelled(self):
        attr = {"codeListUri": LIST_URI, "codeListValueField": "label"}
        assert Enumeration.allowed_values(attr, _ontology()) == [
            "Open",
            "Closed",
            "Unnotated",
        ]

    def test_unknown_list_is_unconstrained(self):
        attr = {"codeListUri": BASE + "CodeList/missing"}
        assert Enumeration.allowed_values(attr, _ontology()) == []

    def test_no_ontology_means_no_values(self):
        assert Enumeration.allowed_values({"codeListUri": LIST_URI}) == []

    def test_inline_values_still_resolve_without_an_ontology(self):
        attr = {"enumValues": [{"value": "a"}, {"value": "b"}]}
        assert Enumeration.allowed_values(attr) == ["a", "b"]


class TestSharedList:
    def test_two_attributes_get_one_check_each_with_the_same_values(self):
        shapes = Enumeration.derived_shapes(_ontology())
        assert len(shapes) == 2
        assert {tuple(s["parameters"]["sh:in"]) for s in shapes} == {("O", "C")}

    def test_editing_the_list_updates_both_checks(self):
        ontology = _ontology()
        ontology["code_lists"] = [
            _code_list(
                concepts=[
                    {"label": "Open", "notation": "O"},
                    {"label": "Closed", "notation": "C"},
                    {"label": "On hold", "notation": "H"},
                ]
            )
        ]
        shapes = Enumeration.derived_shapes(ontology)
        assert len(shapes) == 2
        assert all(s["parameters"]["sh:in"] == ["O", "C", "H"] for s in shapes)

    def test_a_list_can_back_attributes_in_another_list_too(self):
        ontology = _ontology()
        ontology["classes"][1]["dataProperties"][0]["codeListUri"] = OTHER_URI
        ontology["code_lists"].append(_code_list("Colours", OTHER_URI, [{"notation": "R"}]))
        values = {
            s["property_path"]: s["parameters"]["sh:in"]
            for s in Enumeration.derived_shapes(ontology)
        }
        assert values == {"status": ["O", "C"], "state": ["R"]}


class TestValidation:
    def test_an_attribute_cannot_mix_inline_values_and_a_code_list(self):
        ontology = _ontology()
        _attr(ontology, "Order", "status")["enumValues"] = [{"value": "x"}]
        with pytest.raises(ValidationError, match="not both"):
            Enumeration.validate_classes(ontology["classes"])

    def test_unknown_value_field_is_rejected(self):
        ontology = _ontology()
        _attr(ontology, "Order", "status")["codeListValueField"] = "uri"
        with pytest.raises(ValidationError, match="notation' or 'label"):
            Enumeration.validate_classes(ontology["classes"])

    def test_valid_reference_passes(self):
        Enumeration.validate_classes(_ontology()["classes"])


class TestUsage:
    def test_where_used_lists_the_owning_attributes(self):
        assert CodeList.where_used(_ontology(), LIST_URI) == [
            "Order.status",
            "Invoice.state",
        ]

    def test_where_used_skips_inherited_copies(self):
        ontology = _ontology()
        ontology["classes"].append(
            {
                "name": "Return",
                "uri": BASE + "Return",
                "dataProperties": [
                    {"name": "status", "inherited": True, "codeListUri": LIST_URI}
                ],
            }
        )
        assert CodeList.where_used(ontology, LIST_URI) == ["Order.status", "Invoice.state"]

    def test_where_used_is_empty_for_an_unused_list(self):
        assert CodeList.where_used(_ontology(), OTHER_URI) == []


class TestDesignChecks:
    def test_reference_to_a_missing_list_is_an_error(self):
        ontology = _ontology(code_lists=[])
        report = DesignChecks.run(
            ontology["classes"], [], [], code_lists=ontology["code_lists"]
        )
        dangling = [f for f in report["findings"] if f["rule"] == "DC-E07"]
        assert len(dangling) == 2
        assert all(LIST_URI in f["message"] for f in dangling)

    def test_defined_reference_is_clean(self):
        ontology = _ontology()
        report = DesignChecks.run(
            ontology["classes"], [], [], code_lists=ontology["code_lists"]
        )
        assert not [f for f in report["findings"] if f["rule"] == "DC-E07"]

    def test_conflict_is_judged_on_resolved_values(self):
        ontology = _ontology()
        # Same attribute IRI, inline list vs the code list: different values.
        ontology["classes"].append(
            {
                "name": "Return",
                "uri": BASE + "Return",
                "dataProperties": [
                    {
                        "name": "status",
                        "uri": BASE + "status",
                        "enumValues": [{"value": "X"}],
                    }
                ],
            }
        )
        report = DesignChecks.run(
            ontology["classes"], [], [], code_lists=ontology["code_lists"]
        )
        assert [f for f in report["findings"] if f["rule"] == "DC-W06"]


class TestClassModelPersistence:
    def test_property_build_keeps_the_reference(self):
        data = {
            "name": "status",
            "codeListUri": LIST_URI,
            "codeListValueField": "label",
        }
        built = ClassModel.build_property_from_data(data)
        assert built["codeListUri"] == LIST_URI
        assert built["codeListValueField"] == "label"
        assert "enumValues" not in built

    def test_reference_defaults_to_notation(self):
        built = ClassModel.build_property_from_data({"name": "s", "codeListUri": LIST_URI})
        assert built["codeListValueField"] == "notation"


class TestOwlRoundTrip:
    def _owl(self, ontology):
        return Owl.generate_owl(ontology)

    def test_attributes_keep_the_reference_after_import(self):
        ontology = _ontology()
        info, classes, _ = Owl.parse_owl(self._owl(ontology), extract_advanced=False)
        assert classes
        order = _attr({"classes": classes}, "Order", "status")
        assert order["codeListUri"] == LIST_URI
        assert order["codeListValueField"] == "notation"
        assert "enumValues" not in order

    def test_code_lists_come_back_from_the_same_file(self):
        ontology = _ontology()
        restored = Owl.parse_code_lists(self._owl(ontology))
        assert _canonical(restored) == _canonical(ontology["code_lists"])

    @staticmethod
    def _reimport(turtle):
        """Export → import → export: the document the next import would read."""
        info, classes, properties = Owl.parse_owl(turtle, extract_advanced=False)
        return Owl.generate_owl(
            {
                "name": "Sales",
                "base_uri": BASE,
                "classes": classes,
                "properties": properties,
                "code_lists": Owl.parse_code_lists(turtle),
            }
        )

    @staticmethod
    def _code_list_triples(turtle):
        graph = Graph().parse(data=turtle, format="turtle")
        return {
            t for t in graph if str(t[0]).startswith(BASE + "CodeList/")
        }

    def test_export_import_export_is_stable(self):
        first = self._owl(_ontology())
        second = self._reimport(first)
        third = self._reimport(second)
        # After one pass the document is a fixed point. The first re-export
        # adds ontobricks:direction to every plain attribute; that predates
        # code lists and is not covered here.
        assert isomorphic(
            Graph().parse(data=second, format="turtle"),
            Graph().parse(data=third, format="turtle"),
        )

    def test_code_list_triples_survive_the_first_reimport_unchanged(self):
        first = self._owl(_ontology())
        assert self._code_list_triples(first) == self._code_list_triples(
            self._reimport(first)
        )

    def test_skos_triples_do_not_leak_into_rdf_extras(self):
        info, _, _ = Owl.parse_owl(self._owl(_ontology()), extract_advanced=False)
        subjects = {t["s"] for t in info["rdf_extras"].get("triples", [])}
        assert LIST_URI not in subjects
        assert not any("CodeList" in s for s in subjects)

    def test_owl_range_stays_a_plain_datatype_for_code_list_attributes(self):
        turtle = self._owl(_ontology())
        graph = Graph().parse(data=turtle, format="turtle")
        prop = URIRef(BASE + "status")
        assert not list(graph.objects(prop, URIRef("http://www.w3.org/2002/07/owl#oneOf")))


def _canonical(lists):
    out = []
    for entry in lists:
        item = CodeList.normalize(entry)
        item["concepts"] = sorted(item["concepts"], key=lambda c: c["uri"])
        out.append(item)
    return out


class TestImportMerge:
    def test_merge_keeps_existing_lists_and_replaces_by_uri(self):
        existing = [_code_list(), _code_list("Colours", OTHER_URI, [{"notation": "R"}])]
        incoming = [_code_list("Order status (v2)")]
        merged = CodeList.merge(existing, incoming)
        assert {e["uri"] for e in merged} == {LIST_URI, OTHER_URI}
        assert CodeList.find(merged, LIST_URI)["label"] == "Order status (v2)"

    def test_merge_does_not_mutate_the_existing_list(self):
        existing = [_code_list()]
        CodeList.merge(existing, [_code_list("changed")])
        assert existing[0]["label"] == "Order status"

    def test_parsed_skos_merges_into_an_empty_context(self):
        turtle = (
            '@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n'
            '<http://x.org/s> a skos:ConceptScheme ; skos:prefLabel "S" .\n'
            '<http://x.org/s/a> a skos:Concept ; skos:inScheme <http://x.org/s> ; '
            'skos:notation "A" .\n'
        )
        parsed, _ = SkosCodeListParser.parse(turtle)
        assert CodeList.merge([], parsed)[0]["uri"] == "http://x.org/s"


class TestImportIntoSession:
    def test_owl_import_restores_lists_and_keeps_existing_ones(self, mock_session_mgr):
        from back.objects.ontology.Import import Import
        from back.objects.session.DomainSession import DomainSession

        source = DomainSession(mock_session_mgr)
        source.ontology.update(_ontology())
        source.save()
        turtle = Owl.generate_owl(source.ontology)

        target = DomainSession(type(mock_session_mgr)())
        target.ontology["code_lists"] = [_code_list("Colours", OTHER_URI, [{"notation": "R"}])]
        target.save()
        Import(target).ingest_owl(turtle)

        lists = {entry["uri"]: entry for entry in target.code_lists}
        assert set(lists) == {LIST_URI, OTHER_URI}
        order = next(c for c in target.ontology["classes"] if c["name"] == "Order")
        assert order["dataProperties"][0]["codeListUri"] == LIST_URI
