"""Tests for OWL ontology parser."""

import pytest
from back.core.w3c.owl.OntologyParser import OntologyParser


SAMPLE_TURTLE = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <http://test.org/ontology#> .
@prefix ontobricks: <http://ontobricks.com/schema#> .

<http://test.org/ontology> a owl:Ontology ;
    rdfs:label "TestOntology" ;
    rdfs:comment "A test ontology" .

:Customer a owl:Class ;
    rdfs:label "Customer" ;
    rdfs:comment "A customer entity" ;
    ontobricks:icon "👤" .

:Order a owl:Class ;
    rdfs:label "Order" ;
    rdfs:comment "A sales order" .

:VIPCustomer a owl:Class ;
    rdfs:label "VIP Customer" ;
    rdfs:subClassOf :Customer .

:hasOrder a owl:ObjectProperty ;
    rdfs:label "has Order" ;
    rdfs:domain :Customer ;
    rdfs:range :Order .

:firstName a owl:DatatypeProperty ;
    rdfs:label "firstName" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:lastName a owl:DatatypeProperty ;
    rdfs:label "lastName" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:hasOrder a owl:FunctionalProperty .
"""

TURTLE_WITH_CONSTRAINTS = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <http://test.org/ontology#> .

<http://test.org/ontology> a owl:Ontology .

:Customer a owl:Class .
:Order a owl:Class .

:hasOrder a owl:ObjectProperty, owl:FunctionalProperty ;
    rdfs:domain :Customer ;
    rdfs:range :Order .

:Customer rdfs:subClassOf [
    a owl:Restriction ;
    owl:onProperty :hasOrder ;
    owl:minCardinality "1"^^xsd:nonNegativeInteger
] .
"""

TURTLE_WITH_IF_THEN = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://test.org/ontology#> .
@prefix ontobricks: <http://ontobricks.com/schema#> .

<http://test.org/ontology> a owl:Ontology .
:Customer a owl:Class .

:_ifThenRule_CheckAge a ontobricks:IfThenRule ;
    rdfs:label "CheckAge" ;
    rdfs:comment "Age must be positive" ;
    ontobricks:antecedent "Customer(?c) ^ age(?c, ?a) ^ lessThan(?a, 0)" ;
    ontobricks:consequent "InvalidAge(?c)" .
"""

TURTLE_WITH_AXIOMS = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://test.org/ontology#> .

<http://test.org/ontology> a owl:Ontology .

:Customer a owl:Class .
:Client a owl:Class .
:Individual a owl:Class .
:Company a owl:Class .

:Customer owl:equivalentClass :Client .
:Individual owl:disjointWith :Company .
"""

TURTLE_RESTRICTION_DATAPROPS = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <http://test.org/ontology#> .

<http://test.org/ontology> a owl:Ontology .

:RadioCell a owl:Class ;
    rdfs:label "Radio Cell" ;
    rdfs:subClassOf [
        a owl:Restriction ;
        owl:onProperty :cellId ;
        owl:someValuesFrom xsd:string
    ], [
        a owl:Restriction ;
        owl:onProperty :cellName ;
        owl:someValuesFrom xsd:string
    ] .

:cellId a owl:DatatypeProperty ;
    rdfs:label "cellId" ;
    rdfs:range xsd:string .

:cellName a owl:DatatypeProperty ;
    rdfs:label "cellName" ;
    rdfs:range xsd:string .
"""


class TestOntologyParserInit:
    def test_parse_turtle(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        assert parser.graph is not None

    def test_parse_empty_returns_no_classes(self):
        parser = OntologyParser("")
        assert parser.get_classes() == []

    def test_parse_invalid_raises(self):
        with pytest.raises((ValueError, Exception)):
            OntologyParser("this is not valid owl content at all xyz")


class TestToCamelCase:
    def test_spaces_pascal(self):
        assert OntologyParser._to_camel_case("Contract ID") == "ContractId"

    def test_spaces_camel(self):
        assert OntologyParser._to_camel_case("street address") == "streetAddress"

    def test_underscore(self):
        assert OntologyParser._to_camel_case("first_name") == "firstName"

    def test_single_word_unchanged(self):
        assert OntologyParser._to_camel_case("Customer") == "Customer"

    def test_empty_string(self):
        assert OntologyParser._to_camel_case("") == ""

    def test_hyphen(self):
        assert OntologyParser._to_camel_case("order-date") == "orderDate"


class TestGetClasses:
    def test_extracts_classes(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = parser.get_classes()
        names = [c["name"] for c in classes]
        assert "Customer" in names
        assert "Order" in names
        assert "VIPCustomer" in names

    def test_class_fields(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = {c["name"]: c for c in parser.get_classes()}
        cust = classes["Customer"]
        assert cust["label"] == "Customer"
        assert cust["comment"] == "A customer entity"
        assert cust["emoji"] == "👤"

    def test_parent_class(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = {c["name"]: c for c in parser.get_classes()}
        assert classes["VIPCustomer"]["parent"] == "Customer"
        assert classes["Customer"]["parent"] == ""

    def test_external_subclass_keeps_full_uri(self):
        ttl = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://example.org/onto#> .
:Customer a owl:Class ;
    rdfs:subClassOf <http://example.org/other-onto#Party> .
"""
        classes = {c["name"]: c for c in OntologyParser(ttl).get_classes()}
        assert classes["Customer"]["parent"] == "Party"
        assert (
            classes["Customer"]["parent_uri"]
            == "http://example.org/other-onto#Party"
        )

    def test_class_without_parent_has_empty_parent_uri(self):
        classes = {c["name"]: c for c in OntologyParser(SAMPLE_TURTLE).get_classes()}
        assert classes["Customer"]["parent_uri"] == ""

    def test_data_properties_assigned(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = {c["name"]: c for c in parser.get_classes()}
        dp_names = [dp["name"] for dp in classes["Customer"]["dataProperties"]]
        assert "firstName" in dp_names
        assert "lastName" in dp_names

    def test_data_properties_from_restrictions_without_domain(self):
        parser = OntologyParser(TURTLE_RESTRICTION_DATAPROPS)
        classes = {c["name"]: c for c in parser.get_classes()}
        dp_names = [dp["name"] for dp in classes["RadioCell"]["dataProperties"]]
        assert "cellId" in dp_names
        assert "cellName" in dp_names

    def test_sorted_by_name(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = parser.get_classes()
        names = [c["name"] for c in classes]
        assert names == sorted(names)

    def test_alternate_labels_parsed_from_skos_altlabel(self):
        """``alternate_labels`` (synonyms) are first-class ontology data,
        serialized as ``skos:altLabel`` (task 4 review finding #4) — the
        parser must read them back."""
        turtle = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix : <http://test.org/ontology#> .

:Carrier a owl:Class ;
    rdfs:label "Carrier" ;
    skos:altLabel "Shipper", "Hauler" .
"""
        parser = OntologyParser(turtle)
        classes = {c["name"]: c for c in parser.get_classes()}
        assert set(classes["Carrier"]["alternate_labels"]) == {"Shipper", "Hauler"}

    def test_no_altlabel_yields_empty_list(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        classes = {c["name"]: c for c in parser.get_classes()}
        assert classes["Customer"]["alternate_labels"] == []


class TestGetProperties:
    def test_extracts_properties(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        props = parser.get_properties()
        names = [p["name"] for p in props]
        assert "hasOrder" in names
        assert "firstName" in names

    def test_property_type(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        props = {p["name"]: p for p in parser.get_properties()}
        assert props["hasOrder"]["type"] == "ObjectProperty"
        assert props["firstName"]["type"] == "DatatypeProperty"

    def test_domain_range(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        props = {p["name"]: p for p in parser.get_properties()}
        assert props["hasOrder"]["domain"] == "Customer"
        assert props["hasOrder"]["range"] == "Order"

    def test_external_domain_and_range_keep_full_uris(self):
        ttl = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://example.org/onto#> .
:hasParty a owl:ObjectProperty ;
    rdfs:domain <http://example.org/domain-onto#Account> ;
    rdfs:range <http://example.org/other-onto#Party> .
"""
        props = {p["name"]: p for p in OntologyParser(ttl).get_properties()}
        assert props["hasParty"]["domain"] == "Account"
        assert props["hasParty"]["domain_uri"] == (
            "http://example.org/domain-onto#Account"
        )
        assert props["hasParty"]["range"] == "Party"
        assert props["hasParty"]["range_uri"] == "http://example.org/other-onto#Party"


class TestGetOntologyInfo:
    def test_basic_info(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        info = parser.get_ontology_info()
        assert info["uri"] == "http://test.org/ontology"
        assert info["label"] == "TestOntology"
        assert info["comment"] == "A test ontology"

    def test_consumed_literals_keep_language_tags(self):
        ttl = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://example.org/onto#> .
<http://example.org/onto> a owl:Ontology ;
    rdfs:label "Test Ontology"@en ;
    rdfs:comment "Ontologie de test"@fr .
:Customer a owl:Class ;
    rdfs:label "Customer"@en ;
    rdfs:comment "Client"@fr .
:hasCustomer a owl:ObjectProperty ;
    rdfs:label "has customer"@en ;
    rdfs:comment "Relie un client"@fr .
"""
        parser = OntologyParser(ttl)
        info = parser.get_ontology_info()
        assert info["label"] == "Test Ontology"
        assert info["label_lang"] == "en"
        assert info["comment_lang"] == "fr"

        ontology_class = parser.get_classes()[0]
        assert ontology_class["label_lang"] == "en"
        assert ontology_class["comment_lang"] == "fr"

        ontology_property = parser.get_properties()[0]
        assert ontology_property["label_lang"] == "en"
        assert ontology_property["comment_lang"] == "fr"

    def test_namespace_has_separator(self):
        parser = OntologyParser(SAMPLE_TURTLE)
        info = parser.get_ontology_info()
        assert info["namespace"].endswith("#") or info["namespace"].endswith("/")

    def test_missing_ontology_declaration_falls_back_to_default_uri(self):
        """A file with no owl:Ontology header must not yield a "Unknown" uri.

        Regression: the "Unknown" sentinel used to leak into the domain's
        stored base_uri and show up on the Registry Browse page.
        """
        from shared.config.constants import DEFAULT_BASE_URI

        classes_only = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://test.org/ontology#> .

:Customer a owl:Class ; rdfs:label "Customer" .
"""
        info = OntologyParser(classes_only).get_ontology_info()
        assert info["uri"] != "Unknown"
        assert info["uri"] == DEFAULT_BASE_URI
        assert info["namespace"] == DEFAULT_BASE_URI


class TestGetConstraints:
    def test_functional_property(self):
        parser = OntologyParser(TURTLE_WITH_CONSTRAINTS)
        constraints = parser.get_constraints()
        functional = [c for c in constraints if c["type"] == "functional"]
        assert len(functional) == 1
        assert functional[0]["property"] == "hasOrder"

    def test_min_cardinality(self):
        parser = OntologyParser(TURTLE_WITH_CONSTRAINTS)
        constraints = parser.get_constraints()
        min_card = [c for c in constraints if c["type"] == "minCardinality"]
        assert len(min_card) == 1
        assert min_card[0]["className"] == "Customer"
        assert min_card[0]["cardinalityValue"] == 1


class TestGetIfThenRules:
    def test_extract_if_then_rule(self):
        parser = OntologyParser(TURTLE_WITH_IF_THEN)
        rules = parser.get_if_then_rules()
        assert len(rules) == 1
        assert rules[0]["name"] == "CheckAge"
        assert "age" in rules[0]["antecedent"]
        assert "InvalidAge" in rules[0]["consequent"]


def test_old_owl_with_if_then_annotations_still_yields_rules():
    """Regression guard: the generator no longer writes Simple rules into the OWL,
    but OWL files exported before that change must still bring their rules on import."""
    rules = OntologyParser(TURTLE_WITH_IF_THEN).get_if_then_rules()
    assert "CheckAge" in [r["name"] for r in rules]


class TestGetAxioms:
    def test_equivalent_class(self):
        parser = OntologyParser(TURTLE_WITH_AXIOMS)
        axioms = parser.get_axioms()
        equiv = [a for a in axioms if a["type"] == "equivalentClass"]
        assert len(equiv) == 1
        assert equiv[0]["subject"] == "Customer"
        assert "Client" in equiv[0]["objects"]

    def test_disjoint_with(self):
        parser = OntologyParser(TURTLE_WITH_AXIOMS)
        axioms = parser.get_axioms()
        disj = [a for a in axioms if a["type"] == "disjointWith"]
        assert len(disj) == 1
        assert disj[0]["subject"] == "Individual"
        assert "Company" in disj[0]["objects"]

    def test_get_axioms_and_expressions_split(self):
        parser = OntologyParser(TURTLE_WITH_AXIOMS)
        result = parser.get_axioms_and_expressions()
        assert isinstance(result, dict)
        assert "axioms" in result
        assert "expressions" in result
        assert len(result["axioms"]) == 2
        assert len(result["expressions"]) == 0

    def test_datatype_one_of_not_parsed_as_class_expression(self):
        ttl = """@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix : <http://test.org/ontology#> .

<http://test.org/ontology> a owl:Ontology .
:Order a owl:Class .
:status a owl:DatatypeProperty ;
    rdfs:domain :Order ;
    rdfs:range [ a rdfs:Datatype ; owl:oneOf ( "open" "closed" ) ] .
"""
        result = OntologyParser(ttl).get_axioms_and_expressions()
        assert result["axioms"] == []
        assert result["expressions"] == []

