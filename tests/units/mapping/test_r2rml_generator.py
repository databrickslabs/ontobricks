"""Tests for R2RML mapping generator."""

import pytest
from back.core.w3c.r2rml.R2RMLGenerator import R2RMLGenerator

generate_r2rml_from_config = R2RMLGenerator.generate_r2rml_from_config


class TestR2RMLGenerator:
    def test_init_normalizes_base_uri(self):
        gen = R2RMLGenerator("http://test.org/ontology#")
        assert gen.base_uri == "http://test.org/ontology/"

    def test_init_default_base_uri(self):
        gen = R2RMLGenerator()
        assert gen.base_uri == "https://databricks-ontology.com/"

    def test_init_sanitizes_spaces_in_base_uri(self):
        gen = R2RMLGenerator("https://databricks-ontology.com/WRFM - Shell#")
        assert " " not in gen.base_uri
        assert "%20" in gen.base_uri
        assert gen.base_uri.endswith("/")


class TestEntityMapping:
    def test_generates_triples_map(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "customer_id",
                    "label_column": "name",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "TriplesMap" in r2rml
        assert "Customer" in r2rml
        assert "customer_id" in r2rml

    def test_sql_query_in_logical_table(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM catalog.schema.customers",
                    "id_column": "cid",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "SELECT * FROM catalog.schema.customers" in r2rml

    def test_label_column_mapping(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "id",
                    "label_column": "full_name",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "full_name" in r2rml
        assert "label" in r2rml

    def test_attribute_mappings(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "id",
                    "attribute_mappings": {
                        "firstName": "first_name",
                        "lastName": "last_name",
                    },
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "first_name" in r2rml
        assert "last_name" in r2rml

    def test_excluded_entity_skipped(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "id",
                    "excluded": True,
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "Customer" not in r2rml or "TriplesMap" not in r2rml

    def test_missing_id_column_skipped(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "TriplesMap_Customer" not in r2rml


class TestRelationshipMapping:
    def test_missing_relationship_id_columns_skipped(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [],
            "relationships": [
                {
                    "property": "http://test.org/ontology#hasOrder",
                    "property_label": "hasOrder",
                    "sql_query": "SELECT customer_id, order_id FROM orders",
                    "source_id_column": None,
                    "target_id_column": None,
                }
            ],
        }

        r2rml = gen.generate_mapping(mapping_config)

        assert "TriplesMap_Rel_hasOrder_0" not in r2rml
        assert "{None}" not in r2rml

    def test_relationship_triples_map(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Customer",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "customer_id",
                    "attribute_mappings": {},
                },
                {
                    "ontology_class": "http://test.org/ontology#Order",
                    "ontology_class_label": "Order",
                    "sql_query": "SELECT * FROM orders",
                    "id_column": "order_id",
                    "attribute_mappings": {},
                },
            ],
            "relationships": [
                {
                    "property": "http://test.org/ontology#hasOrder",
                    "property_label": "hasOrder",
                    "sql_query": "SELECT customer_id, order_id FROM orders",
                    "source_class": "http://test.org/ontology#Customer",
                    "source_class_label": "Customer",
                    "target_class": "http://test.org/ontology#Order",
                    "target_class_label": "Order",
                    "source_id_column": "customer_id",
                    "target_id_column": "order_id",
                    "direction": "forward",
                }
            ],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "hasOrder" in r2rml
        assert "Rel_" in r2rml

    def test_relationship_uris_match_entity_uris_when_label_differs(self):
        """Regression for issue #48.

        When a class label differs from the local name of its class URI, the
        entity subject URI (built from the URI local name) and the relationship
        subject/object URIs (previously built from the label) must still share
        the same namespace, otherwise BFS expansion finds no edges.
        """
        base = "http://test.org/ontology/"
        gen = R2RMLGenerator(base)
        mapping_config = {
            "entities": [
                {
                    # local name "Cust" != label "Customer"
                    "ontology_class": "http://test.org/ontology#Cust",
                    "ontology_class_label": "Customer",
                    "sql_query": "SELECT * FROM customers",
                    "id_column": "customer_id",
                    "attribute_mappings": {},
                },
                {
                    # local name "Ord" != label "Order"
                    "ontology_class": "http://test.org/ontology#Ord",
                    "ontology_class_label": "Order",
                    "sql_query": "SELECT * FROM orders",
                    "id_column": "order_id",
                    "attribute_mappings": {},
                },
            ],
            "relationships": [
                {
                    "property": "http://test.org/ontology#hasOrder",
                    "property_label": "hasOrder",
                    "sql_query": "SELECT customer_id, order_id FROM orders",
                    "source_class": "http://test.org/ontology#Cust",
                    "source_class_label": "Customer",
                    "target_class": "http://test.org/ontology#Ord",
                    "target_class_label": "Order",
                    "source_id_column": "customer_id",
                    "target_id_column": "order_id",
                    "direction": "forward",
                }
            ],
        }
        r2rml = gen.generate_mapping(mapping_config)

        # Entity subject URIs use the URI local name, not the label.
        assert f"{base}Cust/" in r2rml
        assert f"{base}Ord/" in r2rml
        # Relationship subject/object URIs must use the SAME namespace.
        assert f"{base}Cust/{{customer_id}}" in r2rml
        assert f"{base}Ord/{{order_id}}" in r2rml
        # And must NOT fall back to the label namespace (the bug).
        assert f"{base}Customer/" not in r2rml
        assert f"{base}Order/" not in r2rml


class TestConvenienceFunction:
    def test_generate_r2rml_from_config(self):
        mapping = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology#Foo",
                    "ontology_class_label": "Foo",
                    "sql_query": "SELECT * FROM foo",
                    "id_column": "id",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        ontology = {"base_uri": "http://test.org/ontology/"}
        r2rml = generate_r2rml_from_config(mapping, ontology)
        assert "TriplesMap" in r2rml

    def test_default_base_uri_when_example_org(self):
        mapping = {"entities": [], "relationships": []}
        ontology = {"base_uri": "http://example.org/"}
        r2rml = generate_r2rml_from_config(mapping, ontology)
        assert r2rml is not None


class TestQuoteColumn:
    """Unit tests for _quote_column helper."""

    def setup_method(self):
        self.gen = R2RMLGenerator("http://test.org/ontology/")

    def test_plain_identifier_unchanged(self):
        assert self.gen._quote_column("customer_id") == "customer_id"

    def test_already_quoted_unchanged(self):
        assert self.gen._quote_column('"customer id"') == '"customer id"'

    def test_space_gets_quoted(self):
        assert self.gen._quote_column("customer id") == '"customer id"'

    def test_hyphen_gets_quoted(self):
        assert self.gen._quote_column("my-col") == '"my-col"'

    def test_dot_gets_quoted(self):
        assert self.gen._quote_column("first.name") == '"first.name"'

    def test_empty_string_unchanged(self):
        assert self.gen._quote_column("") == ""

    def test_column_with_space_in_entity_template(self):
        """rr:template should contain double-quoted column when name has a space.

        rdflib serialises the inner double-quotes as \\\" in the Turtle literal,
        so we check for the escaped representation in the raw Turtle string.
        """
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [{
                "ontology_class": "http://test.org/ontology/Customer",
                "ontology_class_label": "Customer",
                "sql_query": 'SELECT `customer id` AS "customer id", name AS Label FROM t',
                "id_column": "customer id",
                "label_column": "Label",
                "attribute_mappings": {}
            }],
            "relationships": []
        }
        r2rml = gen.generate_mapping(mapping_config)
        # rdflib escapes inner " as \" in the Turtle literal — check both forms
        assert '\\"customer id\\"' in r2rml or '"customer id"' in r2rml

    def test_column_with_space_in_attribute_mapping(self):
        """rr:column value is the column name; Turtle quotes are syntax only."""
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_config = {
            "entities": [{
                "ontology_class": "http://test.org/ontology/Customer",
                "ontology_class_label": "Customer",
                "sql_query": 'SELECT id AS ID, name AS Label, `full name` FROM t',
                "id_column": "ID",
                "label_column": "Label",
                "attribute_mappings": {"fullName": "full name"}
            }],
            "relationships": []
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert 'rr:column "full name"' in r2rml
        assert '\\"full name\\"' not in r2rml


class TestIssue144OntopCompatibleQuotes:
    """Exported R2RML must not embed SQL quotes inside rr:column / plain templates.

    Ontop (and other R2RML engines) treat the RDF string value as the column
    name. Turtle ``rr:column "\\"Label\\""`` is the string ``"Label"``, which
    does not match the result-set column ``Label`` (github.com/databrickslabs/ontobricks/issues/144).
    """

    def _mapping(self):
        return {
            "entities": [
                {
                    "ontology_class": "http://purl.obolibrary.org/obo/BFO_0000145",
                    "ontology_class_label": "continuant fiat boundary",
                    "sql_query": "SELECT ID, Label FROM t",
                    "id_column": "ID",
                    "label_column": "Label",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }

    def test_rr_column_is_bare_column_name(self):
        gen = R2RMLGenerator("https://www.commoncoreontologies.org/CommonCoreOntologiesMerged/")
        r2rml = gen.generate_mapping(self._mapping())
        assert 'rr:column "Label"' in r2rml
        assert '\\"Label\\"' not in r2rml

    def test_template_plain_identifier_is_unquoted(self):
        gen = R2RMLGenerator("https://www.commoncoreontologies.org/CommonCoreOntologiesMerged/")
        r2rml = gen.generate_mapping(self._mapping())
        assert "{ID}" in r2rml
        assert '{\\"ID\\"}' not in r2rml


class TestDeterministicSerialization:
    """R2RML output must be byte-for-byte identical across repeated calls."""

    _MAPPING = {
        "entities": [
            {
                "ontology_class": "http://test.org/ontology/Customer",
                "ontology_class_label": "Customer",
                "sql_query": "SELECT id, name, email FROM customers",
                "id_column": "id",
                "label_column": "name",
                "attribute_mappings": {"email": "email", "age": "age"},
            },
            {
                "ontology_class": "http://test.org/ontology/Contract",
                "ontology_class_label": "Contract",
                "sql_query": "SELECT id, title FROM contracts",
                "id_column": "id",
                "attribute_mappings": {"title": "title"},
            },
        ],
        "relationships": [
            {
                "property": "http://test.org/ontology/hasContract",
                "property_label": "hasContract",
                "source_class": "http://test.org/ontology/Customer",
                "source_class_label": "Customer",
                "target_class": "http://test.org/ontology/Contract",
                "target_class_label": "Contract",
                "source_id_column": "customer_id",
                "target_id_column": "contract_id",
                "sql_query": "SELECT customer_id, contract_id FROM customer_contracts",
            }
        ],
    }

    def test_repeated_calls_produce_identical_output(self):
        gen = R2RMLGenerator("http://test.org/ontology/")
        first = gen.generate_mapping(self._MAPPING)
        second = gen.generate_mapping(self._MAPPING)
        assert first == second

    def test_attribute_order_is_stable(self):
        """Attributes in reverse-alphabetical input order must still sort consistently."""
        gen = R2RMLGenerator("http://test.org/ontology/")
        mapping_z_first = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology/Item",
                    "ontology_class_label": "Item",
                    "sql_query": "SELECT * FROM items",
                    "id_column": "id",
                    "attribute_mappings": {"zzz": "col_z", "aaa": "col_a"},
                }
            ],
            "relationships": [],
        }
        mapping_a_first = {
            "entities": [
                {
                    "ontology_class": "http://test.org/ontology/Item",
                    "ontology_class_label": "Item",
                    "sql_query": "SELECT * FROM items",
                    "id_column": "id",
                    "attribute_mappings": {"aaa": "col_a", "zzz": "col_z"},
                }
            ],
            "relationships": [],
        }
        assert gen.generate_mapping(mapping_z_first) == gen.generate_mapping(mapping_a_first)


class TestSpacedOntologyUris:
    def test_generate_with_spaces_in_class_uri(self):
        """Stale class IRIs with spaces must still serialize as Turtle."""
        gen = R2RMLGenerator("https://databricks-ontology.com/WRFM#")
        mapping_config = {
            "entities": [
                {
                    "ontology_class": "https://databricks-ontology.com/WRFM - Shell#Sensor",
                    "ontology_class_label": "Sensor",
                    "sql_query": "SELECT * FROM sensors",
                    "id_column": "id",
                    "attribute_mappings": {},
                }
            ],
            "relationships": [],
        }
        r2rml = gen.generate_mapping(mapping_config)
        assert "TriplesMap" in r2rml
        assert "Sensor" in r2rml
        assert " " not in r2rml or "rr:sqlQuery" in r2rml  # spaces only ok in literals
        # Class IRI must be percent-encoded, not raw spaces
        assert "WRFM%20-%20Shell" in r2rml or "WRFM%20-%20Shell#Sensor" in r2rml


from rdflib import Graph as _Graph, Namespace as _Namespace

_RR = _Namespace("http://www.w3.org/ns/r2rml#")
_B = "http://test.org/onto#"
_NB = "http://test.org/onto/"


def _issue_228_ontology(scope):
    return {
        "identity_scope": scope,
        "classes": [
            {"name": "Contratto", "uri": _B + "Contratto"},
            {
                "name": "ContrattoDiFornitura",
                "uri": _B + "ContrattoDiFornitura",
                "parent": "Contratto",
            },
            {"name": "Parte", "uri": _B + "Parte"},
            {"name": "Azienda", "uri": _B + "Azienda", "parent": "Parte"},
            {"name": "Sede", "uri": _B + "Sede"},
        ],
        "properties": [
            {
                "name": "sottoscrittoDa",
                "uri": _B + "sottoscrittoDa",
                "type": "ObjectProperty",
                "domain": "Contratto",
                "range": "Parte",
            },
            {
                "name": "haSede",
                "uri": _B + "haSede",
                "type": "ObjectProperty",
                "domain": "Azienda",
                "range": "Sede",
            },
        ],
    }


def _issue_228_mapping():
    def entity(name):
        return {
            "ontology_class": _B + name,
            "ontology_class_label": name,
            "sql_query": f"SELECT id FROM v_{name.lower()}",
            "id_column": "id",
            "attribute_mappings": {},
        }

    def rel(prop, src, tgt, src_col, tgt_col):
        return {
            "property": _B + prop,
            "property_label": prop,
            "sql_query": f"SELECT {src_col}, {tgt_col} FROM v_{prop.lower()}",
            "source_class": _B + src,
            "source_class_label": src,
            "target_class": _B + tgt,
            "target_class_label": tgt,
            "source_id_column": src_col,
            "target_id_column": tgt_col,
            "direction": "forward",
        }

    names = ["Contratto", "ContrattoDiFornitura", "Parte", "Azienda", "Sede"]
    return {
        "entities": [entity(n) for n in names],
        "relationships": [
            rel("sottoscrittoDa", "Contratto", "Parte", "contract_id", "party_id"),
            rel("haSede", "Azienda", "Sede", "company_id", "site_id"),
        ],
    }


def _generate(scope):
    ttl = R2RMLGenerator(_NB).generate_mapping(
        _issue_228_mapping(), _issue_228_ontology(scope)
    )
    graph = _Graph().parse(data=ttl, format="turtle")
    templates = {str(o) for o in graph.objects(None, _RR.template)}
    classes = {str(o) for o in graph.objects(None, _RR["class"])}
    return templates, classes


class TestHierarchyIriScope:
    def test_class_scope_keeps_one_namespace_per_class(self):
        templates, _ = _generate("class")
        assert _NB + "ContrattoDiFornitura/{id}" in templates
        assert _NB + "Azienda/{id}" in templates
        assert _NB + "Azienda/{company_id}" in templates

    def test_hierarchy_scope_mints_subclass_entities_under_their_root(self):
        templates, _ = _generate("hierarchy")
        assert _NB + "Contratto/{id}" in templates
        assert _NB + "Parte/{id}" in templates
        assert not any("/ContrattoDiFornitura/" in t or "/Azienda/" in t for t in templates)

    def test_hierarchy_scope_joins_relations_on_the_root_node(self):
        templates, _ = _generate("hierarchy")
        assert _NB + "Contratto/{contract_id}" in templates
        assert _NB + "Parte/{party_id}" in templates
        assert _NB + "Parte/{company_id}" in templates
        assert _NB + "Sede/{site_id}" in templates

    def test_hierarchy_scope_keeps_every_class_type(self):
        _, classes = _generate("hierarchy")
        assert {
            _B + "Azienda",
            _B + "Parte",
            _B + "ContrattoDiFornitura",
            _B + "Contratto",
        } <= classes

    def test_missing_scope_behaves_like_class_scope(self):
        ontology = _issue_228_ontology("class")
        ontology.pop("identity_scope")
        ttl = R2RMLGenerator(_NB).generate_mapping(_issue_228_mapping(), ontology)
        assert _NB + "Azienda/{id}" in ttl


class TestReferenceClass:
    """A class linked to another context: no local entity TriplesMap, source IRIs on endpoints."""

    ONTOLOGY = {
        "base_uri": "http://test.org/ontology#",
        "classes": [
            {"name": "Client", "uri": "http://test.org/ontology#Client", "reference": True,
             "importedFrom": {"domain": "Sales", "version": "3",
                              "uri": "http://src.org/onto#Client",
                              "instance_base": "http://src.org/onto/", "segment": "Client"}},
            {"name": "Order", "uri": "http://test.org/ontology#Order"},
        ],
        "properties": [
            {"name": "placedBy", "uri": "http://test.org/ontology#placedBy",
             "domain": "Order", "range": "Client"},
        ],
    }

    def _config(self, client_entity=True):
        entities = [{
            "ontology_class": "http://test.org/ontology#Order",
            "ontology_class_label": "Order",
            "sql_query": "SELECT * FROM orders",
            "id_column": "order_id",
            "attribute_mappings": {},
        }]
        if client_entity:
            entities.append({
                "ontology_class": "http://test.org/ontology#Client",
                "ontology_class_label": "Client",
                "sql_query": "SELECT * FROM clients",
                "id_column": "client_id",
                "attribute_mappings": {},
            })
        return {
            "entities": entities,
            "relationships": [{
                "property": "http://test.org/ontology#placedBy",
                "property_label": "placedBy",
                "source_table": "orders",
                "target_table": "clients",
                "source_column": "order_id",
                "target_column": "client_id",
                "sql_query": "SELECT order_id, client_id FROM orders",
                "source_class": "http://test.org/ontology#Order",
                "target_class": "http://test.org/ontology#Client",
                "direction": "forward",
            }],
        }

    def _generate(self, client_entity=True):
        return generate_r2rml_from_config(self._config(client_entity), self.ONTOLOGY)

    def test_no_entity_triples_map_for_reference_class(self):
        r2rml = self._generate()
        assert "TriplesMap_Client" not in r2rml
        assert "SELECT * FROM clients" not in r2rml

    def test_inactive_local_mapping_is_not_generated_either(self):
        assert "SELECT * FROM clients" not in self._generate(client_entity=True)

    def test_relationship_object_uses_source_context_iri(self):
        r2rml = self._generate()
        assert "http://src.org/onto/Client/{client_id}" in r2rml
        assert "http://test.org/ontology/Client/{client_id}" not in r2rml

    def test_own_context_classes_keep_local_base(self):
        r2rml = self._generate()
        assert "TriplesMap_Order" in r2rml
        assert "http://test.org/ontology/Order/{order_id}" in r2rml

    def test_relationship_mapping_is_kept(self):
        assert "Rel_placedBy_0" in self._generate()

    def test_unlinking_reactivates_the_local_entity_mapping(self):
        client = {k: v for k, v in self.ONTOLOGY["classes"][0].items() if k != "reference"}
        ontology = {**self.ONTOLOGY, "classes": [client, self.ONTOLOGY["classes"][1]]}
        r2rml = generate_r2rml_from_config(self._config(), ontology)
        assert "TriplesMap_Client" in r2rml
        assert "SELECT * FROM clients" in r2rml
        assert "http://test.org/ontology/Client/{client_id}" in r2rml
        assert "http://src.org/onto/Client/{client_id}" not in r2rml

    def test_snapshot_without_instance_base_falls_back_to_local_base(self):
        client = {**self.ONTOLOGY["classes"][0], "importedFrom": {"domain": "Sales"}}
        ontology = {**self.ONTOLOGY, "classes": [client, self.ONTOLOGY["classes"][1]]}
        r2rml = generate_r2rml_from_config(self._config(), ontology)
        assert "http://test.org/ontology/Client/{client_id}" in r2rml
        assert "TriplesMap_Client" not in r2rml
