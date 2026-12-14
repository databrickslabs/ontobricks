"""Tests for back.objects.mapping.Mapping domain class."""

import pytest
from unittest.mock import MagicMock
from back.objects.mapping import Mapping, MappingDiagnostics


def _mock_domain(entities=None, relationships=None, ontology=None):
    domain = MagicMock()
    domain.assignment = {
        "entities": list(entities or []),
        "relationships": list(relationships or []),
    }
    # ``run_diagnostics`` reads ``domain.ontology`` directly; without an
    # explicit dict, MagicMock returns a MagicMock that breaks ``.get``
    # iteration in the diagnostics path.
    domain.ontology = dict(ontology) if ontology is not None else {}
    domain.get_entity_mappings.side_effect = lambda: domain.assignment["entities"]
    domain.get_relationship_mappings.side_effect = lambda: domain.assignment[
        "relationships"
    ]
    return domain


class TestBuildEntityMapping:
    def test_basic(self):
        data = {
            "ontology_class": "http://t/A",
            "ontology_class_label": "A",
            "sql_query": "SELECT *",
            "id_column": "id",
        }
        m = Mapping.build_entity_mapping(data)
        assert m["ontology_class"] == "http://t/A"
        assert m["id_column"] == "id"
        assert "excluded" not in m

    def test_rewrites_collapsed_uc_fqn(self):
        m = Mapping.build_entity_mapping(
            {
                "ontology_class": "http://t/A",
                "sql_query": (
                    "SELECT id AS ID FROM "
                    "`catalog_poc_dard.anonym_bcp_ddv_lyt_modeloloyalty."
                    "hd_activity_participant`"
                ),
            }
        )
        assert "`catalog_poc_dard`.`anonym_bcp_ddv_lyt_modeloloyalty`" in m["sql_query"]
        assert (
            "`catalog_poc_dard.anonym_bcp_ddv_lyt_modeloloyalty."
            "hd_activity_participant`"
        ) not in m["sql_query"]

    def test_excluded_flag(self):
        data = {"ontology_class": "A", "excluded": True}
        m = Mapping.build_entity_mapping(data)
        assert m["excluded"] is True


class TestBuildRelationshipMapping:
    def test_rewrites_collapsed_uc_fqn(self):
        m = Mapping.build_relationship_mapping(
            {
                "property": "http://t/p",
                "sql_query": "SELECT a AS source_id, b AS target_id FROM `cat.sch.edges`",
            }
        )
        assert "`cat`.`sch`.`edges`" in m["sql_query"]
        assert "`cat.sch.edges`" not in m["sql_query"]

    def test_basic(self):
        data = {
            "property": "http://t/p",
            "source_class": "A",
            "target_class": "B",
        }
        m = Mapping.build_relationship_mapping(data)
        assert m["property"] == "http://t/p"
        assert m["direction"] == "forward"


class TestAddOrUpdateEntity:
    def test_add_new(self):
        domain = _mock_domain()
        was_update, mapping = Mapping(domain).add_or_update_entity_mapping(
            {
                "ontology_class": "http://t/A",
                "id_column": "id",
            }
        )
        assert was_update is False
        assert len(domain.assignment["entities"]) == 1

    def test_update_existing(self):
        existing = [{"ontology_class": "http://t/A", "id_column": "old"}]
        domain = _mock_domain(entities=existing)
        was_update, mapping = Mapping(domain).add_or_update_entity_mapping(
            {
                "ontology_class": "http://t/A",
                "id_column": "new",
            }
        )
        assert was_update is True
        assert domain.assignment["entities"][0]["id_column"] == "new"


class TestDeleteEntity:
    def test_delete_existing(self):
        existing = [{"ontology_class": "http://t/A"}]
        domain = _mock_domain(entities=existing)
        deleted = Mapping(domain).delete_entity_mapping("http://t/A")
        assert deleted is True

    def test_delete_nonexistent(self):
        domain = _mock_domain()
        deleted = Mapping(domain).delete_entity_mapping("http://t/Nope")
        assert deleted is False


class TestAddOrUpdateRelationship:
    def test_add_new(self):
        domain = _mock_domain()
        was_update, mapping = Mapping(domain).add_or_update_relationship_mapping(
            {
                "property": "http://t/p",
            }
        )
        assert was_update is False
        assert len(domain.assignment["relationships"]) == 1

    def test_update_existing(self):
        existing = [{"property": "http://t/p", "sql_query": "old"}]
        domain = _mock_domain(relationships=existing)
        was_update, mapping = Mapping(domain).add_or_update_relationship_mapping(
            {
                "property": "http://t/p",
                "sql_query": "new",
            }
        )
        assert was_update is True


class TestDeleteRelationship:
    def test_delete_existing(self):
        existing = [{"property": "http://t/p"}]
        domain = _mock_domain(relationships=existing)
        deleted = Mapping(domain).delete_relationship_mapping("http://t/p")
        assert deleted is True

    def test_delete_nonexistent(self):
        domain = _mock_domain()
        deleted = Mapping(domain).delete_relationship_mapping("nope")
        assert deleted is False


class TestGetMappingStats:
    def test_stats(self):
        domain = _mock_domain(
            entities=[{}, {}],
            relationships=[{}],
        )
        stats = Mapping(domain).get_mapping_stats()
        assert stats["entities"] == 2
        assert stats["relationships"] == 1


class TestSaveMappingConfig:
    def test_save(self):
        domain = _mock_domain()
        config = {
            "entities": [{"ontology_class": "A"}],
            "relationships": [{"property": "p"}],
        }
        stats = Mapping(domain).save_mapping_config(config)
        assert stats["entities"] == 1

    def test_reset(self):
        domain = _mock_domain(entities=[{}])
        Mapping(domain).reset_mapping()
        assert domain.assignment["entities"] == []


class TestExtractFqnFromSql:
    def test_simple_from(self):
        triples = Mapping._extract_fqn_from_sql(
            "SELECT * FROM main.bronze.events e"
        )
        assert ("main", "bronze", "events") in triples

    def test_backticked(self):
        triples = Mapping._extract_fqn_from_sql(
            "SELECT id FROM `main`.`bronze`.`events-stream` WHERE 1=1"
        )
        assert ("main", "bronze", "events-stream") in triples

    def test_join(self):
        triples = Mapping._extract_fqn_from_sql(
            "SELECT a.id FROM cat1.sch1.t1 a "
            "JOIN cat2.sch2.t2 b ON a.id = b.id"
        )
        assert ("cat1", "sch1", "t1") in triples
        assert ("cat2", "sch2", "t2") in triples

    def test_two_part_skipped(self):
        # 2-part references depend on the warehouse default catalog;
        # we cannot probe permissions safely so they must be ignored.
        triples = Mapping._extract_fqn_from_sql("SELECT * FROM bronze.events")
        assert triples == []

    def test_empty(self):
        assert Mapping._extract_fqn_from_sql("") == []
        assert Mapping._extract_fqn_from_sql(None) == []


class TestSplitTableRef:
    def test_three_parts(self):
        assert Mapping._split_table_ref("main.bronze.events") == (
            "main",
            "bronze",
            "events",
        )

    def test_with_backticks(self):
        assert Mapping._split_table_ref("`main`.`bronze`.`events`") == (
            "main",
            "bronze",
            "events",
        )

    def test_short_returns_none(self):
        assert Mapping._split_table_ref("bronze.events") is None
        assert Mapping._split_table_ref("events") is None
        assert Mapping._split_table_ref("") is None
        assert Mapping._split_table_ref(None) is None


class TestCollectSourceTables:
    def test_explicit_triple_on_entity(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/Person",
                    "ontology_class_label": "Person",
                    "catalog": "main",
                    "schema": "bronze",
                    "table": "people",
                }
            ]
        )
        result = Mapping(domain)._collect_source_tables()
        assert ("main", "bronze", "people") in result
        assert "Entity: Person" in result[("main", "bronze", "people")]

    def test_excluded_entity_is_skipped(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class_label": "P",
                    "catalog": "main",
                    "schema": "bronze",
                    "table": "people",
                    "excluded": True,
                }
            ]
        )
        assert Mapping(domain)._collect_source_tables() == {}

    def test_relationship_source_target_tables(self):
        domain = _mock_domain(
            relationships=[
                {
                    "property_label": "assignedTo",
                    "source_table": "main.silver.assignments",
                    "target_table": "main.silver.projects",
                }
            ]
        )
        result = Mapping(domain)._collect_source_tables()
        assert ("main", "silver", "assignments") in result
        assert ("main", "silver", "projects") in result
        labels = result[("main", "silver", "assignments")]
        assert any("assignedTo" in l and "source" in l for l in labels)

    def test_sql_query_extracts_fqn(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class_label": "X",
                    "sql_query": "SELECT id FROM dev.bronze.events",
                }
            ],
            relationships=[
                {
                    "property_label": "rel",
                    "sql_query": "SELECT a, b FROM `dev`.`silver`.`joined`",
                }
            ],
        )
        result = Mapping(domain)._collect_source_tables()
        assert ("dev", "bronze", "events") in result
        assert ("dev", "silver", "joined") in result

    def test_referrers_deduplicated(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class_label": "X",
                    "catalog": "c",
                    "schema": "s",
                    "table": "t",
                    "sql_query": "SELECT * FROM c.s.t",
                }
            ]
        )
        result = Mapping(domain)._collect_source_tables()
        assert result[("c", "s", "t")] == ["Entity: X"]


_R2RML_SLASH = """
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix ont: <https://example.com/MyOntology/> .

<#CapacityMap> a rr:TriplesMap ;
    rr:logicalTable [ rr:tableName "main.bronze.capacity" ] ;
    rr:subjectMap [
        rr:template "https://example.com/MyOntology/Capacity/{id}" ;
        rr:class ont:Capacity
    ] ;
    rr:predicateObjectMap [
        rr:predicate ont:value ;
        rr:objectMap [ rr:column "value_col" ]
    ] ;
    rr:predicateObjectMap [
        rr:predicate ont:relatedTo ;
        rr:objectMap [ rr:template "https://example.com/MyOntology/Other/{oid}" ]
    ] .
"""


def _hash_ontology():
    base = "https://example.com/MyOntology#"
    return {
        "base_uri": base,
        "classes": [{"name": "Capacity", "uri": base + "Capacity"}],
        "properties": [{"name": "relatedTo", "uri": base + "relatedTo"}],
    }


class TestParseR2rmlUriNormalization:
    def test_entity_class_uri_rewritten_to_ontology_hash_uri(self):
        domain = _mock_domain(ontology=_hash_ontology())
        result = Mapping(domain).parse_r2rml(_R2RML_SLASH)
        entity = result["entities"][0]
        assert (
            entity["ontology_class"]
            == "https://example.com/MyOntology#Capacity"
        )

    def test_relationship_property_uri_rewritten_to_ontology_hash_uri(self):
        domain = _mock_domain(ontology=_hash_ontology())
        result = Mapping(domain).parse_r2rml(_R2RML_SLASH)
        rel = result["relationships"][0]
        assert rel["property"] == "https://example.com/MyOntology#relatedTo"

    def test_unmatched_uri_is_left_unchanged(self):
        # 'value' is not declared as a property in the ontology -> kept as-is.
        domain = _mock_domain(ontology=_hash_ontology())
        result = Mapping(domain).parse_r2rml(_R2RML_SLASH)
        # The entity's attribute predicate stays slash-keyed; the class still
        # resolves. Unmatched relationship/class URIs must survive untouched.
        rel = result["relationships"][0]
        assert rel["property"].endswith("relatedTo")

    def test_no_ontology_keeps_imported_uris(self):
        domain = _mock_domain(ontology={})
        result = Mapping(domain).parse_r2rml(_R2RML_SLASH)
        assert (
            result["entities"][0]["ontology_class"]
            == "https://example.com/MyOntology/Capacity"
        )


class TestClassifySqlError:
    def test_permission_denied(self):
        status, detail = Mapping._classify_sql_error(
            Exception("PERMISSION_DENIED: principal lacks SELECT on `main`.`x`.`y`")
        )
        assert status == "error"
        assert "Missing SELECT" in detail

    def test_table_not_found(self):
        status, detail = Mapping._classify_sql_error(
            Exception("[TABLE_OR_VIEW_NOT_FOUND] cannot resolve table")
        )
        assert status == "error"
        assert "Table not found" in detail

    def test_other_error(self):
        status, detail = Mapping._classify_sql_error(Exception("kaboom"))
        assert status == "error"
        assert "Probe failed" in detail


class TestRunPermissionChecks:
    def test_no_client_returns_warning(self):
        domain = _mock_domain(
            entities=[{"catalog": "c", "schema": "s", "table": "t"}]
        )
        section = Mapping(domain)._run_permission_checks(client=None)
        assert section["summary"]["warnings"] == 1
        assert section["checks"][0]["status"] == "warning"
        assert "warehouse" in section["checks"][0]["detail"].lower()

    def test_no_tables_returns_empty(self):
        domain = _mock_domain()
        section = Mapping(domain)._run_permission_checks(client=MagicMock())
        assert section["checks"] == []
        assert section["summary"]["total"] == 0

    def test_select_ok(self):
        client = MagicMock()
        client.execute_query.return_value = []
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class_label": "P",
                    "catalog": "main",
                    "schema": "bronze",
                    "table": "people",
                }
            ]
        )
        section = Mapping(domain)._run_permission_checks(client)
        assert section["summary"]["ok"] == 1
        assert section["checks"][0]["status"] == "ok"
        client.execute_query.assert_called_once()
        assert "LIMIT 0" in client.execute_query.call_args[0][0]
        assert "`main`.`bronze`.`people`" in client.execute_query.call_args[0][0]

    def test_permission_denied_classified_as_error(self):
        client = MagicMock()
        client.execute_query.side_effect = Exception(
            "PERMISSION_DENIED: SELECT on `c`.`s`.`t`"
        )
        domain = _mock_domain(
            entities=[{"catalog": "c", "schema": "s", "table": "t"}]
        )
        section = Mapping(domain)._run_permission_checks(client)
        assert section["summary"]["errors"] == 1
        assert "Missing SELECT" in section["checks"][0]["detail"]


class TestRunDiagnosticsPermissionsSection:
    def test_response_has_permissions_key(self):
        domain = _mock_domain()
        result = Mapping(domain).run_diagnostics()
        assert "permissions" in result
        # Without a client we expect the advisory warning row.
        assert result["permissions"][0]["status"] == "warning"

    def test_summary_rolls_up_permissions(self):
        client = MagicMock()
        client.execute_query.return_value = []
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "catalog": "c",
                    "schema": "s",
                    "table": "t",
                    "sql_query": "SELECT id FROM c.s.t",
                    "id_column": "id",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics(client=client)
        # 1 entity row + 1 permissions row.
        assert result["summary"]["total"] == 2
        assert result["summary"]["ok"] >= 1
        assert any(p["status"] == "ok" for p in result["permissions"])

    def test_permission_error_counts_in_summary(self):
        client = MagicMock()
        client.execute_query.side_effect = Exception(
            "PERMISSION_DENIED: missing SELECT"
        )
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "catalog": "c",
                    "schema": "s",
                    "table": "t",
                    "sql_query": "SELECT id FROM c.s.t",
                    "id_column": "id",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics(client=client)
        assert result["summary"]["errors"] >= 1
        assert any(p["status"] == "error" for p in result["permissions"])


class TestProbeQueryRows:
    def test_count_positive_is_ok(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 42}]
        check, count = MappingDiagnostics._probe_query_rows("SELECT * FROM t", client)
        assert count == 42
        assert check["status"] == "ok"
        assert "42" in check["detail"]
        # Probe wraps the query in a COUNT(*) sub-select.
        assert "COUNT(*)" in client.execute_query.call_args[0][0]

    def test_zero_rows_is_warning(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 0}]
        check, count = MappingDiagnostics._probe_query_rows("SELECT * FROM t", client)
        assert count == 0
        assert check["status"] == "warning"

    def test_tuple_row_shape_supported(self):
        client = MagicMock()
        client.execute_query.return_value = [(7,)]
        check, count = MappingDiagnostics._probe_query_rows("SELECT * FROM t", client)
        assert count == 7
        assert check["status"] == "ok"

    def test_trailing_limit_is_stripped(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 1}]
        MappingDiagnostics._probe_query_rows("SELECT * FROM t LIMIT 10", client)
        sql = client.execute_query.call_args[0][0]
        assert "LIMIT 10" not in sql

    def test_error_returns_none_count(self):
        client = MagicMock()
        client.execute_query.side_effect = Exception("boom")
        check, count = MappingDiagnostics._probe_query_rows("SELECT * FROM t", client)
        assert count is None
        assert check["status"] == "error"

    def test_rewrites_collapsed_uc_fqn_before_execute(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 1}]
        MappingDiagnostics._probe_query_rows(
            "SELECT id FROM `cat.sch.tbl`",
            client,
        )
        sql = client.execute_query.call_args[0][0]
        assert "`cat`.`sch`.`tbl`" in sql
        assert "`cat.sch.tbl`" not in sql


class TestCollapsedUcFqnDiagnostics:
    def test_entity_flags_single_backtick_three_level_name(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": (
                        "SELECT id AS ID, name AS Label FROM "
                        "`catalog_poc_dard.anonym_bcp_ddv_lyt_modeloloyalty."
                        "hd_activity_participant`"
                    ),
                    "id_column": "ID",
                    "label_column": "Label",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics()
        checks = result["entities"][0]["checks"]
        quoting = [c for c in checks if c["check"] == "uc_fqn_quoting"]
        assert quoting and quoting[0]["status"] == "error"
        assert "single" in quoting[0]["detail"].lower() or "backtick" in quoting[0][
            "detail"
        ].lower()
        assert result["entities"][0]["status"] == "error"

    def test_ok_when_segments_are_quoted_separately(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT id AS ID FROM `cat`.`sch`.`tbl`",
                    "id_column": "ID",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics()
        checks = result["entities"][0]["checks"]
        assert not any(c["check"] == "uc_fqn_quoting" for c in checks)


class TestRunDiagnosticsExcludedEntityRelationships:
    def test_relationship_to_excluded_entity_is_dropped(self):
        # ``has: Meter -> MeterReading`` must disappear (not error) when the
        # MeterReading entity is excluded.
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/Meter",
                    "ontology_class_label": "Meter",
                },
                {
                    "ontology_class": "http://t/MeterReading",
                    "ontology_class_label": "MeterReading",
                    "excluded": True,
                },
            ],
            relationships=[
                {
                    "property": "http://t/has",
                    "property_label": "has",
                    "source_class": "http://t/Meter",
                    "source_class_label": "Meter",
                    "target_class": "http://t/MeterReading",
                    "target_class_label": "MeterReading",
                }
            ],
        )
        result = Mapping(domain).run_diagnostics()
        assert result["relationships"] == []

    def test_relationship_between_active_entities_kept(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/Meter",
                    "ontology_class_label": "Meter",
                },
                {
                    "ontology_class": "http://t/MeterReading",
                    "ontology_class_label": "MeterReading",
                },
            ],
            relationships=[
                {
                    "property": "http://t/has",
                    "property_label": "has",
                    "source_class": "http://t/Meter",
                    "source_class_label": "Meter",
                    "target_class": "http://t/MeterReading",
                    "target_class_label": "MeterReading",
                }
            ],
        )
        result = Mapping(domain).run_diagnostics()
        assert len(result["relationships"]) == 1

    def test_genuinely_missing_target_still_errors(self):
        # Target entity is neither mapped nor excluded -> real error, kept.
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/Meter",
                    "ontology_class_label": "Meter",
                }
            ],
            relationships=[
                {
                    "property": "http://t/has",
                    "property_label": "has",
                    "source_class": "http://t/Meter",
                    "source_class_label": "Meter",
                    "target_class": "http://t/Ghost",
                    "target_class_label": "Ghost",
                }
            ],
        )
        result = Mapping(domain).run_diagnostics()
        assert len(result["relationships"]) == 1
        assert result["relationships"][0]["status"] == "error"


class TestRunDiagnosticsRowCounts:
    def test_entity_and_relationship_row_counts(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 5}]
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT id FROM c.s.t",
                    "id_column": "id",
                }
            ],
            relationships=[
                {
                    "property": "http://t/p",
                    "property_label": "p",
                    "sql_query": "SELECT a, b FROM c.s.j",
                    "source_class": "http://t/A",
                    "source_class_label": "A",
                    "target_class": "http://t/A",
                    "target_class_label": "A",
                }
            ],
            ontology={
                "classes": [{"uri": "http://t/A", "name": "A"}],
                "properties": [{"uri": "http://t/p", "name": "p"}],
            },
        )
        result = Mapping(domain).run_diagnostics(client=client)
        assert result["entities"][0]["row_count"] == 5
        assert result["relationships"][0]["row_count"] == 5
        assert result["entities"][0]["status"] == "ok"
        assert result["relationships"][0]["status"] == "ok"
        assert not any(
            c["check"] == "has_data" for c in result["entities"][0]["checks"]
        )
        assert not any(
            c["check"] == "has_data" for c in result["relationships"][0]["checks"]
        )

    def test_empty_source_still_warns(self):
        client = MagicMock()
        client.execute_query.return_value = [{"cnt": 0}]
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT id FROM c.s.t",
                    "id_column": "id",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics(client=client)
        has_data = [
            c for c in result["entities"][0]["checks"] if c["check"] == "has_data"
        ]
        assert has_data[0]["status"] == "warning"
        assert result["entities"][0]["status"] == "warning"

    def test_row_count_none_without_client(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT id FROM c.s.t",
                    "id_column": "id",
                }
            ]
        )
        result = Mapping(domain).run_diagnostics()
        assert result["entities"][0]["row_count"] is None


class TestDiagnoseExcludedAttributes:
    def test_excluded_attribute_missing_from_select_is_not_an_error(self):
        domain = _mock_domain(
            entities=[
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT id, name FROM c.s.t",
                    "id_column": "id",
                    "attribute_mappings": {"name": "name", "age": "age"},
                    "excluded_attributes": ["age"],
                }
            ],
            ontology={"classes": [{"uri": "http://t/A", "name": "A"}]},
        )
        result = Mapping(domain).run_diagnostics()
        attr_checks = [
            c for c in result["entities"][0]["checks"] if c["check"].startswith("attribute:")
        ]
        assert [c["check"] for c in attr_checks] == ["attribute:name"]
        assert all(c["status"] == "ok" for c in attr_checks)
        assert result["entities"][0]["status"] == "ok"


class TestDiagnoseRelationshipColumns:
    def _domain(self, rel, entities=None):
        return _mock_domain(
            entities=entities
            or [
                {
                    "ontology_class": "http://t/A",
                    "ontology_class_label": "A",
                    "sql_query": "SELECT obj_id FROM c.s.t",
                    "id_column": "obj_id",
                }
            ],
            relationships=[rel],
            ontology={
                "classes": [{"uri": "http://t/A", "name": "A"}],
                "properties": [{"uri": "http://t/p", "name": "p"}],
            },
        )

    def _rel(self, **overrides):
        rel = {
            "property": "http://t/p",
            "property_label": "p",
            "sql_query": "SELECT obj_id s, parent_obj_id t FROM c.s.t",
            "source_id_column": "s",
            "target_id_column": "t",
            "source_class": "http://t/A",
            "source_class_label": "A",
            "target_class": "http://t/A",
            "target_class_label": "A",
        }
        rel.update(overrides)
        return rel

    def test_implicit_alias_source_id_is_not_an_error(self):
        result = Mapping(self._domain(self._rel())).run_diagnostics()
        checks = {
            c["check"]: c["status"] for c in result["relationships"][0]["checks"]
        }
        assert checks["source_id_column"] == "ok"
        assert checks["target_id_column"] == "ok"
        assert result["relationships"][0]["status"] == "ok"

    def test_excluded_source_id_column_is_not_an_error(self):
        rel = self._rel(
            sql_query="SELECT parent_obj_id t FROM c.s.t",
            excluded_attributes=["s"],
        )
        result = Mapping(self._domain(rel)).run_diagnostics()
        names = [c["check"] for c in result["relationships"][0]["checks"]]
        assert "source_id_column" not in names

    def test_excluded_relationship_attribute_is_not_an_error(self):
        rel = self._rel(
            attribute_mappings={"note": "missing_col"},
            excluded_attributes=["note"],
        )
        result = Mapping(self._domain(rel)).run_diagnostics()
        attr_checks = [
            c
            for c in result["relationships"][0]["checks"]
            if c["check"].startswith("attribute:")
        ]
        assert attr_checks == []

    def test_genuinely_missing_source_id_still_errors(self):
        rel = self._rel(
            sql_query="SELECT obj_id, parent_obj_id FROM c.s.t",
            source_id_column="s",
            target_id_column="parent_obj_id",
        )
        result = Mapping(self._domain(rel)).run_diagnostics()
        src = [
            c
            for c in result["relationships"][0]["checks"]
            if c["check"] == "source_id_column"
        ][0]
        assert src["status"] == "error"


class TestIdentityScopeDiagnostics:
    _B = "http://t#"

    def _ontology(self, scope):
        return {
            "identity_scope": scope,
            "classes": [
                {"name": "Contratto", "uri": self._B + "Contratto"},
                {"name": "Fornitura", "uri": self._B + "Fornitura", "parent": "Contratto"},
                {"name": "Servizi", "uri": self._B + "Servizi", "parent": "Contratto"},
            ],
            "properties": [],
        }

    def _entities(self):
        return [
            {
                "ontology_class": self._B + n,
                "ontology_class_label": n,
                "sql_query": f"SELECT id FROM v_{n.lower()}",
                "id_column": "id",
            }
            for n in ("Fornitura", "Servizi")
        ]

    def test_hierarchy_siblings_get_a_warning(self):
        domain = _mock_domain(entities=self._entities(), ontology=self._ontology("hierarchy"))
        result = Mapping(domain).run_diagnostics()
        checks = [
            c
            for e in result["entities"]
            for c in e["checks"]
            if c["check"] == "identity_scope"
        ]
        assert len(checks) == 2
        assert all(c["status"] == "warning" for c in checks)

    def test_class_scope_has_no_identity_warning(self):
        domain = _mock_domain(entities=self._entities(), ontology=self._ontology("class"))
        result = Mapping(domain).run_diagnostics()
        assert not any(
            c["check"] == "identity_scope"
            for e in result["entities"]
            for c in e["checks"]
        )
