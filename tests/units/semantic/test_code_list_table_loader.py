"""Unit tests for CodeListTableLoader (UC table distinct-value preview and merge)."""

from __future__ import annotations

import pytest

from back.core.errors import ValidationError
from back.objects.semantic.CodeListTableLoader import CodeListTableLoader


class _FakeClient:
    def __init__(self, rows):
        self.rows = rows
        self.last_sql = ""

    def execute_query(self, sql: str):
        self.last_sql = sql
        return self.rows


class TestBuildPreviewSql:
    def test_minimal_value_column_only(self):
        sql = CodeListTableLoader.build_preview_sql(
            "main", "sales", "contract", "status", max_values=100
        )
        assert "CAST(`status` AS STRING) AS val" in sql
        assert "COUNT(*) AS cnt" in sql
        assert "FROM `main`.`sales`.`contract`" in sql
        assert "LIMIT 101" in sql
        assert "AS lbl" not in sql
        assert "AS defn" not in sql

    def test_with_label_and_definition_columns(self):
        sql = CodeListTableLoader.build_preview_sql(
            "main",
            "ref",
            "statuses",
            "code",
            label_column="display_name",
            definition_column="description",
            max_values=50,
        )
        assert "MIN(CAST(`display_name` AS STRING)) AS lbl" in sql
        assert "MIN(CAST(`description` AS STRING)) AS defn" in sql
        assert "LIMIT 51" in sql

    def test_missing_identifiers_rejected(self):
        with pytest.raises(ValidationError):
            CodeListTableLoader.build_preview_sql("", "s", "t", "c")
        with pytest.raises(ValidationError):
            CodeListTableLoader.build_preview_sql("c", "s", "t", "")


class TestPreview:
    def test_returns_values_counts_and_warnings(self):
        client = _FakeClient(
            [
                {"val": "active", "lbl": "Active", "cnt": 61},
                {"val": "Active", "lbl": "Active", "cnt": 4},
                {"val": " suspended ", "lbl": "Suspended", "cnt": 64},
            ]
        )
        res = CodeListTableLoader.preview(
            client,
            catalog="main",
            schema="sales",
            table="contract",
            value_column="status",
            label_column="status_label",
            max_values=100,
        )
        assert res["exceeded"] is False
        assert res["total_distinct"] == 3
        assert res["values"][0] == {
            "value": "active",
            "label": "Active",
            "definition": "",
            "count": 61,
        }
        assert res["values"][2]["value"] == "suspended"
        assert any("Case variants" in w for w in res["warnings"])
        assert any("whitespace" in w for w in res["warnings"])

    def test_exceeded_when_more_than_max_values(self):
        client = _FakeClient([{"val": f"v{i}", "cnt": 1} for i in range(4)])
        res = CodeListTableLoader.preview(
            client,
            catalog="main",
            schema="s",
            table="t",
            value_column="c",
            max_values=3,
        )
        assert res["exceeded"] is True
        assert len(res["values"]) == 3
        assert any("more than 3 distinct values" in w for w in res["warnings"])

    def test_invalid_max_values_rejected(self):
        client = _FakeClient([])
        with pytest.raises(ValidationError):
            CodeListTableLoader.preview(
                client,
                catalog="c",
                schema="s",
                table="t",
                value_column="v",
                max_values=0,
            )


class TestMergeConcepts:
    def test_preserves_existing_uris_adds_new_and_keeps_missing(self):
        existing = [
            {
                "uri": "https://example.org/CodeList/Status/Active",
                "notation": "active",
                "label": "Active",
                "definition": "Currently active",
            },
            {
                "uri": "https://example.org/CodeList/Status/Cancelled",
                "notation": "cancelled",
                "label": "Cancelled",
                "definition": "Legacy status",
            },
        ]
        incoming = [
            {"value": "active", "label": "", "definition": ""},
            {"value": "suspended", "label": "Suspended", "definition": "Paused"},
        ]
        merged = CodeListTableLoader.merge_concepts(existing, incoming)
        assert merged["added_count"] == 1
        assert merged["updated_count"] == 0
        assert merged["kept_count"] == 1
        assert merged["missing_from_table"] == ["cancelled"]

        by_notation = {c["notation"]: c for c in merged["concepts"]}
        assert by_notation["active"]["uri"] == "https://example.org/CodeList/Status/Active"
        assert by_notation["active"]["definition"] == "Currently active"
        assert "cancelled" in by_notation
        assert by_notation["suspended"] == {
            "notation": "suspended",
            "label": "Suspended",
            "definition": "Paused",
        }
