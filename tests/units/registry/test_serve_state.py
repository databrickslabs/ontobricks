"""Operational serve state: row mapping, registry columns, targeted stamping."""

from __future__ import annotations

import json

import pytest

from back.core.graphdb.serve_state import (
    SERVE_FAILED,
    SERVE_NOT_SERVED,
    SERVE_ONLINE,
    SERVE_SERVING,
    SERVE_STATE_KEYS,
    serve_state_from_row,
)

from ._fake_pg import (
    QSCHEMA,
    REGISTRY_ID,
    FakeDB,
    fake_psycopg,  # noqa: F401
    make_store,
)

pytestmark = pytest.mark.unit


class TestServeStateFromRow:
    def test_defaults_for_draft(self):
        out = serve_state_from_row({}, "DRAFT")
        assert out == {
            "serve_backend": "",
            "serve_status": SERVE_NOT_SERVED,
            "last_served": "",
            "serve_error": "",
        }
        assert set(out) == set(SERVE_STATE_KEYS)

    def test_legacy_published_reads_online(self):
        out = serve_state_from_row({"serve_status": "not_served"}, "PUBLISHED")
        assert out["serve_status"] == SERVE_ONLINE

    def test_missing_status_on_published_reads_online(self):
        assert serve_state_from_row({}, "PUBLISHED")["serve_status"] == SERVE_ONLINE

    @pytest.mark.parametrize("state", [SERVE_SERVING, SERVE_FAILED, SERVE_ONLINE])
    def test_explicit_states_are_kept(self, state):
        assert serve_state_from_row({"serve_status": state}, "PUBLISHED")[
            "serve_status"
        ] == state

    def test_unknown_state_falls_back(self):
        assert (
            serve_state_from_row({"serve_status": "weird"}, "IN-REVIEW")["serve_status"]
            == SERVE_NOT_SERVED
        )

    def test_values_are_carried(self):
        out = serve_state_from_row(
            {
                "serve_backend": "lakebase",
                "serve_status": "failed",
                "last_served": "2026-12-05T10:00:00",
                "serve_error": "boom",
            },
            "IN-REVIEW",
        )
        assert out["serve_backend"] == "lakebase"
        assert out["last_served"] == "2026-12-05T10:00:00"
        assert out["serve_error"] == "boom"


def _version_row(**over):
    row = {
        "info": {"name": "acme"},
        "ontology": {"classes": []},
        "assignment": None,
        "design_layout": None,
        "metadata": {},
        "version": "3",
        "mcp_enabled": False,
        "status": "PUBLISHED",
        "last_update": "",
        "last_build": "",
        "serve_backend": "",
        "serve_status": "not_served",
        "last_served": "",
        "serve_error": "",
        "review_quorum": 1,
        "mcp_policy": None,
        "domain_base_uri": "",
    }
    row.update(over)
    return row


class TestCatalogServeColumns:
    def test_read_version_exposes_serve_state(self, fake_psycopg):
        row = _version_row(
            serve_backend="neo4j", serve_status="serving", last_served="t"
        )
        db = FakeDB().on("SELECT v.info, v.ontology", rows=[row])

        _ok, doc, _ = make_store(db).read_version("acme", "3")

        info = doc["info"]
        assert info["serve_backend"] == "neo4j"
        assert info["serve_status"] == "serving"
        assert info["last_served"] == "t"
        assert "v.serve_status" in db.one("SELECT v.info, v.ontology").sql

    def test_read_version_legacy_published_is_online(self, fake_psycopg):
        db = FakeDB().on("SELECT v.info, v.ontology", rows=[_version_row()])

        _ok, doc, _ = make_store(db).read_version("acme", "3")

        assert doc["info"]["serve_status"] == SERVE_ONLINE

    def test_write_version_never_persists_serve_keys(self):
        db = FakeDB().on(
            'INSERT INTO "ontobricks_registry".domains', rows=[("dom-uuid",)]
        )
        data = {
            "info": {
                "status": "PUBLISHED",
                "serve_status": "online",
                "serve_backend": "lakebase",
                "last_served": "t",
                "serve_error": "",
            },
            "versions": {"4": {"ontology": {}}},
        }

        ok, _ = make_store(db).write_version("acme", "4", data)

        assert ok
        call = db.one('INSERT INTO "ontobricks_registry".domain_versions')
        info_json = json.loads(call.params[2])
        assert info_json == {"status": "PUBLISHED"}
        assert "serve_status" not in call.sql.split("DO UPDATE")[1]

    def test_ensure_serve_columns_skips_ddl_when_present(self):
        db = FakeDB().on("information_schema.columns", rows=[(1,)])
        store = make_store(db, ready=False)

        assert store._ensure_domain_versions_serve_columns() is True
        assert "column_name = 'serve_status'" in db.calls[0].sql
        assert not db.sql_with("ALTER TABLE")
        assert store._ensure_domain_versions_serve_columns() is True
        assert len(db.calls) == 1

    def test_ensure_serve_columns_adds_columns_and_fails_soft(self):
        db = FakeDB()
        store = make_store(db, ready=False)
        assert store._ensure_domain_versions_serve_columns() is True
        ddl = db.one("ALTER TABLE").sql
        for col in ("serve_backend", "serve_status", "last_served", "serve_error"):
            assert f"ADD COLUMN IF NOT EXISTS {col}" in ddl
        assert QSCHEMA in ddl

        broken = make_store(
            FakeDB().on("ALTER TABLE", raises=RuntimeError("must be owner")),
            ready=False,
        )
        assert broken._ensure_domain_versions_serve_columns() is False


class TestStampServeState:
    def test_updates_only_given_columns(self):
        db = FakeDB().on("UPDATE", rowcount=1)

        ok, msg = make_store(db).stamp_serve_state(
            "acme", "3", serve_status="online", last_served="t", serve_error=""
        )

        assert (ok, msg) == (True, "")
        call = db.one("UPDATE")
        assert "serve_status = %s" in call.sql
        assert "last_served = %s" in call.sql
        assert "serve_error = %s" in call.sql
        assert "serve_backend" not in call.sql
        assert call.params == ("online", "t", "", REGISTRY_ID, "acme", "3")

    def test_backend_written_when_provided(self):
        db = FakeDB().on("UPDATE", rowcount=1)

        make_store(db).stamp_serve_state(
            "acme", "3", serve_status="serving", serve_backend="lakebase"
        )

        call = db.one("UPDATE")
        assert call.params == ("serving", "lakebase", REGISTRY_ID, "acme", "3")

    def test_invalid_status_rejected_without_sql(self):
        db = FakeDB()

        ok, msg = make_store(db).stamp_serve_state("a", "1", serve_status="nope")

        assert not ok and "nope" in msg
        assert not db.calls

    def test_unknown_version(self):
        db = FakeDB().on("UPDATE", rowcount=0)

        ok, msg = make_store(db).stamp_serve_state(
            "acme", "9", serve_status="online"
        )

        assert not ok and "not found" in msg

    def test_failure_is_reported(self):
        db = FakeDB().on("UPDATE", raises=RuntimeError("db down"))

        assert make_store(db).stamp_serve_state(
            "acme", "1", serve_status="failed"
        ) == (False, "db down")


class TestSessionExport:
    def test_export_derives_new_shape_from_legacy_keys(self):
        from back.objects.session.DomainSession import (
            _export_domain_info,
            get_empty_domain,
        )

        domain = get_empty_domain()["domain"]
        domain["info"]["graph_backend"] = "neo4j"
        domain["info"]["neo4j_connection"] = "prod"

        out = _export_domain_info(domain)

        assert out["build_mode"] == "table"
        assert out["serve_config"] == {
            "backend": "neo4j",
            "overrides": {"connection": "prod"},
        }
        for key in SERVE_STATE_KEYS:
            assert key not in out

    def test_import_keeps_registry_serve_state_and_explicit_backend_keys(self):
        from back.objects.session.DomainSession import (
            _import_domain_info,
            get_empty_domain,
        )

        domain = get_empty_domain()["domain"]
        _import_domain_info(
            domain,
            {"graph_backend": "databricks", "serve_status": "online",
             "build_mode": "none"},
        )

        assert domain["info"]["serve_status"] == "online"
        assert domain["info"]["build_mode"] == "none"
        assert "serve_config" not in domain["info"]
