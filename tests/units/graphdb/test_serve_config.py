"""Tests for the build-mode / serve-config model and the legacy normalizer."""

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.serve_config import (
    BUILD_MODES,
    SERVE_BACKENDS,
    normalize_domain_backend_info,
    validate_serve_config,
)


class TestNormalizer:
    def test_new_shape_is_untouched(self):
        info = {
            "build_mode": "view",
            "serve_config": {"backend": "neo4j", "overrides": {"connection": "prod"}},
        }
        out = normalize_domain_backend_info(info)
        assert out["build_mode"] == "view"
        assert out["serve_config"]["backend"] == "neo4j"
        assert out["serve_config"]["overrides"] == {"connection": "prod"}

    def test_legacy_none(self):
        out = normalize_domain_backend_info({"graph_backend": "none"})
        assert out["build_mode"] == "none"
        assert out["serve_config"]["backend"] == "none"

    @pytest.mark.parametrize("mat", ["table", "view"])
    def test_legacy_databricks(self, mat):
        out = normalize_domain_backend_info(
            {"graph_backend": "databricks", "lakehouse_materialization": mat}
        )
        assert out["build_mode"] == mat
        assert out["serve_config"]["backend"] == "lakehouse"

    def test_legacy_databricks_defaults_to_table(self):
        out = normalize_domain_backend_info({"graph_backend": "databricks"})
        assert out["build_mode"] == "table"

    def test_legacy_lakebase(self):
        out = normalize_domain_backend_info({"graph_backend": "lakebase"})
        assert out["build_mode"] == "table"
        assert out["serve_config"]["backend"] == "lakebase"

    def test_legacy_neo4j_carries_connection(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "neo4j", "neo4j_connection": "prod"}
        )
        assert out["build_mode"] == "table"
        assert out["serve_config"] == {
            "backend": "neo4j",
            "overrides": {"connection": "prod"},
        }

    def test_missing_everything_defaults_to_legacy_lakebase(self):
        out = normalize_domain_backend_info({})
        assert out["build_mode"] == "table"
        assert out["serve_config"]["backend"] == "lakebase"

    def test_input_not_mutated(self):
        info = {"graph_backend": "databricks"}
        normalize_domain_backend_info(info)
        assert info == {"graph_backend": "databricks"}

    def test_invalid_new_values_fall_back(self):
        out = normalize_domain_backend_info(
            {"build_mode": "bogus", "serve_config": {"backend": "bogus"}}
        )
        assert out["build_mode"] == "table"
        assert out["serve_config"]["backend"] == "lakehouse"

    def test_graph_cache_enabled_preserved(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "databricks", "graph_cache_enabled": True}
        )
        assert out["graph_cache_enabled"] is True


class TestValidateServeConfig:
    def test_vocab(self):
        assert BUILD_MODES == ("table", "view", "none")
        assert SERVE_BACKENDS == ("lakehouse", "lakebase", "neo4j", "none")

    def test_lakehouse_ok(self):
        cfg = validate_serve_config(
            {"backend": "lakehouse", "overrides": {"warehouse_id": "abc"}}
        )
        assert cfg["overrides"] == {"warehouse_id": "abc"}

    def test_empty_overrides_are_dropped(self):
        cfg = validate_serve_config(
            {"backend": "lakebase", "overrides": {"database": "", "schema": None}}
        )
        assert cfg["overrides"] == {}

    @pytest.mark.parametrize(
        "key", ["password", "token", "secret_key", "uri", "client_secret"]
    )
    def test_secret_keys_rejected(self, key):
        with pytest.raises(ValidationError):
            validate_serve_config({"backend": "neo4j", "overrides": {key: "x"}})

    def test_unknown_key_rejected(self):
        with pytest.raises(ValidationError):
            validate_serve_config({"backend": "lakebase", "overrides": {"foo": "x"}})

    def test_key_of_other_backend_rejected(self):
        with pytest.raises(ValidationError):
            validate_serve_config(
                {"backend": "lakehouse", "overrides": {"lakebase_branch": "x"}}
            )

    def test_neo4j_requires_connection(self):
        with pytest.raises(ValidationError):
            validate_serve_config({"backend": "neo4j", "overrides": {}})

    def test_neo4j_with_connection_ok(self):
        cfg = validate_serve_config(
            {"backend": "neo4j", "overrides": {"connection": "prod", "database": "d"}}
        )
        assert cfg["overrides"]["connection"] == "prod"

    def test_unknown_backend_rejected(self):
        with pytest.raises(ValidationError):
            validate_serve_config({"backend": "mongo"})

    def test_none_backend_has_no_overrides(self):
        with pytest.raises(ValidationError):
            validate_serve_config({"backend": "none", "overrides": {"database": "x"}})


class TestApplyBackendUpdate:
    def test_new_keys_win_and_sync_legacy(self):
        from back.core.graphdb.serve_config import apply_backend_update

        info = {"graph_backend": "lakebase"}
        apply_backend_update(
            info,
            {
                "build_mode": "view",
                "serve_config": {
                    "backend": "neo4j",
                    "overrides": {"connection": "prod"},
                },
            },
        )
        assert info["build_mode"] == "view"
        assert info["serve_config"]["backend"] == "neo4j"
        assert info["graph_backend"] == "neo4j"
        assert info["neo4j_connection"] == "prod"
        assert info["lakehouse_materialization"] == "view"

    def test_build_mode_alone_keeps_the_serve_target(self):
        from back.core.graphdb.serve_config import apply_backend_update

        info = {"graph_backend": "lakebase"}
        apply_backend_update(info, {"build_mode": "none"})
        assert info["serve_config"]["backend"] == "lakebase"
        assert info["graph_backend"] == "none"

    def test_legacy_payload_overrides_a_stale_explicit_pair(self):
        from back.core.graphdb.serve_config import apply_backend_update

        info = {"build_mode": "view", "serve_config": {"backend": "lakebase", "overrides": {}}}
        apply_backend_update(info, {"graph_backend": "databricks"})
        assert info["build_mode"] == "table"
        assert info["serve_config"] == {"backend": "lakehouse", "overrides": {}}

    def test_invalid_build_mode_is_rejected(self):
        from back.core.graphdb.serve_config import apply_backend_update

        with pytest.raises(ValidationError):
            apply_backend_update({}, {"build_mode": "weird"})

    def test_secret_override_is_rejected(self):
        from back.core.graphdb.serve_config import apply_backend_update

        with pytest.raises(ValidationError):
            apply_backend_update(
                {},
                {"serve_config": {"backend": "neo4j", "overrides": {"password": "x"}}},
            )

    def test_independent_precedence_in_the_normalizer(self):
        info = {"graph_backend": "none", "serve_config": {"backend": "neo4j", "overrides": {}}}
        out = normalize_domain_backend_info(info)
        assert out["build_mode"] == "none"
        assert out["serve_config"]["backend"] == "neo4j"
