"""Tests for the build-mode / serve-config model and the legacy normalizer."""

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.serve_config import (
    BUILD_MODES,
    SERVE_BACKENDS,
    SERVE_MATERIALIZATIONS,
    normalize_domain_backend_info,
    serve_materialization,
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

    def test_legacy_databricks_view_is_virtual(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "databricks", "lakehouse_materialization": "view"}
        )
        assert out["build_mode"] == "view"
        assert out["serve_config"] == {"backend": "lakehouse", "overrides": {}}

    def test_legacy_databricks_table_moves_to_the_serve_override(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "databricks", "lakehouse_materialization": "table"}
        )
        assert out["build_mode"] == "view"
        assert out["serve_config"] == {
            "backend": "lakehouse",
            "overrides": {"materialization": "table"},
        }
        assert serve_materialization(out["serve_config"]) == "table"

    def test_legacy_databricks_defaults_to_virtual(self):
        out = normalize_domain_backend_info({"graph_backend": "databricks"})
        assert out["build_mode"] == "view"
        assert serve_materialization(out["serve_config"]) == "view"

    def test_legacy_lakebase(self):
        out = normalize_domain_backend_info({"graph_backend": "lakebase"})
        assert out["build_mode"] == "view"
        assert out["serve_config"]["backend"] == "lakebase"

    def test_legacy_neo4j_carries_connection(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "neo4j", "neo4j_connection": "prod"}
        )
        assert out["build_mode"] == "view"
        assert out["serve_config"] == {
            "backend": "neo4j",
            "overrides": {"connection": "prod"},
        }

    def test_missing_everything_defaults_to_legacy_lakebase(self):
        out = normalize_domain_backend_info({})
        assert out["build_mode"] == "view"
        assert out["serve_config"]["backend"] == "lakebase"

    def test_input_not_mutated(self):
        info = {"graph_backend": "databricks"}
        normalize_domain_backend_info(info)
        assert info == {"graph_backend": "databricks"}

    def test_invalid_new_values_fall_back(self):
        out = normalize_domain_backend_info(
            {"build_mode": "bogus", "serve_config": {"backend": "bogus"}}
        )
        assert out["build_mode"] == "view"
        assert out["serve_config"]["backend"] == "lakehouse"

    def test_graph_cache_enabled_preserved(self):
        out = normalize_domain_backend_info(
            {"graph_backend": "databricks", "graph_cache_enabled": True}
        )
        assert out["graph_cache_enabled"] is True


class TestValidateServeConfig:
    def test_vocab(self):
        assert BUILD_MODES == ("view", "none")
        assert SERVE_MATERIALIZATIONS == ("view", "table")
        assert SERVE_BACKENDS == ("lakehouse", "lakebase", "neo4j", "none")

    def test_materialization_override_is_validated(self):
        cfg = validate_serve_config(
            {"backend": "lakehouse", "overrides": {"materialization": "TABLE"}}
        )
        assert cfg["overrides"] == {"materialization": "table"}
        with pytest.raises(ValidationError):
            validate_serve_config(
                {"backend": "lakehouse", "overrides": {"materialization": "copy"}}
            )

    def test_materialization_is_lakehouse_only(self):
        with pytest.raises(ValidationError):
            validate_serve_config(
                {"backend": "lakebase", "overrides": {"materialization": "table"}}
            )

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
        # Ontology-only means nothing to serve: the two stay in lockstep.
        assert info["build_mode"] == "none"
        assert info["serve_config"] == {"backend": "none", "overrides": {}}
        assert info["graph_backend"] == "none"

    def test_legacy_payload_overrides_a_stale_explicit_pair(self):
        from back.core.graphdb.serve_config import apply_backend_update

        info = {"build_mode": "view", "serve_config": {"backend": "lakebase", "overrides": {}}}
        apply_backend_update(info, {"graph_backend": "databricks"})
        assert info["build_mode"] == "view"
        assert info["serve_config"] == {"backend": "lakehouse", "overrides": {}}

    def test_serve_materialization_syncs_the_legacy_key(self):
        from back.core.graphdb.serve_config import apply_backend_update

        info = {}
        apply_backend_update(
            info,
            {
                "serve_config": {
                    "backend": "lakehouse",
                    "overrides": {"materialization": "table"},
                }
            },
        )
        assert info["lakehouse_materialization"] == "table"
        assert info["build_mode"] == "view"

    def test_switching_back_to_a_virtual_lakehouse_drops_the_table_override(self):
        """Untick "materialize" on the Context Backend page: the stale override must go."""
        from back.core.graphdb.serve_config import apply_backend_update

        info = {}
        apply_backend_update(
            info,
            {
                "serve_config": {
                    "backend": "lakehouse",
                    "overrides": {
                        "materialization": "table",
                        "warehouse_id": "wh-1",
                    },
                }
            },
        )
        apply_backend_update(
            info, {"graph_backend": "databricks", "lakehouse_materialization": "view"}
        )
        assert info["lakehouse_materialization"] == "view"
        assert serve_materialization(info["serve_config"]) == "view"
        assert info["serve_config"]["overrides"] == {"warehouse_id": "wh-1"}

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
        # An ontology-only build mode drags the serve target to ``none``.
        assert out["build_mode"] == "none"
        assert out["serve_config"]["backend"] == "none"


class TestServeBusinessRulesConfig:
    def test_validate_and_deduplicate_business_rules(self):
        from back.core.graphdb.serve_config import (
            has_serve_business_rules,
            serve_business_rules,
            validate_serve_business_rules,
        )

        cfg = validate_serve_config(
            {
                "backend": "lakebase",
                "overrides": {},
                "business_rules": {
                    "if_then": [" RuleA ", "RuleA", "", "RuleB"],
                    "sparql": ["Complex1"],
                },
            }
        )
        assert cfg["business_rules"] == {
            "if_then": ["RuleA", "RuleB"],
            "sparql": ["Complex1"],
        }
        assert has_serve_business_rules(cfg) is True
        assert serve_business_rules(cfg) == cfg["business_rules"]
        assert validate_serve_business_rules(None) == {"if_then": [], "sparql": []}

    def test_empty_business_rules_omitted_from_validated_config(self):
        cfg = validate_serve_config(
            {"backend": "lakehouse", "overrides": {}, "business_rules": {"if_then": [], "sparql": []}}
        )
        assert cfg == {"backend": "lakehouse", "overrides": {}}

    def test_none_backend_rejects_business_rules(self):
        with pytest.raises(ValidationError):
            validate_serve_config(
                {"backend": "none", "overrides": {}, "business_rules": {"if_then": ["R1"]}}
            )

    def test_unknown_business_rule_group_rejected(self):
        with pytest.raises(ValidationError):
            validate_serve_config(
                {"backend": "lakehouse", "business_rules": {"bogus": ["R1"]}}
            )

    def test_normalizer_preserves_business_rules(self):
        info = {
            "build_mode": "view",
            "serve_config": {
                "backend": "lakebase",
                "overrides": {},
                "business_rules": {"if_then": ["R1"], "sparql": []},
            },
        }
        out = normalize_domain_backend_info(info)
        assert out["serve_config"]["business_rules"] == {"if_then": ["R1"], "sparql": []}
