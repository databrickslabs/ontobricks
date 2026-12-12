"""Offline contract tests for the SLCE v3 benchmark harness (PR 4)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.lakebase import TemporalOverrides
from back.objects.digitaltwin.node import GuardedActionService
from back.objects.ontology.evolution import EvolutionLoop
from tests.eval import ClosedLoopBenchmark as bench
from tests.eval.RetailAdapter import RetailAdapter

pytestmark = pytest.mark.unit


def test_benchmark_generated_schema_and_prefixes_satisfy_pg_limits() -> None:
    pg_schema = "slce3_261208_012345_abcd"
    temp = TemporalOverrides(f"{pg_schema}.slce", base_table=f"{pg_schema}.retail_base_triples")
    svc = GuardedActionService(
        f"{pg_schema}.kin", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: []
    )
    loop = EvolutionLoop(table_name=f"{pg_schema}.loop_events")
    assert temp.history_table == f"{pg_schema}.slce__overrides_history"
    assert svc.confirm_table == f"{pg_schema}.kin__used_confirmations"
    assert loop._quoted_table == f'"{pg_schema}"."loop_events"'


def test_retail_adapter_validates_catalog_and_schema_identifiers() -> None:
    with pytest.raises(ValidationError, match="single-part SQL identifiers"):
        RetailAdapter.base_ontology_document("bad-catalog", "good_schema")
    with pytest.raises(ValidationError, match="single-part SQL identifiers"):
        RetailAdapter.base_ontology_document("cat.extra", "good_schema")
    with pytest.raises(ValidationError, match="single-part SQL identifiers"):
        RetailAdapter.base_ontology_document("good_catalog", "bad;schema")

    # _DeltaSourceProbe handles NULL SUM() from empty tables without TypeError
    probe = bench._DeltaSourceProbe(
        SimpleNamespace(sql=lambda stmt: [["true"]] if "= COUNT(DISTINCT" in stmt else [[0, None, None]])
    )
    assert probe.mapping_profile("SELECT 1", "a", "b", {"table": "t", "id_column": "id"}, {"table": "t", "id_column": "id"}) == {
        "rows": 0, "dangling_source": 0, "dangling_target": 0,
    }
    assert probe.join_profile("s", "c", "t", "c")["matched"] == 0


def test_m3_passes_model_selected_join_to_paired_verifier(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bench, "CATALOG", "test_cat")
    captured: dict = {}

    def _cand(col: str) -> dict:
        return {
            "source_class": "Order",
            "target_class": "Customer",
            "source_table": "test_cat.s.retail_orders",
            "source_id_column": "order_id",
            "source_column": col,
            "target_table": "test_cat.s.retail_customers",
            "target_column": "user_id",
            "target_id_column": "user_id",
            "profile": {"dangling_ratio": 0.0, "target_column_unique": True},
            "data_valid": True,
        }

    def _fake_verify(_self, **kw):
        captured["join_col"] = kw["join"]["source_column"]
        return {"candidate": None, "validation": {"passed": False}, "design_hash": ""}

    env = SimpleNamespace(
        sql=lambda _stmt: [],
        ask_sonnet_json=lambda *a: {
            "alternatives": [{"candidate": "1", "name": "hasCustomer", "rationale": "matches"}]
        },
    )
    with (
        patch.object(bench.JoinCandidateFinder, "candidates", return_value=[_cand("buyer_id"), _cand("user_id")]),
        patch.object(bench.PairedVerifier, "verify_semantic_candidate", _fake_verify),
    ):
        bench.run_m3_semantic_live_deleaked(
            env,
            "s",
            RetailAdapter,
            {"orders": {"ord:1": {"order_id": "ord:1"}}},
            SimpleNamespace(digest=lambda: "0" * 64),
        )
    assert captured["join_col"] == "user_id"


def test_m4_skips_malformed_llm_proposals_without_aborting() -> None:
    subset = {
        "users": {
            f"u{i}": {"user_id": f"u{i}", "address": {"state": "CA" if i % 2 == 0 else "NY"}}
            for i in range(60)
        },
        "orders": {
            f"o{i}": {
                "order_id": f"o{i}",
                "user_id": f"u{i}",
                "status": "pending" if i % 2 == 0 else "delivered",
                "address": {"state": "CA" if i % 2 == 0 else "NY"},
                "items": [{"price": 600.0 if i % 2 == 0 else 100.0}],
            }
            for i in range(60)
        },
    }
    env = SimpleNamespace(
        llm_calls=0,
        ask_sonnet_json=lambda *a: {
            "candidates": [
                {"rule_id": "bad_non_numeric", "body": [{"predicate": "total", "op": "gte", "value": "not_a_number"}]},
                {"rule_id": "bad_op", "body": [{"predicate": "status", "op": "contains", "value": "pending"}]},
            ]
        },
    )
    res = bench.run_m4_dynamic_live_deleaked(env, subset)
    assert res["llm_candidates_proposed"] == 0
    assert res["arm2_best_rule"] is None
