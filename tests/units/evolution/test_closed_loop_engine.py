"""Unit tests for the Single-Layer Counterfactual Evolution (SLCE v3) closed-loop engine."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.constants import RDF_TYPE
from back.objects.ontology.evolution import (
    AttributionRouter,
    BodyAtom,
    ClosedLoopCoordinator,
    EvolutionLoop,
    HornRuleProposal,
    InterventionCase,
    LoopEvent,
    PairedProbe,
    PairedVerifier,
    RuleInducer,
    SnapshotManifest,
    WitnessSpec,
)

pytestmark = pytest.mark.unit

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 3, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T3 = datetime(2026, 9, 1, tzinfo=timezone.utc)


def test_two_stage_attribution_grounding_precedence_and_ambiguity_deferral() -> None:
    router = AttributionRouter()
    expensive_called = {"n": 0}

    def expensive() -> Dict[str, Any]:
        expensive_called["n"] += 1
        return {"passed": True}

    assert router.route(baseline_passes=False, auth_ok=False, sync_fresh=True, witnesses=[]).status == "deferred_auth"
    assert router.route(baseline_passes=False, auth_ok=True, sync_fresh=False, witnesses=[]).status == "deferred_stale_sync"

    # Stage 1 structural_triage skips expensive witness cleanly
    d_triage = router.route(
        baseline_passes=False,
        auth_ok=True,
        sync_fresh=True,
        witnesses=[
            WitnessSpec("dynamic", True, expensive, structural_triage=lambda: False),
            WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p_join"}}),
        ],
    )
    assert d_triage.status == "routed" and d_triage.layer == "semantic"
    assert expensive_called["n"] == 0

    # Grounded UC schema join (tier=2) cleanly dominates statistical guess (tier=0)
    d_dom = router.route(
        baseline_passes=False,
        auth_ok=True,
        sync_fresh=True,
        witnesses=[
            WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p_join"}}, grounding_tier=2),
            WitnessSpec("dynamic", True, lambda: {"passed": True, "patch": {"id": "p_rule"}}, grounding_tier=0),
        ],
    )
    assert d_dom.status == "routed" and d_dom.layer == "semantic"

    # Equal-tier tie MUST defer cleanly
    d_amb = router.route(
        baseline_passes=False,
        auth_ok=True,
        sync_fresh=True,
        witnesses=[
            WitnessSpec("abox", True, lambda: {"passed": True, "patch": {"id": "p_abox"}}, grounding_tier=1),
            WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p_sem"}}, grounding_tier=1),
        ],
    )
    assert d_amb.status == "ambiguous_defer"
    assert d_amb.qualifying_layers == ("abox", "semantic")


def test_rule_inducer_anti_proxy_cross_cohort_disjunctive_and_dag_cycles() -> None:
    inducer = RuleInducer(min_support=5, min_pca=0.90, min_rejections=3, min_cf_recall=0.50)

    # Cohort 0 (discovery): proxy `state == 'NY'` correlates 100% with causal rule
    cohort_0: Dict[str, Dict[str, Any]] = {}
    gold_0: set[str] = set()
    for i in range(10):
        eid = f"ord:{i}"
        is_hi = i < 6
        cohort_0[eid] = {
            "total": 650.0 if is_hi else 120.0,
            "status": "pending" if is_hi else "delivered",
            "state": "NY" if is_hi else "CO",
        }
        if is_hi:
            gold_0.add(eid)

    # Cohort 1 (shifted): proxy `state` shifts to TX/CA while causal rule holds! (Zero oracle needed!)
    cohort_1: Dict[str, Dict[str, Any]] = {}
    gold_1: set[str] = set()
    for i in range(10):
        eid = f"ord2:{i}"
        is_hi = i < 6
        cohort_1[eid] = {
            "total": 700.0 if is_hi else 90.0,
            "status": "pending" if is_hi else "delivered",
            "state": "TX" if is_hi else "NY",
        }
        if is_hi:
            gold_1.add(eid)

    proxy_rule = HornRuleProposal(
        rule_id="r_proxy", target_class="Order", head_predicate="retail:reviewCohort",
        head_value="high_value_pending", body=(BodyAtom("state", "eq", "NY"),),
    )
    # Caught with ZERO InterventionCases purely by cross-cohort invariance!
    _, ok_proxy_cohort, reasons_cohort = inducer.score_horn_rule(
        proxy_rule, cohort_0, gold_0, set(cohort_0),
        cohort_snapshots=[(cohort_1, gold_1, set(cohort_1))],
    )
    assert not ok_proxy_cohort
    assert any("cohort_" in r for r in reasons_cohort)

    causal_rule = HornRuleProposal(
        rule_id="r_causal", target_class="Order", head_predicate="retail:reviewCohort",
        head_value="high_value_pending",
        body=(BodyAtom("total", "gte", 500.0), BodyAtom("status", "eq", "pending")),
    )
    scored_c, ok_c, reasons_c = inducer.score_horn_rule(
        causal_rule, cohort_0, gold_0, set(cohort_0),
        cohort_snapshots=[(cohort_1, gold_1, set(cohort_1))],
    )
    assert ok_c and not reasons_c and scored_c.min_cohort_pca == 1.0

    # Disjunctive rule (covers 1 of 2 causal pathways -> cf_rec=0.50, cf_prec=1.0) is admitted!
    disj_interventions = [
        InterventionCase("c1", "o1", {"total": 100, "status": "pending"}, {"total": 600, "status": "pending"}, "add"),
        InterventionCase("c2", "o2", {"total": 100, "status": "pending", "vip": False}, {"total": 100, "status": "pending", "vip": True}, "add"),
    ]
    _, ok_disj, _ = inducer.score_horn_rule(
        causal_rule, cohort_0, gold_0, set(cohort_0), interventions=disj_interventions
    )
    assert ok_disj

    # True DFS DAG check: acyclic 2-stratum chain allowed, cycle rejected regardless of order!
    edges = {"retail:b": {"retail:a"}}
    acyclic_chain = HornRuleProposal(
        rule_id="r_chain", target_class="Order", head_predicate="retail:c",
        head_value="yes", body=(BodyAtom("retail:b", "eq", "yes"),),
    )
    assert acyclic_chain.validate(existing_edges=edges) is acyclic_chain

    cyclic = HornRuleProposal(
        rule_id="r_cycle", target_class="Order", head_predicate="retail:a",
        head_value="yes", body=(BodyAtom("retail:b", "eq", "yes"),),
    )
    with pytest.raises(ValidationError):
        cyclic.validate(existing_edges=edges)

    # CEGAR reflection: round 0 proposes proxy -> receives shifted counterexamples ->
    # round 1 proposes duplicate + dominated specialization + full-coverage rule ->
    # dedupes, prunes dominated specialization, and ranks full-coverage rule #1!
    sub_rule = HornRuleProposal(
        rule_id="r_narrow", target_class="Order", head_predicate="retail:reviewCohort",
        head_value="high_value_pending",
        body=(BodyAtom("total", "gte", 650.0), BodyAtom("status", "eq", "pending"), BodyAtom("total", "lte", 9999.0)),
    )
    dup_causal = HornRuleProposal(
        rule_id="r_causal_dup", target_class="Order", head_predicate="retail:reviewCohort",
        head_value="high_value_pending",
        body=(BodyAtom("status", "eq", "pending"), BodyAtom("total", "gte", 500.0)),
    )

    def _cegar_proposer(round_idx: int, prior_rej: List[Dict[str, Any]]) -> List[HornRuleProposal]:
        if round_idx == 0:
            return [proxy_rule]
        assert len(prior_rej) == 1 and prior_rej[0]["counterexamples"]
        return [sub_rule, dup_causal, causal_rule]

    cegar_res = inducer.induce_with_cegar(
        propose_fn=_cegar_proposer,
        entities=cohort_0,
        gold_positive=gold_0,
        observed_subjects=set(cohort_0),
        cohort_snapshots=[(cohort_1, gold_1, set(cohort_1))],
        max_rounds=2,
    )
    assert cegar_res["rounds_run"] == 2
    assert cegar_res["best_rule"] is not None
    assert cegar_res["best_rule"].rule_id == "r_causal"
    assert len(cegar_res["admitted"]) == 1
    assert [r.rule_id for r in cegar_res["pruned_dominated"]] == ["r_narrow"]

    # Active boundary gap detection flags wide ambiguity between legal ($400) and rejected ($1200)
    gap = RuleInducer.find_boundary_gap(
        "retail:total",
        [[{"subject": "o1", "predicate": "retail:total", "object": "1200.0"}]],
        [[{"subject": "o2", "predicate": "retail:total", "object": "400.0"}]],
    )
    assert gap is not None and gap["midpoint"] == 800.0


def test_rejection_to_precondition_blocks_vacuous_and_enforces_scope() -> None:
    loop = EvolutionLoop()
    for i in range(3):
        loop.record(
            LoopEvent(
                event_id=f"cancel_{i}", kind="ActionOutcome", domain="retail",
                actor="u1", authority="verified_human", snapshot_hash="snap1",
                capability="cancel_pending_order", failure_signature="user_cancel",
                entity_id=f"ord:c{i}", disposition="cancellation", policy_owner_confirmed=True,
            )
        )
    for i in range(3):
        loop.record(
            LoopEvent(
                event_id=f"rej_{i}", kind="ActionOutcome", domain="retail",
                actor="op1", authority="policy_owner", snapshot_hash="snap1",
                capability="cancel_pending_order", failure_signature="high_val_cancel",
                entity_id=f"ord:r{i}", disposition="policy_rejection",
                policy_owner_confirmed=True, policy_scope="retail_us",
            )
        )

    rejected_triples = [
        [
            {"subject": f"ord:r{i}", "predicate": RDF_TYPE, "object": "retail:Order"},
            {"subject": f"ord:r{i}", "predicate": "retail:total", "object": str(600 + i * 50)},
            {"subject": f"ord:r{i}", "predicate": "retail:region", "object": "US"},
        ]
        for i in range(3)
    ]
    legal_triples = [
        [
            {"subject": "ord:ok1", "predicate": RDF_TYPE, "object": "retail:Order"},
            {"subject": "ord:ok1", "predicate": "retail:total", "object": "120.0"},
            {"subject": "ord:ok1", "predicate": "retail:region", "object": "US"},
        ],
        [
            {"subject": "ord:ok_eu", "predicate": RDF_TYPE, "object": "retail:Order"},
            {"subject": "ord:ok_eu", "predicate": "retail:total", "object": "900.0"},
            {"subject": "ord:ok_eu", "predicate": "retail:region", "object": "EU"},
        ],
    ]

    inducer = RuleInducer(min_rejections=3)
    # 1. Vacuous shape that blocks 0/3 rejected entities MUST be rejected!
    vacuous_spec = {
        "target_class": "Order", "target_class_uri": "retail:Order",
        "property_path": "total", "property_uri": "retail:total",
        "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": 999999.0},
    }
    _, vac_reasons = inducer.mine_precondition_tightening(
        action_name="cancel_pending_order",
        events=loop.all_events(),
        candidate_spec=vacuous_spec,
        legal_near_neighbors=legal_triples,
        rejected_entity_triples=rejected_triples,
    )
    assert any("rejected_entities_not_blocked" in r for r in vac_reasons)

    # 2. Scoped US high-value cap blocks 3/3 US rejections and allows BOTH low-val US and high-val EU!
    good_spec = {
        "target_class": "Order", "target_class_uri": "retail:Order",
        "property_path": "total", "property_uri": "retail:total",
        "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": 500.0},
    }
    scope_conds = [{"property": "region", "property_uri": "retail:region", "op": "eq", "value": "US"}]
    prop, reasons = inducer.mine_precondition_tightening(
        action_name="cancel_pending_order",
        events=loop.all_events(),
        candidate_spec=good_spec,
        legal_near_neighbors=legal_triples,
        rejected_entity_triples=rejected_triples,
        scope_conditions=scope_conds,
    )
    assert prop is not None and not reasons
    assert prop.rejected_blocked_count == 3
    assert prop.legal_false_denials == 0
    assert len(prop.to_guard_shapes()) == 2  # Includes fail-closed sh:minCount 1 companion!


def test_paired_verifier_blocks_noop_regression_and_drift() -> None:
    manifest = SnapshotManifest(
        run_id="run1", domain="retail", parent_version="1", parent_design_hash="h0",
        delta_versions={"orders": 1}, base_graph_hash="bg0", overlay_revision=2,
        valid_clock_iso=T1.isoformat(), policy_manifest_hash="pm0",
    )
    verifier = PairedVerifier()
    probes = [
        PairedProbe("t1", "target", ["u1"], lambda s: s["t1"]),
        PairedProbe("p1", "protected", ["o1"], lambda s: s["p1"]),
    ]

    # Genuine fix passes (bound to patch_id + candidate_digest)
    assert verifier.verify_paired(
        manifest=manifest,
        parent_state={"t1": [], "p1": ["o1"]},
        candidate_state={"t1": ["u1"], "p1": ["o1"]},
        probes=probes,
        patch_id="p_1",
    ).verdict == "PASS"

    # No-op patch where parent already passes target MUST FAIL!
    cert_noop = verifier.verify_paired(
        manifest=manifest,
        parent_state={"t1": ["u1"], "p1": ["o1"]},
        candidate_state={"t1": ["u1"], "p1": ["o1"]},
        probes=probes,
        patch_id="p_noop",
    )
    assert cert_noop.verdict == "FAIL"
    assert "target_already_passed_on_parent" in cert_noop.reasons

    # Protected regression fails
    cert_reg = verifier.verify_paired(
        manifest=manifest,
        parent_state={"t1": [], "p1": ["o1"]},
        candidate_state={"t1": ["u1"], "p1": []},
        probes=probes,
        patch_id="p_reg",
    )
    assert cert_reg.verdict == "FAIL" and "protected_regression:p1" in cert_reg.reasons

    # Drift returns INCONCLUSIVE
    assert verifier.verify_paired(
        manifest=manifest,
        parent_state={"t1": [], "p1": ["o1"]},
        candidate_state={"t1": ["u1"], "p1": ["o1"]},
        probes=probes,
        patch_id="p_drift",
        parity_check=lambda: (False, "sync_lag"),
    ).verdict == "INCONCLUSIVE"


def test_closed_loop_coordinator_end_to_end_cycle() -> None:
    coord = ClosedLoopCoordinator()
    manifest = SnapshotManifest(
        run_id="r_coord", domain="retail", parent_version="1", parent_design_hash="h0",
        delta_versions={"orders": 1}, base_graph_hash="bg0", overlay_revision=0,
        valid_clock_iso=T2.isoformat(), policy_manifest_hash="pm0",
    )
    ev = LoopEvent(
        event_id="ev_sem_1", kind="TrajectoryFinding", domain="retail",
        actor="agent_1", authority="agent_verified", snapshot_hash=manifest.digest()[:16],
        capability="graph_chat", failure_signature="missing_join:Order->Customer",
    )
    out = coord.process_event(
        ev,
        manifest=manifest,
        baseline_passes=False,
        auth_ok=True,
        sync_fresh=True,
        witnesses=[
            WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p_join"}}, grounding_tier=2),
            WitnessSpec("dynamic", True, lambda: {"passed": False}),
        ],
        gate_builder=lambda dec: (
            {"join": [], "status": ["pending"]},
            {"join": ["u1"], "status": ["pending"]},
            [
                PairedProbe("t_join", "target", ["u1"], lambda s: s["join"]),
                PairedProbe("p_stat", "protected", ["pending"], lambda s: s["status"]),
            ],
            0,
        ),
    )
    assert out["intake"]["recorded"] is True
    assert out["decision"].status == "routed" and out["decision"].layer == "semantic"
    assert out["shadow_verified"] is True
    assert out["promotion_mode"] == "shadow_only"
    assert out["promotable"] is False
    assert out["certificate"].verdict == "PASS"
    assert out["certificate"].patch_id == "p_join"
    assert out["certificate"].event_id == "ev_sem_1"

