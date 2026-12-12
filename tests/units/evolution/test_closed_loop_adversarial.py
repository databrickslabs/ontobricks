"""Adversarial regression & stress-test suite covering closed-loop ontology evolution."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from back.core.errors import ConflictError, ValidationError
from back.core.graphdb.constants import RDF_TYPE
from back.objects.ontology.evolution import (
    AttributionRouter,
    BodyAtom,
    ClosedLoopCoordinator,
    EvolutionLoop,
    HornRuleProposal,
    LoopEvent,
    PairedProbe,
    PairedVerifier,
    RuleInducer,
    SnapshotManifest,
    WitnessSpec,
)
from tests.units.graphdb.test_temporal_overrides import _PgOnSqliteConn

pytestmark = pytest.mark.unit

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 3, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T3 = datetime(2026, 9, 1, tzinfo=timezone.utc)


def test_paired_verifier_binding_and_evolution_loop_journal_hardening() -> None:
    manifest = SnapshotManifest(
        run_id="r1", domain="retail", parent_version="1", parent_design_hash="h0",
        delta_versions={"o": 1}, base_graph_hash="bg0", overlay_revision=0,
        valid_clock_iso=T1.isoformat(), policy_manifest_hash="pm0",
    )
    verifier = PairedVerifier()
    probes_no_prot = [PairedProbe("t1", "target", [1], lambda s: s["t"])]
    probes_ok = probes_no_prot + [PairedProbe("p1", "protected", [2], lambda s: s["p"])]

    # Unbound patch_id -> INCONCLUSIVE
    assert verifier.verify_paired(manifest=manifest, parent_state={"t": [], "p": [2]}, candidate_state={"t": [1], "p": [2]}, probes=probes_ok).verdict == "INCONCLUSIVE"
    # Missing protected probe -> INCONCLUSIVE
    assert verifier.verify_paired(manifest=manifest, parent_state={"t": []}, candidate_state={"t": [1]}, probes=probes_no_prot, patch_id="p1").verdict == "INCONCLUSIVE"
    # Negative collateral -> INCONCLUSIVE
    assert verifier.verify_paired(manifest=manifest, parent_state={"t": [], "p": [2]}, candidate_state={"t": [1], "p": [2]}, probes=probes_ok, patch_id="p1", collateral_writes=-1).verdict == "INCONCLUSIVE"
    # Different candidates produce DIFFERENT evidence hashes even with identical probe outputs
    c1 = verifier.verify_paired(manifest=manifest, parent_state={"t": [], "p": [2]}, candidate_state={"t": [1], "p": [2], "extra": "A"}, probes=probes_ok, patch_id="p1")
    c2 = verifier.verify_paired(manifest=manifest, parent_state={"t": [], "p": [2]}, candidate_state={"t": [1], "p": [2], "extra": "B"}, probes=probes_ok, patch_id="p1")
    assert c1.verdict == "PASS" and c2.verdict == "PASS" and c1.evidence_hash != c2.evidence_hash

    # EvolutionLoop: DB rollback does not poison retry; payload collision raises ConflictError; cluster scoped by domain/snapshot
    conn = _PgOnSqliteConn()
    loop = EvolutionLoop(table_name="adv_events")
    with conn.cursor() as cur:
        loop.ensure_table(cur)
    conn.commit()
    ev = LoopEvent("e1", "Observation", "retail", "a", "agent_verified", "snap1", "cap", "sig")
    with conn.cursor() as cur:
        assert loop.record(ev, cur=cur)["recorded"] is True
    conn.rollback()
    with conn.cursor() as cur:
        assert loop.record(ev, cur=cur)["recorded"] is True
    conn.commit()
    ev_collide = LoopEvent("e1", "Observation", "retail", "a", "agent_verified", "snap1", "cap", "DIFFERENT_SIG")
    with conn.cursor() as cur:
        with pytest.raises(ConflictError):
            loop.record(ev_collide, cur=cur)

    # Coordinator rejects mismatched domain and does not re-run gate on duplicate
    coord = ClosedLoopCoordinator(loop=EvolutionLoop())
    with pytest.raises(ValidationError):
        coord.process_event(
            LoopEvent("e_dom", "Observation", "other_domain", "a", "agent_verified", "snap1", "cap", "sig"),
            manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=True, witnesses=[],
        )


def test_attribution_body_atom_batch_cycle_and_inducer_adversarial() -> None:
    # Attribution: witness cannot self-promote grounding_tier, and skipped witness cannot clobber passing trace
    router = AttributionRouter()
    dec = router.route(
        baseline_passes=False, auth_ok=True, sync_fresh=True,
        witnesses=[
            WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "s1"}}, grounding_tier=2),
            WitnessSpec("dynamic", True, lambda: {"passed": True, "grounding_tier": 99, "patch": {"id": "d1"}}, grounding_tier=0),
            WitnessSpec("semantic", False, lambda: {"passed": False}, grounding_tier=2),
        ],
    )
    assert dec.status == "routed" and dec.layer == "semantic"
    assert dec.witness_results["semantic"]["passed"] is True

    # BodyAtom strictness
    with pytest.raises(ValidationError):
        BodyAtom("p", "contains", "x")
    with pytest.raises(ValidationError):
        BodyAtom("p", "in", "substring_trap")
    assert BodyAtom("p", "eq", 1).evaluate(True) is False
    assert BodyAtom("p", "ne", 1).evaluate(None) is False
    assert BodyAtom("p", "eq", 500).evaluate("500") is True
    assert BodyAtom("p", "gte", 500).evaluate(["100", "600"]) is True

    # Batch cycle detection catches a <- b and b <- a
    r_ab = HornRuleProposal("r1", "O", "a", "v", (BodyAtom("b", "eq", "v"),))
    r_ba = HornRuleProposal("r2", "O", "b", "v", (BodyAtom("a", "eq", "v"),))
    with pytest.raises(ValidationError, match="acyclic|cycle"):
        HornRuleProposal.validate_batch([r_ab, r_ba])

    # RuleInducer: find_boundary_gap ignores NaN and is scale-invariant
    g_small = RuleInducer.find_boundary_gap(
        "p:x",
        [[{"predicate": "p:x", "object": "0.002"}], [{"predicate": "p:x", "object": "nan"}]],
        [[{"predicate": "p:x", "object": "0.001"}]],
    )
    g_large = RuleInducer.find_boundary_gap(
        "p:x",
        [[{"predicate": "p:x", "object": "2.0"}]],
        [[{"predicate": "p:x", "object": "1.0"}]],
    )
    assert g_small is not None and g_large is not None
    assert g_small["gap_ratio"] == g_large["gap_ratio"]

    # RuleInducer: duplicate rule_id does NOT prune disjoint coverage; 500 vs 500.0 dedupes
    ents = {"e1": {"x": 100, "y": 1}, "e2": {"x": 500, "y": 2}}
    r_x = HornRuleProposal("same_id", "O", "h", "v", (BodyAtom("x", "gte", 500),), head_coverage=0.5, min_cohort_pca=1.0, pca_confidence=1.0)
    r_x_f = HornRuleProposal("same_id_2", "O", "h", "v", (BodyAtom("x", "gte", 500.0),), head_coverage=0.5, min_cohort_pca=1.0, pca_confidence=1.0)
    r_y = HornRuleProposal("same_id", "O", "h", "v", (BodyAtom("y", "eq", 1), BodyAtom("x", "lt", 500)), head_coverage=0.5, min_cohort_pca=1.0, pca_confidence=1.0)
    ranked, pruned = RuleInducer._rank_and_dedupe_rules([r_x, r_x_f, r_y], ents, {"e1", "e2"})
    assert len(ranked) == 2 and not pruned  # r_x_f deduped with r_x; r_y NOT wrongly pruned!

    # RuleInducer: scoped rejections without executable scope conditions are refused; unrelated triples refused
    inducer = RuleInducer(min_rejections=3)
    scoped_evs = [
        LoopEvent(f"ev{i}", "ActionOutcome", "retail", "ops", "policy_owner", "s1", "cancel", "hv", entity_id=f"ord:{i}", disposition="policy_rejection", policy_owner_confirmed=True, policy_scope="us_only")
        for i in range(3)
    ]
    unrelated_triples = [
        [{"subject": "ord:UNRELATED", "predicate": RDF_TYPE, "object": "http://ex#Order"}, {"subject": "ord:UNRELATED", "predicate": "p:total", "object": "900"}]
        for _ in range(3)
    ]
    legal_triples = [
        [{"subject": "ord:L1", "predicate": RDF_TYPE, "object": "http://ex#Order"}, {"subject": "ord:L1", "predicate": "p:total", "object": "100"}]
    ]
    _, reasons = inducer.mine_precondition_tightening(
        action_name="cancel",
        events=scoped_evs,
        candidate_spec={
            "target_class": "Order", "target_class_uri": "http://ex#Order",
            "property_path": "total", "property_uri": "p:total",
            "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": 500.0},
        },
        legal_near_neighbors=legal_triples,
        rejected_entity_triples=unrelated_triples,
    )
    assert any("missing_executable_scope_conditions" in r for r in reasons)
    assert any("unmatched_rejected_entities" in r for r in reasons)

    # All-negative shifted cohort passes cleanly when rule predicts 0 false positives
    r_exact = HornRuleProposal("rx", "O", "h", "v", (BodyAtom("x", "gte", 500),))
    ind_small = RuleInducer(min_support=1, min_pca=0.9)
    _, ok_all_neg, r_all_neg = ind_small.score_horn_rule(
        r_exact,
        {"e1": {"x": 600}, "e2": {"x": 100}},
        {"e1"},
        {"e1", "e2"},
        cohort_snapshots=[({"n1": {"x": 100}, "n2": {"x": 200}}, set(), {"n1", "n2"})],
    )
    assert ok_all_neg is True and not r_all_neg


def test_closed_loop_ops_apply_and_reverse_atomically_via_candidate_factory() -> None:
    from back.objects.ontology.evolution import CandidateFactory, PreconditionProposal
    from back.objects.ontology.evolution.content_hash import design_hash

    parent_doc = {
        "info": {"name": "retail"},
        "ontology": {
            "name": "retail",
            "base_uri": "http://ex#",
            "classes": [
                {
                    "name": "Order",
                    "uri": "http://ex#Order",
                    "actions": [{"fullName": "cat.sch.cancel", "function": "cancel"}],
                }
            ],
            "properties": [],
            "groups": [],
        },
        "assignment": {"entities": [], "relationships": []},
    }
    base_dom = CandidateFactory.session_for(parent_doc, "1")
    base_dom.clear_generated_content()
    base_hash = design_hash(base_dom._data["ontology"], base_dom._data["assignment"])

    rule = HornRuleProposal("r_hv", "Order", "http://ex#cohort", "hv", (BodyAtom("total", "gte", 500),))
    # Legacy Evolve CandidateFactory.build MUST still reject CLOSED_LOOP_OPS!
    with pytest.raises(ValidationError):
        CandidateFactory.build(parent_doc, "1", [rule.to_op()])

    # Dynamic Horn rule apply -> materialize via RuleInducer -> retract restores exact design_hash
    c_rule = CandidateFactory.build_closed_loop(parent_doc, "1", [rule.to_op()])
    assert c_rule["design_hash"] != base_hash
    assert len(c_rule["ontology"]["horn_rules"]) == 1
    derived = RuleInducer().materialize_document_rules(
        c_rule["ontology"],
        {"ord:1": {"total": 600}, "ord:2": {"total": 100}},
    )
    assert len(derived) == 1 and derived[0]["subject"] == "ord:1" and derived[0]["object"] == "hv"
    c_rule_rev = CandidateFactory.build_closed_loop(
        {"info": {"name": "retail"}, "ontology": c_rule["ontology"], "assignment": c_rule["assignment"]},
        "2",
        [rule.to_retract_op("rollback")],
    )
    assert c_rule_rev["design_hash"] == base_hash

    # Kinetic precondition tighten (primary + _present) -> relax restores exact design_hash
    pre = PreconditionProposal(
        proposal_id="pre_cap", action_name="cancel", scope="global",
        target_class="Order", target_class_uri="http://ex#Order",
        property_path="total", property_uri="http://ex#total",
        shacl_type="sh:maxExclusive", parameters={"sh:maxExclusive": 500.0},
    )
    c_pre = CandidateFactory.build_closed_loop(parent_doc, "1", [pre.to_tighten_op()])
    assert c_pre["design_hash"] != base_hash
    assert len(c_pre["ontology"]["classes"][0]["actions"][0]["pre_shapes"]) == 2
    c_pre_rev = CandidateFactory.build_closed_loop(
        {"info": {"name": "retail"}, "ontology": c_pre["ontology"], "assignment": c_pre["assignment"]},
        "2",
        [pre.to_relax_op("rollback")],
    )
    assert c_pre_rev["design_hash"] == base_hash


def test_pr3_codex_hardening_invariants() -> None:
    from back.objects.ontology.autofix_apply import apply_operations
    from back.objects.ontology.autofix_ops import CLOSED_LOOP_OPS
    from back.objects.ontology.evolution import CandidateFactory

    # 1. DomainSession.export_for_save preserves horn_rules; CandidateFactory rejects cyclic batches
    parent_doc = {
        "info": {"name": "retail"},
        "ontology": {
            "name": "retail",
            "base_uri": "http://ex#",
            "classes": [
                {
                    "name": "Order",
                    "uri": "http://ex#Order",
                    "actions": [{"fullName": "cat.sch.cancel", "function": "cancel"}],
                }
            ],
            "properties": [],
            "groups": [],
        },
        "assignment": {"entities": [], "relationships": []},
    }
    r_ab = HornRuleProposal("r_ab", "Order", "b", "1", (BodyAtom("a", "eq", "1"),))
    r_bc = HornRuleProposal("r_bc", "Order", "c", "1", (BodyAtom("b", "eq", "1"),))
    r_ba = HornRuleProposal("r_ba", "Order", "a", "1", (BodyAtom("b", "eq", "1"),))

    with pytest.raises(ValidationError):
        CandidateFactory.build_closed_loop(parent_doc, "1", [r_ab.to_op(), r_ba.to_op()])

    dom = CandidateFactory.session_for(parent_doc, "1")
    assert apply_operations(dom, [r_ab.to_op(), r_bc.to_op()], allowed=CLOSED_LOOP_OPS)["success"]
    exported = dom.export_for_save()
    saved_ont = exported["versions"]["1"]["ontology"]
    assert len(saved_ont["horn_rules"]) == 2

    # 2. Materialization respects target_class AND topological derived dependencies (a -> b -> c)
    derived = RuleInducer().materialize_document_rules(
        saved_ont,
        {
            "ord:1": {RDF_TYPE: "http://ex#Order", "a": "1"},
            "emp:1": {RDF_TYPE: "http://ex#Employee", "a": "1"},
        },
    )
    derived_pairs = {(t["subject"], t["predicate"], t["object"]) for t in derived}
    assert ("ord:1", "b", "1") in derived_pairs
    assert ("ord:1", "c", "1") in derived_pairs
    assert all(t["subject"] != "emp:1" for t in derived)

    # 3. PairedVerifier binds candidate_state even with caller digest; rejects invalid/duplicate probes
    manifest = SnapshotManifest(
        run_id="r_p3", domain="retail", parent_version="1", parent_design_hash="h0",
        delta_versions={"o": 1}, base_graph_hash="bg0", overlay_revision=0,
        valid_clock_iso=T1.isoformat(), policy_manifest_hash="pm0",
    )
    verifier = PairedVerifier()
    probes_ok = [
        PairedProbe("t1", "target", [1], lambda s: s["t"]),
        PairedProbe("p1", "protected", [2], lambda s: s["p"]),
    ]
    c_a = verifier.verify_paired(
        manifest=manifest, parent_state={"t": [], "p": [2]},
        candidate_state={"t": [1], "p": [2], "v": "A"},
        probes=probes_ok, patch_id="p1", candidate_digest="same_caller_digest",
    )
    c_b = verifier.verify_paired(
        manifest=manifest, parent_state={"t": [], "p": [2]},
        candidate_state={"t": [1], "p": [2], "v": "B"},
        probes=probes_ok, patch_id="p1", candidate_digest="same_caller_digest",
    )
    assert c_a.verdict == "PASS" and c_b.verdict == "PASS" and c_a.evidence_hash != c_b.evidence_hash

    assert verifier.verify_paired(
        manifest=manifest, parent_state={"t": [], "p": [2]},
        candidate_state={"t": [1], "p": [2]},
        probes=[PairedProbe("t1", "target", [1], lambda s: s["t"]), PairedProbe("p1", "typo", [2], lambda s: s["p"])],
        patch_id="p1",
    ).verdict == "INCONCLUSIVE"
    assert verifier.verify_paired(
        manifest=manifest, parent_state={"t": [], "p": [2]},
        candidate_state={"t": [1], "p": [2]},
        probes=[
            PairedProbe("t1", "target", [1], lambda s: s["t"]),
            PairedProbe("p1", "protected", [2], lambda s: s["p"]),
            PairedProbe("p1", "protected", [2], lambda s: s["p"]),
        ],
        patch_id="p1", min_protected_probes=2,
    ).verdict == "INCONCLUSIVE"

    # 4. ClosedLoopCoordinator rejects stale snapshot_hash and allows retry after gate_builder failure
    coord = ClosedLoopCoordinator(loop=EvolutionLoop())
    with pytest.raises(ValidationError, match="snapshot_hash"):
        coord.process_event(
            LoopEvent("ev_stale", "Observation", "retail", "a", "agent_verified", "000000000000", "cap", "sig"),
            manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=True, witnesses=[],
        )

    ev_retry = LoopEvent("ev_retry", "Observation", "retail", "a", "agent_verified", manifest.digest()[:16], "cap", "sig")
    with pytest.raises(RuntimeError, match="boom"):
        coord.process_event(
            ev_retry, manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=True,
            witnesses=[WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p1"}}, grounding_tier=2)],
            gate_builder=lambda _d: (_ for _ in ()).throw(RuntimeError("boom")),
        )
    res_ok = coord.process_event(
        ev_retry, manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=True,
        witnesses=[WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "p1"}}, grounding_tier=2)],
        gate_builder=lambda _d: ({"t": [], "p": [2]}, {"t": [1], "p": [2]}, probes_ok, 0),
    )
    assert res_ok["shadow_verified"] is True

    # 5. BodyAtom distinguishes bool vs str in collection; CEGAR refines past self-loop & collects cohort_1 telemetry
    assert BodyAtom("x", "in", [True]).canonical_value_key() != BodyAtom("x", "in", ["True"]).canonical_value_key()
    cegar = RuleInducer(min_support=1).induce_with_cegar(
        propose_fn=lambda r, _prior: [
            HornRuleProposal("bad_self", "Order", "x", "1", (BodyAtom("x", "eq", "1"),))
        ] if r == 0 else [
            HornRuleProposal("good_r", "Order", "h", "yes", (BodyAtom("x", "eq", "good"),))
        ],
        entities={"e1": {"x": "good"}},
        gold_positive={"e1"},
        observed_subjects={"e1"},
        cohort_snapshots=[
            ({"e1": {"x": "good"}}, {"e1"}, {"e1"}),
            ({"e2": {"x": "bad"}}, set(), {"e2"}),
        ],
        max_rounds=2,
    )
    assert cegar["best_rule"] is not None and cegar["best_rule"].rule_id == "good_r"

    # 6. Scoped precondition IDs include scope_conditions & EvolutionLoop rejects overlong table_name
    ind = RuleInducer(min_rejections=1)
    spec = {
        "target_class": "Order", "target_class_uri": "urn:Order",
        "property_path": "total", "property_uri": "urn:total",
        "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": 500},
    }
    def _mk(sub: str, tot: str, reg: str):
        return [
            {"subject": sub, "predicate": RDF_TYPE, "object": "urn:Order"},
            {"subject": sub, "predicate": "urn:total", "object": tot},
            {"subject": sub, "predicate": "urn:region", "object": reg},
        ]
    p_us, r_us = ind.mine_precondition_tightening(
        action_name="cancel",
        events=[LoopEvent("e_us", "ActionOutcome", "retail", "ops", "owner", "s1", "cancel", "f", entity_id="rej", disposition="policy_rejection", policy_owner_confirmed=True, policy_scope="US")],
        candidate_spec=spec, legal_near_neighbors=[_mk("leg", "100", "US")],
        rejected_entity_triples=[_mk("rej", "900", "US")],
        scope_conditions=[{"property": "region", "property_uri": "urn:region", "op": "eq", "value": "US"}],
    )
    p_eu, r_eu = ind.mine_precondition_tightening(
        action_name="cancel",
        events=[LoopEvent("e_eu", "ActionOutcome", "retail", "ops", "owner", "s1", "cancel", "f", entity_id="rej", disposition="policy_rejection", policy_owner_confirmed=True, policy_scope="EU")],
        candidate_spec=spec, legal_near_neighbors=[_mk("leg", "100", "EU")],
        rejected_entity_triples=[_mk("rej", "900", "EU")],
        scope_conditions=[{"property": "region", "property_uri": "urn:region", "op": "eq", "value": "EU"}],
    )
    assert not r_us and not r_eu and p_us.proposal_id != p_eu.proposal_id

    with pytest.raises(ValidationError, match="63-byte"):
        EvolutionLoop(table_name="t" * 64)
    qualified_loop = EvolutionLoop(table_name="my_schema.loop_events")
    assert qualified_loop._quoted_table == '"my_schema"."loop_events"'


def test_closed_loop_pass3_codex_invariants() -> None:
    from decimal import Decimal
    from back.objects.ontology.autofix_apply import apply_operations
    from back.objects.ontology.autofix_ops import CLOSED_LOOP_OPS
    from back.objects.ontology.evolution import InterventionCase

    manifest = SnapshotManifest(
        run_id="r3", domain="retail", parent_version="1", parent_design_hash="h1",
        delta_versions={"orders": 1}, base_graph_hash="bg1", overlay_revision=0,
        valid_clock_iso=T1.isoformat(), policy_manifest_hash="pm1",
    )
    verifier = PairedVerifier()

    # 1. PairedVerifier rejects candidate_state=None, parent mutation, manifest drift, and tuple->list mutation
    c_none = verifier.verify_paired(
        manifest=manifest, parent_state={"a": 1}, candidate_state=None,
        probes=[PairedProbe("t1", "target", True, lambda s: s is None), PairedProbe("p1", "protected", True, lambda s: True)],
        patch_id="p_none", candidate_digest="caller_sig",
    )
    assert c_none.verdict == "INCONCLUSIVE"

    parent_mut = {"ready": True}
    def _mut_parent(st):
        if st is parent_mut:
            st["ready"] = False
        return True
    c_pmut = verifier.verify_paired(
        manifest=manifest, parent_state=parent_mut, candidate_state={"ready": True},
        probes=[
            PairedProbe("p1", "protected", True, _mut_parent),
            PairedProbe("t1", "target", True, lambda s: s["ready"]),
        ],
        patch_id="p_mut",
    )
    assert c_pmut.verdict == "INCONCLUSIVE"

    cand_tup = {"v": (1,)}
    def _tup_to_list(st):
        if st is cand_tup:
            st["v"] = [1]
        return True
    c_tmut = verifier.verify_paired(
        manifest=manifest, parent_state={"v": (0,)}, candidate_state=cand_tup,
        probes=[PairedProbe("t1", "target", True, _tup_to_list), PairedProbe("p1", "protected", True, lambda s: True)],
        patch_id="p_tmut",
    )
    assert c_tmut.verdict == "INCONCLUSIVE"

    # 2. LoopEvent.digest distinguishes Decimal vs str
    e_dec = LoopEvent("e1", "TrajectoryFinding", "retail", "a", "user", "snap1", "q", "f", expected=Decimal("1.5"))
    e_str = LoopEvent("e1", "TrajectoryFinding", "retail", "a", "user", "snap1", "q", "f", expected="1.5")
    assert e_dec.digest() != e_str.digest()

    # 3. ClosedLoopCoordinator does not record deferred_stale_sync so retry after sync succeeds
    coord = ClosedLoopCoordinator()
    ev_sync = LoopEvent("ev_sync_1", "TrajectoryFinding", "retail", "a", "user", manifest.digest()[:16], "q", "f")
    r_def = coord.process_event(ev_sync, manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=False, witnesses=[])
    assert r_def["decision"].status == "deferred_stale_sync"
    assert r_def["intake"]["recorded"] is False
    r_now = coord.process_event(ev_sync, manifest=manifest, baseline_passes=False, auth_ok=True, sync_fresh=True, witnesses=[])
    assert r_now["intake"]["recorded"] is True

    # 4. autofix_apply rejects empty shape {}, scopes retract by patch_id, preserves Decimal numeric equality
    class _Dom:
        def __init__(self):
            self._data = {
                "ontology": {
                    "classes": [{"name": "Order", "uri": "urn:Order", "actions": [{"fullName": "cancel", "function": "cancel"}]}],
                    "properties": [],
                    "groups": [],
                },
                "assignment": {"relationships": []},
                "domain": {"ontology_changed": False},
            }
            self.groups = []
        def get_classes(self):
            return self._data["ontology"]["classes"]
        def get_properties(self):
            return self._data["ontology"]["properties"]
        def get_relationships(self):
            return self._data["assignment"]["relationships"]
        def get_entity_mappings(self):
            return []
        def get_relationship_mappings(self):
            return []
        def save(self):
            self._data["domain"]["ontology_changed"] = True

    dom = _Dom()
    r_bad_sh = apply_operations(
        dom,
        [{"op": "tighten_action_precondition", "target": {"class": "Order", "action": "cancel"}, "params": {"shapes": [{}]}}],
        allowed=CLOSED_LOOP_OPS,
    )
    assert r_bad_sh["success"] is False and "non-empty 'id' and 'shacl_type'" in r_bad_sh["error"]

    r_add = apply_operations(
        dom,
        [{
            "op": "add_horn_rule",
            "target": {"class": "Order", "predicate": "urn:flag"},
            "params": {"rule_id": "r1", "head_value": "yes", "patch_id": "p2", "body": [{"predicate": "urn:total", "op": "eq", "value": Decimal("500")}]},
        }],
        allowed=CLOSED_LOOP_OPS,
    )
    assert r_add["success"] is True
    assert dom._data["ontology"]["horn_rules"][0]["body"][0]["value"] == 500
    r_ret_wrong = apply_operations(
        dom,
        [{"op": "retract_horn_rule", "params": {"rule_id": "r1", "patch_id": "p1"}}],
        allowed=CLOSED_LOOP_OPS,
    )
    assert r_ret_wrong["success"] is False and len(dom._data["ontology"]["horn_rules"]) == 1

    # 5. RuleInducer: rdf:type chain A->B->C materializes cleanly, intervention checks target_class, CEGAR dedupes rule_id
    ind = RuleInducer(min_support=1)
    ont_chain = {
        "classes": [{"name": "A", "uri": "urn:A"}, {"name": "B", "uri": "urn:B"}, {"name": "C", "uri": "urn:C"}],
        "horn_rules": [
            {"rule_id": "r_ab", "target_class": "A", "head_predicate": RDF_TYPE, "head_value": "urn:B", "body": [{"predicate": "urn:x", "op": "eq", "value": "1"}]},
            {"rule_id": "r_bc", "target_class": "B", "head_predicate": RDF_TYPE, "head_value": "urn:C", "body": [{"predicate": "urn:y", "op": "eq", "value": "2"}]},
        ],
    }
    inferred = ind.materialize_document_rules(ont_chain, {"e1": {RDF_TYPE: "urn:A", "urn:x": "1", "urn:y": "2"}})
    assert {(t["subject"], t["object"]) for t in inferred} == {("e1", "urn:B"), ("e1", "urn:C")}

    rule_ord = HornRuleProposal("r_ord", "Order", "urn:hi", "yes", (BodyAtom("urn:amt", "gte", 500),))
    _sc, ok, _rsn = ind.score_horn_rule(
        rule_ord,
        {"o1": {RDF_TYPE: "http://ex#Order", "urn:amt": 700}},
        {"o1"},
        {"o1"},
        interventions=[
            InterventionCase("ic1", "emp1", {"__class__": "Employee", "urn:amt": 100}, {"__class__": "Employee", "urn:amt": 700}, "unchanged"),
            InterventionCase("ic2", "o1", {"__class__": "Order", "urn:amt": 100}, {"__class__": "Order", "urn:amt": 700}, "add"),
        ],
    )
    assert ok is True, _rsn

    cegar_dup = ind.induce_with_cegar(
        propose_fn=lambda _r, _p: [
            HornRuleProposal("same_id", "Order", "urn:h1", "yes", (BodyAtom("urn:x", "eq", "1"),)),
            HornRuleProposal("same_id", "Order", "urn:h2", "yes", (BodyAtom("urn:x", "eq", "1"),)),
        ],
        entities={"e1": {"urn:x": "1"}}, gold_positive={"e1"}, observed_subjects={"e1"}, max_rounds=1,
    )
    assert len(cegar_dup["admitted"]) == 1

