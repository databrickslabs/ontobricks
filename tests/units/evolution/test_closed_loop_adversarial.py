"""Adversarial regression & stress-test suite covering all Codex-discovered SLCE v3 edge cases."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from back.core.errors import AuthorizationError, ConflictError, ValidationError
from back.core.graphdb.FactClaim import FactClaim
from back.core.graphdb.constants import RDF_TYPE
from back.core.graphdb.lakebase import _companion_ddl
from back.core.graphdb.lakebase.TemporalOverrides import TemporalOverrides
from back.core.w3c.shacl.SHACLService import SHACLService
from back.objects.digitaltwin.node import (
    ActionRequest,
    ActionSpec,
    GuardedActionService,
    NodeContextService,
)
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
from tests.units.evolution.test_closed_loop_engine import _PgOnSqliteConn

pytestmark = pytest.mark.unit

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 3, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T3 = datetime(2026, 9, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# 1. Bitemporal & Companion Adversarial Tests
# ---------------------------------------------------------------------------


def test_bitemporal_rejected_claim_does_not_close_prior_and_conflict_resolution_is_strict() -> None:
    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("adv_bt", base_table="base_t")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_t (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_t VALUES ('e1', 'p:zip', '10001')")
        cur.execute("INSERT INTO base_t VALUES ('e2', 'p:tag', 'alpha')")
        cur.execute("INSERT INTO base_t VALUES ('e2', 'p:tag', 'beta')")
        temp.ensure_tables(cur)

        # Equal-authority conflict A@80 vs B@80 on [T0, T2)
        r_a = temp.assert_claim(cur, FactClaim("d", "e1", "p:zip", "A", "evA", "verified_human", valid_from=T0, valid_to=T2))
        r_b = temp.assert_claim(cur, FactClaim("d", "e1", "p:zip", "B", "evB", "verified_human", valid_from=T0, valid_to=T2))
        assert r_a["status"] == "applied" and r_b["status"] == "conflict"
        cid = r_b["conflicts"][0]

        # Lower-authority C@60 explicitly superseding ONLY evA is blocked by B@80 -> MUST NOT close A!
        r_c = temp.assert_claim(
            cur,
            FactClaim("d", "e1", "p:zip", "C", "evC", "agent_verified", valid_from=T0, valid_to=T2, supersedes_evidence_id="evA"),
        )
        assert r_c["status"] == "superseded_by_higher_authority"
        rd_still_conflicted = temp.read_as_of(cur, "d", "e1", "p:zip", valid_time=T1)
        assert rd_still_conflicted["status"] == "conflict_suppressed"

        # resolve_conflict rejecting mismatched key
        with pytest.raises(ValidationError):
            temp.resolve_conflict(cur, cid, FactClaim("d", "other_e", "p:zip", "A", "evA", "verified_human", valid_from=T0, valid_to=T2))

        # resolve_conflict passing original winning claim value/evidence_id MUST NOT hit duplicate shortcut!
        res = temp.resolve_conflict(cur, cid, FactClaim("d", "e1", "p:zip", "A", "evA", "verified_human", valid_from=T0, valid_to=T2))
        assert res["status"] == "applied"
        assert temp.read_as_of(cur, "d", "e1", "p:zip", valid_time=T1)["values"] == ["A"]

        # Re-resolving already-resolved conflict raises ConflictError
        with pytest.raises(ConflictError):
            temp.resolve_conflict(cur, cid, FactClaim("d", "e1", "p:zip", "B", "evB2", "verified_human", valid_from=T0, valid_to=T2))

        # Backdating explicit recorded_rev is rejected
        with pytest.raises(ValidationError):
            temp.assert_claim(cur, FactClaim("d", "e1", "p:zip", "Z", "evZ", "system_of_record", valid_from=T0), recorded_rev=1)

        # Expired temporal override at T3 (status='empty') MUST NOT hide base data OR delete manual 'user' rows!
        cur.execute(
            f"INSERT INTO {temp.overrides_table} (subject, predicate, object, op, origin, change_id) "
            "VALUES ('e1', 'p:zip', 'MANUAL_USER', 'add', 'user', 'manual_edit_1')"
        )
        proj = temp.project_key(cur, "d", "e1", "p:zip", T3)
        assert proj["projected"] == "empty"
        cur.execute(f"SELECT op, object, change_id FROM {temp.overrides_table} WHERE subject='e1' AND predicate='p:zip'")
        ov_rows = cur.fetchall()
        assert ("del", "10001") not in [(r[0], r[1]) for r in ov_rows]
        assert ("add", "MANUAL_USER", "manual_edit_1") in ov_rows

        # Targeted multivalued retraction of 'alpha' preserves sibling base value 'beta'
        temp.assert_claim(
            cur,
            FactClaim("d", "e2", "p:tag", "alpha", "ev_mv_del", "system_of_record", valid_from=T0, is_functional=False, retract=True),
            project_at=T1,
        )
        eff_e2 = temp.effective_entity_state(cur, "d", "e2", ("p:tag",), valid_time=T1)
        assert eff_e2["p:tag"] == "beta"

        # Lower-authority multivalued reassertion cannot bypass stronger tombstone
        r_re = temp.assert_claim(
            cur,
            FactClaim("d", "e2", "p:tag", "alpha", "ev_mv_re", "agent_inferred", valid_from=T0, is_functional=False),
        )
        assert r_re["status"] == "superseded_by_higher_authority"

    # _companion_ddl asserted view restricts del rows to durable origins
    asserted_sql = _companion_ddl.union_view_sql("g_asserted", "g_sync", "g_ov", asserted=True)
    assert "d.op = 'del' AND d.origin IN ('user', 'agent_learning', 'action_outcome')" in asserted_sql


# ---------------------------------------------------------------------------
# 2. Kinetic Guard & NodeContextService Adversarial Tests
# ---------------------------------------------------------------------------


def test_guarded_action_token_replay_canonicalization_and_shacl_hardening() -> None:
    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("adv_kin", base_table="base_k")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_k (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_k VALUES ('ord:1', 'p:status', 'pending')")
        cur.execute("INSERT INTO base_k VALUES ('ord:1', 'p:total', '9007199254740992')")
        temp.ensure_tables(cur)

    svc = GuardedActionService(
        "adv_kin",
        temp,
        state_loader=lambda c, d, eid: temp.effective_entity_state(c, d, eid, ("p:status", "p:total"), valid_time=T1),
        triple_builder=lambda eid, st: [
            {"subject": eid, "predicate": RDF_TYPE, "object": "http://ex#Order"},
            *[{"subject": eid, "predicate": k, "object": str(v)} for k, v in st.items()],
        ],
        signing_secret="adv-secret",
    )
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
    conn.commit()

    spec = ActionSpec(
        name="cancel",
        target_class_uri="http://ex#Order",
        allowed_roles=("agent",),
        requires_confirmation=True,
        allowed_predicates=("p:status",),
        stage_effect=lambda st, args: [("ord:1", "p:status", "cancelled")],
    )
    args = {"reason": "ok"}
    exp = T1 + timedelta(seconds=60)
    tok = svc.issue_confirmation_token(
        domain="retail", entity_id="ord:1", actor="u1", action_name="cancel", args=args, expires_at=exp
    )

    # 1. Pipe-delimiter collision check: (domain="a", entity_id="b|c") != (domain="a|b", entity_id="c")
    t_pipe_1 = svc.issue_confirmation_token(domain="a", entity_id="b|c", actor="u1", action_name="cancel", args=args, expires_at=exp, nonce="n1")
    t_pipe_2 = svc.issue_confirmation_token(domain="a|b", entity_id="c", actor="u1", action_name="cancel", args=args, expires_at=exp, nonce="n1")
    assert t_pipe_1 != t_pipe_2

    # 2. Leading-zero expiry token replay (v1.0<exp>...) MUST be rejected!
    parts = tok.split(".")
    leading_zero_tok = f"v1.0{parts[1]}.{parts[2]}.{parts[3]}"
    r_ok = svc.execute(
        conn, spec,
        ActionRequest(
            "act_1", "retail", "cancel", "ord:1", "u1", ("agent",), args,
            confirmation_token=tok, confirmed_actor="u1", confirmed_action="cancel",
            confirmed_args_hash=ActionRequest.canonical_args_hash(args),
            confirmed_domain="retail", confirmed_entity_id="ord:1", valid_time=T1,
        ),
        now=T1,
    )
    assert r_ok["status"] == "committed"

    r_replay_zero = svc.execute(
        conn, spec,
        ActionRequest(
            "act_2", "retail", "cancel", "ord:1", "u1", ("agent",), args,
            confirmation_token=leading_zero_tok, confirmed_actor="u1", confirmed_action="cancel",
            confirmed_args_hash=ActionRequest.canonical_args_hash(args),
            confirmed_domain="retail", confirmed_entity_id="ord:1", valid_time=T1,
        ),
        now=T1,
    )
    assert r_replay_zero["status"] == "denied"
    assert r_replay_zero["reason"] == "invalid_confirmation_token_expiry"

    # 3. Changing valid_time on same action_id triggers ConflictError!
    with pytest.raises(ConflictError):
        svc.execute(
            conn, spec,
            ActionRequest(
                "act_1", "retail", "cancel", "ord:1", "u1", ("agent",), args,
                confirmation_token=tok, confirmed_actor="u1", confirmed_action="cancel",
                confirmed_args_hash=ActionRequest.canonical_args_hash(args),
                confirmed_domain="retail", confirmed_entity_id="ord:1", valid_time=T2,
            ),
            now=T1,
        )

    # 4. datetime vs str in args hash do NOT collide
    h_dt = ActionRequest.canonical_args_hash({"ts": T1})
    h_str = ActionRequest.canonical_args_hash({"ts": T1.isoformat()})
    assert h_dt != h_str

    # 5. Fail-closed SHACL checks
    triples = [
        {"subject": "ord:1", "predicate": RDF_TYPE, "object": "http://ex#Order"},
        {"subject": "ord:1", "predicate": "p:status", "object": "rejected"},
        {"subject": "ord:1", "predicate": "p:total", "object": "9007199254740992"},
        {"subject": "ord:1", "predicate": "p:dup", "object": "same"},
        {"subject": "ord:1", "predicate": "p:dup", "object": "same"},
    ]
    # Compound minCount + pattern MUST fail closed (not silently skip pattern)
    compound = {
        "id": "s_comp", "shacl_type": "sh:minCount",
        "target_class_uri": "http://ex#Order", "property_uri": "p:status",
        "parameters": {"sh:minCount": 1, "sh:pattern": "^approved$"},
    }
    assert "compound_shacl_shape" in GuardedActionService._check_shapes((compound,), triples, "ord:1", "http://ex#Order", "pre")

    # Wrong target_class_uri fails closed
    wrong_cls = SHACLService.create_shape(
        category="conformance", target_class="Other", target_class_uri="http://ex#Other",
        property_path="status", property_uri="p:status", shacl_type="sh:minCount", parameters={"sh:minCount": 1},
    )
    assert "target_class_mismatch" in GuardedActionService._check_shapes((wrong_cls,), triples, "ord:1", "http://ex#Order", "pre")

    # Malformed regex '[' fails closed
    bad_re = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="status", property_uri="p:status", shacl_type="sh:pattern", parameters={"sh:pattern": "["},
    )
    assert "invalid_shacl_pattern" in GuardedActionService._check_shapes((bad_re,), triples, "ord:1", "http://ex#Order", "pre")

    # Exact Decimal range check catches 9007199254740992 < 9007199254740993
    prec_shape = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="total", property_uri="p:total", shacl_type="sh:minInclusive",
        parameters={"sh:minInclusive": "9007199254740993"},
    )
    assert "shacl_violation" in GuardedActionService._check_shapes((prec_shape,), triples, "ord:1", "http://ex#Order", "pre")

    # Duplicate identical triples do NOT satisfy sh:minCount=2
    dup_shape = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="dup", property_uri="p:dup", shacl_type="sh:minCount", parameters={"sh:minCount": 2},
    )
    assert "shacl_violation" in GuardedActionService._check_shapes((dup_shape,), triples, "ord:1", "http://ex#Order", "pre")


@pytest.mark.asyncio
async def test_node_context_blocks_mismatched_guard_binding_and_replay_double_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    ncs_mod = sys.modules["back.objects.digitaltwin.node.NodeContextService"]
    uc_mock = AsyncMock(return_value={"success": True, "rows": []})
    monkeypatch.setattr(ncs_mod, "_invoke_uc_function", uc_mock)

    domain = MagicMock()
    domain.domain_folder = "retail"
    domain.info = {"name": "retail"}
    domain.get_classes.return_value = [
        {
            "name": "Order",
            "uri": "http://ex#Order",
            "actions": [
                {"fullName": "cat.sch.cancel", "function": "cancel"},
                {"fullName": "cat.sch.bad_pre", "function": "bad_pre", "pre_shapes": {"not": "a_list"}},
            ],
        }
    ]

    # Malformed dict pre_shapes MUST raise ValidationError, never silently dispatch!
    with pytest.raises(ValidationError, match="pre_shapes must be a list"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri="http://ex#Order/O1", action_full_name="cat.sch.bad_pre"
        )
    assert uc_mock.call_count == 0

    # Transactional guard: mismatched entity_id raises ValidationError; idempotent replay does NOT double-dispatch!
    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("adv_ncs", base_table="base_ncs")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_ncs (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_ncs VALUES ('http://ex#Order/O1', 'p:status', 'pending')")
        temp.ensure_tables(cur)
    svc = GuardedActionService(
        "adv_ncs", temp,
        state_loader=lambda c, d, eid: temp.effective_entity_state(c, d, eid, ("p:status",), valid_time=T1),
        triple_builder=lambda eid, st: [
            {"subject": eid, "predicate": RDF_TYPE, "object": "http://ex#Order"},
            *[{"subject": eid, "predicate": k, "object": str(v)} for k, v in st.items()],
        ],
        signing_secret="ncs-sec",
    )
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
    conn.commit()

    spec = ActionSpec(
        name="cat.sch.cancel", target_class_uri="http://ex#Order", allowed_roles=("agent",),
        requires_confirmation=False, allowed_predicates=("p:status",),
        stage_effect=lambda st, args: [("http://ex#Order/O1", "p:status", "cancelled")],
    )
    wrong_req = ActionRequest("a_wrong", "retail", "cat.sch.cancel", "http://ex#Order/OTHER", "u1", ("agent",))
    with pytest.raises(ValidationError, match="does not match|!= resolved entity"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri="http://ex#Order/O1", action_full_name="cat.sch.cancel",
            guard_service=svc, guard_conn=conn, action_spec=spec, action_request=wrong_req,
        )

    good_req = ActionRequest("a_replay_1", "retail", "cat.sch.cancel", "http://ex#Order/O1", "u1", ("agent",))
    r1 = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri="http://ex#Order/O1", action_full_name="cat.sch.cancel",
        guard_service=svc, guard_conn=conn, action_spec=spec, action_request=good_req,
    )
    r2 = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri="http://ex#Order/O1", action_full_name="cat.sch.cancel",
        guard_service=svc, guard_conn=conn, action_spec=spec, action_request=good_req,
    )
    assert r1["guard_receipt"]["idempotent_replay"] is False
    assert r2["status"] == "idempotent_replay"
    assert uc_mock.call_count == 1  # Dispatched ONCE, never twice on replay!


# ---------------------------------------------------------------------------
# 3. Evolution Algorithms Adversarial Tests
# ---------------------------------------------------------------------------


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


@pytest.mark.asyncio
async def test_node_context_pre_shapes_loads_triples_via_real_graph_backend_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise _load_entity_triples through GraphBackend.sql_table_reference + execute_query."""
    import sys

    ncs_mod = sys.modules["back.objects.digitaltwin.node.NodeContextService"]
    gas_mod = sys.modules["back.objects.digitaltwin.node.GuardedActionService"]
    uc_mock = AsyncMock(return_value={"success": True, "rows": []})
    monkeypatch.setattr(ncs_mod, "_invoke_uc_function", uc_mock)

    class _FakeGraphBackend:
        """Implements ONLY real GraphBackend methods (no nonexistent get_entity_triples)."""

        def __init__(self, rows):
            self._rows = rows
            self.queries = []

        def sql_table_reference(self, graph_name: str) -> str:
            return f'"{graph_name}"'

        def execute_query(self, query: str):
            self.queries.append(query)
            return list(self._rows)

    entity_uri = "http://ex#Order/O42"
    pre_pending = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="status", property_uri="http://ex#status",
        shacl_type="sh:pattern", parameters={"sh:pattern": "^pending$"}, shape_id="pre_pending",
    )
    domain = MagicMock()
    domain.domain_folder = "retail"
    domain.info = {"name": "retail"}
    domain.get_classes.return_value = [
        {
            "name": "Order",
            "uri": "http://ex#Order",
            "actions": [
                {"fullName": "cat.sch.cancel", "function": "cancel", "pre_shapes": [pre_pending]}
            ],
        }
    ]

    # 1. Passing entity loaded via real GraphBackend.execute_query -> allowed & dispatched!
    store_ok = _FakeGraphBackend([
        {"subject": entity_uri, "predicate": RDF_TYPE, "object": "http://ex#Order"},
        {"subject": entity_uri, "predicate": "http://ex#status", "object": "pending"},
    ])
    monkeypatch.setattr("back.core.graphdb.get_graphdb", lambda d, s: store_ok)
    monkeypatch.setattr(gas_mod, "effective_graph_query_table", lambda d, s, store=None: "g_retail_v1")

    res = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri=entity_uri, action_full_name="cat.sch.cancel"
    )
    assert res["success"] is True
    assert res["guard_receipt"]["status"] == "pre_verified"
    assert uc_mock.call_count == 1
    assert any("WHERE subject = 'http://ex#Order/O42'" in q for q in store_ok.queries)

    # 2. Failing entity loaded via real GraphBackend.execute_query -> blocked before dispatch!
    store_bad = _FakeGraphBackend([
        {"subject": entity_uri, "predicate": RDF_TYPE, "object": "http://ex#Order"},
        {"subject": entity_uri, "predicate": "http://ex#status", "object": "delivered"},
    ])
    monkeypatch.setattr("back.core.graphdb.get_graphdb", lambda d, s: store_bad)
    with pytest.raises(ValidationError, match="pre_shacl_violation"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri=entity_uri, action_full_name="cat.sch.cancel"
        )
    assert uc_mock.call_count == 1


def test_identifier_validation_and_missing_signing_secret_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        TemporalOverrides("bad; DROP TABLE users;--")

    temp = TemporalOverrides("safe_pref")
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        GuardedActionService("bad; --", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: [])

    monkeypatch.delenv("ONTOBRICKS_ACTION_SIGNING_SECRET", raising=False)
    svc = GuardedActionService("safe_pref", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: [])
    with pytest.raises(ValidationError, match="signing secret is not configured"):
        svc.issue_confirmation_token(
            domain="d", entity_id="e", actor="a", action_name="act", args={}
        )
