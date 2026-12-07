"""Unit tests for the Single-Layer Counterfactual Evolution (SLCE v2) closed-loop engine."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Tuple

from unittest.mock import AsyncMock, MagicMock

import pytest

from back.core.errors import AuthorizationError, ConflictError, ValidationError
from back.core.graphdb import FactClaim
from back.core.graphdb.constants import RDF_TYPE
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

pytestmark = pytest.mark.unit

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 3, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T3 = datetime(2026, 9, 1, tzinfo=timezone.utc)


class _PgOnSqliteCursor:
    """Thin PG->SQLite adapter so TemporalOverrides & GuardedActionService run cleanly offline."""

    def __init__(self, cur: sqlite3.Cursor) -> None:
        self._cur = cur
        self.rowcount = 0

    def __enter__(self) -> "_PgOnSqliteCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        self._cur.close()

    def execute(self, sql: str, params: Tuple[Any, ...] = ()) -> None:
        norm = sql.strip()
        upper = norm.upper()
        if upper.startswith("SET TRANSACTION ISOLATION") or upper.startswith("DO $$"):
            return
        if "FROM PG_PROC" in upper and "DIGEST" in upper:
            self._cur.execute("SELECT 1")
            self.rowcount = 1
            return
        sql_s = (
            sql.replace("%s", "?")
            .replace(
                "object_hash BYTEA GENERATED ALWAYS AS (    digest(coalesce(object, ''), 'sha256')  ) STORED,",
                "object_hash TEXT DEFAULT '',",
            )
            .replace(
                "PRIMARY KEY (subject, predicate, object_hash, op)",
                "PRIMARY KEY (subject, predicate, object, op)",
            )
            .replace(
                "ON CONFLICT (subject, predicate, object_hash, op)",
                "ON CONFLICT (subject, predicate, object, op)",
            )
            .replace("TIMESTAMPTZ", "TEXT")
            .replace("BIGINT", "INTEGER")
            .replace("BOOLEAN", "INTEGER")
            .replace("DOUBLE PRECISION", "REAL")
            .replace("DEFAULT now()", "DEFAULT ''")
            .replace("now()", "''")
            .replace("FOR UPDATE", "")
            .replace("DEFAULT TRUE", "DEFAULT 1")
            .replace("DEFAULT FALSE", "DEFAULT 0")
        )
        conv = tuple(
            p.isoformat() if isinstance(p, datetime) else (int(p) if isinstance(p, bool) else p)
            for p in params
        )
        self._cur.execute(sql_s, conv)
        self.rowcount = self._cur.rowcount

    def fetchone(self) -> Any:
        return self._cur.fetchone()

    def fetchall(self) -> List[Any]:
        rows = self._cur.fetchall()
        out = []
        for r in rows:
            vals = []
            for v in r:
                if isinstance(v, str) and len(v) >= 19 and v[4] == "-" and v[10] == "T":
                    try:
                        vals.append(datetime.fromisoformat(v))
                        continue
                    except ValueError:
                        pass
                vals.append(v)
            out.append(tuple(vals))
        return out


class _PgOnSqliteConn:
    def __init__(self) -> None:
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)

    def cursor(self) -> _PgOnSqliteCursor:
        return _PgOnSqliteCursor(self._conn.cursor())

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()


def test_bitemporal_split_retraction_conflict_resolution_and_rebuild() -> None:
    conn = _PgOnSqliteConn()
    cur = conn.cursor()
    cur.execute("CREATE TABLE base_triples (subject TEXT, predicate TEXT, object TEXT)")
    cur.execute("INSERT INTO base_triples VALUES ('user:1', 'retail:zip', '80279')")
    temp = TemporalOverrides("retail", base_table="base_triples")
    temp.ensure_tables(cur)

    # 0. Durable authority floor rejects unverified noise
    with pytest.raises(ValidationError):
        temp.assert_claim(
            cur,
            FactClaim(
                domain="retail", subject="user:1", predicate="retail:zip", object="00000",
                evidence_id="ev_bad", authority="unverified", valid_from=T0,
            ),
        )

    # 1. Initial claim for [T0, FAR_FUTURE)
    r1 = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail", subject="user:1", predicate="retail:zip", object="80279",
            evidence_id="ev1", authority="agent_verified", valid_from=T0,
        ),
        project_at=T2,
    )
    assert r1["status"] == "applied"

    # 2. Equal-authority retraction closes prior and suppresses base fallback!
    r_ret = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail", subject="user:1", predicate="retail:zip", object="80279",
            evidence_id="ev_ret1", authority="agent_verified", valid_from=T1, valid_to=T2,
            retract=True,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r_ret["status"] == "retracted"
    rd_ret = temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T1 + timedelta(days=5))
    assert rd_ret["status"] == "retracted"
    assert rd_ret["values"] == []
    eff_ret = temp.effective_entity_state(cur, "retail", "user:1", ("retail:zip",), valid_time=T1 + timedelta(days=5))
    assert "retail:zip" not in eff_ret  # Base fallback MUST be suppressed!

    # 3. Higher-authority middle correction for [T1, T2) splits tails cleanly
    r2 = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail", subject="user:1", predicate="retail:zip", object="10083",
            evidence_id="ev2", authority="verified_human", valid_from=T1, valid_to=T2,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r2["status"] == "applied"
    assert temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T0 + timedelta(days=1))["values"] == ["80279"]
    assert temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T1 + timedelta(days=5))["values"] == ["10083"]
    assert temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T2 + timedelta(days=5))["values"] == ["80279"]
    assert temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T1 + timedelta(days=5), recorded_rev=1)["values"] == ["80279"]

    # 4. Equal-authority incompatible claim creates FactConflict AND suppresses mapped fallback
    r3 = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail", subject="user:1", predicate="retail:zip", object="94107",
            evidence_id="ev3", authority="verified_human", valid_from=T1, valid_to=T2,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r3["status"] == "conflict"
    cid = r3["conflicts"][0]
    eff_conf = temp.effective_entity_state(cur, "retail", "user:1", ("retail:zip",), valid_time=T1 + timedelta(days=5))
    assert "retail:zip" not in eff_conf

    cur.execute(f"SELECT op, object FROM {temp.overrides_table} WHERE subject = 'user:1'")
    assert ("del", "80279") in cur.fetchall()

    # 5. Resolve conflict via resolve_conflict() closes BOTH competing versions and marks conflict resolved
    r_res = temp.resolve_conflict(
        cur,
        cid,
        FactClaim(
            domain="retail", subject="user:1", predicate="retail:zip", object="10001",
            evidence_id="ev_res", authority="verified_human", valid_from=T1, valid_to=T2,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r_res["status"] == "applied"
    assert temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T1 + timedelta(days=5))["values"] == ["10001"]
    cur.execute(f"SELECT disposition FROM {temp.conflicts_table} WHERE conflict_id = %s", (cid,))
    assert cur.fetchone()[0] == "resolved"

    # 6. Rebuild projection restores exact state after wiping overrides
    cur.execute(f"DELETE FROM {temp.overrides_table}")
    assert temp.rebuild_projection(cur, "retail", T2 + timedelta(days=5)) == 1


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


def test_guarded_action_service_fail_closed_security_and_idempotency() -> None:
    conn = _PgOnSqliteConn()
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_orders (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_orders VALUES ('ord:1', 'retail:status', 'pending')")
        cur.execute("INSERT INTO base_orders VALUES ('ord:1', 'retail:zip', '80279')")
        cur.execute("INSERT INTO base_orders VALUES ('ord:2', 'retail:status', 'delivered')")
        cur.execute("INSERT INTO base_orders VALUES ('ord:2', 'retail:zip', '80279')")
        cur.execute("INSERT INTO base_orders VALUES ('ord:no_total', 'retail:status', 'pending')")
        cur.execute("INSERT INTO base_orders VALUES ('ord:no_total', 'retail:zip', '80279')")
    conn.commit()

    temp = TemporalOverrides("retail", base_table="base_orders")

    def loader(cur: Any, domain: str, eid: str) -> Dict[str, Any]:
        return temp.effective_entity_state(
            cur, domain, eid, ("retail:status", "retail:zip", "retail:total"), valid_time=T2
        )

    def to_triples(eid: str, st: Dict[str, Any]) -> List[Dict[str, str]]:
        triples = [{"subject": eid, "predicate": RDF_TYPE, "object": "retail:Order"}]
        for p, v in st.items():
            if v is not None and str(v) != "":
                triples.append({"subject": eid, "predicate": p, "object": str(v)})
        return triples

    svc = GuardedActionService(
        "retail", temp, state_loader=loader, triple_builder=to_triples, signing_secret="test-secret"
    )
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
    conn.commit()

    pre_pending = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="retail:Order",
        property_path="status", property_uri="retail:status",
        shacl_type="sh:pattern", parameters={"sh:pattern": "^pending$"}, shape_id="pre_pending",
    )
    post_zip = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="retail:Order",
        property_path="zip", property_uri="retail:zip",
        shacl_type="sh:pattern", parameters={"sh:pattern": "^[0-9]{5}$"}, shape_id="post_zip",
    )
    spec = ActionSpec(
        name="modify_pending_order_address",
        target_class_uri="retail:Order",
        allowed_roles=("support_agent",),
        requires_confirmation=True,
        allowed_predicates=("retail:zip",),
        pre_shapes=(pre_pending,),
        post_shapes=(post_zip,),
        stage_effect=lambda st, args: [(args["order_id"], "retail:zip", args["zip"])],
    )

    def make_req(aid: str, eid: str, args: Dict[str, Any], *, token: str = "", exp: datetime = T3) -> ActionRequest:
        tok = token or svc.issue_confirmation_token(
            domain="retail", entity_id=eid, actor="agent_1", action_name=spec.name, args=args, expires_at=exp
        )
        return ActionRequest(
            action_id=aid, domain="retail", action_name=spec.name, entity_id=eid,
            actor="agent_1", actor_roles=("support_agent",), args=args,
            confirmation_token=tok, confirmed_actor="agent_1", confirmed_action=spec.name,
            confirmed_args_hash=ActionRequest.canonical_args_hash(args),
            confirmed_domain="retail", confirmed_entity_id=eid, valid_time=T1,
        )

    # 1. Fail-closed on empty post-state zip="" (cannot bypass sh:pattern via missing triple!)
    r_empty_zip = svc.execute(conn, spec, make_req("a_empty_zip", "ord:1", {"order_id": "ord:1", "zip": ""}), now=T2)
    assert r_empty_zip["status"] == "denied"
    assert "post_missing_required_property" in r_empty_zip["reason"]

    # 2. Fail-closed on missing retail:total when learned sh:maxExclusive cap applies!
    cap_shape = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="retail:Order",
        property_path="total", property_uri="retail:total",
        shacl_type="sh:maxExclusive", parameters={"sh:maxExclusive": 500.0}, shape_id="pre_cap",
    )
    r_missing_tot = svc.execute(
        conn, spec, make_req("a_no_tot", "ord:no_total", {"order_id": "ord:no_total", "zip": "10083"}),
        extra_pre_shapes=(cap_shape,), now=T2,
    )
    assert r_missing_tot["status"] == "denied"
    assert "pre_missing_required_property" in r_missing_tot["reason"]

    # 3. Fail-closed on compound shape containing unsupported sh:datatype parameter!
    compound_bad = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="retail:Order",
        property_path="zip", property_uri="retail:zip",
        shacl_type="sh:minCount", parameters={"sh:minCount": 1, "sh:datatype": "xsd:integer"},
        shape_id="compound_bad",
    )
    r_compound = svc.execute(
        conn, spec, make_req("a_comp", "ord:1", {"order_id": "ord:1", "zip": "10083"}),
        extra_pre_shapes=(compound_bad,), now=T2,
    )
    assert r_compound["status"] == "denied"
    assert "pre_unsupported_shacl_params" in r_compound["reason"]

    # 4. Expired confirmation token rejected
    r_exp = svc.execute(
        conn, spec, make_req("a_exp", "ord:1", {"order_id": "ord:1", "zip": "10083"}, exp=T0), now=T2
    )
    assert r_exp["status"] == "denied" and r_exp["reason"] == "confirmation_token_expired"

    # 5. Cross-entity confirmation token replay rejected
    args_for_1 = {"order_id": "ord:1", "zip": "10083"}
    tok_for_2 = svc.issue_confirmation_token(
        domain="retail", entity_id="ord:2", actor="agent_1", action_name=spec.name, args=args_for_1, expires_at=T3
    )
    r_cross = svc.execute(conn, spec, make_req("a_cross", "ord:1", args_for_1, token=tok_for_2), now=T2)
    assert r_cross["status"] == "denied" and r_cross["reason"] == "confirmation_token_signature_mismatch"

    # 6. Valid commit + single-use token replay blocked + exact action_id replay ok + payload collision -> ConflictError
    req_ok = make_req("act_ok_1", "ord:1", args_for_1)
    r_ok = svc.execute(conn, spec, req_ok, now=T2)
    assert r_ok["status"] == "committed" and r_ok["idempotent_replay"] is False

    # Reusing the same confirmation token under a new action_id MUST be denied!
    req_tok_replay = make_req("act_ok_2", "ord:1", args_for_1, token=req_ok.confirmation_token)
    r_tok_rep = svc.execute(conn, spec, req_tok_replay, now=T2)
    assert r_tok_rep["status"] == "denied" and r_tok_rep["reason"] == "confirmation_token_replayed"

    # Exact replay of act_ok_1 returns cached receipt
    r_rep = svc.execute(conn, spec, req_ok, now=T2)
    assert r_rep["status"] == "committed" and r_rep["idempotent_replay"] is True

    # Reusing act_ok_1 with different args MUST raise ConflictError!
    with pytest.raises(ConflictError):
        svc.execute(conn, spec, make_req("act_ok_1", "ord:1", {"order_id": "ord:1", "zip": "94107"}), now=T2)

    assert svc.llm_calls == 0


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


@pytest.mark.asyncio
async def test_node_context_invoke_action_wired_to_guarded_action_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    ncs_mod = sys.modules["back.objects.digitaltwin.node.NodeContextService"]

    uc_mock = AsyncMock(return_value={"success": True, "rows": []})
    monkeypatch.setattr(ncs_mod, "_invoke_uc_function", uc_mock)

    pre_pending = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://retail#Order",
        property_path="status", property_uri="http://retail#status",
        shacl_type="sh:pattern", parameters={"sh:pattern": "^pending$"}, shape_id="pre_pending",
    )
    domain = MagicMock()
    domain.domain_folder = "retail"
    domain.info = {"name": "retail"}
    domain.get_classes.return_value = [
        {
            "name": "Order",
            "uri": "http://retail#Order",
            "actions": [
                {
                    "fullName": "cat.sch.cancel_order",
                    "function": "cancel_order",
                    "pre_shapes": [pre_pending],
                }
            ],
        }
    ]
    entity_uri = "http://retail#Order/ORD1"

    # 1. Lightweight SHACL pre-guard blocks delivered order BEFORE UC function runs!
    with pytest.raises(ValidationError, match="pre_shacl_violation"):
        await NodeContextService.invoke_action(
            domain,
            MagicMock(),
            entity_uri=entity_uri,
            action_full_name="cat.sch.cancel_order",
            entity_triples=[
                {"subject": entity_uri, "predicate": RDF_TYPE, "object": "http://retail#Order"},
                {"subject": entity_uri, "predicate": "http://retail#status", "object": "delivered"},
            ],
        )
    uc_mock.assert_not_called()

    # 2. Lightweight SHACL pre-guard passes pending order and attaches guard_receipt!
    res_light = await NodeContextService.invoke_action(
        domain,
        MagicMock(),
        entity_uri=entity_uri,
        action_full_name="cat.sch.cancel_order",
        entity_triples=[
            {"subject": entity_uri, "predicate": RDF_TYPE, "object": "http://retail#Order"},
            {"subject": entity_uri, "predicate": "http://retail#status", "object": "pending"},
        ],
    )
    assert res_light["guard_receipt"]["status"] == "pre_verified"
    assert res_light["guard_receipt"]["llm_calls"] == 0
    assert uc_mock.await_count == 1

    # 3. Full transactional GuardedActionService blocks unauthorized actor (AuthorizationError)
    #    and commits authorized + confirmed pending order atomically!
    conn = _PgOnSqliteConn()
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_o (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_o VALUES (%s, 'http://retail#status', 'pending')", (entity_uri,))
    conn.commit()
    temp = TemporalOverrides("retail_ncs", base_table="base_o")
    svc = GuardedActionService(
        "retail_ncs",
        temp,
        state_loader=lambda c, d, e: temp.effective_entity_state(c, d, e, ("http://retail#status",), valid_time=T2),
        triple_builder=lambda e, st: [{"subject": e, "predicate": RDF_TYPE, "object": "http://retail#Order"}]
        + [{"subject": e, "predicate": p, "object": str(v)} for p, v in st.items()],
        signing_secret="ncs-secret",
    )
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
    conn.commit()
    spec = ActionSpec(
        name="cat.sch.cancel_order",
        target_class_uri="http://retail#Order",
        allowed_roles=("support_agent",),
        requires_confirmation=True,
        allowed_predicates=("http://retail#status",),
        pre_shapes=(),
        post_shapes=(),
        stage_effect=lambda st, args: [(entity_uri, "http://retail#status", "cancelled")],
    )
    args = {"order_id": entity_uri}
    bad_req = ActionRequest(
        action_id="ncs_bad_role", domain="retail", action_name=spec.name, entity_id=entity_uri,
        actor="viewer_1", actor_roles=("read_only",), args=args, valid_time=T2,
    )
    with pytest.raises(AuthorizationError, match="unauthorized_actor"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri=entity_uri, action_full_name=spec.name,
            guard_service=svc, guard_conn=conn, action_spec=spec, action_request=bad_req,
        )
    assert uc_mock.await_count == 1  # Still not called!

    live_exp = datetime.now(timezone.utc) + timedelta(minutes=5)
    tok = svc.issue_confirmation_token(
        domain="retail", entity_id=entity_uri, actor="agent_1", action_name=spec.name, args=args, expires_at=live_exp
    )
    ok_req = ActionRequest(
        action_id="ncs_ok_1", domain="retail", action_name=spec.name, entity_id=entity_uri,
        actor="agent_1", actor_roles=("support_agent",), args=args,
        confirmation_token=tok, confirmed_actor="agent_1", confirmed_action=spec.name,
        confirmed_args_hash=ActionRequest.canonical_args_hash(args),
        confirmed_domain="retail", confirmed_entity_id=entity_uri, valid_time=T2,
    )
    res_full = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri=entity_uri, action_full_name=spec.name,
        guard_service=svc, guard_conn=conn, action_spec=spec, action_request=ok_req,
    )
    assert res_full["guard_receipt"]["status"] == "committed"
    assert uc_mock.await_count == 2

