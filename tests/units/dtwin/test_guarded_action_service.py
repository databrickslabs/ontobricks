"""Unit and adversarial tests for GuardedActionService and NodeContextService guard wiring."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock

import pytest

from back.core.errors import ConflictError, ValidationError
from back.core.graphdb.constants import RDF_TYPE
from back.core.graphdb.lakebase import TemporalOverrides
from back.core.w3c.shacl.SHACLService import SHACLService
from back.objects.digitaltwin.node import (
    ActionRequest,
    ActionSpec,
    GuardedActionService,
    NodeContextService,
)
from tests.units.graphdb.test_temporal_overrides import _PgOnSqliteConn

pytestmark = pytest.mark.unit

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 3, 1, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T3 = datetime(2026, 9, 1, tzinfo=timezone.utc)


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

    # 1. Fail-closed on empty post-state zip=""
    r_empty_zip = svc.execute(conn, spec, make_req("a_empty_zip", "ord:1", {"order_id": "ord:1", "zip": ""}), now=T2)
    assert r_empty_zip["status"] == "denied"
    assert "post_missing_required_property" in r_empty_zip["reason"]

    # 2. Fail-closed on missing retail:total when learned sh:maxExclusive cap applies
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

    # 3. Fail-closed on compound shape containing unsupported sh:datatype parameter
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

    req_tok_replay = make_req("act_ok_2", "ord:1", args_for_1, token=req_ok.confirmation_token)
    r_tok_rep = svc.execute(conn, spec, req_tok_replay, now=T2)
    assert r_tok_rep["status"] == "denied" and r_tok_rep["reason"] == "confirmation_token_replayed"

    r_rep = svc.execute(conn, spec, req_ok, now=T2)
    assert r_rep["status"] == "committed" and r_rep["idempotent_replay"] is True

    with pytest.raises(ConflictError):
        svc.execute(conn, spec, make_req("act_ok_1", "ord:1", {"order_id": "ord:1", "zip": "94107"}), now=T2)

    assert svc.llm_calls == 0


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

    # 1. Pipe-delimiter collision check
    t_pipe_1 = svc.issue_confirmation_token(domain="a", entity_id="b|c", actor="u1", action_name="cancel", args=args, expires_at=exp, nonce="n1")
    t_pipe_2 = svc.issue_confirmation_token(domain="a|b", entity_id="c", actor="u1", action_name="cancel", args=args, expires_at=exp, nonce="n1")
    assert t_pipe_1 != t_pipe_2

    # 2. Leading-zero expiry token replay rejected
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

    # 3. Changing valid_time on same action_id triggers ConflictError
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
    compound = {
        "id": "s_comp", "shacl_type": "sh:minCount",
        "target_class_uri": "http://ex#Order", "property_uri": "p:status",
        "parameters": {"sh:minCount": 1, "sh:pattern": "^approved$"},
    }
    assert "compound_shacl_shape" in GuardedActionService._check_shapes((compound,), triples, "ord:1", "http://ex#Order", "pre")

    wrong_cls = SHACLService.create_shape(
        category="conformance", target_class="Other", target_class_uri="http://ex#Other",
        property_path="status", property_uri="p:status", shacl_type="sh:minCount", parameters={"sh:minCount": 1},
    )
    assert "target_class_mismatch" in GuardedActionService._check_shapes((wrong_cls,), triples, "ord:1", "http://ex#Order", "pre")

    bad_re = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="status", property_uri="p:status", shacl_type="sh:pattern", parameters={"sh:pattern": "["},
    )
    assert "invalid_shacl_pattern" in GuardedActionService._check_shapes((bad_re,), triples, "ord:1", "http://ex#Order", "pre")

    prec_shape = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="total", property_uri="p:total", shacl_type="sh:minInclusive",
        parameters={"sh:minInclusive": "9007199254740993"},
    )
    assert "shacl_violation" in GuardedActionService._check_shapes((prec_shape,), triples, "ord:1", "http://ex#Order", "pre")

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

    with pytest.raises(ValidationError, match="pre_shapes must be a list"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri="http://ex#Order/O1", action_full_name="cat.sch.bad_pre"
        )
    assert uc_mock.call_count == 0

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
    assert uc_mock.call_count == 1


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
        """Implements ONLY real GraphBackend methods."""

        def __init__(self, rows: List[Dict[str, str]]) -> None:
            self._rows = rows
            self.queries: List[str] = []

        def sql_table_reference(self, graph_name: str) -> str:
            return f'"{graph_name}"'

        def execute_query(self, query: str) -> List[Dict[str, str]]:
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


def test_guarded_action_identifier_validation_and_missing_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    temp = TemporalOverrides("safe_pref")
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        GuardedActionService("bad; --", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: [])
    with pytest.raises(ValidationError, match="exceeds 43-byte PostgreSQL limit"):
        GuardedActionService("g" * 50, temp, state_loader=lambda *a: {}, triple_builder=lambda *a: [])
    # Schema-qualified prefix validates 63-byte PG limit per segment (43 bytes on final segment)
    qualified_svc = GuardedActionService(
        f"{'s' * 42}.kin", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: []
    )
    assert qualified_svc.confirm_table == f"{'s' * 42}.kin__used_confirmations"

    monkeypatch.delenv("ONTOBRICKS_ACTION_SIGNING_SECRET", raising=False)
    svc = GuardedActionService("safe_pref", temp, state_loader=lambda *a: {}, triple_builder=lambda *a: [])
    with pytest.raises(ValidationError, match="signing secret is not configured"):
        svc.issue_confirmation_token(
            domain="d", entity_id="e", actor="a", action_name="act", args={}
        )


@pytest.mark.asyncio
async def test_guarded_action_shacl_flags_duplicate_stage_job_preshape_and_outbox_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    from back.core.errors import InfrastructureError

    # 1. Invalid sh:flags fails closed
    bad_flags = {
        "id": "s_flags",
        "shacl_type": "sh:pattern",
        "target_class_uri": "http://ex#Order",
        "property_uri": "p:status",
        "parameters": {"sh:pattern": "^pending$", "sh:flags": "g"},
    }
    triples = [
        {"subject": "ord:1", "predicate": RDF_TYPE, "object": "http://ex#Order"},
        {"subject": "ord:1", "predicate": "p:status", "object": "pending"},
    ]
    assert "pre_unsupported_shacl_flags" in GuardedActionService._check_shapes(
        (bad_flags,), triples, "ord:1", "http://ex#Order", "pre"
    )

    # 2. Duplicate staged predicates and None value fail closed before commit
    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("retry_g", base_table="base_retry")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_retry (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_retry VALUES ('http://ex#Order/O9', 'p:status', 'pending')")
        temp.ensure_tables(cur)
    svc = GuardedActionService(
        "retry_g",
        temp,
        state_loader=lambda c, d, eid: temp.effective_entity_state(c, d, eid, ("p:status",), valid_time=T1),
        triple_builder=lambda eid, st: [
            {"subject": eid, "predicate": RDF_TYPE, "object": "http://ex#Order"},
            *[{"subject": eid, "predicate": k, "object": str(v)} for k, v in st.items()],
        ],
        signing_secret="retry-sec",
    )
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
    conn.commit()

    dup_spec = ActionSpec(
        name="dup",
        target_class_uri="http://ex#Order",
        allowed_roles=("agent",),
        requires_confirmation=False,
        allowed_predicates=("p:status",),
        stage_effect=lambda st, args: [("http://ex#Order/O9", "p:status", "a"), ("http://ex#Order/O9", "p:status", "b")],
    )
    r_dup = svc.execute(
        conn, dup_spec, ActionRequest("a_dup", "retail", "dup", "http://ex#Order/O9", "u1", ("agent",)), now=T1
    )
    assert r_dup["status"] == "denied" and r_dup["reason"].startswith("duplicate_staged_predicate")

    # 3. Job action preserves pre_shapes and fails closed before Job dispatch
    ncs_mod = sys.modules["back.objects.digitaltwin.node.NodeContextService"]
    gas_mod = sys.modules["back.objects.digitaltwin.node.GuardedActionService"]
    job_mod = sys.modules["back.objects.digitaltwin.node.JobActionService"]
    job_mock = AsyncMock(return_value={"success": True})
    monkeypatch.setattr(job_mod.JobActionService, "invoke", job_mock)
    monkeypatch.setattr(
        "back.core.graphdb.get_graphdb",
        lambda d, s: type(
            "_Store",
            (),
            {
                "sql_table_reference": lambda _s, g: f'"{g}"',
                "execute_query": lambda _s, q: [
                    {"subject": "http://ex#Order/O9", "predicate": RDF_TYPE, "object": "http://ex#Order"},
                    {"subject": "http://ex#Order/O9", "predicate": "p:status", "object": "delivered"},
                ],
            },
        )(),
    )
    monkeypatch.setattr(gas_mod, "effective_graph_query_table", lambda d, s, store=None: "g_retail_v1")

    pre_pending = SHACLService.create_shape(
        category="conformance", target_class="Order", target_class_uri="http://ex#Order",
        property_path="status", property_uri="p:status",
        shacl_type="sh:pattern", parameters={"sh:pattern": "^pending$"}, shape_id="pre_job_pending",
    )
    domain = MagicMock()
    domain.domain_folder = "retail"
    domain.info = {"name": "retail"}
    domain.get_classes.return_value = [
        {
            "name": "Order",
            "uri": "http://ex#Order",
            "actions": [
                {"kind": "job", "job_id": 42, "job_name": "cancel_job", "pre_shapes": [pre_pending]},
                {"fullName": "cat.sch.cancel", "function": "cancel"},
            ],
        }
    ]
    with pytest.raises(ValidationError, match="pre_shacl_violation"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri="http://ex#Order/O9", action_full_name="job:42"
        )
    assert job_mock.call_count == 0

    # 4. Failed dispatch leaves outbox undelivered so retry with same action_id delivers once, then replays
    calls = {"n": 0}

    async def flaky_uc(*args: Any, **kwargs: Any) -> Dict[str, Any]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise InfrastructureError("transient warehouse timeout")
        return {"success": True, "rows": []}

    monkeypatch.setattr(ncs_mod, "_invoke_uc_function", flaky_uc)
    ok_spec = ActionSpec(
        name="cat.sch.cancel",
        target_class_uri="http://ex#Order",
        allowed_roles=("agent",),
        requires_confirmation=False,
        allowed_predicates=("p:status",),
        stage_effect=lambda st, args: [("http://ex#Order/O9", "p:status", "cancelled")],
    )
    req = ActionRequest("a_flaky_1", "retail", "cat.sch.cancel", "http://ex#Order/O9", "u1", ("agent",))
    with pytest.raises(InfrastructureError, match="transient warehouse timeout"):
        await NodeContextService.invoke_action(
            domain, MagicMock(), entity_uri="http://ex#Order/O9", action_full_name="cat.sch.cancel",
            guard_service=svc, guard_conn=conn, action_spec=ok_spec, action_request=req,
        )
    assert svc.is_outbox_delivered(conn, "a_flaky_1") is False

    res_retry = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri="http://ex#Order/O9", action_full_name="cat.sch.cancel",
        guard_service=svc, guard_conn=conn, action_spec=ok_spec, action_request=req,
    )
    assert res_retry["success"] is True
    assert svc.is_outbox_delivered(conn, "a_flaky_1") is True

    res_replay = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri="http://ex#Order/O9", action_full_name="cat.sch.cancel",
        guard_service=svc, guard_conn=conn, action_spec=ok_spec, action_request=req,
    )
    assert res_replay["status"] == "idempotent_replay"
    assert calls["n"] == 2

    # 5. mark_outbox_delivered failure after successful external dispatch logs + attaches warning instead of raising
    monkeypatch.setattr(svc, "mark_outbox_delivered", MagicMock(side_effect=RuntimeError("pg blip")))
    req_blip = ActionRequest("a_blip_1", "retail", "cat.sch.cancel", "http://ex#Order/O9", "u1", ("agent",))
    res_blip = await NodeContextService.invoke_action(
        domain, MagicMock(), entity_uri="http://ex#Order/O9", action_full_name="cat.sch.cancel",
        guard_service=svc, guard_conn=conn, action_spec=ok_spec, action_request=req_blip,
    )
    assert res_blip["success"] is True
    assert "pg blip" in res_blip["outbox_mark_warning"]


def test_sequential_actions_and_naive_valid_time() -> None:
    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("seq_pref", base_table="base_seq")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_seq (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_seq VALUES ('ord:1', 'p:status', 'pending')")
        temp.ensure_tables(cur)
        svc = GuardedActionService(
            "seq_pref",
            temp,
            state_loader=lambda c, dom, eid: temp.effective_entity_state(c, dom, eid, ("p:status",), valid_time=T1),
            triple_builder=lambda eid, st: (
                [{"subject": eid, "predicate": RDF_TYPE, "object": "http://ex#Order"}]
                + [{"subject": eid, "predicate": k, "object": str(v)} for k, v in st.items()]
            ),
            signing_secret="test-secret",
        )
        svc.ensure_tables(cur)
    conn.commit()

    spec = ActionSpec(
        name="set_status",
        target_class_uri="http://ex#Order",
        allowed_roles=("agent",),
        requires_confirmation=False,
        allowed_predicates=("p:status",),
        stage_effect=lambda st, args: [("ord:1", "p:status", args["status"])],
    )
    # 1. Naive valid_time normalized to UTC cleanly (no TypeError)
    r1 = svc.execute(
        conn,
        spec,
        ActionRequest(
            "a_seq_1", "retail", "set_status", "ord:1", "u1", ("agent",),
            args={"status": "shipped"}, valid_time=datetime(2026, 2, 1),
        ),
        now=T1,
    )
    assert r1["status"] == "committed"

    # 2. Sequential second action on the same (entity, predicate) supersedes prior action_commit cleanly
    r2 = svc.execute(
        conn,
        spec,
        ActionRequest(
            "a_seq_2", "retail", "set_status", "ord:1", "u1", ("agent",),
            args={"status": "delivered"}, valid_time=T2,
        ),
        now=T2,
    )
    assert r2["status"] == "committed"
    with conn.cursor() as cur:
        assert temp.read_as_of(cur, "retail", "ord:1", "p:status", valid_time=T2)["values"] == ["delivered"]

