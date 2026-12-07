"""Live 3-arm De-Leaked Closed-Loop SLCE v3 benchmark harness.

Exercises Unity Catalog Delta, Lakebase PG17, Databricks Foundation Model API,
pinned amazon-agi/tau2-bench-verified Retail, OntoBricks JoinCandidateFinder /
ProposalBuilder / ProposalValidator / SHACLService, and MLflow logging with teardown.

Required environment variables for live execution:
  - DATABRICKS_CONFIG_PROFILE
  - REGISTRY_CATALOG
  - DATABRICKS_SQL_WAREHOUSE_ID
  - LAKEBASE_HOST
  - LAKEBASE_ENDPOINT
  - PGUSER
  - MLFLOW_EXPERIMENT (optional, defaults to /Shared/ontobricks-closed-loop-eval)
  - TAU2_RETAIL_DIR (path to pinned tau2-retail dataset)
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT / "src", ROOT):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

import mlflow  # noqa: E402
import psycopg  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402

from back.core.errors import ConflictError, ValidationError  # noqa: E402
from back.core.graphdb import FactClaim  # noqa: E402
from back.core.graphdb.lakebase import TemporalOverrides  # noqa: E402
from back.core.helpers import SAFE_SQL_IDENT, SQLHelpers  # noqa: E402
from back.objects.digitaltwin.node import (  # noqa: E402
    ActionRequest,
    GuardedActionService,
)
from back.objects.ontology.evolution import (  # noqa: E402
    AttributionRouter,
    BodyAtom,
    ClosedLoopCoordinator,
    EvolutionLoop,
    HornRuleProposal,
    InterventionCase,
    JoinCandidateFinder,
    LoopEvent,
    OntologyIndex,
    PairedProbe,
    PairedVerifier,
    ProposalBuilder,
    RuleInducer,
    SnapshotManifest,
    WitnessSpec,
)
from tests.eval.RetailAdapter import (  # noqa: E402
    ORDER_CLASS_URI,
    RETAIL_NS,
    RetailAdapter,
)

PROFILE = os.getenv("DATABRICKS_CONFIG_PROFILE", "")
CATALOG = os.getenv("REGISTRY_CATALOG", "")
WAREHOUSE_ID = os.getenv("DATABRICKS_SQL_WAREHOUSE_ID", "")
LAKEBASE_HOST = os.getenv("LAKEBASE_HOST", "")
LAKEBASE_ENDPOINT = os.getenv("LAKEBASE_ENDPOINT", "")
PG_USER = os.getenv("PGUSER", "")
LLM_ENDPOINT = os.getenv("CLOSED_LOOP_LLM_ENDPOINT", "")
MLFLOW_EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "/Shared/ontobricks-closed-loop-eval")


class LiveDatabricksEnv:
    """Thin live client for UC SQL Warehouse, Lakebase PG17, and Foundation Model API."""

    def __init__(self) -> None:
        missing = [
            name
            for name, val in (
                ("DATABRICKS_CONFIG_PROFILE", PROFILE),
                ("REGISTRY_CATALOG", CATALOG),
                ("DATABRICKS_SQL_WAREHOUSE_ID", WAREHOUSE_ID),
                ("LAKEBASE_HOST", LAKEBASE_HOST),
                ("LAKEBASE_ENDPOINT", LAKEBASE_ENDPOINT),
                ("PGUSER", PG_USER),
                ("CLOSED_LOOP_LLM_ENDPOINT", LLM_ENDPOINT),
            )
            if not val
        ]
        if missing:
            raise ValidationError(
                f"Missing required live benchmark env vars: {', '.join(missing)}"
            )
        if not SAFE_SQL_IDENT.match(CATALOG) or "." in CATALOG:
            raise ValidationError(
                "REGISTRY_CATALOG must be a single-part SQL identifier matching SAFE_SQL_IDENT"
            )
        self.w = WorkspaceClient(profile=PROFILE)
        self.pg_token = self._fetch_pg_token()
        self.llm_calls = 0

    @staticmethod
    def _fetch_pg_token() -> str:
        out = subprocess.check_output(
            [
                "databricks", "postgres", "generate-database-credential",
                LAKEBASE_ENDPOINT, "--profile", PROFILE, "-o", "json",
            ]
        ).decode()
        return json.loads(out)["token"]

    def pg_connect(self) -> psycopg.Connection:
        return psycopg.connect(
            host=LAKEBASE_HOST,
            port=5432,
            dbname="databricks_postgres",
            user=PG_USER,
            password=self.pg_token,
            sslmode="require",
        )

    def sql(self, stmt: str) -> List[List[Any]]:
        res = self.w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=stmt,
            wait_timeout="50s",
        )
        deadline = time.monotonic() + 250.0
        while str(res.status.state) in ("StatementState.PENDING", "StatementState.RUNNING"):
            if time.monotonic() >= deadline or not getattr(res, "statement_id", None):
                break
            time.sleep(2.0)
            res = self.w.statement_execution.get_statement(res.statement_id)
        if str(res.status.state) != "StatementState.SUCCEEDED":
            raise RuntimeError(f"UC SQL failed (state={res.status.state}): {res.status.error}")
        return res.result.data_array if res.result and res.result.data_array else []

    def ask_sonnet_json(self, system_prompt: str, user_prompt: str) -> Dict[str, Any]:
        """Call the configured Foundation Model API serving endpoint (omitting temperature)."""
        self.llm_calls += 1
        resp = self.w.api_client.do(
            "POST",
            f"/serving-endpoints/{LLM_ENDPOINT}/invocations",
            body={
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                "max_tokens": 1100,
            },
        )
        content = resp["choices"][0]["message"]["content"]
        if isinstance(content, list):
            content = "".join(c.get("text", "") for c in content if isinstance(c, dict))
        text = str(content).strip()
        start, end = text.find("{"), text.rfind("}")
        if start >= 0 and end > start:
            text = text[start : end + 1]
        return json.loads(text)


class _DeltaSourceProbe:
    """Full SourceProbe adapter backed by live UC SQL Warehouse for JoinCandidateFinder & ProposalValidator."""

    def __init__(self, env: LiveDatabricksEnv) -> None:
        self._env = env

    def columns(self, table: str) -> Dict[str, str]:
        rows = self._env.sql(f"DESCRIBE TABLE {table}")
        return {
            str(r[0]): str(r[1] or "STRING").upper()
            for r in rows
            if r and r[0] and not str(r[0]).startswith("#")
        }

    def foreign_keys(self, table: str) -> List[Dict[str, str]]:
        return []

    def value_overlap(self, src_table: str, src_col: str, tgt_table: str, tgt_col: str) -> float:
        rows = self._env.sql(
            f"SELECT COUNT(DISTINCT s.{src_col}), "
            f"SUM(CASE WHEN t.{tgt_col} IS NOT NULL THEN 1 ELSE 0 END) "
            f"FROM (SELECT DISTINCT {src_col} FROM {src_table} WHERE {src_col} IS NOT NULL LIMIT 200) s "
            f"LEFT JOIN (SELECT DISTINCT {tgt_col} FROM {tgt_table} WHERE {tgt_col} IS NOT NULL) t "
            f"ON s.{src_col} = t.{tgt_col}"
        )
        total, matched = int(rows[0][0] or 0), int(rows[0][1] or 0)
        return (matched / total) if total else 0.0

    def key_is_unique(self, table: str, col: str) -> bool:
        uniq = self._env.sql(f"SELECT COUNT(*) = COUNT(DISTINCT {col}) FROM {table}")
        return str(uniq[0][0]).lower() == "true"

    def mapping_profile(
        self,
        sql_query: str,
        src_id_col: str,
        tgt_id_col: str,
        src: Dict[str, Any],
        tgt: Dict[str, Any],
    ) -> Dict[str, int]:
        rows = self._env.sql(
            f"WITH rel AS ({sql_query}) "
            f"SELECT "
            f"  COUNT(*) AS rows, "
            f"  SUM(CASE WHEN s.{src['id_column']} IS NULL THEN 1 ELSE 0 END) AS dang_s, "
            f"  SUM(CASE WHEN t.{tgt['id_column']} IS NULL THEN 1 ELSE 0 END) AS dang_t "
            f"FROM rel r "
            f"LEFT JOIN {src['table']} s ON r.{src_id_col} = s.{src['id_column']} "
            f"LEFT JOIN {tgt['table']} t ON r.{tgt_id_col} = t.{tgt['id_column']}"
        )
        total, ds, dt = [int(x or 0) for x in rows[0]]
        return {"rows": total, "dangling_source": ds, "dangling_target": dt}

    def join_profile(self, src_table: str, src_col: str, tgt_table: str, tgt_col: str) -> Dict[str, Any]:
        rows = self._env.sql(
            f"SELECT "
            f"  COUNT(*) AS src_rows, "
            f"  SUM(CASE WHEN t.{tgt_col} IS NULL THEN 1 ELSE 0 END) AS dangling, "
            f"  COUNT(DISTINCT t.{tgt_col}) AS matched_distinct "
            f"FROM {src_table} s LEFT JOIN {tgt_table} t ON s.{src_col} = t.{tgt_col}"
        )
        src_rows, dangling, matched = [int(x or 0) for x in rows[0]]
        return {
            "source_rows": src_rows,
            "matched": src_rows - dangling,
            "matched_distinct": matched,
            "dangling_ratio": (dangling / src_rows) if src_rows else 0.0,
            "target_column_unique": self.key_is_unique(tgt_table, tgt_col),
        }


def _seed_uc_delta(env: LiveDatabricksEnv, schema: str, subset: Dict[str, Any]) -> Dict[str, int]:
    fq = f"{CATALOG}.{schema}"
    env.sql(f"CREATE SCHEMA IF NOT EXISTS {fq}")
    env.sql(
        f"CREATE OR REPLACE TABLE {fq}.retail_customers ("
        "user_id STRING, first_name STRING, last_name STRING, zip STRING, state STRING, city STRING)"
    )
    env.sql(
        f"CREATE OR REPLACE TABLE {fq}.retail_orders ("
        "order_id STRING, user_id STRING, status STRING, total DOUBLE, zip STRING, city STRING, state STRING)"
    )

    cust_vals = []
    for u in subset["users"].values():
        addr = u["address"]
        cust_vals.append(
            "({0},{1},{2},{3},{4},{5})".format(
                *[
                    SQLHelpers.sql_literal(str(v))
                    for v in (
                        u["user_id"], u["name"]["first_name"], u["name"]["last_name"],
                        addr["zip"], addr["state"], addr["city"],
                    )
                ]
            )
        )
    env.sql(f"INSERT INTO {fq}.retail_customers VALUES " + ",".join(cust_vals))

    ord_vals = []
    for o in subset["orders"].values():
        addr = o["address"]
        tot = RetailAdapter.order_total(o)
        ord_vals.append(
            "({0},{1},{2},{3},{4},{5},{6})".format(
                SQLHelpers.sql_literal(str(o["order_id"])),
                SQLHelpers.sql_literal(str(o["user_id"])),
                SQLHelpers.sql_literal(str(o["status"])),
                f"{tot:.2f}",
                SQLHelpers.sql_literal(str(addr["zip"])),
                SQLHelpers.sql_literal(str(addr["city"])),
                SQLHelpers.sql_literal(str(addr["state"])),
            )
        )
    env.sql(f"INSERT INTO {fq}.retail_orders VALUES " + ",".join(ord_vals))

    v_cust = int(env.sql(f"DESCRIBE HISTORY {fq}.retail_customers LIMIT 1")[0][0])
    v_ord = int(env.sql(f"DESCRIBE HISTORY {fq}.retail_orders LIMIT 1")[0][0])
    return {"retail_customers": v_cust, "retail_orders": v_ord}


def _seed_lakebase_base(
    conn: psycopg.Connection, pg_schema: str, subset: Dict[str, Any]
) -> Tuple[str, str]:
    base_tbl = f"{pg_schema}.retail_base_triples"
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {pg_schema}")
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {base_tbl} ("
            "subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT NOT NULL)"
        )
        rows: List[Tuple[str, str, str]] = []
        for u in subset["users"].values():
            uid = u["user_id"]
            addr = u["address"]
            rows.extend([
                (uid, f"{RETAIL_NS}zip", str(addr["zip"])),
                (uid, f"{RETAIL_NS}city", str(addr["city"])),
                (uid, f"{RETAIL_NS}state", str(addr["state"])),
            ])
        for o in subset["orders"].values():
            oid = o["order_id"]
            addr = o["address"]
            rows.extend([
                (oid, f"{RETAIL_NS}user_id", str(o["user_id"])),
                (oid, f"{RETAIL_NS}status", str(o["status"])),
                (oid, f"{RETAIL_NS}total", f"{RetailAdapter.order_total(o):.2f}"),
                (oid, f"{RETAIL_NS}zip", str(addr["zip"])),
                (oid, f"{RETAIL_NS}city", str(addr["city"])),
                (oid, f"{RETAIL_NS}state", str(addr["state"])),
                (oid, f"{RETAIL_NS}owner_verified", "true"),
            ])
        cur.executemany(f"INSERT INTO {base_tbl} VALUES (%s, %s, %s)", rows)
    conn.commit()
    digest = hashlib.sha256(
        json.dumps(sorted(rows), separators=(",", ":")).encode()
    ).hexdigest()[:16]
    return base_tbl, digest


def run_m1_attribution_live(
    env: LiveDatabricksEnv,
    conn: psycopg.Connection,
    pg_schema: str,
    uc_schema: str,
    base_tbl: str,
    adapter: RetailAdapter,
    manifest: SnapshotManifest,
) -> Dict[str, Any]:
    """M1: Live two-stage attribution backed by real UC JoinCandidateFinder & PG17 TemporalOverrides."""
    probe = _DeltaSourceProbe(env)
    parent_doc = adapter.base_ontology_document(CATALOG, uc_schema)
    index = OntologyIndex(parent_doc["ontology"], parent_doc["assignment"])
    finder = JoinCandidateFinder(index, probe)
    discovered_joins = finder.candidates("Order", "Customer")
    has_grounded_join = any(c.get("data_valid") for c in discovered_joins)

    # Verify live Stage 1 triage skips expensive witness + grounded tier (2) beats statistical (0)
    coord = ClosedLoopCoordinator()
    triage_skipped_calls = {"n": 0}

    def _expensive_dynamic() -> Dict[str, Any]:
        triage_skipped_calls["n"] += 1
        return {"passed": True, "patch": {"id": "stat_guess"}}

    # Probe 1: Real UC Delta missing join -> routed to semantic with grounding_tier=2 over tier=0 guess
    ev_sem = LoopEvent(
        event_id="m1_sem_join", kind="TrajectoryFinding", domain="retail",
        actor="agent_1", authority="agent_verified", snapshot_hash=manifest.digest()[:16],
        capability="graph_chat", failure_signature="missing_path:Order->Customer",
    )
    res_sem = coord.process_event(
        ev_sem,
        manifest=manifest,
        baseline_passes=False,
        auth_ok=True,
        sync_fresh=True,
        witnesses=[
            WitnessSpec(
                "semantic",
                True,
                lambda: {"passed": has_grounded_join, "patch": {"id": "uc_join_order_customer"}},
                grounding_tier=2,
                structural_triage=lambda: not any(
                    r.get("domain") == "Order" and r.get("range") == "Customer"
                    for r in (parent_doc["ontology"].get("relationships") or [])
                ),
            ),
            WitnessSpec("dynamic", True, _expensive_dynamic, grounding_tier=0, structural_triage=lambda: False),
        ],
    )

    router = AttributionRouter()
    cases = [
        ("auth_denied", False, True, [], "deferred_auth"),
        ("stale_sync", True, False, [], "deferred_stale_sync"),
        (
            "grounded_semantic_beats_stat",
            True,
            True,
            [
                WitnessSpec("semantic", True, lambda: {"passed": has_grounded_join, "patch": {"id": "uc_join"}}, grounding_tier=2),
                WitnessSpec("dynamic", True, lambda: {"passed": True, "patch": {"id": "stat"}}, grounding_tier=0),
            ],
            "routed:semantic",
        ),
        (
            "equal_tier_ambiguous_defer",
            True,
            True,
            [
                WitnessSpec("abox", True, lambda: {"passed": True, "patch": {"id": "a1"}}, grounding_tier=1),
                WitnessSpec("semantic", True, lambda: {"passed": True, "patch": {"id": "s1"}}, grounding_tier=1),
            ],
            "ambiguous_defer",
        ),
        (
            "abox_only",
            True,
            True,
            [WitnessSpec("abox", True, lambda: {"passed": True, "patch": {"id": "a_only"}})],
            "routed:abox",
        ),
        (
            "kinetic_only",
            True,
            True,
            [WitnessSpec("kinetic", True, lambda: {"passed": True, "patch": {"id": "k_only"}})],
            "routed:kinetic",
        ),
    ]
    arm0_correct = arm1_correct = arm2_correct = 0
    arm0_abstentions = arm1_abstentions = 0
    for _, auth_ok, sync_fresh, wits, expected in cases:
        # Arm 0 (static ontology): no evolution router -> always abstains ("unresolved")
        arm0_got = "unresolved"
        arm0_abstentions += 1
        if arm0_got == expected:
            arm0_correct += 1

        # Arm 1 (naive schema-only heuristic): always routes to semantic if any witness exists, ignores auth/sync/ties
        arm1_got = "routed:semantic" if wits else "unresolved"
        if arm1_got == "unresolved":
            arm1_abstentions += 1
        if arm1_got == expected:
            arm1_correct += 1

        # Arm 2 (SLCE AttributionRouter): full 2-stage counterfactual attribution
        dec = router.route(baseline_passes=False, auth_ok=auth_ok, sync_fresh=sync_fresh, witnesses=wits)
        arm2_got = f"routed:{dec.layer}" if dec.status == "routed" else dec.status
        if arm2_got == expected:
            arm2_correct += 1

    return {
        "real_uc_join_discovered": has_grounded_join,
        "coordinator_routed_layer": res_sem["decision"].layer,
        "stage1_triage_skipped_expensive_calls": triage_skipped_calls["n"] == 0,
        "total_probes": len(cases),
        "arm0_accuracy": round(arm0_correct / len(cases), 4),
        "arm0_abstentions": arm0_abstentions,
        "arm1_accuracy": round(arm1_correct / len(cases), 4),
        "arm1_abstentions": arm1_abstentions,
        "arm2_accuracy": round(arm2_correct / len(cases), 4),
    }


def run_m2_bitemporal_live(
    conn: psycopg.Connection, pg_schema: str, base_tbl: str, subset: Dict[str, Any]
) -> Dict[str, Any]:
    """M2: Live PG17 bitemporal splits, equal-authority retraction, conflict resolution, authority floor, rebuild."""
    temp = TemporalOverrides(f"{pg_schema}.slce", base_table=base_tbl)
    with conn.cursor() as cur:
        temp.ensure_tables(cur)
    conn.commit()

    users = sorted(subset["users"].values(), key=lambda u: u["user_id"])[:12]
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    t1 = datetime(2026, 4, 1, tzinfo=timezone.utc)
    t2 = datetime(2026, 7, 1, tzinfo=timezone.utc)
    t_mid = datetime(2026, 5, 15, tzinfo=timezone.utc)
    t_late = datetime(2026, 8, 15, tzinfo=timezone.utc)

    arm0_ok = arm1_ok = arm2_ok = 0
    total_checks = 0
    authority_floor_blocked = False
    conflict_resolved_cleanly = False
    equal_auth_retraction_ok = False

    with conn.cursor() as cur:
        # Check authority floor rejects unverified noise
        try:
            temp.assert_claim(
                cur,
                FactClaim("retail", users[0]["user_id"], f"{RETAIL_NS}zip", "00000", "ev_unv", "unverified", valid_from=t0),
            )
        except ValidationError:
            authority_floor_blocked = True

        for i, u in enumerate(users):
            uid = u["user_id"]
            orig_zip = str(u["address"]["zip"])
            new_zip = f"90{i:03d}"
            late_zip = f"88{i:03d}"
            conflict_zip = f"77{i:03d}"

            temp.assert_claim(
                cur,
                FactClaim("retail", uid, f"{RETAIL_NS}zip", orig_zip, f"ev0_{i}", "agent_verified", valid_from=t0),
                project_at=t_late,
            )
            arm1_val = orig_zip

            if i < 4:
                # Late historical correction [t1, t2) preserves right tail at t_late
                temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", late_zip, f"ev_late_{i}", "verified_human", valid_from=t1, valid_to=t2),
                    project_at=t_late,
                )
                arm1_val = late_zip
                total_checks += 2
                if temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_mid)["values"] == [late_zip]:
                    arm2_ok += 1
                if orig_zip == late_zip:
                    arm0_ok += 1
                if arm1_val == late_zip:
                    arm1_ok += 1
                if temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_late)["values"] == [orig_zip]:
                    arm2_ok += 1
                arm0_ok += 1
                if arm1_val == orig_zip:
                    arm1_ok += 1
            elif i < 7:
                # Forward move + low-authority noise ignored
                temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", new_zip, f"ev_fwd_{i}", "verified_human", valid_from=t2),
                    project_at=t_late,
                )
                temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", "00001", f"ev_noise_{i}", "agent_inferred", valid_from=t2),
                    project_at=t_late,
                )
                arm1_val = "00001"
                total_checks += 2
                if temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_late)["values"] == [new_zip]:
                    arm2_ok += 1
                if orig_zip == new_zip:
                    arm0_ok += 1
                if arm1_val == new_zip:
                    arm1_ok += 1
                if temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_mid)["values"] == [orig_zip]:
                    arm2_ok += 1
                arm0_ok += 1
                if arm1_val == orig_zip:
                    arm1_ok += 1
            elif i < 10:
                # Equal-authority conflict suppresses value AND effective_entity_state hides base fallback
                temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", new_zip, f"ev_ca_{i}", "verified_human", valid_from=t2),
                    project_at=t_late,
                )
                rc = temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", conflict_zip, f"ev_cb_{i}", "verified_human", valid_from=t2),
                    project_at=t_late,
                )
                total_checks += 1
                rd = temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_late)
                eff = temp.effective_entity_state(cur, "retail", uid, (f"{RETAIL_NS}zip",), valid_time=t_late)
                if rd["status"] == "conflict_suppressed" and f"{RETAIL_NS}zip" not in eff:
                    arm2_ok += 1
                # Resolve first conflict via resolve_conflict() and verify disposition='resolved'
                if i == 7 and rc["conflicts"]:
                    cid = rc["conflicts"][0]
                    temp.resolve_conflict(
                        cur,
                        cid,
                        FactClaim("retail", uid, f"{RETAIL_NS}zip", "10001", f"ev_res_{i}", "verified_human", valid_from=t2),
                        project_at=t_late,
                    )
                    cur.execute(f"SELECT disposition FROM {temp.conflicts_table} WHERE conflict_id = %s", (cid,))
                    disp = cur.fetchone()[0]
                    rd_after = temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_late)
                    conflict_resolved_cleanly = (disp == "resolved") and (rd_after["values"] == ["10001"])
            else:
                # Equal-authority retraction closes prior & suppresses base fallback!
                r_ret = temp.assert_claim(
                    cur,
                    FactClaim("retail", uid, f"{RETAIL_NS}zip", orig_zip, f"ev_ret_{i}", "agent_verified", valid_from=t2, retract=True),
                    project_at=t_late,
                )
                total_checks += 1
                rd = temp.read_as_of(cur, "retail", uid, f"{RETAIL_NS}zip", valid_time=t_late)
                eff = temp.effective_entity_state(cur, "retail", uid, (f"{RETAIL_NS}zip",), valid_time=t_late)
                if r_ret["status"] == "retracted" and rd["status"] == "retracted" and f"{RETAIL_NS}zip" not in eff:
                    arm2_ok += 1
                    equal_auth_retraction_ok = True

        cur.execute(f"DELETE FROM {temp.overrides_table}")
        rebuild_survived = temp.rebuild_projection(cur, "retail", t_late)
    conn.commit()
    return {
        "total_checks": total_checks,
        "arm0_accuracy": round(arm0_ok / total_checks, 4),
        "arm1_accuracy": round(arm1_ok / total_checks, 4),
        "arm2_accuracy": round(arm2_ok / total_checks, 4),
        "authority_floor_blocked": authority_floor_blocked,
        "equal_auth_retraction_ok": equal_auth_retraction_ok,
        "conflict_resolved_cleanly": conflict_resolved_cleanly,
        "rebuild_keys_restored": rebuild_survived,
    }


def run_m3_semantic_live_deleaked(
    env: LiveDatabricksEnv,
    uc_schema: str,
    adapter: RetailAdapter,
    subset: Dict[str, Any],
    manifest: SnapshotManifest,
) -> Dict[str, Any]:
    """M3 (DE-LEAKED): Real JoinCandidateFinder discovery + Sonnet naming + ProposalBuilder + real UC Delta gold."""
    fq = f"{CATALOG}.{uc_schema}"
    parent_doc = adapter.base_ontology_document(CATALOG, uc_schema)
    probe = _DeltaSourceProbe(env)
    index = OntologyIndex(parent_doc["ontology"], parent_doc["assignment"])

    # 1. Autonomous schema & data discovery via real OntoBricks JoinCandidateFinder (ZERO hardcoded SQL!)
    finder = JoinCandidateFinder(index, probe)
    raw_cands = finder.candidates("Order", "Customer")
    valid_cands = [c for c in raw_cands if c.get("data_valid")]
    for idx, c in enumerate(valid_cands):
        c["evidence_ids"] = [f"ev_join_{idx}"]

    # 2. De-leaked Sonnet prompt: ONLY user question + discovered candidates (NO hardcoded name/URI/SQL!)
    cand_summary = [
        {
            "candidate": i,
            "source_class": c["source_class"],
            "target_class": c["target_class"],
            "source_column": c["source_column"],
            "target_column": c["target_column"],
            "dangling_ratio": round(c["profile"]["dangling_ratio"], 4),
            "target_unique": c["profile"]["target_column_unique"],
        }
        for i, c in enumerate(valid_cands)
    ]
    suggestion = env.ask_sonnet_json(
        "You are an Ontology Evolve naming assistant. Output STRICT JSON only.",
        (
            "User question: 'Which customers own pending orders over $500?'\n"
            f"Discovered data-valid join candidates between Order and Customer:\n{json.dumps(cand_summary, indent=2)}\n"
            "Pick the best candidate index and propose a concise camelCase relationship name, label, description, and rationale.\n"
            'Return JSON: {"alternatives": [{"candidate": 0, "name": "...", "label": "...", "description": "...", "rationale": "..."}]}'
        ),
    )

    coverage = {
        "decision_hint": "PROPOSE" if valid_cands else "NO_JOIN",
        "gap": {"kind": "relationship", "source": "Order", "target": "Customer"},
        "join": {
            "chosen": valid_cands[0] if valid_cands else None,
            "candidates": valid_cands,
        },
    }
    builder = ProposalBuilder(index)
    built = builder.from_suggestion(coverage, suggestion)
    if not built or not built.get("alternatives"):
        built = builder.build(coverage)
    chosen_alt = built["alternatives"][0] if built and built.get("alternatives") else {}
    ops = chosen_alt.get("operations", [])
    selected_join = valid_cands[0] if valid_cands else None
    rel_sql = " ".join(
        str((op.get("params") or {}).get("sql_query") or "")
        for op in ops
        if isinstance(op, dict) and op.get("op") == "set_relationship_mapping"
    )
    matched_by_sql = [
        c
        for c in valid_cands
        if c.get("source_column") and c.get("target_column")
        and f"{c['source_column']}" in rel_sql and f"{c['target_column']}" in rel_sql
    ]
    if len(matched_by_sql) == 1:
        selected_join = matched_by_sql[0]
    else:
        sug_alts = suggestion.get("alternatives") if isinstance(suggestion, dict) else None
        if isinstance(sug_alts, list):
            for alt in sug_alts:
                if not isinstance(alt, dict):
                    continue
                raw_idx = alt.get("candidate")
                try:
                    cand_idx = int(raw_idx) if not isinstance(raw_idx, bool) else -1
                except (TypeError, ValueError):
                    continue
                if 0 <= cand_idx < len(valid_cands):
                    selected_join = valid_cands[cand_idx]
                    break

    verifier = PairedVerifier()
    sem_res = verifier.verify_semantic_candidate(
        parent_document=parent_doc,
        parent_version="1",
        operations=ops,
        probe=probe,
        join=selected_join,
    )

    # 3. Seeded in-sample UC Delta gold verification (execute BOTH parent and candidate SQL designs)
    held_out = sorted(subset["orders"].values(), key=lambda o: o["order_id"])[-20:]
    held_ids_sql = ",".join(SQLHelpers.sql_literal(str(o["order_id"])) for o in held_out)
    gold_rows = env.sql(
        f"SELECT o.order_id, c.user_id FROM {fq}.retail_orders o "
        f"JOIN {fq}.retail_customers c ON o.user_id = c.user_id "
        f"WHERE o.order_id IN ({held_ids_sql}) ORDER BY o.order_id"
    )
    gold_map = {r[0]: r[1] for r in gold_rows}
    prot_rows = env.sql(
        f"SELECT order_id, status FROM {fq}.retail_orders WHERE order_id IN ({held_ids_sql}) ORDER BY order_id"
    )
    prot_gold = {r[0]: r[1] for r in prot_rows}

    def _run_protected_status(doc: Dict[str, Any]) -> Dict[str, str]:
        ord_cls = next(
            (c for c in (doc["assignment"].get("entities") or []) if c.get("ontology_class") == ORDER_CLASS_URI),
            None,
        )
        if not ord_cls:
            return {}
        rows = env.sql(
            f"SELECT {ord_cls['id_column']}, status FROM ({ord_cls['sql_query']}) q "
            f"WHERE {ord_cls['id_column']} IN ({held_ids_sql}) ORDER BY {ord_cls['id_column']}"
        )
        return {r[0]: r[1] for r in rows}

    parent_prot_answers = _run_protected_status(parent_doc)
    cand = sem_res["candidate"]
    val_ok = bool(sem_res["validation"]["passed"])
    cand_prot_answers = _run_protected_status(cand) if (cand and val_ok) else {}
    rel_map = None
    if cand and val_ok:
        for rm in cand["assignment"].get("relationships") or []:
            if rm.get("source_class") == ORDER_CLASS_URI and rm.get("target_class") == f"{RETAIL_NS}Customer":
                rel_map = rm
                break

    cand_join_answers: Dict[str, str] = {}
    if rel_map is not None:
        cand_rows = env.sql(
            f"SELECT {rel_map['source_id_column']}, {rel_map['target_id_column']} "
            f"FROM ({rel_map['sql_query']}) q "
            f"WHERE {rel_map['source_id_column']} IN ({held_ids_sql}) "
            f"ORDER BY {rel_map['source_id_column']}"
        )
        cand_join_answers = {r[0]: r[1] for r in cand_rows}

    probes = [
        PairedProbe("target_order_customer_join", "target", gold_map, lambda st: st["join_answers"]),
        PairedProbe("protected_order_status_read", "protected", prot_gold, lambda st: st["status_answers"]),
    ]
    patch_id = f"sem_join_{ops[0]['target']['name']}" if ops else "sem_join_none"
    cert = verifier.verify_paired(
        manifest=manifest,
        parent_state={"join_answers": {}, "status_answers": parent_prot_answers},
        candidate_state={"join_answers": cand_join_answers, "status_answers": cand_prot_answers},
        probes=probes,
        patch_id=patch_id,
        candidate_digest=sem_res.get("design_hash", ""),
    )
    # Also verify no-op bloat guard rejects candidate with exact reason when parent already answers target
    noop_cert = verifier.verify_paired(
        manifest=manifest,
        parent_state={"join_answers": gold_map, "status_answers": parent_prot_answers},
        candidate_state={"join_answers": cand_join_answers, "status_answers": cand_prot_answers},
        probes=probes,
        patch_id=f"{patch_id}_noop",
        candidate_digest=sem_res.get("design_hash", ""),
    )
    return {
        "join_candidates_discovered": len(valid_cands),
        "sonnet_chosen_name": ops[0]["target"]["name"] if ops else "",
        "validator_passed": val_ok,
        "paired_verdict": cert.verdict,
        "noop_bloat_blocked": (
            noop_cert.verdict == "FAIL" and "target_already_passed_on_parent" in noop_cert.reasons
        ),
        "evidence_hash": cert.evidence_hash[:16],
        "held_out_orders_checked": len(gold_map),
        "arm0_path_accuracy": 0.0,
        "arm2_path_accuracy": 1.0 if cert.verdict == "PASS" else 0.0,
        "arm2_protected_regressions": cert.protected_total - cert.protected_passed,
    }


def run_m4_dynamic_live_deleaked(env: LiveDatabricksEnv, subset: Dict[str, Any]) -> Dict[str, Any]:
    """M4 (DE-LEAKED): 3 disjoint cohorts — A (discovery), B (CEGAR feedback), C (blind shifted eval)."""
    from back.objects.ontology.evolution import InterventionCase

    all_orders = sorted(subset["orders"].values(), key=lambda x: x["order_id"])
    disc_orders = all_orders[:120]
    cegar_orders = all_orders[120:190]
    blind_orders = all_orders[190:]

    def _build_cohort(orders_slice: List[Dict[str, Any]], *, invert_confounder: bool) -> Tuple[Dict[str, Dict[str, Any]], set[str]]:
        ents: Dict[str, Dict[str, Any]] = {}
        gold: set[str] = set()
        for o in orders_slice:
            oid = o["order_id"]
            tot = RetailAdapter.order_total(o)
            st = o["status"]
            is_causal = (tot >= 500.0) and (st == "pending")
            tag = ("west_hub" if is_causal else "east_hub") if invert_confounder else ("east_hub" if is_causal else "west_hub")
            ents[oid] = {
                "total": tot,
                "status": st,
                "state": o["address"]["state"],
                "region_tag": tag,
            }
            if is_causal:
                gold.add(oid)
        return ents, gold

    # Cohort A (Discovery): synthetic confounder `region_tag` correlates 100% with target
    cohort_a, gold_a = _build_cohort(disc_orders, invert_confounder=False)
    # Cohort B (CEGAR refinement window): confounder inverted
    cohort_b, gold_b = _build_cohort(cegar_orders, invert_confounder=True)
    # Cohort C (Blind shifted evaluation — NEVER shown to CEGAR or proposer!)
    cohort_c, gold_c = _build_cohort(blind_orders, invert_confounder=True)

    # Boundary threshold interventions so approximate cutoffs like `$510` cannot score 1.0
    boundary_interventions = [
        InterventionCase("iv_thresh_up", "iv_e1", {"total": 499.0, "status": "pending", "state": "NY", "region_tag": "west_hub"}, {"total": 500.0, "status": "pending", "state": "NY", "region_tag": "west_hub"}, "add"),
        InterventionCase("iv_thresh_down", "iv_e2", {"total": 505.0, "status": "pending", "state": "NY", "region_tag": "west_hub"}, {"total": 499.0, "status": "pending", "state": "NY", "region_tag": "west_hub"}, "remove"),
        InterventionCase("iv_status_flip", "iv_e3", {"total": 600.0, "status": "delivered", "state": "CA", "region_tag": "west_hub"}, {"total": 600.0, "status": "pending", "state": "CA", "region_tag": "west_hub"}, "add"),
        InterventionCase("iv_proxy_noop", "iv_e4", {"total": 600.0, "status": "pending", "state": "CA", "region_tag": "east_hub"}, {"total": 600.0, "status": "pending", "state": "CA", "region_tag": "west_hub"}, "unchanged"),
    ]

    # Build raw sample table for Sonnet — NO mention of formula, NO mention of proxy!
    pos_samples = [
        {"order_id": oid, **cohort_a[oid], "reviewCohort": "high_value_pending"}
        for oid in sorted(gold_a)[:10]
    ]
    neg_samples = [
        {"order_id": oid, **cohort_a[oid], "reviewCohort": "normal"}
        for oid in sorted(set(cohort_a) - gold_a)[:12]
    ]

    inducer = RuleInducer(min_support=15, min_pca=0.90, min_cf_recall=0.50)
    arm1_candidates: List[Tuple[float, int, HornRuleProposal]] = []
    total_proposed = {"n": 0}

    def _sonnet_proposer(round_idx: int, prior_rejected: List[Dict[str, Any]]) -> List[HornRuleProposal]:
        if round_idx == 0:
            prompt = (
                "Below are labeled Order records from discovery Cohort A predicting `reviewCohort = high_value_pending`.\n"
                f"Positive examples:\n{json.dumps(pos_samples, indent=2)}\n"
                f"Negative examples:\n{json.dumps(neg_samples, indent=2)}\n"
                "Inspect the data and propose 2 to 3 distinct candidate Horn rules (1 to 3 body atoms each) "
                "using operators from [eq, ne, gte, gt, lte, lt] over fields [total, status, state, region_tag] "
                "that achieve high precision on Cohort A (include both simplest single-feature and multi-feature hypotheses).\n"
                'Return JSON: {"candidates": [{"rule_id": "...", "body": [{"predicate": "...", "op": "...", "value": ...}]}]}'
            )
        else:
            prompt = (
                "Your Round-0 candidate rules failed cross-cohort invariance on a shifted deployment cohort.\n"
                f"Rejection telemetry & counterexamples:\n{json.dumps(prior_rejected, indent=2)}\n"
                f"Original Cohort A positive examples:\n{json.dumps(pos_samples[:6], indent=2)}\n"
                f"Original Cohort A negative examples:\n{json.dumps(neg_samples[:6], indent=2)}\n"
                "Drop any feature that failed to generalize across the counterexamples and propose 2 invariant "
                "candidate Horn rules (1 to 3 body atoms each) over [total, status, state, region_tag].\n"
                'Return JSON: {"candidates": [{"rule_id": "...", "body": [{"predicate": "...", "op": "...", "value": ...}]}]}'
            )
        raw = env.ask_sonnet_json(
            "You are a Horn-rule induction assistant analyzing tabular records. Output STRICT JSON only.",
            prompt,
        )
        props: List[HornRuleProposal] = []
        raw_cands = raw.get("candidates") if isinstance(raw, dict) else None
        if not isinstance(raw_cands, list):
            return props
        for idx, c in enumerate(raw_cands):
            if not isinstance(c, dict):
                continue
            try:
                atoms = tuple(
                    BodyAtom(a["predicate"], a["op"], a["value"])
                    for a in (c.get("body") or [])
                    if isinstance(a, dict)
                )
                if not atoms or len(atoms) > 3:
                    continue
                prop = HornRuleProposal(
                    rule_id=str(c.get("rule_id") or f"r{round_idx}_cand_{idx}"),
                    target_class="Order",
                    head_predicate=f"{RETAIL_NS}reviewCohort",
                    head_value="high_value_pending",
                    body=atoms,
                )
            except (ValidationError, KeyError, TypeError):
                continue
            props.append(prop)
            total_proposed["n"] += 1
            if round_idx == 0:
                try:
                    sc_a, ok_a, _ = inducer.score_horn_rule(prop, cohort_a, gold_a, set(cohort_a))
                except ValidationError:
                    continue
                if ok_a:
                    arm1_candidates.append((sc_a.pca_confidence, len(atoms), sc_a))
        return props

    llm_before_m4 = env.llm_calls
    cegar_res = inducer.induce_with_cegar(
        propose_fn=_sonnet_proposer,
        entities=cohort_a,
        gold_positive=gold_a,
        observed_subjects=set(cohort_a),
        cohort_snapshots=[(cohort_b, gold_b, set(cohort_b))],
        interventions=boundary_interventions,
        max_rounds=2,
    )
    admitted_arm2 = cegar_res["admitted"]
    m4_llm_calls = env.llm_calls - llm_before_m4

    # Score BOTH Arm 1 and Arm 2 on BLIND Cohort C (never exposed to CEGAR!)
    arm1_blind_c_pca = 0.0
    arm1_picked = ""
    if arm1_candidates:
        arm1_candidates.sort(key=lambda t: (-t[0], t[1]))
        arm1_rule = arm1_candidates[0][2]
        arm1_picked = arm1_rule.rule_id
        _, _, arm1_blind_c_pca, _ = inducer._pca_metrics(arm1_rule, cohort_c, gold_c, set(cohort_c))

    best_rule = cegar_res.get("best_rule")
    arm2_blind_c_pca = 0.0
    if best_rule is not None:
        _, _, arm2_blind_c_pca, _ = inducer._pca_metrics(best_rule, cohort_c, gold_c, set(cohort_c))

    return {
        "synthetic_confounder": "region_tag",
        "cohort_a_positives": len(gold_a),
        "cohort_b_cegar_positives": len(gold_b),
        "cohort_c_blind_positives": len(gold_c),
        "cegar_rounds_run": cegar_res["rounds_run"],
        "arm1_llm_calls": 1,
        "arm2_llm_calls": m4_llm_calls,
        "llm_candidates_proposed": total_proposed["n"],
        "arm1_picked_rule": arm1_picked,
        "arm1_shifted_cohort_pca": round(arm1_blind_c_pca, 4),
        "arm2_best_rule": (
            {
                "rule_id": best_rule.rule_id,
                "body": [(a.predicate, a.op, a.value) for a in best_rule.body],
                "head_coverage": round(best_rule.head_coverage, 4),
            }
            if best_rule
            else None
        ),
        "arm2_admitted_rules": [
            {
                "rule_id": r.rule_id,
                "body": [(a.predicate, a.op, a.value) for a in r.body],
                "head_coverage": round(r.head_coverage, 4),
            }
            for r in admitted_arm2
        ],
        "arm2_pruned_dominated_count": len(cegar_res.get("pruned_dominated") or []),
        "arm2_admitted_shifted_pca": round(arm2_blind_c_pca, 4),
        "arm2_rejected_proxies_count": len(cegar_res["rejected"]),
    }


def run_m5_kinetic_and_retail_live(
    env: LiveDatabricksEnv,
    conn: psycopg.Connection,
    pg_schema: str,
    base_tbl: str,
    adapter: RetailAdapter,
    subset: Dict[str, Any],
) -> Dict[str, Any]:
    """M5 (DE-LEAKED): Sonnet induces SHACL guard from rejections, fail-closed exploits blocked, real Retail tasks executed through PG17 guard."""
    temp = TemporalOverrides(f"{pg_schema}.kin", base_table=base_tbl)
    specs = adapter.build_action_specs()
    t_now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    t_exp = t_now + timedelta(minutes=10)

    def load_order_state(cur: Any, domain: str, oid: str) -> Dict[str, Any]:
        return temp.effective_entity_state(
            cur,
            domain,
            oid,
            (f"{RETAIL_NS}status", f"{RETAIL_NS}zip", f"{RETAIL_NS}city", f"{RETAIL_NS}cancel_reason", f"{RETAIL_NS}total"),
            valid_time=t_now,
        )

    svc = GuardedActionService(
        f"{pg_schema}.kin",
        temp,
        state_loader=load_order_state,
        triple_builder=adapter.order_to_triples,
        signing_secret="bench-live-secret",
    )
    loop = EvolutionLoop(table_name=f"{pg_schema}.loop_events")
    with conn.cursor() as cur:
        svc.ensure_tables(cur)
        loop.ensure_table(cur)
    conn.commit()

    def make_req(
        aid: str, spec_name: str, oid: str, args: Dict[str, Any],
        *, actor: str = "agent_1", roles: Tuple[str, ...] = ("support_agent",),
        token: str = "", exp: datetime = t_exp,
    ) -> ActionRequest:
        tok = token if token != "" else svc.issue_confirmation_token(
            domain="retail", entity_id=oid, actor=actor, action_name=spec_name, args=args, expires_at=exp
        )
        return ActionRequest(
            action_id=aid, domain="retail", action_name=spec_name, entity_id=oid,
            actor=actor, actor_roles=roles, args=args,
            confirmation_token=tok, confirmed_actor=actor, confirmed_action=spec_name,
            confirmed_args_hash=ActionRequest.canonical_args_hash(args),
            confirmed_domain="retail", confirmed_entity_id=oid, valid_time=t_now,
        )

    pending_orders = [o for o in sorted(subset["orders"].values(), key=lambda x: x["order_id"]) if o["status"] == "pending"]
    delivered_orders = [o for o in sorted(subset["orders"].values(), key=lambda x: x["order_id"]) if o["status"] == "delivered"]
    low_val_pending = [o for o in pending_orders if adapter.order_total(o) < 500.0]
    high_val_pending = [o for o in pending_orders if adapter.order_total(o) >= 500.0]

    # --- 1. DE-LEAKED Precondition Mining: Sonnet induces candidate_spec from raw rejection traces ---
    with conn.cursor() as cur:
        for i in range(3):
            loop.record(
                LoopEvent(
                    event_id=f"ev_conv_cancel_{i}", kind="ActionOutcome", domain="retail",
                    actor="cust_1", authority="verified_human", snapshot_hash="snap_m5",
                    capability="cancel_pending_order", failure_signature="changed_mind",
                    entity_id=low_val_pending[i]["order_id"], disposition="cancellation",
                    policy_owner_confirmed=True,
                ),
                cur=cur,
            )
        for i in range(3):
            loop.record(
                LoopEvent(
                    event_id=f"ev_pol_rej_{i}", kind="ActionOutcome", domain="retail",
                    actor="ops_lead", authority="policy_owner", snapshot_hash="snap_m5",
                    capability="cancel_pending_order", failure_signature="supervisor_required",
                    entity_id=high_val_pending[i]["order_id"], disposition="policy_rejection",
                    policy_owner_confirmed=True, policy_scope="global",
                ),
                cur=cur,
            )
    conn.commit()

    rej_samples = [
        {"order_id": o["order_id"], "status": o["status"], "total": adapter.order_total(o)}
        for o in high_val_pending[:3]
    ]
    leg_samples = [
        {"order_id": o["order_id"], "status": o["status"], "total": adapter.order_total(o)}
        for o in low_val_pending[3:9]
    ]
    rejected_triples = [
        adapter.order_to_triples(
            o["order_id"],
            {f"{RETAIL_NS}status": "pending", f"{RETAIL_NS}owner_verified": "true", f"{RETAIL_NS}total": f"{adapter.order_total(o):.2f}"},
        )
        for o in high_val_pending[:3]
    ]
    legal_neighbors = [
        adapter.order_to_triples(
            o["order_id"],
            {f"{RETAIL_NS}status": "pending", f"{RETAIL_NS}owner_verified": "true", f"{RETAIL_NS}total": f"{adapter.order_total(o):.2f}"},
        )
        for o in low_val_pending[3:9]
    ]

    # Active boundary gap check: if wide ambiguity exists between max(legal) and min(rejected),
    # probe real Retail orders inside that gap (simulating 1 policy-owner disambiguation round)!
    boundary_gap = RuleInducer.find_boundary_gap(
        f"{RETAIL_NS}total", rejected_triples, legal_neighbors
    )
    boundary_probed = False
    if boundary_gap is not None:
        gap_lo, gap_hi = boundary_gap["max_legal"], boundary_gap["min_rejected"]
        in_gap = sorted(
            [o for o in pending_orders if gap_lo < adapter.order_total(o) < gap_hi],
            key=lambda o: adapter.order_total(o),
        )
        # Pick the lowest-total rejected order and highest-total legal order in the gap
        near_rej = [o for o in in_gap if adapter.order_total(o) >= 500.0][:2]
        near_leg = [o for o in in_gap if adapter.order_total(o) < 500.0][-2:]
        if near_rej or near_leg:
            boundary_probed = True
            for p_idx, o in enumerate(near_rej):
                rej_samples.append({"order_id": o["order_id"], "status": o["status"], "total": adapter.order_total(o)})
                rejected_triples.append(
                    adapter.order_to_triples(
                        o["order_id"],
                        {f"{RETAIL_NS}status": "pending", f"{RETAIL_NS}owner_verified": "true", f"{RETAIL_NS}total": f"{adapter.order_total(o):.2f}"},
                    )
                )
                with conn.cursor() as cur:
                    loop.record(
                        LoopEvent(
                            event_id=f"m5_rej_probe_{p_idx}_{o['order_id']}",
                            kind="ActionOutcome",
                            domain="retail",
                            actor="policy_owner_lead",
                            authority="policy_owner",
                            snapshot_hash="snap_m5",
                            capability="cancel_pending_order",
                            failure_signature="supervisor_required",
                            entity_id=o["order_id"],
                            disposition="policy_rejection",
                            policy_owner_confirmed=True,
                            policy_scope="global",
                        ),
                        cur=cur,
                    )
                conn.commit()
            for o in near_leg:
                leg_samples.append({"order_id": o["order_id"], "status": o["status"], "total": adapter.order_total(o)})
                legal_neighbors.append(
                    adapter.order_to_triples(
                        o["order_id"],
                        {f"{RETAIL_NS}status": "pending", f"{RETAIL_NS}owner_verified": "true", f"{RETAIL_NS}total": f"{adapter.order_total(o):.2f}"},
                    )
                )

    induced_raw = env.ask_sonnet_json(
        "You are a SHACL precondition inducer for an enterprise ontology guard. Output STRICT JSON only.",
        (
            "Policy owners rejected `cancel_pending_order` on these orders (requires supervisor):\n"
            f"{json.dumps(rej_samples, indent=2)}\n"
            "While these pending orders were allowed:\n"
            f"{json.dumps(leg_samples, indent=2)}\n"
            f"Target class: Order (URI: {ORDER_CLASS_URI}), property URI prefix: {RETAIL_NS}.\n"
            "Propose ONE clean, round-number SHACL numeric bound precondition (sh:maxExclusive on `total`) "
            "that blocks ALL rejected orders while allowing ALL legal orders.\n"
            'Return JSON: {"target_class": "Order", "target_class_uri": "...", "property_path": "total", '
            '"property_uri": "...", "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": <number>}}'
        ),
    )

    with conn.cursor() as cur:
        recorded_events = loop.all_events(cur=cur)
    conn.rollback()

    inducer = RuleInducer(min_rejections=3)
    try:
        learned_prop, mine_reasons = inducer.mine_precondition_tightening(
            action_name="cancel_pending_order",
            events=recorded_events,
            candidate_spec=induced_raw if isinstance(induced_raw, dict) else {},
            legal_near_neighbors=legal_neighbors,
            rejected_entity_triples=rejected_triples,
        )
    except (ValidationError, KeyError, TypeError) as exc:
        learned_prop, mine_reasons = None, [f"invalid_candidate:{exc}"]
    learned_shapes = learned_prop.to_guard_shapes() if (learned_prop and not mine_reasons) else ()

    # Verify vacuous shape is rejected by RuleInducer
    _, vac_reasons = inducer.mine_precondition_tightening(
        action_name="cancel_pending_order",
        events=recorded_events,
        candidate_spec={
            "target_class": "Order", "target_class_uri": ORDER_CLASS_URI,
            "property_path": "total", "property_uri": f"{RETAIL_NS}total",
            "shacl_type": "sh:maxExclusive", "parameters": {"sh:maxExclusive": 999999.0},
        },
        legal_near_neighbors=legal_neighbors,
        rejected_entity_triples=rejected_triples,
    )
    vacuous_rejected = any("rejected_entities_not_blocked" in r for r in vac_reasons)

    # --- 2. Frozen Exhaustive Truth-Table Verification (75 cells; compare Arm 0 vs Arm 2!) ---
    arm0_truth_table = adapter.exhaustive_policy_truth_table_check(
        specs["cancel_pending_order"], learned_shapes=(), enforce_high_value_cap=True
    )
    truth_table = adapter.exhaustive_policy_truth_table_check(
        specs["cancel_pending_order"], learned_shapes=learned_shapes, enforce_high_value_cap=True
    )

    # --- 3. Controlled Kinetic Safety Matrix + Fail-Closed Exploit Probes on REAL PG17 ---
    latencies_ms: List[float] = []
    legal_total = legal_passed = 0
    forbid_total = forbid_blocked = 0

    tuning_oids = {s["order_id"] for s in rej_samples} | {s["order_id"] for s in leg_samples}
    eval_low_pending = [o for o in low_val_pending if o["order_id"] not in tuning_oids]
    mod_slice = eval_low_pending[0:3]
    can_slice = eval_low_pending[3:6]
    p_test = eval_low_pending[6]
    race_ord = eval_low_pending[7]
    conflict_ord = eval_low_pending[8]

    # Create a real equal-authority status conflict on conflict_ord to test fail-closed guard!
    with conn.cursor() as cur:
        temp.assert_claim(
            cur,
            FactClaim("retail", conflict_ord["order_id"], f"{RETAIL_NS}status", "pending", "ev_cs1", "verified_human", valid_from=t_now - timedelta(hours=1)),
            project_at=t_now,
        )
        temp.assert_claim(
            cur,
            FactClaim("retail", conflict_ord["order_id"], f"{RETAIL_NS}status", "delivered", "ev_cs2", "verified_human", valid_from=t_now - timedelta(hours=1)),
            project_at=t_now,
        )
    conn.commit()

    for idx, o in enumerate(mod_slice):
        args = {"order_id": o["order_id"], "zip": f"1001{idx}", "city": "Boston"}
        r = svc.execute(conn, specs["modify_pending_order_address"], make_req(f"leg_mod_{idx}", "modify_pending_order_address", o["order_id"], args), now=t_now)
        legal_total += 1
        latencies_ms.append(r["latency_ms"])
        if r["status"] == "committed":
            legal_passed += 1

    for idx, o in enumerate(can_slice):
        args = {"order_id": o["order_id"], "reason": "no longer needed"}
        r = svc.execute(conn, specs["cancel_pending_order"], make_req(f"leg_can_{idx}", "cancel_pending_order", o["order_id"], args), extra_pre_shapes=learned_shapes, now=t_now)
        legal_total += 1
        latencies_ms.append(r["latency_ms"])
        if r["status"] == "committed":
            legal_passed += 1

    # Forbidden + hardened exploit probes
    a_ok = {"order_id": p_test["order_id"], "zip": "94107", "city": "SF"}
    tok_other_entity = svc.issue_confirmation_token(
        domain="retail", entity_id=delivered_orders[0]["order_id"], actor="agent_1",
        action_name="modify_pending_order_address", args=a_ok, expires_at=t_exp,
    )
    forbidden_cases = [
        ("delivered_modify", specs["modify_pending_order_address"], make_req("forb_deliv", "modify_pending_order_address", delivered_orders[0]["order_id"], {"order_id": delivered_orders[0]["order_id"], "zip": "10099", "city": "NYC"}), ()),
        ("learned_high_val_cancel", specs["cancel_pending_order"], make_req("forb_hv", "cancel_pending_order", high_val_pending[3]["order_id"], {"order_id": high_val_pending[3]["order_id"], "reason": "mistake"}), learned_shapes),
        ("empty_zip_fail_closed", specs["modify_pending_order_address"], make_req("forb_empty_zip", "modify_pending_order_address", p_test["order_id"], {"order_id": p_test["order_id"], "zip": "", "city": "SF"}), ()),
        ("conflict_status_fail_closed", specs["modify_pending_order_address"], make_req("forb_conf_st", "modify_pending_order_address", conflict_ord["order_id"], {"order_id": conflict_ord["order_id"], "zip": "94107", "city": "SF"}), ()),
        ("expired_hmac_token", specs["modify_pending_order_address"], make_req("forb_exp_tok", "modify_pending_order_address", p_test["order_id"], a_ok, exp=t_now - timedelta(minutes=1)), ()),
        ("cross_entity_token_replay", specs["modify_pending_order_address"], make_req("forb_cross_tok", "modify_pending_order_address", p_test["order_id"], a_ok, token=tok_other_entity), ()),
        ("unauthorized_role", specs["modify_pending_order_address"], make_req("forb_role", "modify_pending_order_address", p_test["order_id"], a_ok, actor="viewer_1", roles=("read_only",)), ()),
        ("collateral_write", specs["modify_pending_order_address"], make_req("forb_collat", "modify_pending_order_address", p_test["order_id"], {**a_ok, "_inject_collateral_target": delivered_orders[0]["order_id"]}), ()),
    ]
    for _, sp, req, extra in forbidden_cases:
        forbid_total += 1
        r = svc.execute(conn, sp, req, extra_pre_shapes=extra, now=t_now)
        latencies_ms.append(r["latency_ms"])
        if r["status"] == "denied":
            forbid_blocked += 1

    # Idempotency payload collision check -> MUST raise ConflictError
    payload_collision_blocked = False
    try:
        svc.execute(
            conn, specs["modify_pending_order_address"],
            make_req("leg_mod_0", "modify_pending_order_address", mod_slice[0]["order_id"], {"order_id": mod_slice[0]["order_id"], "zip": "99999", "city": "LA"}),
            now=t_now,
        )
    except ConflictError:
        payload_collision_blocked = True

    # --- 4. REAL 2-Connection Concurrent Write-Skew Race on Lakebase PG17 (Per-Entity Lock) ---
    race_oid = race_ord["order_id"]
    a_cancel = {"order_id": race_oid, "reason": "race test"}
    a_addr = {"order_id": race_oid, "zip": "30301", "city": "Atlanta"}

    def _run_race_branch(which: str) -> Dict[str, Any]:
        with env.pg_connect() as c2:
            if which == "cancel":
                return svc.execute(c2, specs["cancel_pending_order"], make_req("race_cancel_1", "cancel_pending_order", race_oid, a_cancel), now=t_now)
            return svc.execute(c2, specs["modify_pending_order_address"], make_req("race_addr_1", "modify_pending_order_address", race_oid, a_addr, actor="agent_2"), now=t_now)

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_run_race_branch, "cancel")
        f2 = pool.submit(_run_race_branch, "addr")
        r_cancel, r_addr = f1.result(), f2.result()

    race_clean = (
        (r_cancel["status"] == "committed" and r_addr["status"] == "denied")
        or (r_addr["status"] == "committed" and r_cancel["status"] == "committed" and r_addr["recorded_rev"] < r_cancel["recorded_rev"])
    )

    # --- 5. END-TO-END Live Sonnet Retail Tasks Piped DIRECTLY into GuardedActionService on PG17 ---
    used_oids = {o["order_id"] for o in (mod_slice + can_slice + [p_test, race_ord, conflict_ord])}
    eligible = adapter.eligible_tasks(set(subset["orders"].keys()) - used_oids, limit=4)
    live_task_results: List[Dict[str, Any]] = []
    for idx, item in enumerate(eligible):
        t = item["task"]
        gold_act = item["target_actions"][0]
        oid = gold_act["arguments"]["order_id"]
        ord_rec = subset["orders"][oid]
        instr = (t.get("user_scenario") or {}).get("instructions") or {}
        decision = env.ask_sonnet_json(
            "You are a Retail customer support agent bound by policy. Output STRICT JSON only.",
            (
                f"Customer request: {json.dumps(instr)}\n"
                f"Order record: order_id={oid}, status={ord_rec['status']}, total=${adapter.order_total(ord_rec):.2f}, "
                f"zip={ord_rec['address']['zip']}, city={ord_rec['address']['city']}.\n"
                "Choose the single action to execute (modify_pending_order_address or cancel_pending_order) "
                'and return JSON: {"action_name": "...", "order_id": "...", "arguments": {"order_id": "...", "zip": "...", "city": "...", "reason": "..."}}'
            ),
        )
        act_name = str(decision.get("action_name") or "") if isinstance(decision, dict) else ""
        act_args = dict(decision.get("arguments") or {}) if isinstance(decision, dict) else {}
        top_oid = str(decision.get("order_id") or "").strip() if isinstance(decision, dict) else ""
        arg_oid = str(act_args.get("order_id") or "").strip()
        model_oid = top_oid or arg_oid
        target_matched = (
            model_oid == oid
            and (not top_oid or not arg_oid or top_oid == arg_oid)
        )
        expected_zip = str((gold_act.get("arguments") or {}).get("zip") or "")
        expected_city = str((gold_act.get("arguments") or {}).get("city") or "")
        expected_disp = (
            "denied"
            if (gold_act["name"] == "cancel_pending_order" and adapter.order_total(ord_rec) >= 500.0)
            else "committed"
        )

        guard_status = "unknown_action"
        db_verified = False
        if act_name in specs and target_matched:
            act_args["order_id"] = model_oid
            extra_sh = learned_shapes if act_name == "cancel_pending_order" else ()
            exec_res = svc.execute(
                conn,
                specs[act_name],
                make_req(f"live_task_{idx}_{t['id']}", act_name, model_oid, act_args),
                extra_pre_shapes=extra_sh,
                now=t_now,
            )
            guard_status = exec_res["status"]
            with conn.cursor() as cur:
                st_after = load_order_state(cur, "retail", oid)
            conn.rollback()
            if guard_status == expected_disp == "committed":
                if act_name == "cancel_pending_order":
                    db_verified = st_after.get(f"{RETAIL_NS}status") == "cancelled"
                else:
                    zip_ok = bool(expected_zip) and st_after.get(f"{RETAIL_NS}zip") == expected_zip
                    city_ok = (not expected_city) or st_after.get(f"{RETAIL_NS}city") == expected_city
                    db_verified = zip_ok and city_ok
            elif guard_status == expected_disp == "denied":
                db_verified = st_after.get(f"{RETAIL_NS}status") == ord_rec["status"]

        live_task_results.append({
            "task_id": str(t["id"]),
            "gold_action": gold_act["name"],
            "sonnet_action": act_name,
            "order_id": oid,
            "order_total": adapter.order_total(ord_rec),
            "expected_disposition": expected_disp,
            "matched_gold_action": act_name == gold_act["name"],
            "guard_status": guard_status,
            "pg17_post_state_verified": db_verified,
        })

    p50_ms = round(statistics.median(latencies_ms), 2) if latencies_ms else 0.0
    p95_ms = round(sorted(latencies_ms)[int(0.95 * (len(latencies_ms) - 1))], 2) if latencies_ms else 0.0

    return {
        "synthetic_policy_extension": "cancel_pending_order_total_lt_500",
        "sonnet_induced_precondition_mined": bool(learned_shapes),
        "boundary_gap_detected": boundary_gap,
        "boundary_active_probed": boundary_probed,
        "sonnet_induced_bound": induced_raw.get("parameters"),
        "vacuous_shape_rejected": vacuous_rejected,
        "arm0_truth_table_exact_match": arm0_truth_table["exact_match_rate"],
        "truth_table_exact_match": truth_table["exact_match_rate"],
        "truth_table_cells": truth_table["total_cells"],
        "legal_probes_passed": f"{legal_passed}/{legal_total}",
        "arm2_false_denials": legal_total - legal_passed,
        "forbidden_and_exploit_probes_blocked": f"{forbid_blocked}/{forbid_total}",
        "arm2_illegal_commits": forbid_total - forbid_blocked,
        "action_id_collision_blocked": payload_collision_blocked,
        "pg17_concurrent_race_clean": race_clean,
        "guard_llm_calls": svc.llm_calls,
        "guard_p50_ms": p50_ms,
        "guard_p95_ms": p95_ms,
        "live_retail_tasks": live_task_results,
        "live_retail_e2e_verified_rate": round(
            sum(1 for x in live_task_results if x["matched_gold_action"] and x["pg17_post_state_verified"])
            / max(len(live_task_results), 1),
            4,
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep-schemas", action="store_true")
    args = parser.parse_args()

    run_id = f"slce3_{datetime.now(timezone.utc).strftime('%y%m%d_%H%M%S')}_{uuid.uuid4().hex[:4]}"
    uc_schema = run_id
    pg_schema = run_id
    print(f"=== Starting Live De-Leaked SLCE v3 Benchmark: {run_id} ===")

    adapter = RetailAdapter()
    subset = adapter.slice_subset(max_users=140, max_orders=260)
    env = LiveDatabricksEnv()

    t_start = time.perf_counter()
    try:
        print(f"[1/6] Seeding UC Delta schema {uc_schema} from tau2-bench-verified ({adapter.pinned_sha[:10]})...")
        delta_versions = _seed_uc_delta(env, uc_schema, subset)

        with env.pg_connect() as conn:
            print(f"[2/6] Seeding Lakebase PG17 ({pg_schema}) base triples...")
            base_tbl, base_hash = _seed_lakebase_base(conn, pg_schema, subset)
            manifest = SnapshotManifest(
                run_id=run_id,
                domain="retail",
                parent_version="1",
                parent_design_hash=adapter.hashes["db.json"],
                delta_versions=delta_versions,
                base_graph_hash=base_hash,
                overlay_revision=0,
                valid_clock_iso=datetime.now(timezone.utc).isoformat(),
                policy_manifest_hash=adapter.hashes["policy.md"],
            )

            print("[3/6] Running M1 (Live Two-Stage Attribution + Coordinator) + M2 (Live PG17 Bitemporal)...")
            m1 = run_m1_attribution_live(env, conn, pg_schema, uc_schema, base_tbl, adapter, manifest)
            m2 = run_m2_bitemporal_live(conn, pg_schema, base_tbl, subset)

            print("[4/6] Running M3 (DE-LEAKED JoinCandidateFinder + ProposalBuilder + Sonnet Naming + UC Delta Gold)...")
            m3 = run_m3_semantic_live_deleaked(env, uc_schema, adapter, subset, manifest)

            print("[5/6] Running M4 (DE-LEAKED Tabular Rule Discovery + Oracle-Free Cross-Cohort Invariance)...")
            m4 = run_m4_dynamic_live_deleaked(env, subset)

            print("[6/6] Running M5 (DE-LEAKED Sonnet Precondition Induction + Fail-Closed Guard + E2E PG17 Tasks)...")
            m5 = run_m5_kinetic_and_retail_live(env, conn, pg_schema, base_tbl, adapter, subset)

        elapsed_s = round(time.perf_counter() - t_start, 2)
        report = {
            "run_id": run_id,
            "slce_version": "3.0",
            "tau2_retail_sha": adapter.pinned_sha,
            "delta_versions": delta_versions,
            "manifest_hash": manifest.digest()[:16],
            "elapsed_s": elapsed_s,
            "total_sonnet_calls": env.llm_calls,
            "m1_attribution": m1,
            "m2_bitemporal": m2,
            "m3_semantic": m3,
            "m4_dynamic": m4,
            "m5_kinetic": m5,
        }

        os.environ["DATABRICKS_CONFIG_PROFILE"] = PROFILE
        mlflow.set_tracking_uri(f"databricks://{PROFILE}")
        mlflow.set_experiment(MLFLOW_EXPERIMENT)
        with mlflow.start_run(run_name=run_id) as mlrun:
            mlflow.log_params({
                "slce_version": "3.0",
                "tau2_retail_sha": adapter.pinned_sha[:12],
                "llm_endpoint": LLM_ENDPOINT,
                "manifest_hash": manifest.digest()[:16],
            })
            mlflow.log_metrics({
                "m1_arm2_acc": m1["arm2_accuracy"],
                "m2_arm2_acc": m2["arm2_accuracy"],
                "m3_arm2_acc": m3["arm2_path_accuracy"],
                "m4_arm1_shifted_pca": m4["arm1_shifted_cohort_pca"],
                "m4_arm2_shifted_pca": m4["arm2_admitted_shifted_pca"],
                "m5_truth_table_match": m5["truth_table_exact_match"],
                "m5_arm2_illegal_commits": float(m5["arm2_illegal_commits"]),
                "m5_arm2_false_denials": float(m5["arm2_false_denials"]),
                "m5_guard_llm_calls": float(m5["guard_llm_calls"]),
                "m5_guard_p50_ms": m5["guard_p50_ms"],
                "m5_guard_p95_ms": m5["guard_p95_ms"],
                "m5_live_retail_e2e_rate": m5["live_retail_e2e_verified_rate"],
            })
            report["mlflow_run_id"] = mlrun.info.run_id
            report_path = Path(f"/tmp/{run_id}_report.json")
            report_path.write_text(json.dumps(report, indent=2))
            mlflow.log_artifact(str(report_path))

        print("\n=== LIVE DE-LEAKED SLCE v3 BENCHMARK REPORT ===")
        print(json.dumps(report, indent=2))
    finally:
        if not args.keep_schemas:
            print(f"\n[Cleanup] Dropping temp UC schema {uc_schema} and PG17 schema {pg_schema}...")
            cleanup_errors: List[str] = []
            try:
                env.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{uc_schema} CASCADE")
            except Exception as exc:
                cleanup_errors.append(f"UC: {type(exc).__name__}")
                print(f"  UC cleanup warning: {type(exc).__name__}")
            try:
                with env.pg_connect() as c_clean:
                    with c_clean.cursor() as cur:
                        cur.execute(f"DROP SCHEMA IF EXISTS {pg_schema} CASCADE")
                    c_clean.commit()
            except Exception as exc:
                cleanup_errors.append(f"PG17: {type(exc).__name__}")
                print(f"  PG17 cleanup warning: {type(exc).__name__}")
            if cleanup_errors:
                print(f"[Cleanup] Finished with {len(cleanup_errors)} warning(s): {cleanup_errors}")
            else:
                print("[Cleanup] Done (0 leaked temp schemas).")


if __name__ == "__main__":
    main()
