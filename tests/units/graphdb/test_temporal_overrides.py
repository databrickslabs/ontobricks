"""Unit and adversarial tests for bitemporal overrides and companion projection."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any, List, Tuple

import pytest

from back.core.errors import ConflictError, ValidationError
from back.core.graphdb import FactClaim
from back.core.graphdb.lakebase import TemporalOverrides, _companion_ddl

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
                domain="retail",
                subject="user:1",
                predicate="retail:zip",
                object="00000",
                evidence_id="ev_bad",
                authority="unverified",
                valid_from=T0,
            ),
        )

    # 1. Initial claim for [T0, FAR_FUTURE)
    r1 = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail",
            subject="user:1",
            predicate="retail:zip",
            object="80279",
            evidence_id="ev1",
            authority="agent_verified",
            valid_from=T0,
        ),
        project_at=T2,
    )
    assert r1["status"] == "applied"

    # 2. Equal-authority retraction closes prior and suppresses base fallback
    r_ret = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail",
            subject="user:1",
            predicate="retail:zip",
            object="80279",
            evidence_id="ev_ret1",
            authority="agent_verified",
            valid_from=T1,
            valid_to=T2,
            retract=True,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r_ret["status"] == "retracted"
    rd_ret = temp.read_as_of(cur, "retail", "user:1", "retail:zip", valid_time=T1 + timedelta(days=5))
    assert rd_ret["status"] == "retracted"
    assert rd_ret["values"] == []
    eff_ret = temp.effective_entity_state(cur, "retail", "user:1", ("retail:zip",), valid_time=T1 + timedelta(days=5))
    assert "retail:zip" not in eff_ret

    # 3. Higher-authority middle correction for [T1, T2) splits tails cleanly
    r2 = temp.assert_claim(
        cur,
        FactClaim(
            domain="retail",
            subject="user:1",
            predicate="retail:zip",
            object="10083",
            evidence_id="ev2",
            authority="verified_human",
            valid_from=T1,
            valid_to=T2,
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
            domain="retail",
            subject="user:1",
            predicate="retail:zip",
            object="94107",
            evidence_id="ev3",
            authority="verified_human",
            valid_from=T1,
            valid_to=T2,
        ),
        project_at=T1 + timedelta(days=5),
    )
    assert r3["status"] == "conflict"
    cid = r3["conflicts"][0]
    eff_conf = temp.effective_entity_state(cur, "retail", "user:1", ("retail:zip",), valid_time=T1 + timedelta(days=5))
    assert "retail:zip" not in eff_conf

    cur.execute(f"SELECT op, object FROM {temp.overrides_table} WHERE subject = 'user:1'")
    assert ("del", "80279") in cur.fetchall()

    # 5. Resolve conflict closes both competing versions and marks conflict resolved
    r_res = temp.resolve_conflict(
        cur,
        cid,
        FactClaim(
            domain="retail",
            subject="user:1",
            predicate="retail:zip",
            object="10001",
            evidence_id="ev_res",
            authority="verified_human",
            valid_from=T1,
            valid_to=T2,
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

        # Lower-authority C@60 explicitly superseding ONLY evA is blocked by B@80 -> MUST NOT close A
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

        # resolve_conflict passing original winning claim value/evidence_id MUST NOT hit duplicate shortcut
        res = temp.resolve_conflict(cur, cid, FactClaim("d", "e1", "p:zip", "A", "evA", "verified_human", valid_from=T0, valid_to=T2))
        assert res["status"] == "applied"
        assert temp.read_as_of(cur, "d", "e1", "p:zip", valid_time=T1)["values"] == ["A"]

        # Re-resolving already-resolved conflict raises ConflictError
        with pytest.raises(ConflictError):
            temp.resolve_conflict(cur, cid, FactClaim("d", "e1", "p:zip", "B", "evB2", "verified_human", valid_from=T0, valid_to=T2))

        # Backdating explicit recorded_rev is rejected
        with pytest.raises(ValidationError):
            temp.assert_claim(cur, FactClaim("d", "e1", "p:zip", "Z", "evZ", "system_of_record", valid_from=T0), recorded_rev=1)

        # Expired temporal override at T3 (status='empty') MUST NOT hide base data OR delete manual 'user' rows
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


def test_temporal_overrides_rejects_invalid_sql_identifiers() -> None:
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        TemporalOverrides("bad; DROP TABLE users;--")
    with pytest.raises(ValidationError, match="exceeds 44-byte PostgreSQL limit"):
        TemporalOverrides("g" * 52)
    # Schema-qualified prefix checks 63-byte PG limit per segment (44-byte limit on final segment)
    qualified = TemporalOverrides(f"{'s' * 42}.slce")
    assert qualified.history_table == f"{'s' * 42}.slce__overrides_history"
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        TemporalOverrides("safe_pref", overrides_table="bad-table")
    with pytest.raises(ValidationError, match="Invalid SQL identifier"):
        TemporalOverrides("safe_pref", base_table="bad;table")


def test_temporal_overrides_codex_hardening_invariants() -> None:
    from back.core.graphdb import interfaces
    from back.core.graphdb.lakebase.TemporalOverrides import FAR_FUTURE

    # Package exports keep real classes (not module shadows)
    for cls_name in ("GraphBuilder", "GraphHealthProbe", "GraphProvisioner"):
        assert isinstance(getattr(interfaces, cls_name), type)

    # FAR_FUTURE stays within year 9999 even at +14:00
    assert FAR_FUTURE.astimezone(timezone(timedelta(hours=14))).year == 9999

    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("hardened", base_table="base_h")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_h (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_h VALUES ('s1', 'p:k', 'base')")
        cur.execute("INSERT INTO base_h VALUES ('s2', 'p:tag', 'alpha')")
        cur.execute("INSERT INTO base_h VALUES ('s2', 'p:tag', 'beta')")
        temp.ensure_tables(cur)

        # 1. Manual user 'del' colliding with temporal 'del' is never clobbered
        cur.execute(
            f"INSERT INTO {temp.overrides_table} (subject, predicate, object, op, origin, change_id) "
            "VALUES ('s1', 'p:k', 'base', 'del', 'user', 'manual_hide_1')"
        )
        temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:k", "corrected", "ev_corr", "verified_human", valid_from=T0, valid_to=T2),
            project_at=T1,
        )
        temp.project_key(cur, "d1", "s1", "p:k", T3)
        cur.execute(f"SELECT op, object, origin, change_id FROM {temp.overrides_table} WHERE subject='s1'")
        assert cur.fetchall() == [("del", "base", "user", "manual_hide_1")]

        # 2. Duplicate retry still honors requested projection
        temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:dup", "v1", "ev_dup", "verified_human", valid_from=T0, valid_to=T2),
        )
        dup_res = temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:dup", "v1", "ev_dup", "verified_human", valid_from=T0, valid_to=T2),
            project_at=T1,
        )
        assert dup_res["status"] == "duplicate"
        cur.execute(f"SELECT object, op FROM {temp.overrides_table} WHERE subject='s1' AND predicate='p:dup'")
        assert cur.fetchall() == [("v1", "add")]

        # 3. Single-domain binding prevents cross-domain projection overwrite
        with pytest.raises(ValidationError, match="bound to domain"):
            temp.assert_claim(
                cur,
                FactClaim("d2", "s1", "p:k", "other", "ev_d2", "verified_human", valid_from=T0),
            )

        # 4. Reusing committed recorded_rev is rejected
        r_rev = temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:rev", "A", "ev_r1", "verified_human", valid_from=T0),
        )
        with pytest.raises(ValidationError, match="strictly greater"):
            temp.assert_claim(
                cur,
                FactClaim("d1", "s1", "p:rev", "B", "ev_r2", "system_of_record", valid_from=T0),
                recorded_rev=r_rev["recorded_rev"],
            )

        # 5. Weaker claim with differing datatype cannot overwrite stronger datatype
        temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:num", "1", "ev_int", "system_of_record", datatype="xsd:integer", valid_from=T0),
            project_at=T1,
        )
        r_weak_str = temp.assert_claim(
            cur,
            FactClaim("d1", "s1", "p:num", "1", "ev_str", "agent_inferred", datatype="xsd:string", valid_from=T0),
            project_at=T1,
        )
        assert r_weak_str["status"] == "superseded_by_higher_authority"
        cur.execute(f"SELECT datatype FROM {temp.overrides_table} WHERE subject='s1' AND predicate='p:num'")
        assert cur.fetchone()[0] == "xsd:integer"

        # 6. Wildcard multivalued retraction + single reassertion keeps sibling suppressed
        temp.assert_claim(
            cur,
            FactClaim("d1", "s2", "p:tag", "", "ev_wc", "verified_human", valid_from=T0, valid_to=T2, is_functional=False, retract=True),
        )
        temp.assert_claim(
            cur,
            FactClaim("d1", "s2", "p:tag", "alpha", "ev_alpha", "system_of_record", valid_from=T0, valid_to=T2, is_functional=False),
            project_at=T1,
        )
        assert temp.effective_entity_state(cur, "d1", "s2", ("p:tag",), valid_time=T1)["p:tag"] == "alpha"

        # 7. Conflict resolution enforces overlap coverage & functional/retraction semantics, and suppresses derived adds
        cur.execute(
            f"INSERT INTO {temp.overrides_table} (subject, predicate, object, op, origin) "
            "VALUES ('s3', 'p:derived', 'reasoned_val', 'add', 'reasoning')"
        )
        temp.assert_claim(cur, FactClaim("d1", "s3", "p:derived", "A", "ev_c1", "verified_human", valid_from=T0, valid_to=T2))
        rc = temp.assert_claim(cur, FactClaim("d1", "s3", "p:derived", "B", "ev_c2", "verified_human", valid_from=T0, valid_to=T2), project_at=T1)
        cid = rc["conflicts"][0]
        cur.execute(f"SELECT op, object FROM {temp.overrides_table} WHERE subject='s3' AND predicate='p:derived'")
        assert ("del", "reasoned_val") in cur.fetchall()
        with pytest.raises(ValidationError, match="cover the entire conflict overlap"):
            temp.resolve_conflict(cur, cid, FactClaim("d1", "s3", "p:derived", "W", "ev_w1", "verified_human", valid_from=T2, valid_to=T3))
        with pytest.raises(ValidationError, match="functional winning claim"):
            temp.resolve_conflict(cur, cid, FactClaim("d1", "s3", "p:derived", "W", "ev_w2", "verified_human", valid_from=T0, valid_to=T2, is_functional=False))
        res_ok = temp.resolve_conflict(cur, cid, FactClaim("d1", "s3", "p:derived", "W", "ev_w3", "verified_human", valid_from=T0, valid_to=T2), project_at=T1)
        assert res_ok["status"] == "applied"
        assert temp.read_as_of(cur, "d1", "s3", "p:derived", valid_time=T1)["values"] == ["W"]

        # 8. Batch assert_claims commits multiple claims under one newly reserved revision
        batch = temp.assert_claims(
            cur,
            [
                FactClaim("d1", "s4", "p:a", "1", "ev_b1", "verified_human", valid_from=T0),
                FactClaim("d1", "s4", "p:b", "2", "ev_b2", "verified_human", valid_from=T0),
            ],
            project_at=T1,
        )
        assert batch["recorded_rev"] is not None
        assert all(r["recorded_rev"] == batch["recorded_rev"] for r in batch["results"])


def test_temporal_overrides_pass3_edge_cases() -> None:
    from types import SimpleNamespace
    from back.core.graphdb.lakebase.TemporalOverrides import _is_bare_autocommit

    # 1. psycopg3-style autocommit=True inside conn.transaction() (INTRANS=2) is NOT bare autocommit
    cur_intrans = SimpleNamespace(connection=SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=2)))
    cur_idle = SimpleNamespace(connection=SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=0)))
    assert _is_bare_autocommit(cur_intrans) is False
    assert _is_bare_autocommit(cur_idle) is True

    conn = _PgOnSqliteConn()
    temp = TemporalOverrides("pass3", base_table="base_p3")
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE base_p3 (subject TEXT, predicate TEXT, object TEXT)")
        cur.execute("INSERT INTO base_p3 VALUES ('s1', 'p:fn', 'B')")
        temp.ensure_tables(cur)

        # 2. Trailing whitespace in domain rejected upfront
        with pytest.raises(ValidationError, match="without surrounding whitespace"):
            temp.assert_claim(cur, FactClaim("d1 ", "s1", "p:k", "v", "ev_ws", "verified_human", valid_from=T0))

        # 3. Authority upgrade on duplicate evidence_id replaces lower-authority claim
        temp.assert_claim(cur, FactClaim("d1", "s1", "p:up", "A", "ev_up", "agent_verified", valid_from=T0, valid_to=T2))
        up = temp.assert_claim(cur, FactClaim("d1", "s1", "p:up", "A", "ev_up", "system_of_record", valid_from=T0, valid_to=T2))
        assert up["status"] == "applied"
        r_low = temp.assert_claim(cur, FactClaim("d1", "s1", "p:up", "B", "ev_low", "verified_human", valid_from=T0, valid_to=T2))
        assert r_low["status"] == "superseded_by_higher_authority"

        # 4. Multivalued explicit supersession closes superseded prior
        temp.assert_claim(cur, FactClaim("d1", "s2", "p:mv", "A", "ev_m1", "verified_human", valid_from=T0, is_functional=False))
        temp.assert_claim(cur, FactClaim("d1", "s2", "p:mv", "B", "ev_m2", "verified_human", valid_from=T0, is_functional=False, supersedes_evidence_id="ev_m1"))
        assert temp.read_as_of(cur, "d1", "s2", "p:mv", valid_time=T1)["values"] == ["B"]

        # 5. Mixed cardinality on overlapping interval rejected
        with pytest.raises(ValidationError, match="Cannot mix functional and multivalued"):
            temp.assert_claim(cur, FactClaim("d1", "s2", "p:mv", "C", "ev_m3", "verified_human", valid_from=T0, is_functional=True))

        # 6. resolve_conflict fails BEFORE mutating if wider winner interval hits equal-authority contender
        temp.assert_claim(cur, FactClaim("d1", "s3", "p:c", "A", "ev_a", "verified_human", valid_from=T0, valid_to=T1))
        rc = temp.assert_claim(cur, FactClaim("d1", "s3", "p:c", "B", "ev_b", "verified_human", valid_from=T0, valid_to=T1))
        temp.assert_claim(cur, FactClaim("d1", "s3", "p:c", "C", "ev_c", "verified_human", valid_from=T1, valid_to=T2))
        with pytest.raises(ConflictError, match="blocked by active contender"):
            temp.resolve_conflict(cur, rc["conflicts"][0], FactClaim("d1", "s3", "p:c", "W", "ev_w", "verified_human", valid_from=T0, valid_to=T2))
        assert temp.read_as_of(cur, "d1", "s3", "p:c", valid_time=T0 + timedelta(days=1))["conflicted"] is True
        assert temp.read_as_of(cur, "d1", "s3", "p:c", valid_time=T1 + timedelta(days=1))["values"] == ["C"]

        # 7. Targeted functional retraction of A keeps unrelated base B in both effective_entity_state and projection
        temp.assert_claim(cur, FactClaim("d1", "s1", "p:fn", "A", "ev_fn1", "verified_human", valid_from=T0, valid_to=T2), project_at=T1)
        temp.assert_claim(cur, FactClaim("d1", "s1", "p:fn", "A", "ev_fn2", "verified_human", valid_from=T0, valid_to=T2, retract=True), project_at=T1)
        assert temp.effective_entity_state(cur, "d1", "s1", ("p:fn",), valid_time=T1)["p:fn"] == "B"

