"""Bitemporal assertion history and atomic ``_overrides`` projection for Lakebase."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from back.core.errors import ConflictError, NotFoundError, ValidationError
from back.core.graphdb.FactClaim import (
    AUTHORITY_RANK,
    MIN_DURABLE_AUTHORITY_SCORE,
    FactClaim,
)
from back.core.graphdb.interfaces.TemporalOverrideStore import TemporalOverrideStore
from back.core.graphdb.lakebase._companion_ddl import ensure_pgcrypto
from back.core.graphdb.overrides import (
    DURABLE_ORIGINS,
    OP_ADD,
    OP_DEL,
    validate_origin,
)
from back.core.helpers import SAFE_SQL_IDENT

FAR_FUTURE = datetime(9999, 12, 30, 0, 0, 0, tzinfo=timezone.utc)
MAX_REV = 2**62
_TEMPORAL_CHANGE_PREFIX = "temporal:"
_PG_MAX_IDENT_BYTES = 63
_MAX_PREFIX_BYTES = _PG_MAX_IDENT_BYTES - len("__overrides_history")

_HIST_COLS = (
    "version_id", "domain", "subject", "predicate", "object", "datatype",
    "origin", "author", "evidence_id", "authority", "is_functional",
    "retracted", "valid_from", "valid_to", "recorded_rev", "closed_rev",
)
_READ_COLS = (
    "version_id", "object", "datatype", "origin", "authority",
    "is_functional", "retracted", "evidence_id", "recorded_rev",
)
_DOMAIN_LOCK_SENTINEL = "__domain_lock__"


def _is_bare_autocommit(cur: Any) -> bool:
    conn = getattr(cur, "connection", None)
    if conn is None:
        return False
    info = getattr(conn, "info", None)
    tx_status = getattr(info, "transaction_status", None)
    if tx_status is not None:
        return bool(getattr(conn, "autocommit", False)) and int(tx_status) == 0
    in_tx = getattr(conn, "in_transaction", None)
    if in_tx is not None and bool(in_tx):
        return False
    return bool(getattr(conn, "autocommit", False))


def _check_mixed_cardinality(
    overlapping: Sequence[Dict[str, Any]], claim: FactClaim, superseded_ids: set[str]
) -> None:
    for prior in overlapping:
        if bool(prior["retracted"]) or prior["evidence_id"] in superseded_ids:
            continue
        if bool(prior["is_functional"]) != bool(claim.is_functional):
            raise ValidationError(
                f"Cannot mix functional and multivalued claims for ({claim.subject!r}, {claim.predicate!r})"
            )


def _apply_read_to_entity_state(
    state: Dict[str, Any], pred: str, rd: Dict[str, Any], base_vals: Sequence[str]
) -> None:
    if rd["status"] == "empty":
        return
    if rd["conflicted"]:
        state.pop(pred, None)
        return
    if rd["is_functional"]:
        if rd["status"] == "ok" and rd["values"]:
            state[pred] = rd["values"][0]
        elif rd["wildcard_retract"] or not rd["retracted_objects"] or state.get(pred) in rd["retracted_objects"]:
            state.pop(pred, None)
        return
    surviving = set() if rd["wildcard_retract"] else set(base_vals)
    surviving -= set(rd["retracted_objects"])
    surviving |= set(rd["values"])
    if not surviving:
        state.pop(pred, None)
    elif len(surviving) == 1:
        state[pred] = next(iter(surviving))
    else:
        state[pred] = sorted(surviving)


def _utc(ts: Optional[Any]) -> datetime:
    if ts is None:
        return datetime.now(timezone.utc)
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts)
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _authority_score(authority: str) -> int:
    return AUTHORITY_RANK.get(authority, 0)


def _row_to_dict(row: Any, cols: Sequence[str]) -> Dict[str, Any]:
    return dict(row) if isinstance(row, dict) else dict(zip(cols, row, strict=False))


def _intersect_with_list(
    span: Tuple[datetime, datetime],
    segments: Sequence[Tuple[datetime, datetime]],
) -> List[Tuple[datetime, datetime]]:
    s0, e0 = span
    return [(a, b) for s1, e1 in segments if (a := max(s0, s1)) < (b := min(e0, e1))]


def _subtract_intervals(
    span: Tuple[datetime, datetime],
    cuts: Sequence[Tuple[datetime, datetime]],
) -> List[Tuple[datetime, datetime]]:
    remaining = [span]
    for cs, ce in sorted(cuts):
        nxt: List[Tuple[datetime, datetime]] = []
        for s, e in remaining:
            if ce <= s or cs >= e:
                nxt.append((s, e))
            else:
                if s < cs:
                    nxt.append((s, cs))
                if ce < e:
                    nxt.append((ce, e))
        remaining = nxt
    return [(s, e) for s, e in remaining if s < e]


def _validate_ident(name: str, label: str, *, max_bytes: int = _PG_MAX_IDENT_BYTES) -> str:
    val = (name or "").strip()
    if not val or not SAFE_SQL_IDENT.match(val):
        raise ValidationError(f"Invalid SQL identifier for {label}: {name!r}")
    parts = val.split(".")
    if any(not p for p in parts):
        raise ValidationError(f"Invalid SQL identifier for {label}: {name!r}")
    for p in parts[:-1]:
        if len(p.encode("utf-8")) > _PG_MAX_IDENT_BYTES:
            raise ValidationError(
                f"SQL identifier segment for {label} exceeds {_PG_MAX_IDENT_BYTES}-byte PostgreSQL limit: {p!r}"
            )
    if len(parts[-1].encode("utf-8")) > max_bytes:
        raise ValidationError(
            f"SQL identifier for {label} exceeds {max_bytes}-byte PostgreSQL limit: {name!r}"
        )
    return val


def _ensure_temporal_tables(
    cur: Any,
    rev_table: str,
    history_table: str,
    conflicts_table: str,
    overrides_table: str,
    safe_idx: str,
) -> None:
    """Create bitemporal history, conflict, revision counter, and canonical overrides tables."""
    ensure_pgcrypto(cur)
    cur.execute(f"CREATE TABLE IF NOT EXISTS {rev_table} (domain TEXT PRIMARY KEY, rev BIGINT NOT NULL DEFAULT 0)")
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {history_table} ("
        "version_id TEXT PRIMARY KEY, domain TEXT NOT NULL, subject TEXT NOT NULL, "
        "predicate TEXT NOT NULL, object TEXT NOT NULL, datatype TEXT NOT NULL DEFAULT '', "
        "origin TEXT NOT NULL, author TEXT NOT NULL DEFAULT '', evidence_id TEXT NOT NULL, "
        "authority TEXT NOT NULL, is_functional BOOLEAN NOT NULL DEFAULT TRUE, "
        "retracted BOOLEAN NOT NULL DEFAULT FALSE, valid_from TIMESTAMPTZ NOT NULL, "
        "valid_to TIMESTAMPTZ NOT NULL, recorded_rev BIGINT NOT NULL, "
        "closed_rev BIGINT NOT NULL DEFAULT 4611686018427387904, "
        "recorded_at TIMESTAMPTZ NOT NULL DEFAULT now())"
    )
    cur.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{safe_idx}_hist_dsp "
        f"ON {history_table} (domain, subject, predicate, closed_rev)"
    )
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {conflicts_table} ("
        "conflict_id TEXT PRIMARY KEY, domain TEXT NOT NULL, subject TEXT NOT NULL, "
        "predicate TEXT NOT NULL, claim_a_version_id TEXT NOT NULL, "
        "claim_b_version_id TEXT NOT NULL, overlap_start TIMESTAMPTZ NOT NULL, "
        "overlap_end TIMESTAMPTZ NOT NULL, disposition TEXT NOT NULL DEFAULT 'open', "
        "recorded_rev BIGINT NOT NULL, resolved_rev BIGINT NOT NULL DEFAULT 0, "
        "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
    )
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {overrides_table} ("
        "subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT NOT NULL, "
        "  object_hash BYTEA GENERATED ALWAYS AS ("
        "    digest(coalesce(object, ''), 'sha256')"
        "  ) STORED,"
        "datatype TEXT, lang TEXT, op TEXT NOT NULL, origin TEXT NOT NULL, "
        "change_id TEXT, author TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
        "PRIMARY KEY (subject, predicate, object_hash, op))"
    )


def _summarize_read_rows(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    active = [r for r in rows if not r["retracted"]]
    retractions = [r for r in rows if r["retracted"]]
    retracted_objs = sorted({r["object"] for r in retractions if r["object"]})
    wildcard_retract = any(not r["object"] for r in retractions)
    any_functional = any(bool(r["is_functional"]) for r in rows)
    if not active:
        return {
            "status": "retracted" if retractions else "empty",
            "values": [],
            "conflicted": False,
            "is_functional": any_functional,
            "retracted_objects": retracted_objs,
            "wildcard_retract": wildcard_retract,
            "rows": rows,
        }
    if any(bool(r["is_functional"]) for r in active):
        distinct_terms = sorted({(r["object"], r.get("datatype") or "") for r in active})
        distinct_vals = sorted({obj for obj, _ in distinct_terms})
        if len(distinct_terms) > 1:
            return {
                "status": "conflict_suppressed",
                "values": [],
                "conflicted": True,
                "is_functional": True,
                "competing_values": distinct_vals,
                "retracted_objects": retracted_objs,
                "wildcard_retract": wildcard_retract,
                "rows": active,
            }
        return {
            "status": "ok",
            "values": distinct_vals,
            "conflicted": False,
            "is_functional": True,
            "retracted_objects": retracted_objs,
            "wildcard_retract": wildcard_retract,
            "rows": active,
        }
    return {
        "status": "ok",
        "values": sorted({r["object"] for r in active}),
        "conflicted": False,
        "is_functional": False,
        "retracted_objects": retracted_objs,
        "wildcard_retract": wildcard_retract,
        "rows": active,
    }


def _validate_claim_bounds(claim: FactClaim) -> Tuple[datetime, datetime]:
    validate_origin(claim.origin)
    if claim.origin not in DURABLE_ORIGINS:
        raise ValidationError(
            f"TemporalOverrides only accepts durable origins, got {claim.origin!r}"
        )
    if claim.authority_score() < MIN_DURABLE_AUTHORITY_SCORE:
        raise ValidationError(
            f"Authority {claim.authority!r} below durable floor ({MIN_DURABLE_AUTHORITY_SCORE})"
        )
    v_from = _utc(claim.valid_from)
    v_to = _utc(claim.valid_to) if claim.valid_to is not None else FAR_FUTURE
    if v_from >= v_to:
        raise ValidationError("valid_from must be strictly before valid_to")
    return v_from, v_to


def _assert_resolution_unblocked(
    active_versions: Sequence[Dict[str, Any]],
    conflict_id: str,
    merged: FactClaim,
    ov_s: datetime,
    ov_e: datetime,
) -> None:
    """Fail before writing if a non-superseded active contender would block or conflict."""
    sup_ids = merged.all_superseded_ids()
    w_score = merged.authority_score()
    w_term = (merged.object, merged.datatype or "")
    for prior in active_versions:
        if prior["valid_from"] >= ov_e or prior["valid_to"] <= ov_s:
            continue
        if bool(prior["retracted"]) or prior["evidence_id"] in sup_ids:
            continue
        if not merged.retract and (prior["object"], prior.get("datatype") or "") == w_term:
            continue
        if w_score <= _authority_score(prior["authority"]):
            raise ConflictError(
                f"Conflict {conflict_id!r} blocked by active contender {prior['version_id']!r}"
            )


def _validate_conflict_winner(
    conflict_id: str, rec: Dict[str, Any], winning_claim: FactClaim
) -> Tuple[datetime, datetime]:
    if rec["disposition"] != "open":
        raise ConflictError(f"Conflict {conflict_id!r} is already {rec['disposition']}")
    for field_name in ("subject", "predicate"):
        supplied = getattr(winning_claim, field_name)
        if supplied and supplied != rec[field_name]:
            raise ValidationError(
                f"winning_claim.{field_name} ({supplied!r}) does not match conflict ({rec[field_name]!r})"
            )
    w_from = _utc(winning_claim.valid_from)
    w_to = _utc(winning_claim.valid_to) if winning_claim.valid_to is not None else FAR_FUTURE
    ov_s, ov_e = _utc(rec["overlap_start"]), _utc(rec["overlap_end"])
    if w_from > ov_s or w_to < ov_e:
        raise ValidationError("winning_claim valid interval must cover the entire conflict overlap")
    return w_from, w_to


class TemporalOverrides(TemporalOverrideStore):
    """Manage bitemporal assertion history and project current state into ``_overrides``.

    All SQL methods operate on the caller's ``cur`` so writes to history,
    conflicts, revision counters, and ``_overrides`` execute inside one PG
    transaction. Each instance maps to one physical companion ``_overrides``
    table and therefore binds to a single logical domain.
    """

    def __init__(
        self,
        prefix: str,
        *,
        domain: str = "",
        overrides_table: str = "",
        base_table: str = "",
    ) -> None:
        self._prefix = _validate_ident(prefix, "prefix", max_bytes=_MAX_PREFIX_BYTES)
        self._bound_domain = (domain or "").strip()
        self.history_table = f"{self._prefix}__overrides_history"
        self.conflicts_table = f"{self._prefix}__fact_conflicts"
        self.rev_table = f"{self._prefix}__rev_counter"
        self.overrides_table = (
            _validate_ident(overrides_table, "overrides_table")
            if overrides_table
            else f"{self._prefix}__overrides"
        )
        self.base_table = _validate_ident(base_table, "base_table") if base_table else ""

    def ensure_tables(self, cur: Any) -> None:
        """Create bitemporal history, conflict, revision counter, and canonical overrides tables."""
        _ensure_temporal_tables(
            cur,
            self.rev_table,
            self.history_table,
            self.conflicts_table,
            self.overrides_table,
            self._safe_idx(),
        )

    def _safe_idx(self) -> str:
        bare = self._prefix.rsplit(".", 1)[-1]
        return bare.replace('"', "").replace("-", "_")

    def _assert_domain_binding(self, cur: Any, domain: str) -> None:
        if not domain or domain != domain.strip() or domain == _DOMAIN_LOCK_SENTINEL:
            raise ValidationError(f"domain must be non-empty without surrounding whitespace, got {domain!r}")
        if self._bound_domain and self._bound_domain != domain:
            raise ValidationError(
                f"TemporalOverrides store {self._prefix!r} is bound to domain "
                f"{self._bound_domain!r}, cannot accept {domain!r}"
            )
        cur.execute(
            f"INSERT INTO {self.rev_table} (domain, rev) VALUES (%s, 0) "
            "ON CONFLICT (domain) DO NOTHING",
            (_DOMAIN_LOCK_SENTINEL,),
        )
        cur.execute(
            f"SELECT rev FROM {self.rev_table} WHERE domain = %s FOR UPDATE",
            (_DOMAIN_LOCK_SENTINEL,),
        )
        cur.execute(
            f"SELECT domain FROM {self.rev_table} WHERE domain NOT IN (%s, %s) LIMIT 1",
            (domain, _DOMAIN_LOCK_SENTINEL),
        )
        other = cur.fetchone()
        if other:
            existing = other["domain"] if isinstance(other, dict) else other[0]
            raise ValidationError(
                f"TemporalOverrides store {self._prefix!r} already serves domain "
                f"{existing!r}, cannot mix with {domain!r}"
            )
        self._bound_domain = domain

    def _lock_domain_rev(self, cur: Any, domain: str) -> int:
        """Acquire per-domain row lock on ``rev_counter`` and return current revision."""
        self._assert_domain_binding(cur, domain)
        cur.execute(
            f"INSERT INTO {self.rev_table} (domain, rev) VALUES (%s, 0) "
            "ON CONFLICT (domain) DO NOTHING",
            (domain,),
        )
        cur.execute(
            f"SELECT rev FROM {self.rev_table} WHERE domain = %s FOR UPDATE",
            (domain,),
        )
        row = cur.fetchone()
        return int(row["rev"] if isinstance(row, dict) else row[0])

    def next_revision(self, cur: Any, domain: str) -> int:
        """Atomically increment per-domain monotonic revision via UPSERT RETURNING."""
        self._assert_domain_binding(cur, domain)
        cur.execute(
            f"INSERT INTO {self.rev_table} (domain, rev) VALUES (%s, 1) "
            f"ON CONFLICT (domain) DO UPDATE SET rev = {self.rev_table}.rev + 1 "
            "RETURNING rev",
            (domain,),
        )
        row = cur.fetchone()
        val = int(row["rev"] if isinstance(row, dict) else row[0])
        if val >= MAX_REV:
            raise ConflictError("Revision counter exhausted MAX_REV")
        return val

    def _reserve_revision(self, cur: Any, domain: str, recorded_rev: Optional[int]) -> int:
        """Allocate or validate *recorded_rev* under the per-domain counter lock."""
        if recorded_rev is None:
            return self.next_revision(cur, domain)
        if isinstance(recorded_rev, bool) or not isinstance(recorded_rev, int):
            raise ValidationError("recorded_rev must be a positive integer")
        if recorded_rev <= 0 or recorded_rev >= MAX_REV:
            raise ValidationError(f"recorded_rev out of range: {recorded_rev}")
        current = self._lock_domain_rev(cur, domain)
        if recorded_rev <= current:
            raise ValidationError(
                f"recorded_rev {recorded_rev} must be strictly greater than domain rev {current}"
            )
        cur.execute(
            f"UPDATE {self.rev_table} SET rev = %s WHERE domain = %s",
            (recorded_rev, domain),
        )
        return recorded_rev

    def assert_claim(
        self,
        cur: Any,
        claim: FactClaim,
        *,
        recorded_rev: Optional[int] = None,
        project_at: Optional[datetime] = None,
        _bypass_duplicate: bool = False,
    ) -> Dict[str, Any]:
        """Write one bitemporal claim or retraction and project ``_overrides`` atomically."""
        v_from, v_to = _validate_claim_bounds(claim)
        rev = self._reserve_revision(cur, claim.domain, recorded_rev)
        return self._dispatch_claim(
            cur, claim, v_from, v_to, rev, project_at, bypass_duplicate=_bypass_duplicate
        )

    def assert_claims(
        self,
        cur: Any,
        claims: Sequence[FactClaim],
        *,
        project_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Write a batch of same-domain claims atomically under one newly reserved revision."""
        if not claims:
            return {"recorded_rev": None, "results": []}
        if _is_bare_autocommit(cur):
            raise ValidationError("assert_claims requires a non-autocommit transaction")
        domains = {c.domain for c in claims}
        if len(domains) != 1:
            raise ValidationError(f"assert_claims requires a single domain, got {sorted(domains)}")
        bounds = [_validate_claim_bounds(c) for c in claims]
        rev = self.next_revision(cur, claims[0].domain)
        results = [
            self._dispatch_claim(cur, claim, v_from, v_to, rev, project_at, bypass_duplicate=False)
            for claim, (v_from, v_to) in zip(claims, bounds, strict=True)
        ]
        return {"recorded_rev": rev, "results": results}

    def _dispatch_claim(
        self,
        cur: Any,
        claim: FactClaim,
        v_from: datetime,
        v_to: datetime,
        rev: int,
        project_at: Optional[datetime],
        *,
        bypass_duplicate: bool,
    ) -> Dict[str, Any]:
        if not claim.is_functional:
            return self._apply_multivalued(cur, claim, v_from, v_to, rev, project_at)
        if claim.retract:
            return self._apply_functional_retraction(cur, claim, v_from, v_to, rev, project_at)
        return self._apply_functional_assertion(
            cur, claim, v_from, v_to, rev, project_at, bypass_duplicate=bypass_duplicate
        )

    def _apply_multivalued(
        self,
        cur: Any,
        claim: FactClaim,
        v_from: datetime,
        v_to: datetime,
        rev: int,
        project_at: Optional[datetime],
    ) -> Dict[str, Any]:
        active = self._active_versions(cur, claim.domain, claim.subject, claim.predicate)
        overlapping = [r for r in active if r["valid_from"] < v_to and r["valid_to"] > v_from]
        superseded_ids = claim.all_superseded_ids()
        _check_mixed_cardinality(overlapping, claim, superseded_ids)
        new_score = claim.authority_score()
        lose_segments: List[Tuple[datetime, datetime]] = []
        close_candidates: List[Dict[str, Any]] = []

        for prior in overlapping:
            if claim.retract:
                if bool(prior["retracted"]):
                    continue
                if claim.object and prior["object"] != claim.object and prior["evidence_id"] not in superseded_ids:
                    continue
                if (
                    claim.object
                    and claim.datatype
                    and (prior.get("datatype") or "") != claim.datatype
                    and prior["evidence_id"] not in superseded_ids
                ):
                    continue
                can_close = (
                    prior["evidence_id"] in superseded_ids
                    or new_score >= _authority_score(prior["authority"])
                )
            else:
                if not bool(prior["retracted"]):
                    if prior["evidence_id"] in superseded_ids:
                        close_candidates.append(prior)
                    continue
                if prior["object"] and prior["object"] != claim.object:
                    continue
                can_close = (
                    prior["evidence_id"] in superseded_ids
                    or new_score >= _authority_score(prior["authority"])
                )
                # Keep wildcard retractions open so reasserting one value does not
                # resurrect retracted siblings; active assertions override the wildcard
                # for their own object in read_as_of / effective_entity_state / projection.
                if can_close and not prior["object"] and prior["evidence_id"] not in superseded_ids:
                    continue
            if can_close:
                close_candidates.append(prior)
            else:
                lose_segments.append((max(v_from, prior["valid_from"]), min(v_to, prior["valid_to"])))

        surviving = _subtract_intervals((v_from, v_to), lose_segments)
        if not surviving:
            if project_at is not None:
                self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)
            return {"status": "superseded_by_higher_authority", "version_id": "", "recorded_rev": rev, "conflicts": [], "closed_versions": []}
        closed_ids = self._apply_closures(cur, close_candidates, surviving, rev)
        inserted_ids = [self._insert_version(cur, claim, s, e, rev, retracted=claim.retract) for s, e in surviving]
        if project_at is not None:
            self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)
        return {"status": "retracted" if claim.retract else "applied", "version_id": inserted_ids[0], "recorded_rev": rev, "conflicts": [], "closed_versions": closed_ids}

    def _apply_functional_retraction(
        self,
        cur: Any,
        claim: FactClaim,
        v_from: datetime,
        v_to: datetime,
        rev: int,
        project_at: Optional[datetime],
    ) -> Dict[str, Any]:
        """Close overlapping active functional assertions at >= authority or matching evidence."""
        active = self._active_versions(cur, claim.domain, claim.subject, claim.predicate)
        overlapping = [r for r in active if r["valid_from"] < v_to and r["valid_to"] > v_from]
        superseded_ids = claim.all_superseded_ids()
        _check_mixed_cardinality(overlapping, claim, superseded_ids)
        new_score = claim.authority_score()
        close_candidates: List[Dict[str, Any]] = []
        lose_segments: List[Tuple[datetime, datetime]] = []

        for prior in overlapping:
            if bool(prior["retracted"]):
                continue
            if claim.object and prior["object"] != claim.object and prior["evidence_id"] not in superseded_ids:
                continue
            if (
                claim.object
                and claim.datatype
                and (prior.get("datatype") or "") != claim.datatype
                and prior["evidence_id"] not in superseded_ids
            ):
                continue
            can_close = (
                prior["evidence_id"] == claim.evidence_id
                or prior["evidence_id"] in superseded_ids
                or new_score >= _authority_score(prior["authority"])
            )
            if can_close:
                close_candidates.append(prior)
            else:
                lose_segments.append((max(v_from, prior["valid_from"]), min(v_to, prior["valid_to"])))

        surviving = _subtract_intervals((v_from, v_to), lose_segments)
        if not surviving:
            if project_at is not None:
                self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)
            return {"status": "superseded_by_higher_authority", "version_id": "", "recorded_rev": rev, "conflicts": [], "closed_versions": []}
        closed_ids = self._apply_closures(cur, close_candidates, surviving, rev)
        inserted_ids = [self._insert_version(cur, claim, s, e, rev, retracted=True) for s, e in surviving]
        if project_at is not None:
            self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)
        return {"status": "retracted", "version_id": inserted_ids[0], "recorded_rev": rev, "conflicts": [], "closed_versions": closed_ids}

    def _apply_functional_assertion(
        self,
        cur: Any,
        claim: FactClaim,
        v_from: datetime,
        v_to: datetime,
        rev: int,
        project_at: Optional[datetime],
        *,
        bypass_duplicate: bool = False,
    ) -> Dict[str, Any]:
        active = self._active_versions(cur, claim.domain, claim.subject, claim.predicate)
        overlapping = [r for r in active if r["valid_from"] < v_to and r["valid_to"] > v_from]
        superseded_ids = claim.all_superseded_ids()
        _check_mixed_cardinality(overlapping, claim, superseded_ids)

        claim_dt = claim.datatype or ""
        new_score = claim.authority_score()
        if not bypass_duplicate and not superseded_ids:
            for row in overlapping:
                if (
                    row["evidence_id"] == claim.evidence_id
                    and row["object"] == claim.object
                    and (row.get("datatype") or "") == claim_dt
                    and row["valid_from"] == v_from
                    and row["valid_to"] == v_to
                    and not bool(row["retracted"])
                    and _authority_score(row["authority"]) >= new_score
                ):
                    if project_at is not None:
                        self._project_key_locked(
                            cur, claim.domain, claim.subject, claim.predicate, project_at
                        )
                    return {
                        "status": "duplicate",
                        "version_id": row["version_id"],
                        "recorded_rev": row["recorded_rev"],
                        "conflicts": [],
                    }

        close_candidates: List[Dict[str, Any]] = []
        conflict_candidates: List[Dict[str, Any]] = []
        lose_segments: List[Tuple[datetime, datetime]] = []

        for prior in overlapping:
            explicit_super = prior["evidence_id"] in superseded_ids
            prior_score = _authority_score(prior["authority"])
            if (
                not explicit_super
                and prior["object"] == claim.object
                and (prior.get("datatype") or "") == claim_dt
                and not bool(prior["retracted"])
                and new_score <= prior_score
            ):
                continue
            if explicit_super or new_score > prior_score or (bool(prior["retracted"]) and new_score >= prior_score):
                close_candidates.append(prior)
            elif new_score < prior_score:
                lose_segments.append((max(v_from, prior["valid_from"]), min(v_to, prior["valid_to"])))
            else:
                conflict_candidates.append(prior)

        surviving = _subtract_intervals((v_from, v_to), lose_segments)
        if not surviving:
            if project_at is not None:
                self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)
            return {"status": "superseded_by_higher_authority", "version_id": "", "recorded_rev": rev, "conflicts": [], "closed_versions": []}
        closed_ids = self._apply_closures(cur, close_candidates, surviving, rev)

        inserted = [
            (self._insert_version(cur, claim, s, e, rev, retracted=False), s, e)
            for s, e in surviving
        ]
        conflicts: List[str] = []
        for prior in conflict_candidates:
            for vid, seg_s, seg_e in inserted:
                ov_s, ov_e = max(seg_s, prior["valid_from"]), min(seg_e, prior["valid_to"])
                if ov_s < ov_e:
                    conflicts.append(
                        self._insert_conflict(
                            cur, claim.domain, claim.subject, claim.predicate,
                            prior["version_id"], vid, ov_s, ov_e, rev,
                        )
                    )

        if project_at is not None:
            self._project_key_locked(cur, claim.domain, claim.subject, claim.predicate, project_at)

        return {
            "status": "conflict" if conflicts else "applied",
            "version_id": inserted[0][0],
            "recorded_rev": rev,
            "conflicts": conflicts,
            "closed_versions": closed_ids,
        }

    def resolve_conflict(
        self,
        cur: Any,
        conflict_id: str,
        winning_claim: FactClaim,
        *,
        recorded_rev: Optional[int] = None,
        project_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Resolve an open ``FactConflict`` by superseding both competing claims atomically."""
        if not winning_claim.retract and not winning_claim.is_functional:
            raise ValidationError(
                "resolve_conflict requires a functional winning claim or a retraction"
            )
        cur.execute(
            f"SELECT domain FROM {self.conflicts_table} WHERE conflict_id = %s",
            (conflict_id,),
        )
        dom_row = cur.fetchone()
        if not dom_row:
            raise NotFoundError(f"Conflict {conflict_id!r} not found")
        domain = dom_row["domain"] if isinstance(dom_row, dict) else dom_row[0]
        if winning_claim.domain and winning_claim.domain != domain:
            raise ValidationError(
                f"winning_claim.domain ({winning_claim.domain!r}) does not match conflict ({domain!r})"
            )

        # Acquire per-domain revision lock BEFORE locking the conflict row to match assert_claim lock order.
        self._lock_domain_rev(cur, domain)
        cur.execute(
            "SELECT domain, subject, predicate, claim_a_version_id, claim_b_version_id, "
            f"overlap_start, overlap_end, disposition "
            f"FROM {self.conflicts_table} WHERE conflict_id = %s FOR UPDATE",
            (conflict_id,),
        )
        row = cur.fetchone()
        if not row:
            raise NotFoundError(f"Conflict {conflict_id!r} not found")
        cols = (
            "domain", "subject", "predicate", "claim_a_version_id", "claim_b_version_id",
            "overlap_start", "overlap_end", "disposition",
        )
        rec = _row_to_dict(row, cols)
        w_from, w_to = _validate_conflict_winner(conflict_id, rec, winning_claim)

        competing_vids = (rec["claim_a_version_id"], rec["claim_b_version_id"])
        cur.execute(
            f"SELECT evidence_id FROM {self.history_table} WHERE version_id IN (%s, %s)",
            competing_vids,
        )
        ev_ids = tuple(
            sorted(
                {(r["evidence_id"] if isinstance(r, dict) else r[0]) for r in cur.fetchall()}
                | winning_claim.all_superseded_ids()
            )
        )
        merged = FactClaim(
            domain=rec["domain"], subject=rec["subject"], predicate=rec["predicate"],
            object=winning_claim.object, evidence_id=winning_claim.evidence_id,
            authority=winning_claim.authority, origin=winning_claim.origin,
            author=winning_claim.author, datatype=winning_claim.datatype,
            valid_from=w_from, valid_to=w_to, is_functional=winning_claim.is_functional,
            supersedes_evidence_ids=ev_ids, retract=winning_claim.retract,
        )
        ov_s = _utc(rec["overlap_start"])
        _assert_resolution_unblocked(
            self._active_versions(cur, merged.domain, merged.subject, merged.predicate),
            conflict_id, merged, w_from, w_to,
        )
        res = self.assert_claim(
            cur, merged, recorded_rev=recorded_rev, project_at=project_at, _bypass_duplicate=True
        )
        if res["status"] not in ("applied", "retracted") or res.get("conflicts"):
            raise ConflictError(
                f"Conflict {conflict_id!r} could not be resolved cleanly (status={res['status']})"
            )
        if self.read_as_of(cur, rec["domain"], rec["subject"], rec["predicate"], valid_time=ov_s)["conflicted"]:
            raise ConflictError(f"Conflict {conflict_id!r} remains conflicted over its overlap")
        cur.execute(
            f"UPDATE {self.conflicts_table} SET disposition = 'resolved', resolved_rev = %s "
            "WHERE conflict_id = %s AND disposition = 'open'",
            (res["recorded_rev"], conflict_id),
        )
        return {**res, "resolved_conflict_id": conflict_id}

    def _reconcile_conflicts_after_close(
        self,
        cur: Any,
        closed_vid: str,
        tails: Sequence[Tuple[str, datetime, datetime]],
        rev: int,
    ) -> None:
        """Close resolved conflicts and preserve open conflict rows on surviving tails."""
        cur.execute(
            "SELECT conflict_id, domain, subject, predicate, claim_a_version_id, "
            "claim_b_version_id, overlap_start, overlap_end "
            f"FROM {self.conflicts_table} "
            "WHERE disposition = 'open' AND (claim_a_version_id = %s OR claim_b_version_id = %s)",
            (closed_vid, closed_vid),
        )
        cols = (
            "conflict_id", "domain", "subject", "predicate",
            "claim_a_version_id", "claim_b_version_id", "overlap_start", "overlap_end",
        )
        open_rows = [_row_to_dict(r, cols) for r in cur.fetchall()]
        for c in open_rows:
            cur.execute(
                f"UPDATE {self.conflicts_table} SET disposition = 'resolved', resolved_rev = %s "
                "WHERE conflict_id = %s",
                (rev, c["conflict_id"]),
            )
            c_s, c_e = _utc(c["overlap_start"]), _utc(c["overlap_end"])
            other_vid = (
                c["claim_b_version_id"]
                if c["claim_a_version_id"] == closed_vid
                else c["claim_a_version_id"]
            )
            for tail_vid, t_s, t_e in tails:
                ov_s, ov_e = max(c_s, t_s), min(c_e, t_e)
                if ov_s < ov_e:
                    a_vid = tail_vid if c["claim_a_version_id"] == closed_vid else other_vid
                    b_vid = other_vid if c["claim_a_version_id"] == closed_vid else tail_vid
                    self._insert_conflict(
                        cur, c["domain"], c["subject"], c["predicate"],
                        a_vid, b_vid, ov_s, ov_e, rev,
                    )

    def _apply_closures(
        self,
        cur: Any,
        close_candidates: Sequence[Dict[str, Any]],
        surviving: Sequence[Tuple[datetime, datetime]],
        rev: int,
    ) -> List[str]:
        closed_ids: List[str] = []
        for prior in close_candidates:
            hits = _intersect_with_list((prior["valid_from"], prior["valid_to"]), surviving)
            if hits:
                tails = self._close_and_preserve_segments(cur, prior, hits, rev)
                closed_ids.append(prior["version_id"])
                self._reconcile_conflicts_after_close(cur, prior["version_id"], tails, rev)
        return closed_ids

    def _close_and_preserve_segments(
        self,
        cur: Any,
        prior: Dict[str, Any],
        cut_segments: Sequence[Tuple[datetime, datetime]],
        rev: int,
    ) -> List[Tuple[str, datetime, datetime]]:
        cur.execute(
            f"UPDATE {self.history_table} SET closed_rev = %s WHERE version_id = %s",
            (rev, prior["version_id"]),
        )
        tails = _subtract_intervals((prior["valid_from"], prior["valid_to"]), cut_segments)
        out: List[Tuple[str, datetime, datetime]] = []
        for t_start, t_end in tails:
            tail_claim = FactClaim(
                domain=prior["domain"], subject=prior["subject"], predicate=prior["predicate"],
                object=prior["object"], evidence_id=prior["evidence_id"], authority=prior["authority"],
                origin=prior["origin"], author=prior["author"], datatype=prior["datatype"],
                valid_from=t_start, valid_to=t_end, is_functional=bool(prior["is_functional"]),
            )
            vid = self._insert_version(cur, tail_claim, t_start, t_end, rev, retracted=bool(prior["retracted"]))
            out.append((vid, t_start, t_end))
        return out

    def _insert_version(
        self, cur: Any, claim: FactClaim, v_from: datetime, v_to: datetime, rev: int, *, retracted: bool
    ) -> str:
        vid = f"fv_{uuid.uuid4().hex[:16]}"
        cur.execute(
            f"INSERT INTO {self.history_table} ("
            "version_id, domain, subject, predicate, object, datatype, origin, author, evidence_id, "
            "authority, is_functional, retracted, valid_from, valid_to, recorded_rev, closed_rev"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                vid, claim.domain, claim.subject, claim.predicate, claim.object, claim.datatype,
                claim.origin, claim.author, claim.evidence_id, claim.authority, claim.is_functional,
                retracted, v_from, v_to, rev, MAX_REV,
            ),
        )
        return vid

    def _insert_conflict(
        self, cur: Any, domain: str, subject: str, predicate: str,
        vid_a: str, vid_b: str, ov_start: datetime, ov_end: datetime, rev: int,
    ) -> str:
        cid = f"fc_{uuid.uuid4().hex[:16]}"
        cur.execute(
            f"INSERT INTO {self.conflicts_table} ("
            "conflict_id, domain, subject, predicate, claim_a_version_id, claim_b_version_id, "
            "overlap_start, overlap_end, disposition, recorded_rev"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'open', %s)",
            (cid, domain, subject, predicate, vid_a, vid_b, ov_start, ov_end, rev),
        )
        return cid

    def _active_versions(
        self, cur: Any, domain: str, subject: str, predicate: str
    ) -> List[Dict[str, Any]]:
        cur.execute(
            f"SELECT {', '.join(_HIST_COLS)} "
            f"FROM {self.history_table} "
            "WHERE domain = %s AND subject = %s AND predicate = %s AND closed_rev = %s "
            "ORDER BY recorded_rev ASC, version_id ASC",
            (domain, subject, predicate, MAX_REV),
        )
        out: List[Dict[str, Any]] = []
        for raw in cur.fetchall():
            d = _row_to_dict(raw, _HIST_COLS)
            d["valid_from"] = _utc(d["valid_from"])
            d["valid_to"] = _utc(d["valid_to"])
            out.append(d)
        return out

    def read_as_of(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        *,
        valid_time: datetime,
        recorded_rev: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read effective value(s) on BOTH valid-time and recorded-revision axes."""
        vt = _utc(valid_time)
        rev_cut = recorded_rev if recorded_rev is not None else MAX_REV - 1
        cur.execute(
            f"SELECT {', '.join(_READ_COLS)} "
            f"FROM {self.history_table} "
            "WHERE domain = %s AND subject = %s AND predicate = %s "
            "  AND valid_from <= %s AND valid_to > %s "
            "  AND recorded_rev <= %s AND closed_rev > %s "
            "ORDER BY recorded_rev ASC, version_id ASC",
            (domain, subject, predicate, vt, vt, rev_cut, rev_cut),
        )
        rows = [_row_to_dict(r, _READ_COLS) for r in cur.fetchall()]
        return _summarize_read_rows(rows)

    def effective_entity_state(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicates: Sequence[str],
        *,
        valid_time: datetime,
    ) -> Dict[str, Any]:
        """Load base state overlaid with bitemporal truth; suppress conflicted/retracted keys."""
        base_map: Dict[str, List[str]] = {}
        if self.base_table:
            cur.execute(
                f"SELECT predicate, object FROM {self.base_table} WHERE subject = %s",
                (subject,),
            )
            for r in cur.fetchall():
                p, o = (r["predicate"], r["object"]) if isinstance(r, dict) else (r[0], r[1])
                base_map.setdefault(p, []).append(o)

        cur.execute(f"SELECT rev FROM {self.rev_table} WHERE domain = %s", (domain,))
        rev_row = cur.fetchone()
        snap_rev = int(rev_row["rev"] if isinstance(rev_row, dict) else rev_row[0]) if rev_row else 0

        state: Dict[str, Any] = {
            p: (vals[0] if len(vals) == 1 else sorted(set(vals)))
            for p, vals in base_map.items()
        }
        all_preds = list(dict.fromkeys(list(base_map.keys()) + list(predicates)))
        for pred in all_preds:
            rd = self.read_as_of(cur, domain, subject, pred, valid_time=valid_time, recorded_rev=snap_rev)
            _apply_read_to_entity_state(state, pred, rd, base_map.get(pred, ()))
        return state

    def project_key(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        valid_time: datetime,
    ) -> Dict[str, Any]:
        """Lock domain counter, then synchronize temporal ``_overrides`` rows at *valid_time*."""
        self._lock_domain_rev(cur, domain)
        return self._project_key_locked(cur, domain, subject, predicate, valid_time)

    def _project_key_locked(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        valid_time: datetime,
    ) -> Dict[str, Any]:
        state = self.read_as_of(cur, domain, subject, predicate, valid_time=valid_time)
        cur.execute(
            f"DELETE FROM {self.overrides_table} "
            "WHERE subject = %s AND predicate = %s AND change_id LIKE %s",
            (subject, predicate, f"{_TEMPORAL_CHANGE_PREFIX}%"),
        )
        base_vals = self._base_values(cur, subject, predicate)
        suppress_targets = sorted(
            set(base_vals) | set(self._derived_companion_values(cur, subject, predicate))
        )
        cid = f"{_TEMPORAL_CHANGE_PREFIX}{uuid.uuid4().hex[:16]}"

        if state["status"] == "empty":
            return {"projected": "empty", "values": list(base_vals)}

        if state["conflicted"] or (
            state["status"] == "retracted"
            and (state["wildcard_retract"] or not state["retracted_objects"])
        ):
            for bv in suppress_targets:
                self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, "agent_learning", cid)
            proj = "suppressed" if state["conflicted"] else "retracted"
            return {"projected": proj, "values": []}

        if state["status"] == "retracted":
            retract_set = set(state["retracted_objects"])
            for bv in suppress_targets:
                if bv in retract_set:
                    self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, "agent_learning", cid)
            kept_base = sorted(bv for bv in base_vals if bv not in retract_set)
            return {"projected": "retracted", "values": kept_base}

        keep = set(state["values"])
        dt_by_val = {r["object"]: r.get("datatype", "") for r in state["rows"]}
        origin = state["rows"][-1]["origin"]
        if state["is_functional"]:
            for bv in suppress_targets:
                if bv not in keep:
                    self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, origin, cid)
        else:
            retract_set = set(state["retracted_objects"])
            for bv in suppress_targets:
                if state["wildcard_retract"] or bv in retract_set:
                    if bv not in keep:
                        self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, origin, cid)
        for val in sorted(keep):
            val_dt = dt_by_val.get(val, "")
            if val not in base_vals or val_dt:
                self._upsert_override(
                    cur, subject, predicate, val, val_dt, OP_ADD, origin, cid
                )
        return {"projected": "ok", "values": sorted(keep)}

    def rebuild_projection(self, cur: Any, domain: str, valid_time: datetime) -> int:
        """Deterministically re-project all keys from history (rebuild stability)."""
        self._lock_domain_rev(cur, domain)
        cur.execute(
            f"SELECT DISTINCT subject, predicate FROM {self.history_table} WHERE domain = %s",
            (domain,),
        )
        keys = cur.fetchall()
        for row in keys:
            s, p = (row["subject"], row["predicate"]) if isinstance(row, dict) else (row[0], row[1])
            self._project_key_locked(cur, domain, s, p, valid_time)
        return len(keys)

    def _base_values(self, cur: Any, subject: str, predicate: str) -> List[str]:
        if not self.base_table:
            return []
        cur.execute(
            f"SELECT object FROM {self.base_table} WHERE subject = %s AND predicate = %s",
            (subject, predicate),
        )
        return [r["object"] if isinstance(r, dict) else r[0] for r in cur.fetchall()]

    def _derived_companion_values(self, cur: Any, subject: str, predicate: str) -> List[str]:
        durable_list = ", ".join(f"'{o}'" for o in DURABLE_ORIGINS)
        cur.execute(
            f"SELECT object FROM {self.overrides_table} "
            f"WHERE subject = %s AND predicate = %s AND op = %s AND origin NOT IN ({durable_list})",
            (subject, predicate, OP_ADD),
        )
        return [r["object"] if isinstance(r, dict) else r[0] for r in cur.fetchall()]

    def _upsert_override(
        self,
        cur: Any,
        subject: str,
        predicate: str,
        obj: str,
        datatype: str,
        op: str,
        origin: str,
        change_id: str,
    ) -> None:
        dt_val = datatype or None
        cur.execute(
            f"INSERT INTO {self.overrides_table} "
            "(subject, predicate, object, datatype, op, origin, change_id) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (subject, predicate, object_hash, op) "
            "DO UPDATE SET datatype = EXCLUDED.datatype, origin = EXCLUDED.origin, "
            "change_id = EXCLUDED.change_id "
            f"WHERE COALESCE({self.overrides_table}.origin, '') <> 'user' "
            f"AND NOT (COALESCE({self.overrides_table}.origin, '') = 'reasoning' "
            f"AND {self.overrides_table}.op = 'add' "
            f"AND COALESCE({self.overrides_table}.change_id, '') NOT LIKE '{_TEMPORAL_CHANGE_PREFIX}%')",
            (subject, predicate, obj, dt_val, op, origin, change_id),
        )
