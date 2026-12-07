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

FAR_FUTURE = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
MAX_REV = 2**62
_TEMPORAL_CHANGE_PREFIX = "temporal:"

_HIST_COLS = (
    "version_id", "domain", "subject", "predicate", "object", "datatype",
    "origin", "author", "evidence_id", "authority", "is_functional",
    "retracted", "valid_from", "valid_to", "recorded_rev", "closed_rev",
)
_READ_COLS = (
    "version_id", "object", "datatype", "origin", "authority",
    "is_functional", "retracted", "evidence_id", "recorded_rev",
)


def _utc(ts: Optional[datetime]) -> datetime:
    if ts is None:
        return datetime.now(timezone.utc)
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


def _validate_ident(name: str, label: str) -> str:
    val = (name or "").strip()
    if not val or not SAFE_SQL_IDENT.match(val):
        raise ValidationError(f"Invalid SQL identifier for {label}: {name!r}")
    return val


class TemporalOverrides(TemporalOverrideStore):
    """Manage bitemporal assertion history and project current state into ``_overrides``.

    All SQL methods operate on the caller's ``cur`` so writes to history,
    conflicts, revision counters, and ``_overrides`` execute inside one PG
    transaction.
    """

    def __init__(
        self,
        prefix: str,
        *,
        overrides_table: str = "",
        base_table: str = "",
    ) -> None:
        self._prefix = _validate_ident(prefix, "prefix")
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
        ensure_pgcrypto(cur)
        cur.execute(f"CREATE TABLE IF NOT EXISTS {self.rev_table} (domain TEXT PRIMARY KEY, rev BIGINT NOT NULL DEFAULT 0)")
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.history_table} ("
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
            f"CREATE INDEX IF NOT EXISTS idx_{self._safe_idx()}_hist_dsp "
            f"ON {self.history_table} (domain, subject, predicate, closed_rev)"
        )
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.conflicts_table} ("
            "conflict_id TEXT PRIMARY KEY, domain TEXT NOT NULL, subject TEXT NOT NULL, "
            "predicate TEXT NOT NULL, claim_a_version_id TEXT NOT NULL, "
            "claim_b_version_id TEXT NOT NULL, overlap_start TIMESTAMPTZ NOT NULL, "
            "overlap_end TIMESTAMPTZ NOT NULL, disposition TEXT NOT NULL DEFAULT 'open', "
            "recorded_rev BIGINT NOT NULL, resolved_rev BIGINT NOT NULL DEFAULT 0, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.overrides_table} ("
            "subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT NOT NULL, "
            "  object_hash BYTEA GENERATED ALWAYS AS ("
            "    digest(coalesce(object, ''), 'sha256')"
            "  ) STORED,"
            "datatype TEXT, lang TEXT, op TEXT NOT NULL, origin TEXT NOT NULL, "
            "change_id TEXT, author TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
            "PRIMARY KEY (subject, predicate, object_hash, op))"
        )

    def _safe_idx(self) -> str:
        return self._prefix.replace(".", "_").replace('"', "").replace("-", "_")

    def _lock_domain_rev(self, cur: Any, domain: str) -> int:
        """Acquire per-domain row lock on ``rev_counter`` and return current revision."""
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
        cur.execute(
            f"INSERT INTO {self.rev_table} (domain, rev) VALUES (%s, 1) "
            f"ON CONFLICT (domain) DO UPDATE SET rev = {self.rev_table}.rev + 1 "
            "RETURNING rev",
            (domain,),
        )
        row = cur.fetchone()
        val = row["rev"] if isinstance(row, dict) else row[0]
        return int(val)

    def _reserve_revision(self, cur: Any, domain: str, recorded_rev: Optional[int]) -> int:
        """Allocate or validate *recorded_rev* under the per-domain counter lock."""
        if recorded_rev is None:
            return self.next_revision(cur, domain)
        if isinstance(recorded_rev, bool) or not isinstance(recorded_rev, int):
            raise ValidationError("recorded_rev must be a positive integer")
        if recorded_rev <= 0 or recorded_rev >= MAX_REV:
            raise ValidationError(f"recorded_rev out of range: {recorded_rev}")
        current = self._lock_domain_rev(cur, domain)
        if recorded_rev < current:
            raise ValidationError(
                f"recorded_rev {recorded_rev} cannot be backdated below domain rev {current}"
            )
        if recorded_rev > current:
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

        rev = self._reserve_revision(cur, claim.domain, recorded_rev)
        if not claim.is_functional:
            return self._apply_multivalued(cur, claim, v_from, v_to, rev, project_at)
        if claim.retract:
            return self._apply_functional_retraction(cur, claim, v_from, v_to, rev, project_at)
        return self._apply_functional_assertion(
            cur, claim, v_from, v_to, rev, project_at, bypass_duplicate=_bypass_duplicate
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
        new_score = claim.authority_score()
        lose_segments: List[Tuple[datetime, datetime]] = []
        close_candidates: List[Dict[str, Any]] = []

        for prior in overlapping:
            if claim.retract:
                if bool(prior["retracted"]):
                    continue
                if claim.object and prior["object"] != claim.object and prior["evidence_id"] not in superseded_ids:
                    continue
                can_close = (
                    prior["evidence_id"] in superseded_ids
                    or new_score >= _authority_score(prior["authority"])
                )
            else:
                if not bool(prior["retracted"]):
                    continue
                if prior["object"] and prior["object"] != claim.object:
                    continue
                can_close = (
                    prior["evidence_id"] in superseded_ids
                    or new_score >= _authority_score(prior["authority"])
                )
            if can_close:
                close_candidates.append(prior)
            else:
                lose_segments.append((max(v_from, prior["valid_from"]), min(v_to, prior["valid_to"])))

        surviving = _subtract_intervals((v_from, v_to), lose_segments)
        if not surviving:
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
        new_score = claim.authority_score()
        close_candidates: List[Dict[str, Any]] = []
        lose_segments: List[Tuple[datetime, datetime]] = []

        for prior in overlapping:
            if bool(prior["retracted"]):
                continue
            if claim.object and prior["object"] != claim.object and prior["evidence_id"] not in superseded_ids:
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

        if not bypass_duplicate and not superseded_ids:
            for row in overlapping:
                if (
                    row["evidence_id"] == claim.evidence_id
                    and row["object"] == claim.object
                    and row["valid_from"] == v_from
                    and row["valid_to"] == v_to
                    and not bool(row["retracted"])
                ):
                    return {
                        "status": "duplicate",
                        "version_id": row["version_id"],
                        "recorded_rev": row["recorded_rev"],
                        "conflicts": [],
                    }

        new_score = claim.authority_score()
        close_candidates: List[Dict[str, Any]] = []
        conflict_candidates: List[Dict[str, Any]] = []
        lose_segments: List[Tuple[datetime, datetime]] = []

        for prior in overlapping:
            explicit_super = prior["evidence_id"] in superseded_ids
            if not explicit_super and prior["object"] == claim.object and not bool(prior["retracted"]):
                continue
            prior_score = _authority_score(prior["authority"])
            if explicit_super or new_score > prior_score or (bool(prior["retracted"]) and new_score >= prior_score):
                close_candidates.append(prior)
            elif new_score < prior_score:
                lose_segments.append((max(v_from, prior["valid_from"]), min(v_to, prior["valid_to"])))
            else:
                conflict_candidates.append(prior)

        surviving = _subtract_intervals((v_from, v_to), lose_segments)
        if not surviving:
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
        cur.execute(
            "SELECT domain, subject, predicate, claim_a_version_id, claim_b_version_id, disposition "
            f"FROM {self.conflicts_table} WHERE conflict_id = %s FOR UPDATE",
            (conflict_id,),
        )
        row = cur.fetchone()
        if not row:
            raise NotFoundError(f"Conflict {conflict_id!r} not found")
        cols = ("domain", "subject", "predicate", "claim_a_version_id", "claim_b_version_id", "disposition")
        rec = _row_to_dict(row, cols)
        if rec["disposition"] != "open":
            raise ConflictError(f"Conflict {conflict_id!r} is already {rec['disposition']}")
        for field_name in ("domain", "subject", "predicate"):
            supplied = getattr(winning_claim, field_name)
            if supplied and supplied != rec[field_name]:
                raise ValidationError(
                    f"winning_claim.{field_name} ({supplied!r}) does not match conflict ({rec[field_name]!r})"
                )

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
            domain=rec["domain"],
            subject=rec["subject"],
            predicate=rec["predicate"],
            object=winning_claim.object,
            evidence_id=winning_claim.evidence_id,
            authority=winning_claim.authority,
            origin=winning_claim.origin,
            author=winning_claim.author,
            datatype=winning_claim.datatype,
            valid_from=winning_claim.valid_from,
            valid_to=winning_claim.valid_to,
            is_functional=winning_claim.is_functional,
            supersedes_evidence_ids=ev_ids,
            retract=winning_claim.retract,
        )
        res = self.assert_claim(
            cur,
            merged,
            recorded_rev=recorded_rev,
            project_at=project_at,
            _bypass_duplicate=True,
        )
        if res["status"] not in ("applied", "retracted") or res.get("conflicts"):
            raise ConflictError(
                f"Conflict {conflict_id!r} could not be resolved cleanly (status={res['status']})"
            )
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
        self,
        cur: Any,
        claim: FactClaim,
        v_from: datetime,
        v_to: datetime,
        rev: int,
        *,
        retracted: bool,
    ) -> str:
        vid = f"fv_{uuid.uuid4().hex[:16]}"
        cur.execute(
            f"INSERT INTO {self.history_table} ("
            "  version_id, domain, subject, predicate, object, datatype,"
            "  origin, author, evidence_id, authority, is_functional,"
            "  retracted, valid_from, valid_to, recorded_rev, closed_rev"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                vid, claim.domain, claim.subject, claim.predicate, claim.object,
                claim.datatype, claim.origin, claim.author, claim.evidence_id,
                claim.authority, claim.is_functional, retracted, v_from, v_to,
                rev, MAX_REV,
            ),
        )
        return vid

    def _insert_conflict(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        vid_a: str,
        vid_b: str,
        ov_start: datetime,
        ov_end: datetime,
        rev: int,
    ) -> str:
        cid = f"fc_{uuid.uuid4().hex[:16]}"
        cur.execute(
            f"INSERT INTO {self.conflicts_table} ("
            "  conflict_id, domain, subject, predicate,"
            "  claim_a_version_id, claim_b_version_id,"
            "  overlap_start, overlap_end, disposition, recorded_rev"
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
            distinct_vals = sorted({r["object"] for r in active})
            if len(distinct_vals) > 1:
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

        state: Dict[str, Any] = {
            p: (vals[0] if len(vals) == 1 else sorted(set(vals)))
            for p, vals in base_map.items()
        }
        all_preds = list(dict.fromkeys(list(base_map.keys()) + list(predicates)))
        for pred in all_preds:
            rd = self.read_as_of(cur, domain, subject, pred, valid_time=valid_time)
            if rd["status"] == "empty":
                continue
            if rd["conflicted"]:
                state.pop(pred, None)
                continue
            if rd["is_functional"]:
                if rd["status"] == "ok" and rd["values"]:
                    state[pred] = rd["values"][0]
                else:
                    state.pop(pred, None)
                continue
            # Multivalued predicate: apply targeted deltas while preserving surviving base values.
            surviving = set() if rd["wildcard_retract"] else set(base_map.get(pred, ()))
            surviving -= set(rd["retracted_objects"])
            surviving |= set(rd["values"])
            if not surviving:
                state.pop(pred, None)
            elif len(surviving) == 1:
                state[pred] = next(iter(surviving))
            else:
                state[pred] = sorted(surviving)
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
        cid = f"{_TEMPORAL_CHANGE_PREFIX}{uuid.uuid4().hex[:16]}"

        if state["status"] == "empty":
            return {"projected": "empty", "values": list(base_vals)}

        if state["conflicted"] or (
            state["status"] == "retracted"
            and (state["is_functional"] or state["wildcard_retract"] or not state["retracted_objects"])
        ):
            for bv in base_vals:
                self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, "agent_learning", cid)
            proj = "suppressed" if state["conflicted"] else "retracted"
            return {"projected": proj, "values": []}

        if state["status"] == "retracted":
            retract_set = set(state["retracted_objects"])
            for bv in base_vals:
                if bv in retract_set:
                    self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, "agent_learning", cid)
            kept_base = sorted(bv for bv in base_vals if bv not in retract_set)
            return {"projected": "retracted", "values": kept_base}

        keep = set(state["values"])
        dt_by_val = {r["object"]: r.get("datatype", "") for r in state["rows"]}
        origin = state["rows"][-1]["origin"]
        if state["is_functional"]:
            for bv in base_vals:
                if bv not in keep:
                    self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, origin, cid)
        else:
            retract_set = set(state["retracted_objects"])
            for bv in base_vals:
                if state["wildcard_retract"] or bv in retract_set:
                    if bv not in keep:
                        self._upsert_override(cur, subject, predicate, bv, "", OP_DEL, origin, cid)
        for val in sorted(keep):
            if val not in base_vals:
                self._upsert_override(
                    cur, subject, predicate, val, dt_by_val.get(val, ""), OP_ADD, origin, cid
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
            "change_id = EXCLUDED.change_id",
            (subject, predicate, obj, dt_val, op, origin, change_id),
        )
