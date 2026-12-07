"""Transactional, fail-closed SHACL commit boundary for Class Actions."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from back.core.errors import AuthorizationError, ConflictError, ValidationError
from back.core.graphdb import FactClaim, TemporalOverrideStore
from back.core.graphdb.constants import RDF_TYPE
from back.core.helpers import SAFE_SQL_IDENT, effective_graph_query_table, sql_escape
from back.core.logging import get_logger
from back.core.w3c.shacl import ShapeConditions
from back.core.w3c.shacl.SHACLService import (
    IN_MEMORY_PARAMS,
    IN_MEMORY_TYPES,
    LENGTH_OPS,
    RANGE_OPS,
    SHACLService,
)
from back.objects.digitaltwin.node.ActionRequest import ActionRequest
from back.objects.digitaltwin.node.ActionSpec import ActionSpec

logger = get_logger(__name__)

MAX_SERIALIZATION_RETRIES = 5
_PG_MAX_IDENT_BYTES = 63
_MAX_GUARD_PREFIX_BYTES = _PG_MAX_IDENT_BYTES - len("__used_confirmations")
_SUPPORTED_SHACL_PARAM_KEYS = (
    IN_MEMORY_TYPES | IN_MEMORY_PARAMS | frozenset({"sh:flags"})
)
_VALUE_REQUIRING_TYPES = frozenset({"sh:pattern", "sh:class"}) | set(RANGE_OPS) | set(LENGTH_OPS)
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_AUTH_DENIAL_CODES = frozenset({
    "unauthorized_actor",
    "missing_confirmation",
    "confirmation_actor_mismatch",
    "confirmation_action_mismatch",
    "confirmation_args_hash_mismatch",
    "confirmation_domain_mismatch",
    "confirmation_entity_mismatch",
    "invalid_confirmation_token_format",
    "invalid_confirmation_token_expiry",
    "confirmation_token_expired",
    "confirmation_token_signature_mismatch",
    "confirmation_token_replayed",
})


def _parse_finite_decimal(raw: Any) -> Optional[Decimal]:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip() if isinstance(raw, str) else str(raw)
    if not text:
        return None
    try:
        val = Decimal(text)
    except InvalidOperation:
        return None
    return val if val.is_finite() else None


def _shape_families(stype: str, params: Dict[str, Any]) -> Set[str]:
    fams: Set[str] = set()
    if stype in ("sh:minCount", "sh:maxCount") or "sh:minCount" in params or "sh:maxCount" in params:
        fams.add("cardinality")
    if stype == "sh:pattern" or "sh:pattern" in params:
        fams.add("pattern")
    if stype in RANGE_OPS or any(k in params for k in RANGE_OPS):
        fams.add("range")
    if stype in LENGTH_OPS or any(k in params for k in LENGTH_OPS):
        fams.add("length")
    if stype == "sh:hasValue" or "sh:hasValue" in params:
        fams.add("has_value")
    if stype == "sh:class" or "sh:class" in params:
        fams.add("class")
    return fams


def _validate_conditions(shape: Dict[str, Any], sid: str, phase: str) -> str:
    raw_logic = shape.get("condition_logic")
    if raw_logic not in (None, "", "and", "or"):
        return f"{phase}_invalid_shape_conditions:{sid}:bad_logic"
    conds = shape.get("conditions")
    if conds in (None, [], {}):
        return ""
    if not isinstance(conds, list):
        return f"{phase}_invalid_shape_conditions:{sid}:not_a_list"
    for c in conds:
        if not isinstance(c, dict) or not str(c.get("property_uri") or "").strip():
            return f"{phase}_invalid_shape_conditions:{sid}:missing_property_uri"
    err = ShapeConditions.validate(
        conds,
        raw_logic or "and",
        shape.get("category", "conformance"),
        shape.get("target_class_uri", ""),
    )
    return f"{phase}_invalid_shape_conditions:{sid}:{err}" if err else ""


def _validate_family_params(fam: str, params: Dict[str, Any], sid: str, phase: str) -> str:
    if fam == "pattern":
        pat = params.get("sh:pattern")
        if not isinstance(pat, str) or not pat:
            return f"{phase}_invalid_shacl_pattern:{sid}"
        raw_flags = params.get("sh:flags")
        if raw_flags not in (None, "", "i"):
            return f"{phase}_unsupported_shacl_flags:{sid}"
        try:
            re.compile(pat, re.IGNORECASE if raw_flags == "i" else 0)
        except re.error:
            return f"{phase}_invalid_shacl_pattern:{sid}"
    elif fam == "range":
        keys = [k for k in RANGE_OPS if k in params]
        if not keys or any(_parse_finite_decimal(params[k]) is None for k in keys):
            return f"{phase}_invalid_shacl_range:{sid}"
    elif fam == "length":
        keys = [k for k in LENGTH_OPS if k in params]
        if not keys:
            return f"{phase}_invalid_shacl_length:{sid}"
        for k in keys:
            v = params[k]
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                return f"{phase}_invalid_shacl_length:{sid}"
    elif fam == "cardinality":
        keys = [k for k in ("sh:minCount", "sh:maxCount") if k in params]
        if not keys:
            return f"{phase}_invalid_shacl_cardinality:{sid}"
        for k in keys:
            v = params[k]
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                return f"{phase}_invalid_shacl_cardinality:{sid}"
    elif fam == "has_value":
        if "sh:hasValue" not in params or params["sh:hasValue"] is None:
            return f"{phase}_invalid_shacl_has_value:{sid}"
    elif fam == "class":
        if not str(params.get("sh:class") or "").strip():
            return f"{phase}_invalid_shacl_class:{sid}"
    return ""


def _validate_shape_config(
    shape: Dict[str, Any], target_class_uri: str, phase: str
) -> Tuple[str, str, Set[str]]:
    stype = str(shape.get("shacl_type") or "")
    params = shape.get("parameters")
    if not isinstance(params, dict):
        return f"{phase}_invalid_shacl_params", "", set()
    sid = str(shape.get("id") or shape.get("label") or stype)
    if stype not in IN_MEMORY_TYPES:
        return f"{phase}_unsupported_shacl_shape:{sid}", sid, set()
    unknown_params = [k for k in params if k.startswith("sh:") and k not in _SUPPORTED_SHACL_PARAM_KEYS]
    if unknown_params:
        return f"{phase}_unsupported_shacl_params:{sid}:{','.join(sorted(unknown_params))}", sid, set()
    fams = _shape_families(stype, params)
    if len(fams) != 1:
        return f"{phase}_compound_shacl_shape:{sid}", sid, fams
    shape_cls = str(shape.get("target_class_uri") or "")
    if not shape_cls or (target_class_uri and shape_cls != target_class_uri):
        return f"{phase}_target_class_mismatch:{sid}", sid, fams
    if not str(shape.get("property_uri") or "").strip():
        return f"{phase}_missing_property_uri:{sid}", sid, fams
    cond_err = _validate_conditions(shape, sid, phase)
    if cond_err:
        return cond_err, sid, fams
    param_err = _validate_family_params(next(iter(fams)), params, sid, phase)
    return param_err, sid, fams


def _decimal_satisfies_range(val: Decimal, params: Dict[str, Any]) -> bool:
    checks = (
        ("sh:minInclusive", lambda x, b: x >= b),
        ("sh:maxInclusive", lambda x, b: x <= b),
        ("sh:minExclusive", lambda x, b: x > b),
        ("sh:maxExclusive", lambda x, b: x < b),
    )
    for key, fn in checks:
        if key in params:
            bound = _parse_finite_decimal(params[key])
            if bound is None or not fn(val, bound):
                return False
    return True


def _conditions_match_focus(
    shape: Dict[str, Any], triples: List[Dict[str, str]], focus_entity: str
) -> bool:
    subj_by_pred: Dict[str, Dict[str, List[str]]] = {}
    subjects: Set[str] = set()
    for t in triples:
        s, p, o = t.get("subject", ""), t.get("predicate", ""), t.get("object", "")
        if s and p:
            subj_by_pred.setdefault(p, {}).setdefault(s, []).append(o)
            subjects.add(s)
    preds = set(subj_by_pred.keys())
    matched = ShapeConditions.matching_subjects(
        ShapeConditions.get_conditions(shape),
        ShapeConditions.get_logic(shape),
        subjects,
        subj_by_pred,
        lambda u: SHACLService.resolve_prop_uri(u, preds),
    )
    return focus_entity in matched


def _check_single_shape(
    shape: Dict[str, Any],
    triples: List[Dict[str, str]],
    focus_entity: str,
    target_class_uri: str,
    focus_vals: Dict[str, List[str]],
    phase: str,
) -> str:
    cfg_err, sid, fams = _validate_shape_config(shape, target_class_uri, phase)
    if cfg_err:
        return cfg_err
    fam = next(iter(fams))
    conds = shape.get("conditions")
    if conds and not _conditions_match_focus(shape, triples, focus_entity):
        return ""
    params = shape["parameters"]
    prop_uri = str(shape["property_uri"])
    resolved = SHACLService.resolve_prop_uri(prop_uri, set(focus_vals.keys()))
    vals = focus_vals.get(resolved, [])
    if fam == "cardinality":
        distinct_cnt = len(set(vals))
        if "sh:minCount" in params and distinct_cnt < params["sh:minCount"]:
            return f"{phase}_shacl_violation:{sid}"
        if "sh:maxCount" in params and distinct_cnt > params["sh:maxCount"]:
            return f"{phase}_shacl_violation:{sid}"
        return ""
    if fam == "has_value":
        return "" if str(params["sh:hasValue"]) in vals else f"{phase}_shacl_violation:{sid}"
    if not vals and not shape.get("allow_missing", False) and (
        shape.get("shacl_type") in _VALUE_REQUIRING_TYPES or fam in ("range", "length")
    ):
        return f"{phase}_missing_required_property:{sid}:{prop_uri}"
    if fam == "range":
        for raw in vals:
            num = _parse_finite_decimal(raw)
            if num is None or not _decimal_satisfies_range(num, params):
                return f"{phase}_shacl_violation:{sid}"
        return ""
    try:
        violations = SHACLService.evaluate_shape_in_memory(shape, triples)
    except Exception as exc:  # noqa: BLE001
        logger.warning("SHACL %s shape check failed for %s: %s", phase, sid, exc)
        return f"{phase}_shacl_eval_error:{exc}"
    return f"{phase}_shacl_violation:{sid}" if any(v.get("s") == focus_entity for v in violations) else ""


class GuardedActionService:
    """Zero-LLM transactional commit guard for Class Actions.

    Inside ONE ``SERIALIZABLE`` transaction:
      1. Lock entity row(s) & verify ``action_id`` idempotency (payload mismatch -> ``ConflictError``).
      2. Verify role authorization & single-use HMAC confirmation bound to
         ``(domain, entity_id, actor, action_name, args_hash, expires_at)``.
      3. Load authoritative entity state inside the transaction (conflict/retraction aware).
      4. Validate ``Pre`` SHACL shapes fail-closed (no silent pass on missing properties,
         mismatched class targets, malformed params, or compound constraint families).
      5. Stage typed effect ``d`` and enforce write-set footprint containment.
      6. Validate ``Post`` SHACL shapes fail-closed on ``S + d``.
      7. Atomically commit ``_overrides_history`` -> ``_overrides`` (at live clock),
         ``action_runs``, ``used_confirmations``, and ``outbox``.
    """

    def __init__(
        self,
        prefix: str,
        temporal: TemporalOverrideStore,
        *,
        state_loader: Callable[[Any, str, str], Dict[str, Any]],
        triple_builder: Callable[[str, Dict[str, Any]], List[Dict[str, str]]],
        signing_secret: str = "",
        confirmation_ttl_seconds: int = 120,
    ) -> None:
        clean_prefix = (prefix or "").strip()
        if not clean_prefix or not SAFE_SQL_IDENT.match(clean_prefix):
            raise ValidationError(f"Invalid SQL identifier for GuardedActionService prefix: {prefix!r}")
        parts = clean_prefix.split(".")
        if any(not p for p in parts):
            raise ValidationError(f"Invalid SQL identifier for GuardedActionService prefix: {prefix!r}")
        for p in parts[:-1]:
            if len(p.encode("utf-8")) > _PG_MAX_IDENT_BYTES:
                raise ValidationError(
                    f"GuardedActionService schema exceeds {_PG_MAX_IDENT_BYTES}-byte PostgreSQL limit: {p!r}"
                )
        if len(parts[-1].encode("utf-8")) > _MAX_GUARD_PREFIX_BYTES:
            raise ValidationError(
                f"GuardedActionService prefix exceeds {_MAX_GUARD_PREFIX_BYTES}-byte PostgreSQL limit: {prefix!r}"
            )
        self._prefix = clean_prefix
        self._temporal = temporal
        self._state_loader = state_loader
        self._triple_builder = triple_builder
        resolved_secret = (signing_secret or os.getenv("ONTOBRICKS_ACTION_SIGNING_SECRET", "")).strip()
        self._signing_secret = resolved_secret.encode("utf-8") if resolved_secret else b""
        self._confirmation_ttl_seconds = confirmation_ttl_seconds
        self.lock_table = f"{clean_prefix}__entity_locks"
        self.runs_table = f"{clean_prefix}__action_runs"
        self.outbox_table = f"{clean_prefix}__action_outbox"
        self.confirm_table = f"{clean_prefix}__used_confirmations"
        self.llm_calls = 0  # Invariant: always 0.

    def _require_signing_secret(self) -> bytes:
        if not self._signing_secret:
            raise ValidationError(
                "Confirmation signing secret is not configured; pass signing_secret or set "
                "ONTOBRICKS_ACTION_SIGNING_SECRET (e.g. from a Databricks secret scope)"
            )
        return self._signing_secret

    def _sign_payload(
        self,
        domain: str,
        entity_id: str,
        actor: str,
        action_name: str,
        args_hash: str,
        exp_ts: int,
        tok_nonce: str,
    ) -> str:
        secret = self._require_signing_secret()
        msg = json.dumps(
            ["v1", domain, entity_id, actor, action_name, args_hash, exp_ts, tok_nonce],
            separators=(",", ":"),
        )
        return hmac.new(secret, msg.encode("utf-8"), hashlib.sha256).hexdigest()

    def issue_confirmation_token(
        self,
        *,
        domain: str,
        entity_id: str,
        actor: str,
        action_name: str,
        args: Dict[str, Any],
        expires_at: Optional[datetime] = None,
        nonce: str = "",
    ) -> str:
        """Mint an HMAC-SHA256 single-use token bound to domain, entity, actor, action, and args."""
        exp = expires_at or (
            datetime.now(timezone.utc) + timedelta(seconds=self._confirmation_ttl_seconds)
        )
        exp_ts = int(exp.timestamp())
        tok_nonce = (nonce or uuid.uuid4().hex[:12]).strip()
        if not tok_nonce or "." in tok_nonce:
            raise ValidationError("Confirmation token nonce must be non-empty and contain no '.'")
        args_hash = ActionRequest.canonical_args_hash(args)
        sig = self._sign_payload(domain, entity_id, actor, action_name, args_hash, exp_ts, tok_nonce)
        return f"v1.{exp_ts}.{tok_nonce}.{sig}"

    def ensure_tables(self, cur: Any) -> None:
        self._temporal.ensure_tables(cur)
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.lock_table} ("
            "domain TEXT NOT NULL, entity_id TEXT NOT NULL, head_rev BIGINT NOT NULL DEFAULT 0, "
            "updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (domain, entity_id))"
        )
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.runs_table} ("
            "action_id TEXT PRIMARY KEY, domain TEXT NOT NULL, action_name TEXT NOT NULL, "
            "entity_id TEXT NOT NULL, actor TEXT NOT NULL, args_hash TEXT NOT NULL, "
            "status TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', write_set_json TEXT NOT NULL DEFAULT '[]', "
            "recorded_rev BIGINT NOT NULL DEFAULT 0, latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.outbox_table} ("
            "outbox_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, domain TEXT NOT NULL, "
            "payload_json TEXT NOT NULL, delivered BOOLEAN NOT NULL DEFAULT FALSE, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self.confirm_table} ("
            "token_hash TEXT PRIMARY KEY, action_id TEXT NOT NULL, "
            "used_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )

    def execute(
        self,
        conn: Any,
        spec: ActionSpec,
        req: ActionRequest,
        *,
        extra_pre_shapes: Sequence[Dict[str, Any]] = (),
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Run one guarded action in a ``SERIALIZABLE`` transaction with 40001/23505 handling.

        Denial receipts are persisted under ``req.action_id`` (sticky denials): callers
        must mint a fresh ``action_id`` for each new attempt after fixing preconditions.
        Committed overrides and the outbox row are written atomically prior to external
        dispatch; downstream workers should consume ``outbox_table`` with ``action_id``
        as an idempotency key for exactly-once external delivery.
        """
        t0 = time.perf_counter()
        last_err: Optional[Exception] = None
        for attempt in range(MAX_SERIALIZATION_RETRIES):
            try:
                self._ensure_clean_tx(conn)
                receipt = self._execute_once(conn, spec, req, extra_pre_shapes, t0, now)
                conn.commit()
                return receipt
            except (ConflictError, ValidationError):
                conn.rollback()
                raise
            except Exception as exc:  # noqa: BLE001
                conn.rollback()
                sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
                if self._is_receipt_unique_violation(exc, sqlstate):
                    existing = self._reread_existing_receipt(conn, req)
                    if existing is not None:
                        return existing
                if sqlstate == "40001" and attempt < MAX_SERIALIZATION_RETRIES - 1:
                    last_err = exc
                    time.sleep(0.01 * (attempt + 1))
                    continue
                raise
        raise RuntimeError(f"Serialization retries exhausted: {last_err}")

    @staticmethod
    def _is_receipt_unique_violation(exc: Exception, sqlstate: Optional[str]) -> bool:
        if sqlstate == "23505":
            return True
        return "unique constraint failed" in str(exc).lower()

    def _reread_existing_receipt(self, conn: Any, req: ActionRequest) -> Optional[Dict[str, Any]]:
        fingerprint = req.receipt_args_fingerprint()
        with conn.cursor() as cur:
            existing = self._load_receipt(cur, req.action_id)
        conn.rollback()
        if existing is None:
            return None
        self._assert_idempotent_match(existing, req, fingerprint)
        existing["idempotent_replay"] = True
        return existing

    @staticmethod
    def _ensure_clean_tx(conn: Any) -> None:
        if getattr(conn, "autocommit", False) is True:
            raise ValidationError("GuardedActionService requires a non-autocommit connection")
        info = getattr(conn, "info", None)
        tx_status = getattr(info, "transaction_status", None)
        # psycopg TransactionStatus: 0=IDLE, 2=INTRANS (caller owns active tx), 3=INERROR.
        if tx_status == 2:
            raise ConflictError(
                "GuardedActionService requires an idle connection with no pending caller transaction"
            )
        if tx_status not in (None, 0):
            conn.rollback()

    def _execute_once(
        self,
        conn: Any,
        spec: ActionSpec,
        req: ActionRequest,
        extra_pre_shapes: Sequence[Dict[str, Any]],
        t0: float,
        now: Optional[datetime],
    ) -> Dict[str, Any]:
        args_hash = ActionRequest.canonical_args_hash(req.args)
        receipt_fp = req.receipt_args_fingerprint()

        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            existing = self._load_receipt(cur, req.action_id)
            if existing is not None:
                self._assert_idempotent_match(existing, req, receipt_fp)
                existing["idempotent_replay"] = True
                return existing

            self._lock_entities(cur, req.domain, (req.entity_id,))

            live_now = now or datetime.now(timezone.utc)
            live_now = (
                live_now.replace(tzinfo=timezone.utc)
                if live_now.tzinfo is None
                else live_now.astimezone(timezone.utc)
            )
            vt_raw = req.valid_time or live_now
            vt = (
                vt_raw.replace(tzinfo=timezone.utc)
                if vt_raw.tzinfo is None
                else vt_raw.astimezone(timezone.utc)
            )
            project_clock = live_now if vt <= live_now else vt

            auth_err, canonical_tok = self._check_auth_and_confirm(
                cur, spec, req, args_hash, live_now
            )
            if auth_err:
                return self._record_denial(cur, req, receipt_fp, auth_err, t0)

            entity_state = self._state_loader(cur, req.domain, req.entity_id)
            if not entity_state:
                return self._record_denial(cur, req, receipt_fp, "missing_authoritative_entity", t0)

            pre_triples = self._triple_builder(req.entity_id, entity_state)
            all_pre = tuple(spec.pre_shapes) + tuple(extra_pre_shapes)
            pre_err = self._check_shapes(all_pre, pre_triples, req.entity_id, spec.target_class_uri, "pre")
            if pre_err:
                return self._record_denial(cur, req, receipt_fp, pre_err, t0)

            if spec.stage_effect is None:
                return self._record_denial(cur, req, receipt_fp, "missing_transition_handler", t0)

            staged = spec.stage_effect(entity_state, req.args)
            fp_err = self._check_footprint(staged, req.entity_id, set(spec.allowed_predicates))
            if fp_err:
                return self._record_denial(cur, req, receipt_fp, fp_err, t0)

            post_state = dict(entity_state)
            for s, p, o in staged:
                if s == req.entity_id:
                    post_state[p] = str(o)
            post_triples = self._triple_builder(req.entity_id, post_state)
            post_err = self._check_shapes(spec.post_shapes, post_triples, req.entity_id, spec.target_class_uri, "post")
            if post_err:
                return self._record_denial(cur, req, receipt_fp, post_err, t0)

            if spec.requires_confirmation:
                self._consume_confirmation_token(cur, canonical_tok, req.action_id)

            if staged:
                claims = self._build_staged_claims(cur, req, staged, vt)
                batch = self._temporal.assert_claims(cur, claims, project_at=project_clock)
                for res in batch.get("results", ()):
                    if res.get("status") not in ("applied", "duplicate") or res.get("conflicts"):
                        raise ConflictError(
                            f"Action {req.action_id!r} bitemporal commit did not apply cleanly "
                            f"(status={res.get('status')})"
                        )
                rev = int(batch["recorded_rev"])
            else:
                rev = self._temporal.next_revision(cur, req.domain)

            cur.execute(
                f"UPDATE {self.lock_table} SET head_rev = %s, updated_at = now() "
                "WHERE domain = %s AND entity_id = %s",
                (rev, req.domain, req.entity_id),
            )
            return self._commit_receipt_and_outbox(cur, req, receipt_fp, staged, rev, t0)

    def _build_staged_claims(
        self,
        cur: Any,
        req: ActionRequest,
        staged: Sequence[Tuple[str, str, Any]],
        vt: datetime,
    ) -> List[FactClaim]:
        claims: List[FactClaim] = []
        for s, p, o in staged:
            rd = self._temporal.read_as_of(cur, req.domain, s, p, valid_time=vt)
            prior_eids = tuple(
                sorted(
                    {
                        r["evidence_id"]
                        for r in rd.get("rows", ())
                        if not r.get("retracted") and r.get("authority") == "action_commit"
                    }
                )
            )
            claims.append(
                FactClaim(
                    domain=req.domain,
                    subject=s,
                    predicate=p,
                    object=str(o),
                    evidence_id=f"action:{req.action_id}",
                    authority="action_commit",
                    origin="action_outcome",
                    author=req.actor,
                    valid_from=vt,
                    is_functional=True,
                    supersedes_evidence_ids=prior_eids,
                )
            )
        return claims

    def _commit_receipt_and_outbox(
        self,
        cur: Any,
        req: ActionRequest,
        receipt_fp: str,
        staged: Sequence[Tuple[str, str, str]],
        rev: int,
        t0: float,
    ) -> Dict[str, Any]:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        write_set = [{"subject": s, "predicate": p, "object": str(o)} for s, p, o in staged]
        receipt = {
            "action_id": req.action_id,
            "domain": req.domain,
            "action_name": req.action_name,
            "entity_id": req.entity_id,
            "actor": req.actor,
            "args_hash": receipt_fp,
            "status": "committed",
            "reason": "",
            "write_set": write_set,
            "recorded_rev": rev,
            "latency_ms": round(elapsed_ms, 3),
            "idempotent_replay": False,
        }
        self._insert_receipt(cur, receipt)
        cur.execute(
            f"INSERT INTO {self.outbox_table} (outbox_id, action_id, domain, payload_json) "
            "VALUES (%s, %s, %s, %s)",
            (f"ob_{uuid.uuid4().hex[:16]}", req.action_id, req.domain, json.dumps(receipt)),
        )
        return receipt

    @staticmethod
    def _assert_idempotent_match(
        existing: Dict[str, Any], req: ActionRequest, receipt_fp: str
    ) -> None:
        mismatches = [
            f
            for f, exp in (
                ("domain", req.domain),
                ("action_name", req.action_name),
                ("entity_id", req.entity_id),
                ("actor", req.actor),
                ("args_hash", receipt_fp),
            )
            if existing.get(f) != exp
        ]
        if mismatches:
            raise ConflictError(
                f"action_id {req.action_id!r} already used with different payload ({','.join(mismatches)})"
            )

    def _lock_entities(self, cur: Any, domain: str, entity_ids: Sequence[str]) -> None:
        for eid in sorted(set(entity_ids)):
            cur.execute(
                f"INSERT INTO {self.lock_table} (domain, entity_id, head_rev) VALUES (%s, %s, 0) "
                "ON CONFLICT (domain, entity_id) DO NOTHING",
                (domain, eid),
            )
            cur.execute(
                f"SELECT head_rev FROM {self.lock_table} WHERE domain = %s AND entity_id = %s FOR UPDATE",
                (domain, eid),
            )

    def _check_auth_and_confirm(
        self,
        cur: Any,
        spec: ActionSpec,
        req: ActionRequest,
        args_hash: str,
        now: datetime,
    ) -> Tuple[str, str]:
        if req.action_name != spec.name:
            return "action_name_mismatch", ""
        if not (set(req.actor_roles) & set(spec.allowed_roles)):
            return "unauthorized_actor", ""
        if not spec.requires_confirmation:
            return "", ""
        if not req.confirmation_token:
            return "missing_confirmation", ""
        if req.confirmed_actor != req.actor:
            return "confirmation_actor_mismatch", ""
        if req.confirmed_action != spec.name:
            return "confirmation_action_mismatch", ""
        if req.confirmed_args_hash != args_hash:
            return "confirmation_args_hash_mismatch", ""
        if req.confirmed_domain and req.confirmed_domain != req.domain:
            return "confirmation_domain_mismatch", ""
        if req.confirmed_entity_id and req.confirmed_entity_id != req.entity_id:
            return "confirmation_entity_mismatch", ""
        return self._verify_signed_token(cur, req, args_hash, now)

    def _verify_signed_token(
        self, cur: Any, req: ActionRequest, args_hash: str, now: datetime
    ) -> Tuple[str, str]:
        parts = req.confirmation_token.split(".")
        if len(parts) != 4 or parts[0] != "v1":
            return "invalid_confirmation_token_format", ""
        exp_str, tok_nonce, supplied_sig = parts[1], parts[2], parts[3]
        if not exp_str.isdigit() or not tok_nonce or tok_nonce != tok_nonce.strip():
            return "invalid_confirmation_token_format", ""
        exp_ts = int(exp_str)
        if exp_ts <= 0 or str(exp_ts) != exp_str:
            return "invalid_confirmation_token_expiry", ""
        if not _HEX64_RE.match(supplied_sig):
            return "invalid_confirmation_token_format", ""
        if now.timestamp() >= exp_ts:
            return "confirmation_token_expired", ""
        expected_sig = self._sign_payload(
            req.domain, req.entity_id, req.actor, req.action_name, args_hash, exp_ts, tok_nonce
        )
        if not hmac.compare_digest(supplied_sig, expected_sig):
            return "confirmation_token_signature_mismatch", ""
        canonical_tok = f"v1.{exp_ts}.{tok_nonce}.{expected_sig}"
        thash = hashlib.sha256(canonical_tok.encode("utf-8")).hexdigest()
        cur.execute(
            f"SELECT action_id FROM {self.confirm_table} WHERE token_hash = %s",
            (thash,),
        )
        if cur.fetchone() is not None:
            return "confirmation_token_replayed", ""
        return "", canonical_tok

    def _consume_confirmation_token(self, cur: Any, canonical_token: str, action_id: str) -> None:
        thash = hashlib.sha256(canonical_token.encode("utf-8")).hexdigest()
        cur.execute(
            f"INSERT INTO {self.confirm_table} (token_hash, action_id) VALUES (%s, %s)",
            (thash, action_id),
        )

    @staticmethod
    def _check_shapes(
        shapes: Sequence[Dict[str, Any]],
        triples: List[Dict[str, str]],
        focus_entity: str,
        target_class_uri: str,
        phase: str,
    ) -> str:
        has_focus = any(
            t.get("subject") == focus_entity
            and t.get("predicate") == RDF_TYPE
            and t.get("object") == target_class_uri
            for t in triples
        )
        if not has_focus:
            return f"{phase}_missing_focus_node_type"

        focus_vals: Dict[str, List[str]] = {}
        for t in triples:
            if t.get("subject") == focus_entity and t.get("predicate"):
                focus_vals.setdefault(str(t["predicate"]), []).append(str(t.get("object", "")))

        for shape in shapes:
            if not isinstance(shape, dict):
                return f"{phase}_invalid_shacl_shape"
            if not shape.get("enabled", True):
                continue
            err = _check_single_shape(
                shape, triples, focus_entity, target_class_uri, focus_vals, phase
            )
            if err:
                return err
        return ""

    @staticmethod
    def enforce_node_action_guard(
        domain: Any,
        settings: Any,
        *,
        entity_uri: str,
        matched_cls: Dict[str, Any],
        action: Dict[str, Any],
        guard_service: Optional["GuardedActionService"] = None,
        guard_conn: Any = None,
        action_spec: Optional[ActionSpec] = None,
        action_request: Optional[ActionRequest] = None,
        extra_pre_shapes: Sequence[Dict[str, Any]] = (),
        entity_triples: Optional[List[Dict[str, str]]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Enforce zero-LLM SHACL/transactional guard before ``NodeContextService.invoke_action``."""
        raw_declared = action.get("pre_shapes")
        if raw_declared is not None and not isinstance(raw_declared, list):
            raise ValidationError("Action pre_shapes must be a list of SHACL shape dicts")
        declared_pre = tuple(raw_declared or ())
        all_extra = declared_pre + tuple(extra_pre_shapes)
        target_cls_uri = str(matched_cls.get("uri") or "")

        if guard_service is not None:
            if guard_conn is None or action_spec is None or action_request is None:
                raise ValidationError(
                    "guard_service requires guard_conn, action_spec, and action_request"
                )
            GuardedActionService._assert_node_binding(
                domain, entity_uri, target_cls_uri, action, action_spec, action_request
            )
            receipt = guard_service.execute(
                guard_conn, action_spec, action_request, extra_pre_shapes=all_extra
            )
            if receipt.get("status") != "committed":
                reason = str(receipt.get("reason") or "action_guard_denied")
                if reason in _AUTH_DENIAL_CODES:
                    raise AuthorizationError(f"Action guard denied ({reason})")
                raise ValidationError(f"Action guard denied ({reason})")
            return receipt

        if not all_extra:
            return None

        triples = entity_triples
        if triples is None:
            triples = GuardedActionService._load_entity_triples(domain, settings, entity_uri)
        err = GuardedActionService._check_shapes(
            all_extra, triples, entity_uri, target_cls_uri, "pre"
        )
        if err:
            raise ValidationError(f"Action precondition failed ({err})")
        return {"status": "pre_verified", "shapes_checked": len(all_extra), "llm_calls": 0}

    @staticmethod
    def _assert_node_binding(
        domain: Any,
        entity_uri: str,
        target_cls_uri: str,
        action: Dict[str, Any],
        spec: ActionSpec,
        req: ActionRequest,
    ) -> None:
        dname = getattr(domain, "domain_folder", "") or (getattr(domain, "info", None) or {}).get("name", "")
        if dname and req.domain != dname:
            raise ValidationError(f"ActionRequest domain {req.domain!r} != resolved domain {dname!r}")
        if req.entity_id != entity_uri:
            raise ValidationError(f"ActionRequest entity {req.entity_id!r} != resolved entity {entity_uri!r}")
        allowed_names = {n for n in (action.get("fullName"), action.get("function")) if n}
        if allowed_names and spec.name not in allowed_names:
            raise ValidationError(f"ActionSpec {spec.name!r} does not match resolved action {sorted(allowed_names)}")
        if target_cls_uri and spec.target_class_uri != target_cls_uri:
            raise ValidationError(
                f"ActionSpec target_class_uri {spec.target_class_uri!r} != matched class {target_cls_uri!r}"
            )

    @staticmethod
    def _load_entity_triples(
        domain: Any, settings: Any, entity_uri: str
    ) -> List[Dict[str, str]]:
        """Load triples for *entity_uri* through the standard ``GraphBackend`` contract."""
        from back.core.graphdb import get_graphdb

        store = get_graphdb(domain, settings)
        if store is None:
            return []
        table = effective_graph_query_table(domain, settings, store=store)
        if not table or not SAFE_SQL_IDENT.match(table):
            return []
        rel = store.sql_table_reference(table)
        escaped = sql_escape(entity_uri)
        rows = (
            store.execute_query(
                f"SELECT subject, predicate, object FROM {rel} WHERE subject = '{escaped}'"
            )
            or []
        )
        return [
            {
                "subject": str(r.get("subject", "")),
                "predicate": str(r.get("predicate", "")),
                "object": str(r.get("object", "")),
            }
            for r in rows
            if isinstance(r, dict)
        ]

    @staticmethod
    def _check_footprint(
        staged: Sequence[Tuple[str, str, str]],
        entity_id: str,
        allowed_predicates: Set[str],
    ) -> str:
        if not staged:
            return "empty_staged_effect"
        seen_keys: Set[Tuple[str, str]] = set()
        for s, p, o in staged:
            if s != entity_id:
                return f"collateral_write_subject:{s}"
            if p not in allowed_predicates:
                return f"collateral_write_predicate:{p}"
            if o is None:
                return f"null_staged_value:{p}"
            if (s, p) in seen_keys:
                return f"duplicate_staged_predicate:{p}"
            seen_keys.add((s, p))
        return ""

    def is_outbox_delivered(self, conn: Any, action_id: str) -> bool:
        """Return True when the committed outbox row for *action_id* was marked delivered."""
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT delivered FROM {self.outbox_table} WHERE action_id = %s",
                (action_id,),
            )
            row = cur.fetchone()
        conn.rollback()
        if not row:
            return False
        val = row["delivered"] if isinstance(row, dict) else row[0]
        return bool(val)

    def mark_outbox_delivered(self, conn: Any, action_id: str) -> None:
        """Mark the outbox row for *action_id* delivered after external dispatch succeeds."""
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE {self.outbox_table} SET delivered = TRUE WHERE action_id = %s",
                (action_id,),
            )
        conn.commit()

    def _load_receipt(self, cur: Any, action_id: str) -> Optional[Dict[str, Any]]:
        cur.execute(
            f"SELECT action_id, domain, action_name, entity_id, actor, args_hash,"
            " status, reason, write_set_json, recorded_rev, latency_ms "
            f"FROM {self.runs_table} WHERE action_id = %s",
            (action_id,),
        )
        row = cur.fetchone()
        if not row:
            return None
        cols = (
            "action_id", "domain", "action_name", "entity_id", "actor", "args_hash",
            "status", "reason", "write_set_json", "recorded_rev", "latency_ms",
        )
        d = dict(row) if isinstance(row, dict) else dict(zip(cols, row, strict=False))
        d["write_set"] = json.loads(d.pop("write_set_json") or "[]")
        return d

    def _insert_receipt(self, cur: Any, receipt: Dict[str, Any]) -> None:
        cur.execute(
            f"INSERT INTO {self.runs_table} ("
            "  action_id, domain, action_name, entity_id, actor, args_hash,"
            "  status, reason, write_set_json, recorded_rev, latency_ms"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                receipt["action_id"], receipt["domain"], receipt["action_name"],
                receipt["entity_id"], receipt["actor"], receipt["args_hash"],
                receipt["status"], receipt["reason"], json.dumps(receipt["write_set"]),
                receipt["recorded_rev"], receipt["latency_ms"],
            ),
        )

    def _record_denial(
        self, cur: Any, req: ActionRequest, receipt_fp: str, reason: str, t0: float
    ) -> Dict[str, Any]:
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        receipt = {
            "action_id": req.action_id,
            "domain": req.domain,
            "action_name": req.action_name,
            "entity_id": req.entity_id,
            "actor": req.actor,
            "args_hash": receipt_fp,
            "status": "denied",
            "reason": reason,
            "write_set": [],
            "recorded_rev": 0,
            "latency_ms": round(elapsed_ms, 3),
            "idempotent_replay": False,
        }
        self._insert_receipt(cur, receipt)
        return receipt
