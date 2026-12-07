"""Paired parent-vs-candidate shadow verification with frozen manifest & evidence hashing."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from back.core.logging import get_logger
from back.objects.ontology.evolution.CandidateFactory import CandidateFactory
from back.objects.ontology.evolution.ProposalValidator import ProposalValidator
from back.objects.ontology.evolution.SourceProbe import SourceProbe
from back.objects.ontology.evolution.closedloop.PairedProbe import PairedProbe
from back.objects.ontology.evolution.closedloop.SnapshotManifest import SnapshotManifest
from back.objects.ontology.evolution.closedloop.VerificationCertificate import (
    VerificationCertificate,
)
from back.objects.ontology.evolution.content_hash import design_hash

logger = get_logger(__name__)


class PairedVerifier:
    """Evaluate a candidate patch against its parent on identical pinned state.

    Gate law:
      - ``PASS`` iff a non-empty ``patch_id`` and ``candidate_digest`` are bound,
        EVERY target probe matches gold on candidate AND at least one strictly improved
        over parent, at least ``min_protected_probes`` protected probes exist and EVERY
        protected probe matches gold, ``collateral_writes == 0``, and zero phase errors.
      - ``INCONCLUSIVE`` on unbound patch/candidate, negative collateral, missing probes,
        manifest drift, or arm evaluation errors.
      - ``FAIL`` on target not fixed, no-op target, protected regression, or collateral writes.
    """

    def verify_semantic_candidate(
        self,
        *,
        parent_document: Dict[str, Any],
        parent_version: str,
        operations: List[Dict[str, Any]],
        probe: SourceProbe,
        join: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Reuse OntoBricks ``CandidateFactory`` + ``ProposalValidator`` for semantic ops."""
        candidate = None
        apply_error = ""
        try:
            candidate = CandidateFactory.build(parent_document, parent_version, operations)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Semantic candidate build failed (parent=%s): %s", parent_version, exc)
            apply_error = str(exc)
        validation = ProposalValidator(probe).validate(
            operations, candidate, apply_error=apply_error, join=join
        )
        return {
            "candidate": candidate,
            "validation": validation,
            "design_hash": candidate["design_hash"] if candidate else "",
        }

    def verify_paired(
        self,
        *,
        manifest: SnapshotManifest,
        parent_state: Any,
        candidate_state: Any,
        probes: Sequence[PairedProbe],
        patch_id: str = "",
        candidate_digest: str = "",
        event_id: str = "",
        collateral_writes: int = 0,
        min_protected_probes: int = 1,
        parity_check: Optional[Callable[[], Tuple[bool, str]]] = None,
    ) -> VerificationCertificate:
        """Execute parent and candidate arms over identical pinned probes."""
        manifest_hash = manifest.digest()
        state_digest = self._state_digest(candidate_state)
        caller_digest = candidate_digest.strip()
        bound_digest = (
            hashlib.sha256(f"{caller_digest}:{state_digest}".encode("utf-8")).hexdigest()
            if (caller_digest and state_digest)
            else state_digest
        )
        bound_patch = patch_id.strip()

        if not bound_patch or not bound_digest or not state_digest:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                ["unbound_patch_or_candidate"], [],
                patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
            )
        if isinstance(collateral_writes, bool) or not isinstance(collateral_writes, int) or collateral_writes < 0:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, 0,
                [f"invalid_collateral_writes:{collateral_writes}"], [],
                patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
            )
        if isinstance(min_protected_probes, bool) or not isinstance(min_protected_probes, int) or min_protected_probes < 1:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                [f"invalid_min_protected_probes:{min_protected_probes}"], [],
                patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
            )
        if parity_check is not None:
            ok, msg = parity_check()
            if not ok:
                return self._cert(
                    "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                    [f"parity_drift:{msg}"], [],
                    patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
                )
        if not probes:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                ["empty_probe_suite"], [],
                patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
            )

        return self._run_probes(
            manifest=manifest,
            manifest_hash=manifest_hash,
            parent_state=parent_state,
            candidate_state=candidate_state,
            probes=probes,
            patch_id=bound_patch,
            candidate_digest=bound_digest,
            event_id=event_id,
            collateral_writes=collateral_writes,
            min_protected_probes=min_protected_probes,
        )

    @staticmethod
    def _validate_probe_meta(pr: PairedProbe, seen_probe_ids: set[str]) -> str:
        if not str(pr.probe_id or "").strip():
            return "blank_probe_id"
        if pr.role not in ("target", "protected"):
            return f"invalid_probe_role:{pr.probe_id}:{pr.role}"
        if pr.probe_id in seen_probe_ids:
            return f"duplicate_probe_id:{pr.probe_id}"
        seen_probe_ids.add(pr.probe_id)
        return ""

    def _run_probes(
        self,
        *,
        manifest: SnapshotManifest,
        manifest_hash: str,
        parent_state: Any,
        candidate_state: Any,
        probes: Sequence[PairedProbe],
        patch_id: str,
        candidate_digest: str,
        event_id: str,
        collateral_writes: int,
        min_protected_probes: int,
    ) -> VerificationCertificate:
        details: List[Dict[str, Any]] = []
        reasons: List[str] = []
        target_total = target_fixed = target_improved = 0
        prot_total = prot_passed = 0
        seen_probe_ids: set[str] = set()

        before_parent_digest = self._state_digest(parent_state)
        before_state_digest = self._state_digest(candidate_state)
        for pr in probes:
            meta_err = self._validate_probe_meta(pr, seen_probe_ids)
            if meta_err:
                return self._cert(
                    "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                    collateral_writes, [meta_err], details,
                    patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
                )
            try:
                p_obs = pr.evaluate(parent_state)
                c_obs = pr.evaluate(candidate_state)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Paired probe %s failed for patch %s: %s", pr.probe_id, patch_id, exc)
                return self._cert(
                    "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                    collateral_writes, [f"probe_error:{pr.probe_id}:{exc}"], details,
                    patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
                )
            if (
                self._state_digest(parent_state) != before_parent_digest
                or self._state_digest(candidate_state) != before_state_digest
                or manifest.digest() != manifest_hash
            ):
                return self._cert(
                    "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                    collateral_writes, [f"state_or_manifest_mutated_during_probe:{pr.probe_id}"], details,
                    patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
                )

            p_ok, c_ok = p_obs == pr.gold, c_obs == pr.gold
            details.append({
                "probe_id": pr.probe_id, "role": pr.role,
                "parent_passed": p_ok, "candidate_passed": c_ok,
                "gold": pr.gold, "parent_observed": p_obs, "candidate_observed": c_obs,
            })
            if pr.role == "target":
                target_total += 1
                if c_ok:
                    target_fixed += 1
                    if not p_ok:
                        target_improved += 1
                else:
                    reasons.append(f"target_unfixed:{pr.probe_id}")
            else:
                prot_total += 1
                if c_ok:
                    prot_passed += 1
                else:
                    reasons.append(f"protected_regression:{pr.probe_id}")

        if target_total == 0:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                collateral_writes, ["missing_target_probe"], details,
                patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
            )
        if prot_total < min_protected_probes:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                collateral_writes, [f"missing_protected_probes:{prot_total}<{min_protected_probes}"],
                details,
                patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
            )
        if collateral_writes > 0:
            reasons.append(f"collateral_writes:{collateral_writes}")

        all_targets_fixed = target_fixed == target_total
        if all_targets_fixed and target_improved == 0:
            reasons.append("target_already_passed_on_parent")

        verdict = "PASS" if (not reasons and all_targets_fixed and target_improved > 0) else "FAIL"
        return self._cert(
            verdict, manifest_hash, (all_targets_fixed and target_improved > 0),
            prot_passed, prot_total, collateral_writes, reasons, details,
            patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
        )

    @staticmethod
    def _typed_canonical(val: Any) -> Any:
        from decimal import Decimal

        if isinstance(val, Decimal):
            return {"__type__": "decimal", "v": str(val)}
        if isinstance(val, dict):
            return {str(k): PairedVerifier._typed_canonical(v) for k, v in sorted(val.items(), key=lambda kv: str(kv[0]))}
        if isinstance(val, tuple):
            return {"__type__": "tuple", "v": [PairedVerifier._typed_canonical(x) for x in val]}
        if isinstance(val, list):
            return [PairedVerifier._typed_canonical(x) for x in val]
        if isinstance(val, (set, frozenset)):
            return {"__type__": "set", "v": sorted([PairedVerifier._typed_canonical(x) for x in val], key=str)}
        return val

    @staticmethod
    def _state_digest(candidate_state: Any) -> str:
        if candidate_state is None:
            return ""
        raw = json.dumps(
            PairedVerifier._typed_canonical(candidate_state), sort_keys=True, default=str
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def compute_policy_digest(
        ontology: Dict[str, Any],
        assignment: Dict[str, Any],
        policy_manifest: Dict[str, Any],
    ) -> str:
        """Bind design hash + effective MCP/action policy digest together."""
        d_hash = design_hash(ontology, assignment)
        p_raw = json.dumps(policy_manifest, sort_keys=True, default=str).encode("utf-8")
        p_hash = hashlib.sha256(p_raw).hexdigest()
        return hashlib.sha256(f"{d_hash}:{p_hash}".encode("utf-8")).hexdigest()

    @staticmethod
    def _cert(
        verdict: str,
        manifest_hash: str,
        target_fixed: bool,
        prot_passed: int,
        prot_total: int,
        collateral_writes: int,
        reasons: List[str],
        details: List[Dict[str, Any]],
        *,
        patch_id: str = "",
        candidate_digest: str = "",
        event_id: str = "",
    ) -> VerificationCertificate:
        payload = {
            "verdict": verdict,
            "manifest_hash": manifest_hash,
            "patch_id": patch_id,
            "candidate_digest": candidate_digest,
            "event_id": event_id,
            "target_fixed": target_fixed,
            "protected_passed": prot_passed,
            "protected_total": prot_total,
            "collateral_writes": collateral_writes,
            "reasons": reasons,
            "probe_details": details,
        }
        ev_hash = hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        return VerificationCertificate(
            verdict=verdict,
            manifest_hash=manifest_hash,
            evidence_hash=ev_hash,
            target_fixed=target_fixed,
            protected_passed=prot_passed,
            protected_total=prot_total,
            collateral_writes=collateral_writes,
            patch_id=patch_id,
            candidate_digest=candidate_digest,
            event_id=event_id,
            reasons=reasons,
            probe_details=details,
        )
