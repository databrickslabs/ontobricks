"""Paired parent-vs-candidate shadow verification with frozen manifest & evidence hashing."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from back.objects.ontology.evolution.CandidateFactory import CandidateFactory
from back.objects.ontology.evolution.ProposalValidator import ProposalValidator
from back.objects.ontology.evolution.SourceProbe import SourceProbe
from back.objects.ontology.evolution.closedloop.PairedProbe import PairedProbe
from back.objects.ontology.evolution.closedloop.SnapshotManifest import SnapshotManifest
from back.objects.ontology.evolution.closedloop.VerificationCertificate import (
    VerificationCertificate,
)
from back.objects.ontology.evolution.content_hash import design_hash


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
        except Exception as exc:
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
        bound_digest = candidate_digest.strip() or self._state_digest(candidate_state)
        bound_patch = patch_id.strip()

        if not bound_patch or not bound_digest:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                ["unbound_patch_or_candidate"], [],
                patch_id=bound_patch, candidate_digest=bound_digest, event_id=event_id,
            )
        if isinstance(collateral_writes, bool) or collateral_writes < 0:
            return self._cert(
                "INCONCLUSIVE", manifest_hash, False, 0, 0, collateral_writes,
                [f"invalid_collateral_writes:{collateral_writes}"], [],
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

    def _run_probes(
        self,
        *,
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

        for pr in probes:
            try:
                p_obs = pr.evaluate(parent_state)
                c_obs = pr.evaluate(candidate_state)
            except Exception as exc:
                return self._cert(
                    "INCONCLUSIVE", manifest_hash, False, prot_passed, prot_total,
                    collateral_writes, [f"probe_error:{pr.probe_id}:{exc}"], details,
                    patch_id=patch_id, candidate_digest=candidate_digest, event_id=event_id,
                )

            p_ok = p_obs == pr.gold
            c_ok = c_obs == pr.gold
            details.append(
                {
                    "probe_id": pr.probe_id,
                    "role": pr.role,
                    "parent_passed": p_ok,
                    "candidate_passed": c_ok,
                    "gold": pr.gold,
                    "parent_observed": p_obs,
                    "candidate_observed": c_obs,
                }
            )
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
    def _state_digest(candidate_state: Any) -> str:
        if candidate_state is None:
            return ""
        raw = json.dumps(candidate_state, sort_keys=True, default=str).encode("utf-8")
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
