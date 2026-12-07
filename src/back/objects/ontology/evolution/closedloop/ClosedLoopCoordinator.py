"""End-to-end SLCE cycle coordinator tying Sense -> Attribute -> Gate together."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Dict, Optional, Sequence, Tuple

from back.core.errors import ValidationError
from back.objects.ontology.evolution.closedloop.AttributionDecision import (
    AttributionDecision,
)
from back.objects.ontology.evolution.closedloop.AttributionRouter import (
    AttributionRouter,
)
from back.objects.ontology.evolution.closedloop.EvolutionLoop import EvolutionLoop
from back.objects.ontology.evolution.closedloop.LoopEvent import LoopEvent
from back.objects.ontology.evolution.closedloop.PairedProbe import PairedProbe
from back.objects.ontology.evolution.closedloop.PairedVerifier import PairedVerifier
from back.objects.ontology.evolution.closedloop.SnapshotManifest import SnapshotManifest
from back.objects.ontology.evolution.closedloop.VerificationCertificate import (
    VerificationCertificate,
)
from back.objects.ontology.evolution.closedloop.WitnessSpec import WitnessSpec


class ClosedLoopCoordinator:
    """Run one complete Sense -> Attribute -> Gate SLCE cycle over normalized signals."""

    def __init__(
        self,
        loop: Optional[EvolutionLoop] = None,
        router: Optional[AttributionRouter] = None,
        verifier: Optional[PairedVerifier] = None,
    ) -> None:
        self.loop = loop or EvolutionLoop()
        self.router = router or AttributionRouter()
        self.verifier = verifier or PairedVerifier()

    def process_event(
        self,
        event: LoopEvent,
        *,
        manifest: SnapshotManifest,
        baseline_passes: bool,
        auth_ok: bool,
        sync_fresh: bool,
        witnesses: Sequence[WitnessSpec],
        gate_builder: Optional[
            Callable[[AttributionDecision], Tuple[Any, Any, Sequence[PairedProbe], int]]
        ] = None,
        cur: Any = None,
        allocator_ready: bool = False,
    ) -> Dict[str, Any]:
        """Record *event*, route to at most one layer, and gate the bound winning patch."""
        event.validate()
        if event.domain != manifest.domain:
            raise ValidationError(
                f"Event domain {event.domain!r} does not match manifest domain {manifest.domain!r}"
            )
        manifest_digest = manifest.digest()
        snap = event.snapshot_hash.strip()
        if len(snap) < 12 or not manifest_digest.startswith(snap):
            raise ValidationError(
                f"Event snapshot_hash {event.snapshot_hash!r} does not match manifest digest {manifest_digest[:16]!r}"
            )
        existing_events = {ev.event_id: ev for ev in self.loop.all_events(cur=cur)}
        if event.event_id in existing_events:
            # Delegate conflict check + duplicate response without re-running gates.
            intake = self.loop.record(event, cur=cur)
            return {
                "intake": intake,
                "decision": None,
                "certificate": None,
                "shadow_verified": False,
                "promotion_mode": "shadow_only",
                "promotable": False,
            }

        decision = self.router.route(
            baseline_passes=baseline_passes,
            auth_ok=auth_ok,
            sync_fresh=sync_fresh,
            witnesses=witnesses,
        )
        certificate: Optional[VerificationCertificate] = None
        if decision.status == "routed" and gate_builder is not None:
            patch_id = self._extract_patch_id(decision.winning_patch)
            parent_state, candidate_state, probes, collateral = gate_builder(decision)
            if manifest.digest() != manifest_digest:
                raise ValidationError("SnapshotManifest was mutated during gate execution")
            candidate_digest = self._candidate_digest(decision.winning_patch, candidate_state)
            certificate = self.verifier.verify_paired(
                manifest=manifest,
                parent_state=parent_state,
                candidate_state=candidate_state,
                probes=probes,
                patch_id=patch_id,
                candidate_digest=candidate_digest,
                event_id=event.event_id,
                collateral_writes=collateral,
            )
        if decision.status in ("deferred_auth", "deferred_stale_sync") or (
            certificate is not None and certificate.verdict == "INCONCLUSIVE"
        ):
            intake = {"recorded": False, "duplicate": False, "event_id": event.event_id}
        else:
            intake = self.loop.record(event, cur=cur)
        shadow_ok = bool(certificate and certificate.verdict == "PASS" and not intake.get("duplicate"))
        return {
            "intake": intake,
            "decision": decision,
            "certificate": certificate,
            "shadow_verified": shadow_ok,
            "promotion_mode": "allocator_bound" if allocator_ready else "shadow_only",
            "promotable": bool(shadow_ok and allocator_ready),
        }

    @staticmethod
    def _extract_patch_id(winning_patch: Any) -> str:
        if not winning_patch:
            return ""
        if isinstance(winning_patch, dict):
            return str(winning_patch.get("id") or winning_patch.get("patch_id") or "").strip()
        return str(getattr(winning_patch, "patch_id", "") or getattr(winning_patch, "rule_id", "")).strip()

    @staticmethod
    def _candidate_digest(winning_patch: Any, candidate_state: Any) -> str:
        if not winning_patch:
            return ""
        payload = {"patch": winning_patch, "state": candidate_state}
        raw = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()
