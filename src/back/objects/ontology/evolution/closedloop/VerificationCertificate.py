"""Cryptographically bound paired-gate verdict required before DRAFT allocation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass(frozen=True)
class VerificationCertificate:
    """Cryptographically bound paired-gate verdict required before DRAFT allocation."""

    verdict: str  # PASS | FAIL | INCONCLUSIVE
    manifest_hash: str
    evidence_hash: str
    target_fixed: bool
    protected_passed: int
    protected_total: int
    collateral_writes: int
    patch_id: str = ""
    candidate_digest: str = ""
    event_id: str = ""
    reasons: List[str] = field(default_factory=list)
    probe_details: List[Dict[str, Any]] = field(default_factory=list)
