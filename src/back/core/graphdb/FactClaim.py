"""Backend-agnostic bitemporal assertion claim record for ``_overrides_history``.

Naming note: a ``FactClaim`` is a versioned, authority-ranked RDF assertion
projected into ``_overrides`` (distinct from OAuth/JWT identity claims in
``back/core/auth``).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Optional, Set, Tuple

AUTHORITY_RANK: Dict[str, int] = {
    "system_of_record": 100,
    "action_commit": 90,
    "verified_human": 80,
    "policy_owner": 80,
    "agent_verified": 60,
    "agent_inferred": 40,
    "unverified": 10,
}

MIN_DURABLE_AUTHORITY_SCORE = 40


@dataclass(frozen=True)
class FactClaim:
    """Single bitemporal assertion or retraction candidate."""

    domain: str
    subject: str
    predicate: str
    object: str
    evidence_id: str
    authority: str = "agent_verified"
    origin: str = "agent_learning"
    author: str = ""
    datatype: str = ""
    valid_from: Optional[datetime] = None
    valid_to: Optional[datetime] = None
    is_functional: bool = True
    supersedes_evidence_id: str = ""
    supersedes_evidence_ids: Tuple[str, ...] = ()
    retract: bool = False

    def authority_score(self) -> int:
        return AUTHORITY_RANK.get(self.authority, 0)

    def all_superseded_ids(self) -> Set[str]:
        ids = {eid for eid in self.supersedes_evidence_ids if eid}
        if self.supersedes_evidence_id:
            ids.add(self.supersedes_evidence_id)
        return ids
