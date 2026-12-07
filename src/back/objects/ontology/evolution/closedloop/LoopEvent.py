"""Normalized closed-loop signal envelope emitted by Chat, Ingestion, Simulation, or Actions."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, Tuple

from back.core.errors import ValidationError

EVENT_KINDS = frozenset(
    {
        "TrajectoryFinding",
        "Observation",
        "PatternOrSimulationFinding",
        "ActionOutcome",
    }
)

ACTION_DISPOSITIONS = frozenset(
    {
        "",
        "policy_rejection",
        "user_preference",
        "cancellation",
        "timeout",
        "verified_commit",
        "authorized_override",
    }
)


@dataclass(frozen=True)
class LoopEvent:
    """Normalized signal emitted by Chat, Ingestion, Simulation, or Action layers."""

    event_id: str
    kind: str
    domain: str
    actor: str
    authority: str
    snapshot_hash: str
    capability: str
    failure_signature: str
    occurred_at: str = ""
    recorded_at: str = ""
    source_generation: str = "gen_0"
    entity_id: str = ""
    predicate_id: str = ""
    expected: Any = None
    observed: Any = None
    disposition: str = ""
    policy_owner_confirmed: bool = False
    policy_scope: str = ""
    trace_ref: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)

    def validate(self) -> "LoopEvent":
        if not self.event_id.strip():
            raise ValidationError("event_id is required")
        if not self.domain.strip():
            raise ValidationError("domain is required")
        if self.kind not in EVENT_KINDS:
            raise ValidationError(f"Unknown loop event kind {self.kind!r}")
        if self.disposition not in ACTION_DISPOSITIONS:
            raise ValidationError(f"Unknown action disposition {self.disposition!r}")
        if not self.snapshot_hash.strip():
            raise ValidationError("snapshot_hash is required for counterfactual replay")
        if not isinstance(self.policy_owner_confirmed, bool):
            raise ValidationError("policy_owner_confirmed must be a boolean")
        return self

    def cluster_key(self) -> Tuple[str, str, str, str, str]:
        return (
            self.domain,
            self.snapshot_hash,
            self.failure_signature,
            self.source_generation,
            self.capability,
        )

    def digest(self) -> str:
        data = asdict(self)
        data.pop("recorded_at", None)
        raw = json.dumps(data, sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()
