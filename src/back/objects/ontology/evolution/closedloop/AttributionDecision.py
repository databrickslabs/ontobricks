"""Typed attribution verdict returned by AttributionRouter."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple


@dataclass(frozen=True)
class AttributionDecision:
    """Typed attribution verdict for one clustered failure signature."""

    status: str  # routed | deferred_auth | deferred_stale_sync | ambiguous_defer | unresolved
    layer: Optional[str]
    qualifying_layers: Tuple[str, ...] = ()
    winning_patch: Optional[Dict[str, Any]] = None
    reason: str = ""
    witness_results: Dict[str, Dict[str, Any]] = field(default_factory=dict)
