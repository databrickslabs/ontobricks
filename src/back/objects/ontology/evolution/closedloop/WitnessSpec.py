"""Bounded single-layer counterfactual witness specification."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict


@dataclass(frozen=True)
class WitnessSpec:
    """Bounded single-layer intervention witness tested on a frozen snapshot.

    ``structural_triage`` (optional) runs a cheap precondition check before
    invoking the expensive ``evaluate`` witness. ``grounding_tier`` captures
    evidential precedence when resolving TBox-vs-Dynamic overlap (e.g. a
    zero-dangling UC schema join outranks an ungrounded statistical rule;
    equal tiers still trigger ``ambiguous_defer``).
    """

    layer: str
    prerequisite_met: bool
    evaluate: Callable[[], Dict[str, Any]]
    support: int = 1
    footprint: int = 1
    grounding_tier: int = 0
    structural_triage: Callable[[], bool] | None = None
