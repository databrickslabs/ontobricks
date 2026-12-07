"""Counterfactual intervention pair (before -> after) for Dynamic rule validation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict


@dataclass(frozen=True)
class InterventionCase:
    """Counterfactual intervention pair (before -> after) with expected membership delta."""

    case_id: str
    entity_id: str
    before_facts: Dict[str, Any]
    after_facts: Dict[str, Any]
    expected_delta: str  # "add" | "remove" | "unchanged"
