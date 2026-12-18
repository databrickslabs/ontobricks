"""Scoped SHACL precondition conjunct mined from confirmed policy rejections."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple

from back.core.w3c.shacl.SHACLService import (
    LENGTH_OPS,
    RANGE_OPS,
    SHACLService,
)

_VALUE_GUARD_TYPES = frozenset({"sh:pattern", "sh:class"}) | set(RANGE_OPS) | set(LENGTH_OPS)


@dataclass(frozen=True)
class PreconditionProposal:
    """Scoped SHACL precondition conjunct mined from confirmed policy rejections."""

    proposal_id: str
    action_name: str
    scope: str
    target_class: str
    target_class_uri: str
    property_path: str
    property_uri: str
    shacl_type: str
    parameters: Dict[str, Any]
    conditions: List[Dict[str, Any]] = field(default_factory=list)
    rejection_count: int = 0
    rejected_blocked_count: int = 0
    rejected_total_count: int = 0
    legal_pass_count: int = 0
    legal_false_denials: int = 0
    evidence_ids: Tuple[str, ...] = ()

    def to_shacl_shape(self) -> Dict[str, Any]:
        return SHACLService.create_shape(
            category="conformance",
            target_class=self.target_class,
            target_class_uri=self.target_class_uri,
            property_path=self.property_path,
            property_uri=self.property_uri,
            shacl_type=self.shacl_type,
            parameters=dict(self.parameters),
            severity="sh:Violation",
            message=f"Learned policy precondition ({self.scope}) for {self.action_name}",
            label=f"pre_{self.action_name}_{self.property_path}",
            shape_id=self.proposal_id,
            conditions=list(self.conditions),
            condition_logic="and",
        )

    def to_guard_shapes(self) -> Tuple[Dict[str, Any], ...]:
        """Emit primary SHACL shape paired with fail-closed ``sh:minCount 1`` when value-checking."""
        primary = self.to_shacl_shape()
        needs_presence = (
            self.shacl_type in _VALUE_GUARD_TYPES
            or bool(set(self.parameters) & (set(RANGE_OPS) | set(LENGTH_OPS)))
        )
        if not needs_presence:
            return (primary,)
        presence = SHACLService.create_shape(
            category="conformance",
            target_class=self.target_class,
            target_class_uri=self.target_class_uri,
            property_path=self.property_path,
            property_uri=self.property_uri,
            shacl_type="sh:minCount",
            parameters={"sh:minCount": 1},
            severity="sh:Violation",
            message=f"Required property {self.property_path} for learned guard {self.proposal_id}",
            label=f"pre_{self.action_name}_{self.property_path}_present",
            shape_id=f"{self.proposal_id}_present",
            conditions=list(self.conditions),
            condition_logic="and",
        )
        return (presence, primary)

    def to_tighten_op(self) -> Dict[str, Any]:
        """Attach both primary shape and its generated presence companion atomically."""
        return {
            "op": "tighten_action_precondition",
            "target": {"class": self.target_class, "action": self.action_name},
            "params": {
                "scope": self.scope,
                "shapes": list(self.to_guard_shapes()),
            },
        }

    def to_relax_op(self, reason: str = "") -> Dict[str, Any]:
        """Relax both primary shape and its generated presence companion as one atomic unit."""
        shape_ids = [s["id"] for s in self.to_guard_shapes()]
        return {
            "op": "relax_action_precondition",
            "target": {
                "class": self.target_class,
                "action": self.action_name,
                "shape_id": self.proposal_id,
                "shape_ids": shape_ids,
            },
            "params": {"scope": self.scope, "reason": reason},
        }
