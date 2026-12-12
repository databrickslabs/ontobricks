"""Range-restricted, acyclic positive Horn rule proposal with provenance."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Mapping, Sequence, Set, Tuple

from back.core.errors import ValidationError
from back.objects.ontology.evolution.closedloop.BodyAtom import BodyAtom

MAX_BODY_ATOMS = 3


def _canon_pred(pred: str) -> str:
    return str(pred or "").strip()


@dataclass(frozen=True)
class HornRuleProposal:
    """Range-restricted, typed positive Horn rule with provenance."""

    rule_id: str
    target_class: str
    head_predicate: str
    head_value: str
    body: Tuple[BodyAtom, ...]
    support: int = 0
    observed_predictions: int = 0
    pca_confidence: float = 0.0
    head_coverage: float = 0.0
    counterfactual_precision: float = 0.0
    counterfactual_recall: float = 0.0
    unexpected_changes: int = 0
    min_cohort_pca: float = 0.0
    patch_id: str = ""

    def validate(
        self,
        existing_edges: Mapping[str, Set[str]] | None = None,
    ) -> "HornRuleProposal":
        """Validate body arity and true acyclicity of the rule dependency graph."""
        if not (1 <= len(self.body) <= MAX_BODY_ATOMS):
            raise ValidationError(
                f"Horn rule must have 1..{MAX_BODY_ATOMS} body atoms, got {len(self.body)}"
            )
        head = _canon_pred(self.head_predicate)
        if not head:
            raise ValidationError("Horn rule head_predicate must be non-empty")
        body_preds = {_canon_pred(a.predicate) for a in self.body}
        if head in body_preds:
            raise ValidationError("Rule dependency graph must be acyclic (self-loop)")

        graph: Dict[str, Set[str]] = {
            _canon_pred(k): {_canon_pred(x) for x in v}
            for k, v in (existing_edges or {}).items()
        }
        graph.setdefault(head, set()).update(body_preds)
        if self._has_cycle(graph):
            raise ValidationError("Rule dependency graph must be acyclic")
        return self

    @classmethod
    def validate_batch(
        cls,
        rules: Sequence["HornRuleProposal"],
        existing_edges: Mapping[str, Set[str]] | None = None,
    ) -> None:
        """Validate acyclicity across installed edges plus an entire candidate rule batch."""
        graph: Dict[str, Set[str]] = {
            _canon_pred(k): {_canon_pred(x) for x in v}
            for k, v in (existing_edges or {}).items()
        }
        for rule in rules:
            rule.validate(existing_edges=graph)
            head = _canon_pred(rule.head_predicate)
            graph.setdefault(head, set()).update(_canon_pred(a.predicate) for a in rule.body)
        if cls._has_cycle(graph):
            raise ValidationError("Combined Horn rule batch forms a dependency cycle")

    @staticmethod
    def _has_cycle(graph: Dict[str, Set[str]]) -> bool:
        visiting: Set[str] = set()
        visited: Set[str] = set()

        def dfs(node: str) -> bool:
            if node in visiting:
                return True
            if node in visited:
                return False
            visiting.add(node)
            for nxt in graph.get(node, ()):
                if dfs(nxt):
                    return True
            visiting.remove(node)
            visited.add(node)
            return False

        return any(dfs(n) for n in list(graph.keys()))

    def matches(self, entity_facts: Dict[str, Any]) -> bool:
        for atom in self.body:
            if atom.predicate not in entity_facts:
                return False
            if not atom.evaluate(entity_facts[atom.predicate]):
                return False
        return True

    def to_op(self) -> Dict[str, Any]:
        return {
            "op": "add_horn_rule",
            "target": {"class": self.target_class, "predicate": self.head_predicate},
            "params": {
                "rule_id": self.rule_id,
                "head_value": self.head_value,
                "body": [
                    {"predicate": a.predicate, "op": a.op, "value": a.value}
                    for a in self.body
                ],
                "pca_confidence": round(self.pca_confidence, 4),
                "min_cohort_pca": round(self.min_cohort_pca, 4),
                "support": self.support,
                "patch_id": self.patch_id,
            },
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "HornRuleProposal":
        """Reconstruct a validated ``HornRuleProposal`` from a persisted ``ontology['horn_rules']`` dict."""
        atoms = tuple(
            BodyAtom(str(a["predicate"]), str(a["op"]), a["value"])
            for a in (raw.get("body") or [])
        )
        return cls(
            rule_id=str(raw.get("rule_id") or ""),
            target_class=str(raw.get("target_class") or ""),
            head_predicate=str(raw.get("head_predicate") or ""),
            head_value=str(raw.get("head_value") or ""),
            body=atoms,
            patch_id=str(raw.get("patch_id") or ""),
        ).validate()

    def to_retract_op(self, reason: str = "") -> Dict[str, Any]:
        return {
            "op": "retract_horn_rule",
            "target": {"class": self.target_class, "predicate": self.head_predicate},
            "params": {
                "rule_id": self.rule_id,
                "patch_id": self.patch_id,
                "reason": reason,
            },
        }
