"""Deterministic check of whether a version can support a question."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.objects.ontology.evolution.CoverageLedger import CoverageLedger
from back.objects.ontology.evolution.CoverageState import CoverageState as S
from back.objects.ontology.evolution.Intent import Intent
from back.objects.ontology.evolution.OntologyIndex import Edge, OntologyIndex
from back.objects.ontology.evolution.PathGapFinder import PathGapFinder
from back.objects.ontology.evolution.SourceProbe import SourceProbe

SUPPORTED_FILTER_OPS = ("eq",)
_OP_SYMBOLS = {"gt": ">", "lt": "<", "ge": ">=", "le": "<=", "ne": "!="}


class CoverageService:
    """Turn an Intent into obligations, each with a state and evidence.

    A report is *ready* only when every required obligation is RESOLVED;
    states are never averaged. Readiness means the preconditions for an
    answer hold on the inspected sources, not that an answer is correct.
    Recording lives in ``CoverageLedger``; edge checks and gap repair in
    ``PathGapFinder``.
    """

    def __init__(self, index: OntologyIndex, probe: SourceProbe):
        self._index = index
        self._probe = probe
        self._ledger = CoverageLedger(index, probe)
        self._gaps = PathGapFinder(index, probe, self._ledger)

    def assess(self, intent: Intent) -> Dict[str, Any]:
        gap: Optional[Dict[str, Any]] = None
        join: Dict[str, Any] = {}
        output = self._output_class(intent)
        if intent.output_class and not output:
            # The question lists a concept the ontology has no class for.
            gap = {"kind": "class", "name": intent.output_class}
        self._unsupported(intent)
        if output:
            for flt in intent.filters:
                if flt.cls not in self._index.classes:
                    self._ledger.ob(
                        f"class:{flt.cls}",
                        "class",
                        S.MISSING_SEMANTICS,
                        "class_not_in_ontology",
                    )
                    gap = gap or {"kind": "class", "name": flt.cls}
                    continue
                self._filter(flt)
                if flt.cls != output:
                    found = self._path(output, flt.cls, intent)
                    gap = gap or found.get("gap")
                    join = join or found.get("join") or {}
        return self._ledger.report(gap, join)

    def _output_class(self, intent: Intent) -> Optional[str]:
        led = self._ledger
        if intent.output_class:
            if intent.output_class in self._index.classes:
                led.entity(intent.output_class)
                return intent.output_class
            led.ob(
                f"class:{intent.output_class}",
                "class",
                S.MISSING_SEMANTICS,
                "class_not_in_ontology",
            )
            return None
        filter_classes = {f.cls for f in intent.filters}
        for mention in intent.mentions:
            hits = [
                c
                for c in self._index.resolve_mention(mention)
                if c not in filter_classes
            ]
            if len(hits) > 1:
                led.ob(
                    f"mention:{mention}",
                    "entity",
                    S.AMBIGUOUS,
                    "several_classes",
                    candidates=hits,
                )
                return None
            if len(hits) == 1:
                led.entity(hits[0])
                return hits[0]
        led.ob("output", "entity", S.MISSING_SEMANTICS, "no_output_class")
        return None

    def _unsupported(self, intent: Intent) -> None:
        led = self._ledger
        if intent.aggregate:
            fn = str(intent.aggregate.get("fn") or "aggregate")
            led.ob(
                f"aggregate:{fn}",
                "metric",
                S.UNSUPPORTED,
                "aggregation_not_supported_v1",
            )
        for flt in intent.filters:
            if flt.op not in SUPPORTED_FILTER_OPS:
                symbol = _OP_SYMBOLS.get(flt.op, flt.op)
                key = f"filter:{flt.cls}.{flt.attribute}{symbol}{flt.value}"
                led.ob(key, "filter", S.UNSUPPORTED, "filter_op_not_supported_v1")
        for sel in intent.select:
            cls, _, attr = sel.partition(".")
            if not self._index.attribute(cls, attr):
                led.ob(
                    f"attribute:{sel}",
                    "property",
                    S.MISSING_SEMANTICS,
                    "attribute_not_in_ontology",
                )

    def _filter(self, flt) -> None:
        led = self._ledger
        if flt.op not in SUPPORTED_FILTER_OPS:
            return
        if flt.attribute != "id" and not self._index.attribute(flt.cls, flt.attribute):
            led.ob(
                f"attribute:{flt.cls}.{flt.attribute}",
                "property",
                S.MISSING_SEMANTICS,
                "attribute_not_in_ontology",
            )
            return
        column = self._index.attribute_column(flt.cls, flt.attribute)
        entity = led.entity(flt.cls)
        key = f"filter:{flt.cls}.{flt.attribute}={flt.value}"
        if not column:
            led.ob(key, "filter", S.MISSING_SEMANTICS, "attribute_not_mapped")
            return
        if not entity:
            return
        count = led.guard(
            self._probe.count_value, entity["table"], entity["table"], column, flt.value
        )
        if count is None:
            return
        ref = f"{entity['table']}.{column}"
        ev = led.ev("mapping_profile", ref, "pass", "full_table", matches=count)
        # A name (the class's label column) should pick out one entity; other
        # attributes legitimately select several (e.g. a customer's orders).
        several = count > 1 and column == entity.get("label_column")
        if several and flt.attribute != "id":
            state, reason = S.AMBIGUOUS, "value_matches_several_entities"
        else:
            state, reason = S.RESOLVED, "value_checked"
        led.ob(key, "filter", state, reason, evidence=[ev], matches=count)

    def _path(self, start: str, goal: str, intent: Intent) -> Dict[str, Any]:
        paths = self._index.paths(start, goal, intent.max_edges)
        if intent.path_hint:
            paths = [
                p for p in paths if set(intent.path_hint) <= {e[0] for e in p}
            ] or paths
        if paths:
            return self._existing_path(start, goal, paths, intent)
        if self._index.paths(start, goal, max_edges=10):
            self._ledger.ob(
                f"path:{start}->{goal}",
                "relationship",
                S.UNSUPPORTED,
                "path_exceeds_budget",
            )
            return {}
        return self._gaps.missing_link(start, goal, intent)

    def _existing_path(
        self, start: str, goal: str, paths: List[List[Edge]], intent: Intent
    ) -> Dict[str, Any]:
        key = f"path:{start}->{goal}"
        shortest = [p for p in paths if len(p) == len(paths[0])]
        if len(shortest) > 1:
            self._ledger.ob(
                key,
                "relationship",
                S.AMBIGUOUS,
                "several_paths",
                candidates=[[e[0] for e in p] for p in shortest],
            )
            return {}
        path = shortest[0]
        hinted = set(intent.path_hint) >= {e[0] for e in path}
        if not hinted:
            shortcut = self._gaps.unmodelled_shortcut(start, goal, path, intent)
            if shortcut:
                return shortcut
            if self._meets_at_shared_reference(path):
                self._ledger.ob(
                    key,
                    "relationship",
                    S.AMBIGUOUS,
                    "shared_reference_path",
                    candidates=[[e[0] for e in path]],
                )
                return {}
        return self._gaps.check_edges(path)

    def _meets_at_shared_reference(self, path: List[Edge]) -> bool:
        """True when the walk goes up to an entity and straight back down (A→X←B).

        Two entities linked only because both reference the same third one
        (orders and suppliers "in the same nation") are related by that
        reference, which is rarely what a question about A and B means.
        """
        rels = self._index.relationships
        forward = [rels[name]["domain"] == a for name, a, _b in path]
        return any(f and not nxt for f, nxt in zip(forward, forward[1:]))
