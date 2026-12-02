"""Check the edges of a path and find the link or mapping a question is missing."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.objects.ontology.evolution.CoverageLedger import CoverageLedger
from back.objects.ontology.evolution.CoverageState import CoverageState as S
from back.objects.ontology.evolution.Intent import Intent
from back.objects.ontology.evolution.JoinCandidateFinder import (
    JoinCandidateFinder,
    key_stem,
)
from back.objects.ontology.evolution.OntologyIndex import Edge, OntologyIndex
from back.objects.ontology.evolution.SourceProbe import SourceProbe

MAX_DANGLING = JoinCandidateFinder.MAX_DANGLING


class PathGapFinder:
    """Profile a path's mappings, or find the join that would close a gap.

    Each method returns ``{}`` when it recorded a blocking obligation, or
    ``{"gap": …, "join": …}`` naming the relationship or mapping to repair.
    """

    def __init__(
        self, index: OntologyIndex, probe: SourceProbe, ledger: CoverageLedger
    ):
        self._index = index
        self._probe = probe
        self._ledger = ledger
        self._finder = JoinCandidateFinder(index, probe)

    # -- an existing path -------------------------------------------------

    def check_edges(self, path: List[Edge]) -> Dict[str, Any]:
        for name, _a, _b in path:
            found = self._check_edge(name)
            if found is not None:
                return found
        return {}

    def _check_edge(self, name: str) -> Optional[Dict[str, Any]]:
        """None when the edge's mapping checks out, else what to return for the path."""
        led = self._ledger
        mapping = self._index.relationship_mapping(name)
        rel = self._index.relationships[name]
        if not mapping:
            led.ob(
                f"mapping:{name}",
                "mapping",
                S.MISSING_SEMANTICS,
                "relationship_not_mapped",
            )
            return self._repair_gap(name, rel)
        src, tgt = led.entity(rel["domain"]), led.entity(rel["range"])
        if not src or not tgt:
            return {}
        profile = led.guard(
            self._probe.mapping_profile,
            src["table"],
            mapping.get("sql_query") or "",
            mapping.get("source_id_column") or "",
            mapping.get("target_id_column") or "",
            src,
            tgt,
        )
        if profile is None:
            return {}
        rows = max(int(profile["rows"]), 1)
        bad = max(profile["dangling_source"], profile["dangling_target"]) / rows
        outcome = "fail" if bad > MAX_DANGLING else "pass"
        ev = led.ev("mapping_profile", name, outcome, "full_table", **profile)
        if profile["rows"] == 0 or bad > MAX_DANGLING:
            led.ob(
                f"mapping:{name}",
                "mapping",
                S.MISSING_SEMANTICS,
                "mapping_dangling",
                evidence=[ev],
            )
            return self._repair_gap(name, rel)
        led.ob(
            f"relationship:{name}",
            "relationship",
            S.RESOLVED,
            "mapping_checked",
            evidence=[ev],
        )
        return None

    def _repair_gap(self, name: str, rel: Dict[str, Any]) -> Dict[str, Any]:
        cands = self.candidates(rel["domain"], rel["range"])
        chosen, ambiguous = JoinCandidateFinder.choose(
            [c for c in cands if c["source_class"] == rel["domain"]]
        )
        gap = {"kind": "mapping", "property": name}
        return {"gap": gap, "join": self._join_entry(chosen, cands, ambiguous)}

    # -- no path ----------------------------------------------------------

    def missing_link(self, start: str, goal: str, intent: Intent) -> Dict[str, Any]:
        by_pair = self._joins_between_components(start, goal)
        if len(by_pair) != 1:
            self._ledger.ob(
                f"relationship:{start}->{goal}",
                "relationship",
                S.AMBIGUOUS if by_pair else S.MISSING_SEMANTICS,
                "several_class_pairs" if by_pair else "no_join_evidence",
                candidates=[list(p) for p in by_pair],
            )
            if by_pair:
                return {}
            return {"gap": {"kind": "relationship", "source": start, "target": goal}}
        cands = next(iter(by_pair.values()))
        chosen, ambiguous = JoinCandidateFinder.choose(cands)
        src, tgt = (
            (chosen["source_class"], chosen["target_class"])
            if chosen
            else (cands[0]["source_class"], cands[0]["target_class"])
        )
        self._ledger.ob(
            f"relationship:{src}->{tgt}",
            "relationship",
            S.AMBIGUOUS if ambiguous else S.MISSING_SEMANTICS,
            "several_joins" if ambiguous else "relationship_not_in_ontology",
            **(
                {"candidates": [self.join_label(c) for c in cands]} if ambiguous else {}
            ),
        )
        if self._path_len_with(start, goal, src, tgt) > intent.max_edges:
            self._ledger.ob(
                f"path:{start}->{goal}",
                "relationship",
                S.UNSUPPORTED,
                "path_exceeds_budget",
            )
            return {}
        for cls in (src, tgt):
            self._ledger.entity(cls)
        return {
            "gap": {"kind": "relationship", "source": src, "target": tgt},
            "join": self._join_entry(chosen, cands, ambiguous),
        }

    def _joins_between_components(self, start: str, goal: str) -> Dict[tuple, list]:
        by_pair: Dict[tuple, List[Dict[str, Any]]] = {}
        for a in self._index.component(start):
            for b in self._index.component(goal):
                cands = self.candidates(a, b)
                if cands:
                    by_pair[(a, b)] = cands
        return by_pair

    # -- a path that may not mean the question ----------------------------

    def unmodelled_shortcut(
        self, start: str, goal: str, path: List[Edge], intent: Intent
    ) -> Dict[str, Any]:
        """A declared FK the ontology does not model that would give a path no longer than *path*.

        A path that exists is not necessarily the one the question means:
        Order→Customer→Nation←Supplier connects orders to suppliers, but as
        "same country", not "supplied the line". When the catalog declares
        a key between a class on the way and the goal class that has no
        relationship in the ontology, the shorter route is proposed instead
        of reporting the question as ready. ``path_hint`` keeps the existing
        path.
        """
        goal_table = (self._index.entity(goal) or {}).get("table", "")
        if not goal_table:
            return {}
        linked = {
            frozenset((r["domain"], r["range"]))
            for r in self._index.relationships.values()
        }
        budget = min(len(path), intent.max_edges)
        for cls in sorted(self._index.classes):
            entity = self._index.entity(cls)
            if cls == goal or not entity or frozenset((cls, goal)) in linked:
                continue
            if self._hops(start, cls, intent.max_edges) + 1 > budget:
                continue
            if not self._may_link(entity, goal_table, goal):
                continue
            cands = [
                c
                for c in self.candidates(cls, goal)
                if "declared_fk" in c["evidence"]
                or ("key_name_match" in c["evidence"] and c["data_valid"])
            ]
            chosen, ambiguous = JoinCandidateFinder.choose(cands)
            if chosen:
                return self._shortcut_gap(start, goal, path, chosen, cands, ambiguous)
        return {}

    def _hops(self, start: str, cls: str, max_edges: int) -> int:
        if cls == start:
            return 0
        paths = self._index.paths(start, cls, max_edges, limit=1)
        return len(paths[0]) if paths else 99

    def _shortcut_gap(self, start, goal, path, chosen, cands, ambiguous):
        src, tgt = chosen["source_class"], chosen["target_class"]
        self._ledger.ob(
            f"path:{start}->{goal}",
            "relationship",
            S.MISSING_SEMANTICS,
            "unmodelled_direct_link",
            candidates=[[e[0] for e in path], [f"{src}->{tgt}"]],
        )
        self._ledger.ob(
            f"relationship:{src}->{tgt}",
            "relationship",
            S.MISSING_SEMANTICS,
            "relationship_not_in_ontology",
        )
        return {
            "gap": {"kind": "relationship", "source": src, "target": tgt},
            "join": self._join_entry(chosen, cands, ambiguous),
        }

    def _may_link(self, entity: Dict[str, str], goal_table: str, goal: str) -> bool:
        """Cheap pre-check before profiling joins: a declared key, or a key-named column."""
        guard = self._ledger.guard
        keys = guard(self._probe.foreign_keys, entity["table"], entity["table"]) or []
        back = guard(self._probe.foreign_keys, goal_table, goal_table) or []
        if any(k["ref_table"] == goal_table for k in keys) or any(
            k["ref_table"] == entity["table"] for k in back
        ):
            return True
        stem = key_stem((self._index.entity(goal) or {}).get("id_column", ""))
        columns = guard(self._probe.columns, entity["table"], entity["table"]) or {}
        return bool(stem) and any(
            key_stem(c) == stem and c != entity["id_column"] for c in columns
        )

    # -- join candidates ----------------------------------------------------

    def _joinable(self, cls: str) -> bool:
        """The class maps to a table whose id column exists (duplicates are left to validation)."""
        entity = self._index.entity(cls)
        if not entity or not entity["table"] or not entity["id_column"]:
            return False
        columns = self._ledger.guard(
            self._probe.columns, entity["table"], entity["table"]
        )
        if columns is None:
            return False
        if entity["id_column"] not in columns:
            self._ledger.entity(cls)
            return False
        return True

    def candidates(self, a: str, b: str) -> List[Dict[str, Any]]:
        # Only profile joins between classes whose own mapping checks out, so a
        # bad entity (computed id, missing table) is reported as itself rather
        # than as a failed join between two tables.
        if not (self._joinable(a) and self._joinable(b)):
            return []
        tables = ",".join(
            t
            for t in (
                (self._index.entity(a) or {}).get("table", ""),
                (self._index.entity(b) or {}).get("table", ""),
            )
            if t
        )
        return self._ledger.guard(self._finder.candidates, tables, a, b) or []

    def _join_entry(self, chosen, cands, ambiguous) -> Dict[str, Any]:
        for cand in cands:
            cand["evidence_ids"] = [
                self._ledger.ev(
                    kind,
                    self.join_label(cand),
                    "pass" if cand["data_valid"] else "fail",
                    "full_table" if kind != "declared_fk" else "catalog_declaration",
                    **({"profile": cand["profile"]} if kind != "declared_fk" else {}),
                )
                for kind in cand["evidence"]
            ]
        return {"chosen": chosen, "ambiguous": ambiguous, "candidates": cands}

    @staticmethod
    def join_label(cand: Dict[str, Any]) -> str:
        src = cand["source_table"].split(".")[-1]
        tgt = cand["target_table"].split(".")[-1]
        return f"{src}.{cand['source_column']}={tgt}.{cand['target_column']}"

    def _path_len_with(self, start: str, goal: str, a: str, b: str) -> int:
        """Edges on the shortest start→goal path once an a–b edge exists."""

        def dist(x, y):
            if x == y:
                return 0
            paths = self._index.paths(x, y, max_edges=10, limit=1)
            return len(paths[0]) if paths else 99

        return min(
            dist(start, a) + 1 + dist(b, goal), dist(start, b) + 1 + dist(a, goal)
        )
