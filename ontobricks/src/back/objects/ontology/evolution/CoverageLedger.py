"""Obligations and evidence recorded while one coverage check runs."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.objects.ontology.evolution.CoverageState import CoverageState as S
from back.objects.ontology.evolution.OntologyIndex import OntologyIndex
from back.objects.ontology.evolution.SourceAccessDenied import SourceAccessDenied
from back.objects.ontology.evolution.SourceProbe import SourceProbe
from back.objects.ontology.evolution.SourceUnavailable import SourceUnavailable


class CoverageLedger:
    """Record obligations and evidence; check entity mappings once each.

    A probe call that is denied or cannot reach its source becomes an
    INACCESSIBLE or SOURCE_UNAVAILABLE obligation instead of an exception,
    so one unreadable table never hides what else the check found.
    """

    def __init__(self, index: OntologyIndex, probe: SourceProbe):
        self._index = index
        self._probe = probe
        self.obligations: List[Dict[str, Any]] = []
        self.evidence: List[Dict[str, Any]] = []
        self._entities: Dict[str, Optional[Dict[str, str]]] = {}

    def ob(self, key: str, kind: str, state: S, reason: str = "", **refs) -> None:
        if any(o["key"] == key for o in self.obligations):
            return
        self.obligations.append(
            {
                "key": key,
                "kind": kind,
                "state": state.value,
                "reason": reason,
                "refs": refs,
            }
        )

    def ev(self, kind: str, source_ref: str, outcome: str, scope: str, **detail) -> str:
        ev_id = f"ev{len(self.evidence) + 1}"
        self.evidence.append(
            {
                "id": ev_id,
                "type": kind,
                "source_ref": source_ref,
                "outcome": outcome,
                "scope": scope,
                **detail,
            }
        )
        return ev_id

    def guard(self, fn, table: str, *args):
        """Run a probe call; record INACCESSIBLE / SOURCE_UNAVAILABLE instead of raising."""
        try:
            return fn(*args)
        except SourceAccessDenied:
            self.ob(
                f"source:{self.leaves(table)}",
                "source",
                S.INACCESSIBLE,
                "access_denied",
            )
        except SourceUnavailable:
            self.ob(
                f"source:{self.leaves(table)}",
                "source",
                S.SOURCE_UNAVAILABLE,
                "unavailable",
            )
        return None

    @staticmethod
    def leaves(tables: str) -> str:
        """``cat.sch.a,cat.sch.b`` → ``a,b`` for obligation keys."""
        return ",".join(t.split(".")[-1] for t in str(tables).split(",") if t)

    # -- entities -------------------------------------------------------

    def entity(self, cls: str) -> Optional[Dict[str, str]]:
        """The class's entity mapping when it checks out on the data, else None."""
        if cls not in self._entities:
            self._entities[cls] = self._check_entity(cls)
        return self._entities[cls]

    def _check_entity(self, cls: str) -> Optional[Dict[str, str]]:
        entity = self._index.entity(cls)
        if not entity or not entity["table"] or not entity["id_column"]:
            self.ob(f"entity:{cls}", "mapping", S.MISSING_SEMANTICS, "class_not_mapped")
            return None
        columns = self.guard(self._probe.columns, entity["table"], entity["table"])
        if columns is None:
            return None
        if entity["id_column"] not in columns:
            self.ob(f"entity:{cls}", "mapping", S.UNSUPPORTED, "computed_entity_id")
            return None
        unique = self.guard(
            self._probe.key_is_unique,
            entity["table"],
            entity["table"],
            entity["id_column"],
        )
        if unique is False:
            ev = self.ev(
                "mapping_profile",
                entity["table"],
                "fail",
                "full_table",
                check="id_unique",
            )
            self.ob(
                f"entity:{cls}",
                "mapping",
                S.UNVERIFIED,
                "identity_not_unique",
                evidence=[ev],
            )
            return None
        return entity

    # -- result ---------------------------------------------------------

    def report(self, gap, join) -> Dict[str, Any]:
        states = {o["key"]: o["state"] for o in self.obligations}
        values = set(states.values())
        ready = bool(states) and values == {S.RESOLVED.value} and not gap
        return {
            "schema_version": 1,
            "ready": ready,
            "decision_hint": self._hint(values, ready, gap, join),
            "obligations": self.obligations,
            "states": states,
            "gap": gap,
            "join": join or None,
            "evidence": self.evidence,
        }

    @staticmethod
    def _hint(values, ready: bool, gap, join) -> str:
        if S.UNSUPPORTED.value in values or S.INACCESSIBLE.value in values:
            return "BLOCKED"
        if S.SOURCE_UNAVAILABLE.value in values:
            return "INCONCLUSIVE"
        if ready:
            return "NO_CHANGE"
        if S.AMBIGUOUS.value in values:
            return "BLOCKED"
        if gap and (join or {}).get("chosen"):
            return "PROPOSE"
        return "ABSTAIN"
