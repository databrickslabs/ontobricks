"""Lifecycle of one ``<graph>__sim_<id>`` sandbox table."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Set, Tuple

from back.core.errors import ValidationError
from back.core.graphdb import GraphDBFactory
from back.core.helpers import is_uri
from back.core.logging import get_logger
from back.objects.digitaltwin.constants import RDF_TYPE
from back.objects.intelligence.Diff import Diff, TripleKey
from back.objects.intelligence.Patch import Patch
from back.objects.intelligence.overlay import (
    before_relation,
    origin_relation,
    overlay_relation,
)

logger = get_logger(__name__)


class _CompanionMixin:
    """Before-picture and origin companions shared by every sandbox backend."""

    table: str
    store: Any

    def before_table(self) -> str:
        return before_relation(self.table)

    def origin_table(self) -> str:
        return origin_relation(self.table)

    def _recreate_companion(self, name: str) -> None:
        if not name:
            return
        try:
            self.store.drop_table(name)
        except Exception:  # noqa: BLE001
            pass
        self.store.create_table(name)

    def persist_before(self, triples: List[Dict[str, str]]) -> None:
        """Materialise the seeded before-picture into the ``__smb_`` companion."""
        name = self.before_table()
        if not name:
            raise ValidationError("Simulation before-picture table name is missing")
        clone = getattr(self.store, "clone_sandbox_table", None)
        if callable(clone):
            clone(self.table, name)
            return
        self._recreate_companion(name)
        if triples:
            self.store.insert_triples(name, list(triples))

    def persist_origins(
        self,
        patch_added: Set[TripleKey],
        provenance: Optional[Dict[TripleKey, str]] = None,
    ) -> None:
        """Materialise patch/inferred origin tags into the ``__smo_`` companion."""
        name = self.origin_table()
        if not name:
            raise ValidationError("Simulation origin table name is missing")
        self._recreate_companion(name)
        rows: List[Dict[str, str]] = []
        for key in patch_added or set():
            rows.append(
                {
                    "subject": key[0],
                    "predicate": key[1],
                    "object": key[2],
                    "datatype": "patch",
                }
            )
        for key, text in (provenance or {}).items():
            if key in (patch_added or set()):
                continue
            rows.append(
                {
                    "subject": key[0],
                    "predicate": key[1],
                    "object": key[2],
                    "datatype": "inferred",
                    "lang": str(text or "")[:500],
                }
            )
        if rows:
            self.store.insert_triples(name, rows)

    def load_before(self) -> List[Dict[str, str]]:
        name = self.before_table()
        if not name:
            return []
        try:
            return list(self.store.query_triples(name) or [])
        except Exception:  # noqa: BLE001
            return []

    def load_origins(self) -> Tuple[Set[TripleKey], Dict[TripleKey, str]]:
        """Return ``(patch_added keys, inferred provenance)`` from ``__smo_``."""
        name = self.origin_table()
        patch_added: Set[TripleKey] = set()
        provenance: Dict[TripleKey, str] = {}
        if not name:
            return patch_added, provenance
        try:
            rows = self.store.query_triples(name) or []
        except Exception:  # noqa: BLE001
            return patch_added, provenance
        for row in rows:
            key = Diff.key(row)
            origin = str(row.get("datatype") or "").strip().lower()
            if origin == "patch":
                patch_added.add(key)
            elif origin == "inferred":
                text = str(row.get("lang") or "").strip()
                if text:
                    provenance[key] = text
        return patch_added, provenance

    def has_before_picture(self) -> bool:
        """True when the before companion exists (even if it has zero triples)."""
        name = self.before_table()
        if not name:
            return False
        try:
            exists = getattr(self.store, "table_exists", None)
            if callable(exists):
                return bool(exists(name))
            self.store.query_triples(name)
            return True
        except Exception:  # noqa: BLE001
            logger.warning("Could not probe before-picture table %s", name)
            return False


class _StoreSandbox(_CompanionMixin):
    """Backend-neutral copy-on-write sandbox over an independently named SPO graph.

    The source graph is read only; all mutations target ``table``. Delta
    receives a raw store so its normal inferred-companion write routing cannot
    redirect sandbox mutations into the live domain.
    """

    MAX_TRIPLES = 250_000

    def __init__(self, live_store: Any, graph_name: str, sim_id: str) -> None:
        self._live = live_store
        self._graph_name = graph_name
        self._sim_id = sim_id
        self.table = self._sandbox_name(graph_name, sim_id)
        self.store = self._sandbox_store(live_store)

    @staticmethod
    def _token(value: str) -> str:
        import re

        token = re.sub(r"[^a-zA-Z0-9_]", "_", value or "")
        return token.strip("_") or "simulation"

    def _sandbox_name(self, graph_name: str, sim_id: str) -> str:
        return f"{self._token(graph_name)}__sim_{self._token(sim_id)}"

    def _sandbox_store(self, live_store: Any) -> Any:
        return live_store

    def reset(self) -> None:
        self.drop()
        self.store.create_table(self.table)
        for name in (
            overlay_relation(self.table),
            before_relation(self.table),
            origin_relation(self.table),
        ):
            if name:
                self.store.create_table(name)

    def drop(self) -> None:
        self._drop_explorer_views()
        for name in (
            origin_relation(self.table),
            before_relation(self.table),
            overlay_relation(self.table),
            self.table,
        ):
            if not name:
                continue
            try:
                self.store.drop_table(name)
            except Exception:  # noqa: BLE001
                pass

    def _drop_explorer_views(self) -> None:
        return

    def ensure_explorer_views(self, live_union: str) -> None:
        return

    def seed(self, entities: List[str]) -> int:
        unique = list(dict.fromkeys(entity for entity in entities if entity))
        if not unique:
            return 0
        triples = self._live.get_triples_for_subjects(self._graph_name, unique)
        copied = self.store.insert_triples(self.table, triples) if triples else 0
        self.sync_overlay_keys()
        if self.store.count_triples(self.table) > self.MAX_TRIPLES:
            self.drop()
            raise ValidationError(
                f"Simulation slice has more than {self.MAX_TRIPLES} triples — narrow the scope"
            )
        return copied

    def seed_neighbourhood(
        self, uris: List[str], hops: int = 1, inbound: bool = True
    ) -> int:
        unique = list(dict.fromkeys(uri for uri in uris if uri))
        if not unique:
            return 0
        copied = self.seed(unique)
        seen = set(unique)
        frontier = unique
        for _ in range(max(hops, 0)):
            next_uris = [
                triple.get("object", "")
                for triple in self.store.query_triples(self.table)
                if triple.get("subject") in frontier
                and triple.get("predicate") != RDF_TYPE
                and is_uri(triple.get("object", ""))
                and triple.get("object") not in seen
            ]
            frontier = list(dict.fromkeys(next_uris))
            if not frontier:
                break
            seen.update(frontier)
            copied += self.seed(frontier)
        return copied

    def seed_referrers(self, uris: List[str]) -> int:
        unique = list(dict.fromkeys(uri for uri in uris if uri))
        if not unique:
            return 0
        expand = getattr(self._live, "expand_and_fetch_subgraph", None)
        if not callable(expand):
            return 0
        try:
            sub = expand(self._graph_name, unique, 1, 200, 10_000)
        except Exception:  # noqa: BLE001
            return 0
        wanted = set(unique)
        extra = [
            (triple or {}).get("subject") or ""
            for triple in sub.get("results") or []
            if (triple or {}).get("predicate") != RDF_TYPE
            and (triple or {}).get("object") in wanted
            and (triple or {}).get("subject") not in wanted
        ]
        more = [uri for uri in dict.fromkeys(extra) if uri]
        return self.seed(more) if more else 0

    def seed_focus_for_if_then(self, entity_uri: str, hops: int = 2) -> int:
        return self.seed_neighbourhood([entity_uri], hops=hops)

    def uri_objects_of(self, subject: str) -> List[str]:
        return [
            triple["object"]
            for triple in self.store.query_triples(self.table)
            if triple.get("subject") == subject
            and triple.get("predicate") != RDF_TYPE
            and is_uri(triple.get("object", ""))
        ]

    def uri_objects_of_many(self, subjects: List[str]) -> List[str]:
        wanted = set(subjects)
        return list(
            dict.fromkeys(
                triple["object"]
                for triple in self.store.query_triples(self.table)
                if triple.get("subject") in wanted
                and triple.get("predicate") != RDF_TYPE
                and is_uri(triple.get("object", ""))
            )
        )

    def triples(self) -> List[Dict[str, str]]:
        return self.store.query_triples(self.table)

    def apply(self, patches: List[Patch]) -> Set[TripleKey]:
        asserted: Set[TripleKey] = set()
        for patch in patches:
            if patch.op == "set":
                current = [
                    triple for triple in self.triples()
                    if triple.get("subject") == patch.subject
                    and triple.get("predicate") == patch.predicate
                ]
                if current:
                    self.store.delete_triples(self.table, current)
                self.store.insert_triples(self.table, [patch.triple()])
                asserted = {
                    key for key in asserted
                    if (key[0], key[1]) != (patch.subject, patch.predicate)
                }
                asserted.add(Diff.key(patch.triple()))
            elif patch.op == "add":
                self.store.insert_triples(self.table, [patch.triple()])
                asserted.add(Diff.key(patch.triple()))
            else:
                self.store.delete_triples(self.table, [patch.triple()])
                asserted.discard(Diff.key(patch.triple()))
        self.sync_overlay_keys()
        return asserted

    def sync_overlay_keys(self) -> None:
        """Remember every current sandbox ``(subject, predicate)`` (append-only)."""
        overlay = overlay_relation(self.table)
        if not overlay:
            return
        self.store.create_table(overlay)
        have: Set[tuple] = set()
        try:
            have = {
                (row.get("subject", ""), row.get("predicate", ""))
                for row in (self.store.query_triples(overlay) or [])
                if row.get("subject") and row.get("predicate")
            }
        except Exception:  # noqa: BLE001
            have = set()
        missing = [
            {"subject": subject, "predicate": predicate, "object": ""}
            for subject, predicate in {
                (row.get("subject", ""), row.get("predicate", ""))
                for row in self.triples()
                if row.get("subject") and row.get("predicate")
            }
            if (subject, predicate) not in have
        ]
        if missing:
            self.store.insert_triples(overlay, missing)


class _DeltaSandbox(_StoreSandbox):
    """UC Delta sandbox table and predicate-overlay Explorer views."""

    def _sandbox_name(self, graph_name: str, sim_id: str) -> str:
        source = self._live._sql_relation(graph_name)
        if source.count(".") != 2:
            raise ValidationError("Delta simulations require a Unity Catalog graph table")
        return f"{source}__sim_{self._token(sim_id)}"

    def _sandbox_store(self, live_store: Any) -> Any:
        return GraphDBFactory.get_simulation("delta").simulation_store(live_store)

    def _view_name(self) -> str:
        return self.table.replace("__sim_", "__smu_")

    def _overlay_name(self) -> str:
        return overlay_relation(self.table)

    def _drop_explorer_views(self) -> None:
        self.store._client.execute_statement(f"DROP VIEW IF EXISTS {self._view_name()}")

    def ensure_explorer_views(self, live_union: str) -> None:
        self.sync_overlay_keys()
        overlay = self._overlay_name()
        if not overlay:
            raise ValidationError("Simulation overlay-key table name is missing")
        view = self._view_name()
        self.store._client.execute_statement(
            f"CREATE OR REPLACE VIEW {view} AS "
            f"SELECT l.subject, l.predicate, l.object FROM {live_union} l "
            f"WHERE NOT EXISTS (SELECT 1 FROM {overlay} k "
            f"WHERE k.subject = l.subject AND k.predicate = l.predicate) "
            f"UNION ALL SELECT subject, predicate, object FROM {self.table}"
        )


class Sandbox:
    """Create the isolation implementation for the Lakehouse build store.

    Simulations always run on the Lakehouse build, never on a Lakebase or
    Neo4j serve store.
    """

    def __new__(cls, live_store: Any, graph_name: str, sim_id: str) -> Any:
        if GraphDBFactory.classify_store(live_store) == "delta":
            return _DeltaSandbox(live_store, graph_name, sim_id)
        raise ValidationError(
            "Simulations run on the Lakehouse build store; "
            f"{type(live_store).__name__} is a serve or unsupported store"
        )
