"""CohortService -- domain class owning every Cohort Discovery operation.

Extracted from :class:`DigitalTwin` so the digital-twin module stays
focused on query/build/quality and the cohort feature can grow on its
own.  Constructed with a ``DomainSession`` for the instance methods
that need the loaded ontology / saved rules; the few stateless utilities
(``cohort_probe_uc_write``) are kept as ``@staticmethod``.

The public surface intentionally matches the names previously exposed
on :class:`DigitalTwin` (``list_rules``/``save_rule``/``delete_rule``/
``dry_run``/``materialize``/``class_stats``/``edge_count``/
``node_count``/``path_trace``/``sample_values``/``explain``/
``suggest_uc_target``/``probe_uc_write``) without the redundant
``cohort_`` prefix; ``DigitalTwin`` keeps thin delegating wrappers for
backward compatibility.
"""

from __future__ import annotations

import os
import re
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional

from back.core.databricks.uc.identifiers import quote_uc_identifier
from back.core.errors import NotFoundError, ValidationError
from back.core.helpers import extract_local_name
from back.core.logging import get_logger

logger = get_logger(__name__)

#: Live cohort previews load the whole graph into the app and build it in
#: NetworkX (``CohortBuilder`` pulls every triple via ``store.query_triples``).
#: Above this many triples that is too expensive to run interactively on every
#: edit — it pins the app's request workers and can 502 the whole app — so the
#: preview counters short-circuit and the UI points the user to Materialise.
#: Interim guard pending the SQL-pushdown / async rewrite in
#: databricks-labs/ontobricks#248.
PREVIEW_MAX_TRIPLES = 100_000

#: Override the live-preview cap (default :data:`PREVIEW_MAX_TRIPLES`).
_ENV_PREVIEW_MAX_TRIPLES = "ONTOBRICKS_COHORT_PREVIEW_MAX_TRIPLES"
#: Max live-preview computations running at once in this process (default 2).
_ENV_PREVIEW_CONCURRENCY = "ONTOBRICKS_COHORT_PREVIEW_CONCURRENCY"
_DEFAULT_PREVIEW_CONCURRENCY = 2
#: How long a preview request waits for a free slot before answering ``busy``.
_PREVIEW_SLOT_WAIT_S = 5.0


def _env_positive_int(name: str, default: int) -> int:
    """Return the positive int in env var *name*, else *default*."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Ignoring non-integer %s=%r", name, raw)
        return default
    if value <= 0:
        logger.warning("Ignoring non-positive %s=%r", name, raw)
        return default
    return value


def preview_max_triples() -> int:
    """Return the live-preview triple cap (env-configurable)."""
    return _env_positive_int(_ENV_PREVIEW_MAX_TRIPLES, PREVIEW_MAX_TRIPLES)


#: The designer fires ~3 counters per edit; reuse the triple count for a few
#: seconds so the size check costs one warehouse ``COUNT`` per burst, not three
#: per keystroke.  Only a guard -- slight staleness is harmless.
_PREVIEW_COUNT_TTL_S = 30.0
_preview_count_cache: Dict[str, Any] = {}
_preview_count_lock = threading.Lock()

#: Shared, single-flight triple cache for the live previews.  Each preview
#: request used to build its own ``CohortBuilder`` and load a private copy of
#: the whole graph, so a burst of edits kept many copies alive at once and
#: OOM-killed the app (databricks-labs/ontobricks#323).  Now concurrent
#: requests for the same graph wait on one load and share the (read-only)
#: result for a short TTL.  At most ``_PREVIEW_TRIPLES_MAX_ENTRIES`` graphs
#: are retained.
_PREVIEW_TRIPLES_TTL_S = 30.0
_PREVIEW_TRIPLES_MAX_ENTRIES = 2
#: ``graph_name -> (loaded_at, triples | None, triple_count)``; ``triples`` is
#: ``None`` when the graph turned out to exceed the cap (negative entry).
_preview_triples_cache: Dict[str, Any] = {}
_preview_triples_locks: Dict[str, threading.Lock] = {}
_preview_triples_guard = threading.Lock()

_preview_slots: Optional[threading.BoundedSemaphore] = None
_preview_slots_guard = threading.Lock()


class _PreviewTooLarge(Exception):
    """Raised when a graph exceeds the live-preview cap once loaded."""

    def __init__(self, triple_count: int) -> None:
        super().__init__(f"graph has {triple_count} triples")
        self.triple_count = triple_count


def _reset_preview_count_cache() -> None:
    """Drop cached triple counts and shared triples (used by tests)."""
    global _preview_slots
    with _preview_count_lock:
        _preview_count_cache.clear()
    with _preview_triples_guard:
        _preview_triples_cache.clear()
        _preview_triples_locks.clear()
    with _preview_slots_guard:
        _preview_slots = None


def invalidate_preview_cache(graph_name: str) -> None:
    """Forget cached count/triples for *graph_name* (call after graph writes)."""
    with _preview_count_lock:
        _preview_count_cache.pop(graph_name, None)
    with _preview_triples_guard:
        _preview_triples_cache.pop(graph_name, None)


def _fresh_triples_entry(graph_name: str, now: float) -> Optional[tuple]:
    """Return the cached entry for *graph_name* when still within the TTL."""
    hit = _preview_triples_cache.get(graph_name)
    if hit is not None and now - hit[0] < _PREVIEW_TRIPLES_TTL_S:
        return hit
    return None


def _entry_to_triples(entry: tuple) -> List[Dict[str, str]]:
    """Unpack a cache entry, raising :class:`_PreviewTooLarge` for negatives."""
    _, triples, count = entry
    if triples is None:
        raise _PreviewTooLarge(count)
    return triples


def _shared_triples(store: Any, graph_name: str, cap: int) -> List[Dict[str, str]]:
    """Load the graph's triples once per burst and share the result.

    Single-flight: a per-graph lock makes concurrent callers wait for one
    ``store.query_triples`` instead of each loading a private copy.  The
    returned list is shared and must be treated as read-only.  If the loaded
    graph exceeds *cap* (size check unavailable, or the graph grew since the
    ``COUNT``), the triples are dropped and :class:`_PreviewTooLarge` raised.
    """
    now = time.monotonic()
    with _preview_triples_guard:
        entry = _fresh_triples_entry(graph_name, now)
        lock = _preview_triples_locks.setdefault(graph_name, threading.Lock())
    if entry is not None:
        return _entry_to_triples(entry)

    with lock:
        now = time.monotonic()
        with _preview_triples_guard:
            entry = _fresh_triples_entry(graph_name, now)
        if entry is not None:
            return _entry_to_triples(entry)

        triples = store.query_triples(graph_name)
        count = len(triples)
        keep = triples if count <= cap else None
        with _preview_triples_guard:
            _preview_triples_cache[graph_name] = (time.monotonic(), keep, count)
            # Bound retained memory: keep only the newest few graphs.
            while len(_preview_triples_cache) > _PREVIEW_TRIPLES_MAX_ENTRIES:
                oldest = min(
                    _preview_triples_cache, key=lambda k: _preview_triples_cache[k][0]
                )
                del _preview_triples_cache[oldest]
                _preview_triples_locks.pop(oldest, None)
        if keep is None:
            raise _PreviewTooLarge(count)
        return keep


class _SharedTripleStore:
    """Store proxy whose ``query_triples`` goes through the shared cache.

    Handed to :class:`CohortBuilder` for live previews so it reuses one
    in-memory copy of the graph instead of loading a private one; every
    other attribute is forwarded to the wrapped store.
    """

    def __init__(self, store: Any, cap: int) -> None:
        self._store = store
        self._cap = cap

    def query_triples(self, graph_name: str) -> List[Dict[str, str]]:
        return _shared_triples(self._store, graph_name, self._cap)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._store, name)


def _get_preview_slots() -> threading.BoundedSemaphore:
    """Return the process-wide preview concurrency gate (lazy, env-sized)."""
    global _preview_slots
    with _preview_slots_guard:
        if _preview_slots is None:
            _preview_slots = threading.BoundedSemaphore(
                _env_positive_int(
                    _ENV_PREVIEW_CONCURRENCY, _DEFAULT_PREVIEW_CONCURRENCY
                )
            )
        return _preview_slots


@contextmanager
def _preview_slot() -> Iterator[bool]:
    """Acquire a preview slot; yields ``False`` if none freed up in time."""
    slots = _get_preview_slots()
    acquired = slots.acquire(timeout=_PREVIEW_SLOT_WAIT_S)
    try:
        yield acquired
    finally:
        if acquired:
            slots.release()


def _cached_triple_count(store: Any, graph_name: str) -> int:
    """Return ``store.count_triples(graph_name)``, cached for a short TTL."""
    now = time.monotonic()
    with _preview_count_lock:
        hit = _preview_count_cache.get(graph_name)
        if hit is not None and now - hit[0] < _PREVIEW_COUNT_TTL_S:
            return hit[1]
    n = store.count_triples(graph_name)
    if isinstance(n, int):
        with _preview_count_lock:
            _preview_count_cache[graph_name] = (now, n)
    return n


class CohortService:
    """Cohort Discovery operations scoped to a single domain session."""

    def __init__(self, domain: Any) -> None:
        """Bind the service to a *domain* (typically a ``DomainSession``)."""
        self._domain = domain

    # ------------------------------------------------------------------
    # Saved rule CRUD (session-backed)
    # ------------------------------------------------------------------

    def list_rules(self) -> List[Dict[str, Any]]:
        """Return all saved cohort rules for the active domain."""
        rules = getattr(self._domain, "cohort_rules", []) or []
        return list(rules)

    def save_rule(self, rule_dict: Dict[str, Any]) -> Dict[str, Any]:
        """Validate and upsert *rule_dict* into ``domain.cohort_rules``."""
        from back.core.graph_analysis import CohortRule

        rule = CohortRule.from_dict(rule_dict)
        errors = rule.validate()
        if errors:
            raise ValidationError(
                "Cohort rule validation failed", detail="; ".join(errors)
            )
        existing = list(getattr(self._domain, "cohort_rules", []) or [])
        replaced = False
        for i, r in enumerate(existing):
            if r.get("id") == rule.id:
                existing[i] = rule.to_dict()
                replaced = True
                break
        if not replaced:
            existing.append(rule.to_dict())
        self._domain.cohort_rules = existing
        try:
            self._domain.save()
        except AttributeError:
            pass
        return rule.to_dict()

    def delete_rule(self, rule_id: str) -> bool:
        """Remove a cohort rule by id; returns ``True`` when something was deleted."""
        existing = list(getattr(self._domain, "cohort_rules", []) or [])
        new = [r for r in existing if r.get("id") != rule_id]
        if len(new) == len(existing):
            return False
        self._domain.cohort_rules = new
        try:
            self._domain.save()
        except AttributeError:
            pass
        return True

    # ------------------------------------------------------------------
    # Engine / preview helpers
    # ------------------------------------------------------------------

    def _builder(
        self, store: Any, graph_name: str, *, shared_triples: bool = False
    ) -> Any:
        """Build a :class:`CohortBuilder` for *store* / *graph_name*.

        ``shared_triples=True`` (live previews) loads the graph through the
        process-wide single-flight cache instead of a private copy.
        """
        from back.core.graph_analysis.cohort.CohortBuilder import CohortBuilder
        from shared.config.constants import DEFAULT_BASE_URI

        ontology = getattr(self._domain, "ontology", {}) or {}
        base_uri = ontology.get("base_uri") or DEFAULT_BASE_URI
        if shared_triples:
            store = _SharedTripleStore(store, preview_max_triples())
        return CohortBuilder(store, graph_name, base_uri=base_uri)

    @staticmethod
    def _result_to_dict(result: Any) -> Dict[str, Any]:
        return {
            "rule_id": result.rule_id,
            "cohorts": [
                {
                    "id": c.id,
                    "idx": c.idx,
                    "size": c.size,
                    "members": c.members,
                }
                for c in result.cohorts
            ],
            "stats": {
                "rule_id": result.stats.rule_id,
                "class_member_count": result.stats.class_member_count,
                "survivor_count": result.stats.survivor_count,
                "edge_count": result.stats.edge_count,
                "cohort_count": result.stats.cohort_count,
                "grouped_member_count": result.stats.grouped_member_count,
                "elapsed_ms": result.stats.elapsed_ms,
            },
        }

    @staticmethod
    def _enrich_members(
        payload: Dict[str, Any], store: Any, graph_name: str
    ) -> None:
        """Replace the URI strings in ``cohorts[*].members`` with
        ``{uri, id, label}`` records.

        ``id`` is the local segment after the last ``/`` or ``#`` --
        what humans typically read as the entity's identifier within
        the domain. ``label`` is best-effort; missing labels degrade
        to an empty string and are rendered as the id by the UI.
        Failures in the metadata fetch fall back to the un-enriched
        URI list -- the preview should not crash on store errors.
        """
        cohorts = payload.get("cohorts") or []
        uris = sorted({
            m for c in cohorts
            for m in (c.get("members") or [])
            if isinstance(m, str)
        })
        if not uris:
            return
        label_by_uri: Dict[str, str] = {}
        try:
            meta = store.get_entity_metadata(graph_name, uris) or []
            for row in meta:
                uri = row.get("uri", "") if isinstance(row, dict) else ""
                if uri:
                    label_by_uri[uri] = row.get("label", "") or ""
        except Exception as exc:
            logger.debug("Cohort member metadata fetch failed: %s", exc)
            return

        for cohort in cohorts:
            members = cohort.get("members") or []
            cohort["members"] = [
                {
                    "uri": m,
                    "id": extract_local_name(m),
                    "label": label_by_uri.get(m, ""),
                }
                for m in members
                if isinstance(m, str)
            ]

    def dry_run(
        self,
        rule_dict: Dict[str, Any],
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        """Run the cohort engine on *rule_dict* without writing anything.

        The returned ``cohorts[*].members`` list is enriched with each
        member's ``{uri, id, label}`` so the preview can show all three
        without an extra round-trip -- labels come from ``rdfs:label``
        via ``store.get_entity_metadata``.
        """
        from back.core.graph_analysis import CohortRule

        rule = CohortRule.from_dict(rule_dict)
        builder = self._builder(store, graph_name)
        result = builder.build(rule)
        payload = self._result_to_dict(result)
        self._enrich_members(payload, store, graph_name)
        return payload

    def materialize(
        self,
        rule_id: str,
        store: Any,
        graph_name: str,
        client: Any = None,
        domain_version: str = "",
        member_label_resolver: Optional[Any] = None,
        output_graph: Optional[bool] = None,
        output_uc: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Re-run the engine for a saved rule and write outputs as configured.

        ``client`` is required when the rule's ``output.uc_table`` is set.
        ``member_label_resolver`` is an optional callable
        ``(uris) -> Dict[uri, label]`` used to enrich the UC rows.

        ``output_graph`` / ``output_uc`` are optional overrides — when
        ``None`` the rule's saved ``output`` config is honoured; when
        ``False`` that target is skipped for this run only (without
        mutating the saved rule). Callers (e.g. scheduled jobs) use
        these to opt out of one output without editing the rule.
        """
        from back.core.graph_analysis import CohortRule

        rules = list(getattr(self._domain, "cohort_rules", []) or [])
        match = next((r for r in rules if r.get("id") == rule_id), None)
        if not match:
            raise NotFoundError(f"Cohort rule '{rule_id}' was not found")

        rule = CohortRule.from_dict(match)
        builder = self._builder(store, graph_name)
        result = builder.build(rule)

        out: Dict[str, Any] = {
            "rule_id": rule.id,
            "cohort_count": len(result.cohorts),
            "grouped_member_count": result.stats.grouped_member_count,
            "elapsed_ms": result.stats.elapsed_ms,
            "materialized_triples": 0,
            "uc_rows_written": 0,
            "uc_table": None,
        }

        write_graph = rule.output.graph if output_graph is None else bool(output_graph)
        write_uc = True if output_uc is None else bool(output_uc)

        if write_graph:
            try:
                triple_count = builder.materialize_to_graph(rule, result)
                out["materialized_triples"] = max(int(triple_count or 0), 0)
                invalidate_preview_cache(graph_name)  # graph changed
            except Exception as exc:
                logger.exception(
                    "Cohort materialise to graph failed for %s: %s", rule.id, exc
                )
                out["materialize_graph_error"] = str(exc)

        target = rule.output.uc_table
        if write_uc and target and target.table_name:
            if client is None:
                out["materialize_uc_error"] = (
                    "Databricks SQL client is not configured"
                )
            else:
                domain_name = (
                    (self._domain.info or {}).get("name", "")
                    if hasattr(self._domain, "info")
                    else ""
                )
                labels: Dict[str, str] = {}
                if member_label_resolver is not None:
                    try:
                        all_members = sorted(
                            {m for c in result.cohorts for m in c.members}
                        )
                        labels = member_label_resolver(all_members) or {}
                    except Exception as exc:
                        logger.warning(
                            "Cohort label resolver failed: %s", exc
                        )
                try:
                    uc_count = builder.materialize_to_uc(
                        rule,
                        result,
                        client,
                        target,
                        domain_name=domain_name,
                        domain_version=str(domain_version or ""),
                        member_labels=labels,
                    )
                    out["uc_rows_written"] = max(int(uc_count or 0), 0)
                    out["uc_table"] = target.to_dict()
                except Exception as exc:
                    logger.exception(
                        "Cohort materialise to UC failed for %s: %s",
                        rule.id,
                        exc,
                    )
                    out["materialize_uc_error"] = str(exc)
                    out["uc_table"] = target.to_dict()

        return out

    # ------------------------------------------------------------------
    # Live preview helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _too_large_payload(
        triple_count: Optional[int], *, size_unknown: bool = False
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "too_large": True,
            "triple_count": triple_count,
            "preview_cap": preview_max_triples(),
        }
        if size_unknown:
            payload["size_unknown"] = True
        return payload

    @classmethod
    def _preview_blocked(cls, store: Any, graph_name: str) -> Optional[Dict[str, Any]]:
        """Return a ``too_large`` payload when the live preview must not run,
        else ``None``.

        Uses the backend's cheap ``count_triples`` COUNT pushdown so we decide
        *without* loading the whole graph.  The guard **fails closed**: if the
        count errors out we cannot prove the graph is small, so the preview is
        blocked (``size_unknown``) instead of falling back to an unbounded
        full-graph load (databricks-labs/ontobricks#323).  A backend without a
        cheap count (``NotImplementedError``) is allowed through; the shared
        loader then enforces the cap on the loaded triples.
        See also databricks-labs/ontobricks#248.
        """
        try:
            n = _cached_triple_count(store, graph_name)
        except NotImplementedError:
            logger.debug("Cohort preview size check unsupported by this backend")
            return None
        except Exception as exc:  # noqa: BLE001 — cannot prove the graph is small
            logger.warning(
                "Cohort preview size check failed (%s); blocking the live "
                "preview rather than loading the full graph",
                exc,
            )
            return cls._too_large_payload(None, size_unknown=True)
        if isinstance(n, int) and n > preview_max_triples():
            return cls._too_large_payload(n)
        return None

    def _run_preview(
        self,
        store: Any,
        graph_name: str,
        compute: Callable[[Any], Dict[str, Any]],
        *,
        base: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Run a live-preview *compute(builder)* under every safety guard.

        1. size guard (``COUNT`` pushdown, fails closed);
        2. process-wide concurrency gate (``busy`` when saturated);
        3. a builder backed by the shared single-flight triple cache, whose
           post-load cap check turns an oversized graph into ``too_large``.

        *base* is merged into every guard payload (e.g. ``{"values": []}``)
        so callers keep their response shape when the preview is skipped.
        """
        base = base or {}
        blocked = self._preview_blocked(store, graph_name)
        if blocked is not None:
            return {**base, **blocked}
        with _preview_slot() as acquired:
            if not acquired:
                return {**base, "busy": True}
            builder = self._builder(store, graph_name, shared_triples=True)
            try:
                return compute(builder)
            except _PreviewTooLarge as exc:
                return {**base, **self._too_large_payload(exc.triple_count)}

    @staticmethod
    def _links_of(rule_dict: Dict[str, Any]) -> List[Any]:
        from back.core.graph_analysis import CohortLink

        return [CohortLink.from_dict(lk) for lk in rule_dict.get("links", []) or []]

    @staticmethod
    def _compat_of(rule_dict: Dict[str, Any]) -> List[Any]:
        from back.core.graph_analysis import CohortCompat

        return [
            CohortCompat.from_dict(cc)
            for cc in rule_dict.get("compatibility", []) or []
        ]

    def class_stats(
        self,
        class_uri: str,
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        """Return ``{instance_count}`` for *class_uri* in the Original Graph."""
        return self._run_preview(
            store,
            graph_name,
            lambda b: {"instance_count": b.count_class_members(class_uri)},
        )

    def edge_count(
        self,
        rule_dict: Dict[str, Any],
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        class_uri = rule_dict.get("class_uri", "")
        links = self._links_of(rule_dict)
        combine = rule_dict.get("links_combine", "any") or "any"
        return self._run_preview(
            store,
            graph_name,
            lambda b: {"edge_count": b.count_link_edges(class_uri, links, combine)},
        )

    def node_count(
        self,
        rule_dict: Dict[str, Any],
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        class_uri = rule_dict.get("class_uri", "")
        compatibility = self._compat_of(rule_dict)

        def compute(b: Any) -> Dict[str, Any]:
            matching, total = b.count_matching_nodes(class_uri, compatibility)
            return {"matching_count": matching, "total_count": total}

        return self._run_preview(store, graph_name, compute)

    def counters(
        self,
        rule_dict: Dict[str, Any],
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        """Return all three live counters from a single graph load.

        Replaces the ``class-stats`` + ``node-count`` + ``edge-count`` trio the
        designer used to fire on every rule edit: one request, one shared
        triple load, one concurrency slot.  Returns
        ``{instance_count, matching_count, total_count, edge_count}`` or a
        ``too_large`` / ``busy`` guard payload.
        """
        class_uri = rule_dict.get("class_uri", "")
        compatibility = self._compat_of(rule_dict)
        links = self._links_of(rule_dict)
        combine = rule_dict.get("links_combine", "any") or "any"

        def compute(b: Any) -> Dict[str, Any]:
            instance_count = b.count_class_members(class_uri)
            matching, total = b.count_matching_nodes(class_uri, compatibility)
            return {
                "instance_count": instance_count,
                "matching_count": matching,
                "total_count": total,
                "edge_count": b.count_link_edges(class_uri, links, combine),
            }

        return self._run_preview(store, graph_name, compute)

    def path_trace(
        self,
        rule_dict: Dict[str, Any],
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        """Per-hop frontier diagnostic for the rule's ``links``.

        Honours the rule's ``compatibility`` so the starting frontier
        matches what *Preview* sees.  Returns the structure
        emitted by :meth:`CohortBuilder.trace_paths`.
        """
        class_uri = rule_dict.get("class_uri", "")
        links = self._links_of(rule_dict)
        compatibility = self._compat_of(rule_dict)
        return self._run_preview(
            store,
            graph_name,
            lambda b: b.trace_paths(class_uri, links, compatibility),
        )

    def sample_values(
        self,
        class_uri: str,
        property_uri: str,
        store: Any,
        graph_name: str,
        limit: int = 20,
    ) -> Dict[str, Any]:
        return self._run_preview(
            store,
            graph_name,
            lambda b: {
                "values": b.sample_property_values(
                    class_uri, property_uri, limit=limit
                )
            },
            base={"values": []},
        )

    def explain(
        self,
        rule_dict: Dict[str, Any],
        target: str,
        store: Any,
        graph_name: str,
    ) -> Dict[str, Any]:
        from back.core.graph_analysis import CohortRule

        rule = CohortRule.from_dict(rule_dict)
        return self._run_preview(
            store,
            graph_name,
            lambda b: b.explain_membership(rule, target),
        )

    # ------------------------------------------------------------------
    # UC target helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _snake_case(name: str) -> str:
        """Convert a camelCase / PascalCase rule name to snake_case.

        Used for UC table names so the proposed ``cohorts_<name>`` reads
        naturally (``ExemptStaffingPool`` → ``exempt_staffing_pool``).
        Non-alphanumeric characters collapse into a single underscore;
        leading/trailing underscores are trimmed. An empty input returns
        an empty string -- callers fall back to a domain-level slug.
        """
        if not name:
            return ""
        # Split a lowercase/digit run from the next uppercase run so
        # "ExemptStaffingPool" → "Exempt_Staffing_Pool" before lowering.
        spaced = re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", str(name))
        # Also handle trailing-acronym shape like "URLPath" → "URL_Path".
        spaced = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", spaced)
        return re.sub(r"[^a-z0-9]+", "_", spaced.lower()).strip("_")

    def suggest_uc_target(
        self, settings: Any = None, rule_name: str = ""
    ) -> Dict[str, Any]:
        """Return a suggested UC Delta target for the active domain.

        Priority for catalog/schema:
          1. ``domain.settings.databricks.{catalog,schema}``
          2. First source-table catalog/schema in ``domain.metadata.tables``
          3. Registry catalog/schema
          4. Literal ``cohorts`` for schema as a last resort.

        ``table_name`` is derived from *rule_name* when the caller knows
        which rule the target is for (the modal in the Cohorts run page
        always does, since the user picks a rule before configuring
        outputs). Form-enforced rule names are camelCase, so we
        snake-case them for the UC convention --
        ``ExemptStaffingPool`` → ``cohorts_exempt_staffing_pool``. When
        no rule name is supplied (legacy / introspection), we fall back
        to ``cohorts_<domain_slug>`` so the endpoint stays usable
        without a selected rule.
        """
        domain = self._domain
        info = getattr(domain, "info", {}) or {}
        domain_name = info.get("name", "") or ""
        rule_slug = self._snake_case(rule_name)
        if rule_slug:
            slug = rule_slug
        else:
            slug = (
                re.sub(r"[^a-z0-9]+", "_", domain_name.lower()).strip("_")
                or "domain"
            )
        table_name = f"cohorts_{slug}"

        catalog = ""
        schema = ""
        provenance: Dict[str, str] = {}

        domain_settings = getattr(domain, "settings", {}) or {}
        if isinstance(domain_settings, dict):
            db_cfg = domain_settings.get("databricks", {}) or {}
            if db_cfg.get("catalog"):
                catalog = db_cfg["catalog"]
                provenance["catalog"] = "domain.settings.databricks.catalog"
            if db_cfg.get("schema"):
                schema = db_cfg["schema"]
                provenance["schema"] = "domain.settings.databricks.schema"

        if not catalog or not schema:
            metadata = getattr(domain, "catalog_metadata", {}) or {}
            tables = metadata.get("tables") if isinstance(metadata, dict) else None
            if isinstance(tables, list) and tables:
                first = tables[0] if isinstance(tables[0], dict) else None
                if first:
                    if not catalog and first.get("catalog"):
                        catalog = first["catalog"]
                        provenance["catalog"] = "first source table"
                    if not schema and first.get("schema"):
                        schema = first["schema"]
                        provenance["schema"] = "first source table"

        if not catalog or not schema:
            try:
                from back.objects.registry.RegistryCfg import RegistryCfg

                cfg = RegistryCfg.from_domain(domain, settings)
                if not catalog and getattr(cfg, "catalog", ""):
                    catalog = cfg.catalog
                    provenance["catalog"] = "registry"
                if not schema and getattr(cfg, "schema", ""):
                    schema = cfg.schema
                    provenance["schema"] = "registry"
            except Exception as exc:
                logger.debug("RegistryCfg.from_domain failed: %s", exc)

        if not schema:
            schema = "cohorts"
            provenance["schema"] = "fallback"

        return {
            "catalog": catalog,
            "schema": schema,
            "table_name": table_name,
            "provenance": provenance,
        }

    @staticmethod
    def probe_uc_write(
        target_dict: Dict[str, Any], client: Any
    ) -> Dict[str, Any]:
        """Run a 3-step read-only permission probe for a UC Delta target.

        Returns ``{ok, checks: [{name, status, message}]}``.  Never writes
        any data.  Backed by the SQL Warehouse via ``client.execute_query``.
        Raises :class:`ValidationError` on unsafe UC identifiers.
        """
        if client is None:
            return {
                "ok": False,
                "checks": [
                    {
                        "name": "client",
                        "status": "error",
                        "message": "Databricks SQL client is not configured.",
                    }
                ],
            }

        catalog = (target_dict.get("catalog") or "").strip()
        schema = (target_dict.get("schema") or "").strip()
        table_name = (target_dict.get("table_name") or "").strip()
        if not catalog or not schema or not table_name:
            return {
                "ok": False,
                "checks": [
                    {
                        "name": "input",
                        "status": "error",
                        "message": "catalog, schema and table_name are required.",
                    }
                ],
            }
        catalog_q = quote_uc_identifier(catalog, role="catalog")
        schema_fqn = f"{catalog_q}.{quote_uc_identifier(schema, role='schema')}"
        table_fqn = f"{schema_fqn}.{quote_uc_identifier(table_name, role='table')}"

        checks: List[Dict[str, str]] = []

        try:
            client.execute_query(f"DESCRIBE CATALOG {catalog_q}")
            checks.append(
                {"name": "catalog", "status": "ok", "message": "Catalog exists"}
            )
        except Exception as exc:
            checks.append(
                {"name": "catalog", "status": "error", "message": str(exc)}
            )
            return {"ok": False, "checks": checks}

        try:
            client.execute_query(f"DESCRIBE SCHEMA {schema_fqn}")
            checks.append(
                {"name": "schema", "status": "ok", "message": "Schema exists"}
            )
        except Exception as exc:
            checks.append(
                {"name": "schema", "status": "error", "message": str(exc)}
            )
            return {"ok": False, "checks": checks}

        try:
            describe = client.execute_query(f"DESCRIBE TABLE {table_fqn}")
            cols = {(row.get("col_name") or "").strip() for row in (describe or [])}
            required = {"rule_id", "cohort_uri", "member_uri", "cohort_size"}
            missing = sorted(required - cols)
            if missing:
                checks.append(
                    {
                        "name": "table",
                        "status": "warning",
                        "message": (
                            "Table exists but is missing expected columns: "
                            + ", ".join(missing)
                        ),
                    }
                )
            else:
                checks.append(
                    {
                        "name": "table",
                        "status": "ok",
                        "message": "Existing table is compatible",
                    }
                )
        except Exception:
            try:
                client.execute_query(f"SHOW GRANTS ON SCHEMA {schema_fqn}")
                checks.append(
                    {
                        "name": "table",
                        "status": "ok",
                        "message": (
                            "Table will be created on first materialise "
                            "(schema-level grants are visible)"
                        ),
                    }
                )
            except Exception as exc:
                checks.append(
                    {
                        "name": "table",
                        "status": "warning",
                        "message": (
                            "Table does not exist and grant introspection failed: "
                            + str(exc)
                        ),
                    }
                )

        ok = all(c["status"] != "error" for c in checks)
        return {"ok": ok, "checks": checks}
