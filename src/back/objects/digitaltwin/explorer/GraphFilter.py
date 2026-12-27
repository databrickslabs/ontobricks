"""Explorer filter preview and subgraph expand.

Extracted from :class:`DigitalTwin`. ``DigitalTwin.filter_preview`` and
``filter_expand`` remain thin delegators for ``/dtwin/sync/filter``.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Any, Dict, List, Optional, Set

from back.core.errors import InfrastructureError, NotFoundError, ValidationError
from back.core.helpers import is_uri
from back.core.logging import get_logger
from back.core.query_limits import EXPLORER_PER_TYPE_CAP_DEFAULT, clamp_explorer_per_type_cap
from back.core.w3c.rdf_utils import uri_local_name
from back.objects.digitaltwin.constants import RDF_TYPE
from back.objects.digitaltwin.explorer.ClassTermMatcher import ClassTermMatcher
from back.objects.intelligence.overlay import load_overlay_preds

logger = get_logger(__name__)

# Must match ``#sgMaxEntities`` in ``_query_sigmagraph.html``.
EXPLORER_MAX_ENTITIES_MIN = 100
EXPLORER_MAX_ENTITIES_DEFAULT = 5000
EXPLORER_MAX_ENTITIES_UI_MAX = 20_000


_GROUP_KEYS = ("seed", "entity_type", "predicate", "direction")


def _cap_per_type(
    edges: List[Dict[str, str]], per_type_cap: int
) -> tuple[Set[str], List[Dict[str, Any]]]:
    groups: Dict[tuple, Set[str]] = {}
    for e in edges:
        groups.setdefault(tuple(e[k] for k in _GROUP_KEYS), set()).add(e["entity"])
    kept: Set[str] = set()
    counts = []
    for key, members in groups.items():
        kept.update(sorted(members)[:per_type_cap])
        counts.append({**dict(zip(_GROUP_KEYS, key, strict=True)), "count": len(members)})
    return kept, counts


def _expand_levels(
    store: Any,
    graph_name: str,
    entity_set: Set[str],
    depth: int,
    max_entities: int,
    per_type_cap: int,
) -> tuple[bool, Optional[List[Dict[str, Any]]]]:
    """Level-by-level expand for stores without a one-statement expand.

    Grows *entity_set* in place. The per-type cap needs ``expand_typed_neighbors``
    (Neo4j); without it the expand is uncapped and no type counts are returned.
    """
    typed_neighbors = getattr(store, "expand_typed_neighbors", None) if per_type_cap else None
    type_counts: List[Dict[str, Any]] = []
    capped = False
    current_level = set(entity_set)
    for d in range(depth):
        if not current_level or len(entity_set) >= max_entities:
            break
        logger.debug(
            "Filter expand – level %d (%d entities so far)",
            d + 1,
            len(entity_set),
        )
        try:
            if typed_neighbors:
                edges = typed_neighbors(graph_name, current_level)
                neighbors, counts = _cap_per_type(edges, per_type_cap)
                # Same rule as the SQL backends: all hop-1 groups, deeper ones only when cut.
                type_counts += [c for c in counts if d == 0 or c["count"] > per_type_cap]
            else:
                neighbors = store.expand_entity_neighbors(graph_name, current_level)
        except Exception as e:
            logger.warning("Expansion query at level %d failed: %s", d + 1, e)
            break
        new_entities = neighbors - entity_set
        if not new_entities:
            break
        remaining = max_entities - len(entity_set)
        if len(new_entities) > remaining:
            new_entities = set(sorted(new_entities)[:remaining])
            capped = True
        entity_set.update(new_entities)
        if capped:
            break
        current_level = new_entities
    if not typed_neighbors:
        return capped, None
    return capped, [c for c in type_counts if c["seed"] in entity_set]


def _overlay_live_neighbourhood(
    store: Any,
    live_table: str,
    *,
    sandbox_relation: str,
    sandbox_rows: List[Any],
    sandbox_subjects: List[str],
    depth: int,
    max_entities: int,
    batch_size: int,
    max_triples: int,
    max_fetch_seconds: float,
) -> tuple[List[Any], bool]:
    """Union live neighbourhood triples with the sandbox after-picture.

    Overlay keys (``__smp_``) hide live facts for predicates the sandbox has
    owned, including last-value removes. Other live facts of the same entity
    stay visible. Neighbours come from a live expand around sandbox subjects
    and the URI objects they point at.
    """
    overlay_preds = load_overlay_preds(store, sandbox_relation, sandbox_rows)
    seeds: List[str] = []
    seen: Set[str] = set()
    for uri in sandbox_subjects:
        if uri and uri not in seen:
            seen.add(uri)
            seeds.append(uri)
    for row in sandbox_rows:
        pred = (row or {}).get("predicate") or ""
        obj = (row or {}).get("object") or ""
        if pred == RDF_TYPE or not is_uri(obj) or obj in seen:
            continue
        seen.add(obj)
        seeds.append(obj)
    try:
        live = GraphFilter.expand(
            store,
            live_table,
            seeds,
            include_rels=True,
            depth=max(1, int(depth or 2)),
            max_entities=max_entities,
            batch_size=batch_size,
            max_triples=max_triples,
            max_fetch_seconds=max_fetch_seconds,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Live neighbourhood overlay failed; showing sandbox only: %s", exc
        )
        return sandbox_rows, False
    merged = [
        row
        for row in (live.get("results") or [])
        if (
            ((row or {}).get("subject") or ""),
            ((row or {}).get("predicate") or ""),
        )
        not in overlay_preds
    ]
    merged.extend(sandbox_rows)
    if len(merged) > max_triples:
        return merged[:max_triples], True
    return merged, bool(live.get("capped"))


def _read_sandbox_triples(
    store: Any,
    graph_name: str,
    *,
    max_entities: int,
    batch_size: int,
    max_triples: int,
    max_fetch_seconds: float,
) -> Dict[str, Any]:
    """Load distinct sandbox subjects and their triples (no live expand)."""
    subjects: List[str] = []
    seen: Set[str] = set()
    capped = False
    iterator = getattr(store, "iter_triples", None)
    stream = (
        iterator(graph_name, batch_size=batch_size)
        if callable(iterator)
        else store.query_triples(graph_name)
    )
    for triple in stream:
        subject = (triple or {}).get("subject") or ""
        if not subject or subject in seen:
            continue
        seen.add(subject)
        subjects.append(subject)
        if len(subjects) >= max_entities:
            capped = True
            break
    if not subjects:
        return {
            "subjects": [],
            "results": [],
            "capped": False,
            "timeout_capped": False,
        }

    results: List[Any] = []
    timeout_capped = False
    fetch_t0 = time.monotonic()
    try:
        for i in range(0, len(subjects), batch_size):
            if (time.monotonic() - fetch_t0) > max_fetch_seconds:
                timeout_capped = True
                capped = True
                break
            batch_rows = store.get_triples_for_subjects(
                graph_name, subjects[i : i + batch_size]
            )
            if batch_rows:
                results.extend(batch_rows)
            if len(results) >= max_triples:
                results = results[:max_triples]
                capped = True
                break
    except (ValidationError, InfrastructureError, NotFoundError):
        raise
    except Exception as e:
        msg = str(e)
        if "does not exist" in msg.lower():
            raise NotFoundError(
                f"Simulation sandbox {graph_name} does not exist. "
                "Run the scenario again.",
                detail=msg,
            )
        raise InfrastructureError(
            "Error reading the simulation sandbox", detail=msg
        )
    return {
        "subjects": subjects,
        "results": results,
        "capped": capped,
        "timeout_capped": timeout_capped,
    }


class GraphFilter:
    """Seed-search preview and BFS expand for the Explorer filter modal."""

    @staticmethod
    def clamp_max_entities(raw: Optional[Any]) -> int:
        """Clamp Explorer expand ``max_entities`` to the Graph Explorer dropdown range."""
        try:
            client_max = int(raw)
        except (TypeError, ValueError):
            client_max = EXPLORER_MAX_ENTITIES_DEFAULT
        return max(
            EXPLORER_MAX_ENTITIES_MIN,
            min(client_max, EXPLORER_MAX_ENTITIES_UI_MAX),
        )

    @staticmethod
    def preview(
        store: Any,
        graph_name: str,
        entity_type: str,
        field: str,
        match_type: str,
        value: str,
        max_preview: int = 500,
        ontology_classes: Sequence[Any] | None = None,
    ) -> Dict[str, Any]:
        """Seed-search phase: return a flat entity list for the filter modal.

        Fetches up to *max_preview* + 1 indexed entity rows so the caller can
        detect capping without an extra count query. Backends without a ready
        entity-search index retain their SPO fallback.

        For a free-text search (``field="any"``), a term equal to the local
        name, label or synonym of classes in *ontology_classes* also returns
        their instances (issues #332, #334). ``field="id"`` / ``"label"`` lookups (URI
        jump) are unchanged.

        Returns a dict suitable for spreading into a ``{"success": True, ...}``
        response.
        """
        probe_limit = max_preview + 1
        class_uris: list[str] = []
        if field == "any" and value:
            class_uris = ClassTermMatcher.class_uris(ontology_classes or (), value)
            if class_uris:
                logger.info("Filter preview – term matches %d class(es)", len(class_uris))
        try:
            entity_rows = store.find_preview_seeds(
                graph_name,
                entity_type=entity_type,
                field=field,
                match_type=match_type,
                value=value,
                limit=probe_limit,
                class_uris=class_uris,
            )
        except (ValidationError, InfrastructureError, NotFoundError):
            raise
        except Exception as e:
            msg = str(e)
            if "does not exist" in msg.lower():
                raise NotFoundError(
                    f"Graph {graph_name} does not exist. Run Build first.",
                    detail=msg,
                )
            raise InfrastructureError("Error querying graph", detail=msg)

        if not entity_rows:
            return {
                "phase": "preview",
                "seeds": [],
                "total": 0,
                "capped": False,
                "message": "No entities found matching the filter criteria.",
            }

        total = len(entity_rows)
        capped = total > max_preview
        # Trim in store order, sort only for display: class-match rows arrive
        # in retention-priority order (issue #332).
        preview_rows = entity_rows[:max_preview]

        seeds = [
            {
                "uri": m["uri"],
                "type": uri_local_name(m["type"]) if m["type"] else "Unknown",
                "type_uri": m["type"],
                "label": m["label"] or uri_local_name(m["uri"]),
            }
            for m in preview_rows
        ]
        seeds.sort(key=lambda s: (s["type"], s["label"]))

        logger.info(
            "Filter preview – %d seeds returned (total=%d, capped=%s)",
            len(seeds),
            total,
            capped,
        )
        return {
            "phase": "preview",
            "seeds": seeds,
            "total": total,
            "capped": capped,
        }

    @staticmethod
    def expand(
        store: Any,
        graph_name: str,
        selected_uris: List[str],
        include_rels: bool = True,
        depth: int = 3,
        max_entities: int = 5000,
        batch_size: int = 1000,
        max_triples: int = 100_000,
        max_fetch_seconds: float = 120.0,
        per_type_cap: int = 0,
    ) -> Dict[str, Any]:
        """BFS-expand selected URIs and return the induced subgraph triples.

        With *per_type_cap*, each hop keeps that many neighbours per (seed,
        type, predicate, direction) and the payload adds ``type_counts``.

        Returns a dict suitable for spreading into a ``{"success": True, ...}``
        response.
        """
        entity_set: Set[str] = set(selected_uris)
        initial_count = len(entity_set)
        capped = False

        logger.info(
            "Filter expand – %d selected URIs, depth=%d, max=%d",
            initial_count,
            depth,
            max_entities,
        )

        single_statement_expand = getattr(
            store, "expand_and_fetch_subgraph", None
        )
        if callable(single_statement_expand):
            payload = single_statement_expand(
                graph_name,
                list(entity_set),
                depth if include_rels else 0,
                max_entities,
                max_triples,
                **({"per_type_cap": per_type_cap} if per_type_cap else {}),
            )
            return {
                "phase": "expand",
                **payload,
                "columns": ["subject", "predicate", "object"],
                "initial_count": initial_count,
            }

        type_counts = None
        if include_rels and depth > 0:
            capped, type_counts = _expand_levels(
                store, graph_name, entity_set, depth, max_entities, per_type_cap
            )

        logger.info(
            "Filter expand – fetching triples for %d entities "
            "(%d seed + %d expanded, capped=%s)",
            len(entity_set),
            initial_count,
            len(entity_set) - initial_count,
            capped,
        )

        subject_list = list(entity_set)
        fetch_t0 = time.monotonic()
        timeout_capped = False
        results = []
        try:
            for i in range(0, len(subject_list), batch_size):
                if (time.monotonic() - fetch_t0) > max_fetch_seconds:
                    timeout_capped = True
                    capped = True
                    logger.warning(
                        "Filter expand – capped by time budget after %d/%d entities",
                        i,
                        len(subject_list),
                    )
                    break
                batch_rows = store.get_triples_for_subjects(
                    graph_name, subject_list[i : i + batch_size]
                )
                if batch_rows:
                    results.extend(batch_rows)
                if len(results) >= max_triples:
                    results = results[:max_triples]
                    capped = True
                    break
        except (ValidationError, InfrastructureError, NotFoundError):
            raise
        except Exception as e:
            logger.exception("Filter final query failed: %s", e)
            raise InfrastructureError(
                "Error fetching triples for the filter", detail=str(e)
            )

        payload = {
            "phase": "expand",
            "results": results,
            "columns": ["subject", "predicate", "object"],
            "count": len(results),
            "initial_count": initial_count,
            "expanded_count": len(entity_set),
            "capped": capped,
            "timeout_capped": timeout_capped,
        }
        if type_counts is not None:
            payload.update(per_type_cap=per_type_cap, type_counts=type_counts)
        return payload

    @staticmethod
    def expand_type(
        store: Any,
        graph_name: str,
        seed_uri: str,
        entity_type: str,
        predicate: str,
        direction: str,
        offset: Any = 0,
        limit: Any = None,
    ) -> Dict[str, Any]:
        """Next page of one ``Type (N)`` group, with the triples of its members."""
        if not (seed_uri and entity_type and predicate) or direction not in ("out", "in"):
            raise ValidationError(
                "seed_uri, entity_type, predicate and direction ('out' or 'in') are required."
            )
        try:
            offset = max(0, int(offset or 0))
        except (TypeError, ValueError) as exc:
            raise ValidationError("offset must be an integer.") from exc
        limit = clamp_explorer_per_type_cap(limit) or EXPLORER_PER_TYPE_CAP_DEFAULT
        page: Dict[str, Any]
        try:
            typed_neighbors = getattr(store, "expand_typed_neighbors", None)
            if typed_neighbors:
                group = sorted(
                    e["entity"]
                    for e in typed_neighbors(graph_name, {seed_uri})
                    if (e["entity_type"], e["predicate"], e["direction"])
                    == (entity_type, predicate, direction)
                )
                page = {"members": group[offset : offset + limit], "total": len(group)}
            else:
                page = store.typed_neighbors_page(
                    graph_name, seed_uri, entity_type, predicate, direction, offset, limit
                )
            members = page["members"]
            results = (store.get_triples_for_subjects(graph_name, members) if members else []) or []
        except Exception as e:
            if "does not exist" in str(e).lower():
                raise NotFoundError(
                    f"Graph {graph_name} does not exist. Run Build first.", detail=str(e)
                )
            raise InfrastructureError("Error loading more entities", detail=str(e))
        return {
            "phase": "expand-type",
            "results": results,
            "columns": ["subject", "predicate", "object"],
            "count": len(results),
            "members": members,
            "total": page["total"],
            "next_offset": offset + len(members),
            "has_more": offset + len(members) < page["total"],
        }

    @staticmethod
    def sandbox_slice(
        store: Any,
        graph_name: str,
        max_entities: int = 5000,
        batch_size: int = 1000,
        max_triples: int = 100_000,
        max_fetch_seconds: float = 120.0,
        live_table: Optional[str] = None,
        depth: int = 2,
    ) -> Dict[str, Any]:
        """Return the sandbox after-picture, optionally unioned with the Original Graph.

        Sandbox triples are the what-if slice (cohort members, patched facts,
        inferred conclusions). When *live_table* is set, expand those entities
        on the Original Graph and overlay only the predicates the sandbox wrote.
        """
        loaded = _read_sandbox_triples(
            store,
            graph_name,
            max_entities=max_entities,
            batch_size=batch_size,
            max_triples=max_triples,
            max_fetch_seconds=max_fetch_seconds,
        )
        subjects = loaded["subjects"]
        results = loaded["results"]
        capped = loaded["capped"]
        timeout_capped = loaded["timeout_capped"]
        if not subjects:
            return {
                "phase": "sandbox",
                "results": [],
                "columns": ["subject", "predicate", "object"],
                "count": 0,
                "initial_count": 0,
                "expanded_count": 0,
                "capped": False,
                "timeout_capped": False,
                "message": "This simulation sandbox is empty.",
            }

        if live_table:
            results, live_capped = _overlay_live_neighbourhood(
                store,
                live_table,
                sandbox_relation=graph_name,
                sandbox_rows=results,
                sandbox_subjects=subjects,
                depth=depth,
                max_entities=max_entities,
                batch_size=batch_size,
                max_triples=max_triples,
                max_fetch_seconds=max_fetch_seconds,
            )
            capped = bool(capped or live_capped)

        return {
            "phase": "sandbox",
            "results": results,
            "columns": ["subject", "predicate", "object"],
            "count": len(results),
            "initial_count": len(subjects),
            "expanded_count": len(
                {t.get("subject") for t in results if t.get("subject")}
            ),
            "capped": capped,
            "timeout_capped": timeout_capped,
        }
