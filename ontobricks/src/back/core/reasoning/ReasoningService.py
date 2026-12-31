"""Reasoning service — orchestrates T-Box, IF-THEN, Graph, Constraint, and
SPARQL CONSTRUCT rule phases."""

import re
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from back.core.graphdb.overrides import ORIGIN_REASONING, unique_triples
from back.core.logging import get_logger
from back.core.reasoning.results.InferredTriple import InferredTriple
from back.core.reasoning.results.ReasoningResult import ReasoningResult
from back.core.reasoning.virtual_guard import (
    drop_virtual_rows,
    relationship_names,
    virtual_prefixes,
)
from shared.config.constants import DEFAULT_GRAPH_NAME

logger = get_logger(__name__)

# Below this many inserted rows an OPTIMIZE of the overrides table costs more
# than the few small files it would compact.
OVERRIDES_OPTIMIZE_MIN_TRIPLES = 10_000


class ReasoningService:
    """Orchestrate all reasoning phases over a domain's ontology and data.

    Phases (in order):

    - **T-Box** — OWL 2 RL closure via owlrl on the ontology graph.
    - **IF-THEN** — IF/THEN rules authored in the UI, transpiled to canonical
      SHACL-AF rules (``sh:TripleRule`` / ``sh:SPARQLRule``) and executed by
      :class:`ShaclRuleEngine` on the triple-store backend (SQL or Cypher).
      Supports built-in predicates (comparison, math, string, date) and
      negated atoms (closed-world).  Provenance and stats are unchanged.
    - **Graph** — Structural reasoning (transitive closure, symmetric
      expansion, etc.).
    - **SPARQL Rules** — Complex rules: SPARQL CONSTRUCT queries compiled
      to SQL by :class:`SparqlConstructCompiler` (fail-closed subset).

    .. note::

        Legacy constraint checks (cardinality, functional, value, global
        rules) have been moved to the **Data Quality** pipeline where they
        are executed as SHACL shapes under the *structural* and
        *consistency* dimensions.
    """

    def __init__(
        self,
        domain_session: Any,
        triplestore_backend: Any = None,
        *,
        rule_ontology: Optional[Dict] = None,
    ) -> None:
        self._domain = domain_session
        self._store = triplestore_backend
        # Ontology the rule engines read: the domain's, plus the live attributes
        # of its virtual entities (see VirtualEntityService.rule_ontology).
        self._rule_ontology = rule_ontology

    # -- Static helpers -------------------------------------------------------

    @staticmethod
    def _local_name(uri: str) -> str:
        """Extract the local name from a URI (fragment or last path segment)."""
        from back.core.helpers import extract_local_name

        return extract_local_name(uri)

    @staticmethod
    def _namespace_parts(base_uri: str) -> Tuple[str, str]:
        """Derive ``(data_ns, sep)`` from *base_uri*.

        ``data_ns`` is the namespace with a trailing ``/`` used by R2RML
        for data-property predicates.  ``sep`` is the separator (``#`` or
        empty) for building ontology-class URIs.
        """
        sep = "" if base_uri.endswith("#") or base_uri.endswith("/") else "#"
        data_ns = base_uri.rstrip("#").rstrip("/") + "/" if base_uri else ""
        return data_ns, sep

    # -- Public API -------------------------------------------------------

    def _run_phase(
        self,
        result: ReasoningResult,
        phase_name: str,
        runner: Callable[[], ReasoningResult],
        *,
        merge: bool = True,
        extra_stat_keys: Optional[Dict[str, str]] = None,
    ) -> None:
        """Execute a single reasoning phase and fold its output into *result*.

        Inferred triples and the triples removal rules select are collected;
        violations are intentionally ignored — they belong to the Data Quality
        pipeline.

        Args:
            phase_name: Prefix for stat keys (e.g. ``"tbox"``).
            runner: Zero-arg callable that returns a :class:`ReasoningResult`.
            merge: If *True*, merge inferred triples from the phase result.
                If *False*, only extend ``inferred_triples``.
            extra_stat_keys: Additional stat keys to copy (source key in phase
                stats -> destination key in result stats).
        """
        try:
            t1 = time.time()
            phase_result = runner()
            ps = phase_result.stats or {}
            result.inferred_triples.extend(phase_result.inferred_triples)
            result.removed_triples.extend(phase_result.removed_triples)
            result.stats[f"{phase_name}_duration_seconds"] = round(time.time() - t1, 3)
            result.stats[f"{phase_name}_inferred_count"] = ps.get(
                "inferred_count",
                len(phase_result.inferred_triples),
            )
            if phase_result.removed_triples:
                result.stats[f"{phase_name}_removed_count"] = len(
                    phase_result.removed_triples
                )
            for src_key, dst_key in (extra_stat_keys or {}).items():
                if src_key in ps:
                    result.stats[dst_key] = ps[src_key]
            if isinstance(ps.get("rule_details"), list):
                result.stats.setdefault("rule_details", []).extend(ps["rule_details"])
            if ps.get("skipped"):
                result.stats[f"{phase_name}_skipped"] = True
                result.stats[f"{phase_name}_reason"] = ps.get("reason", "")
        except Exception as e:
            logger.error("%s reasoning failed: %s", phase_name, e)
            result.stats[f"{phase_name}_error"] = str(e)

    def run_full_reasoning(
        self, options: Optional[Dict] = None, progress_callback: Optional[Any] = None
    ) -> ReasoningResult:
        """Run all enabled reasoning phases and merge results."""
        opts = options or {}
        t0 = time.time()
        result = ReasoningResult()
        mat = opts.get("materialize", False)
        inf_limit = opts.get("inference_limit") or None

        # Per-rule name filters (None = run all rules in that phase)
        if_then_names = opts.get("if_then_rule_names") or None
        sparql_names = opts.get("sparql_rule_names") or None

        phases = [
            ("tbox", "tbox", True, lambda: self.run_tbox_reasoning(), True, {}),
            (
                "if_then",
                "if_then",
                True,
                lambda rn=if_then_names: self.run_if_then_rules(
                    materialize=mat,
                    inference_limit=inf_limit,
                    progress_callback=progress_callback,
                    rule_names=rn,
                ),
                True,
                {
                    "rules_count": "if_then_rules_count",
                    "errors": "if_then_errors",
                    "error_details": "if_then_error_details",
                },
            ),
            ("graph", "graph", True, lambda: self.run_graph_reasoning(opts), False, {}),
            (
                "sparql_rules",
                "sparql_rules",
                False,
                lambda rn=sparql_names: self.run_sparql_rules(rule_names=rn),
                True,
                {
                    "rules_count": "sparql_rules_count",
                    "errors": "sparql_rules_errors",
                    "error_details": "sparql_rules_error_details",
                },
            ),
        ]

        for opt_key, phase_name, default_on, runner, merge, extra in phases:
            if opts.get(opt_key, default_on):
                self._run_phase(
                    result, phase_name, runner, merge=merge, extra_stat_keys=extra
                )
            else:
                result.stats[f"{phase_name}_skipped"] = True
                result.stats[f"{phase_name}_reason"] = "Disabled by user"

        duplicates_removed = result.deduplicate()
        if duplicates_removed:
            logger.info(
                "Deduplication removed %d cross-phase duplicate triples",
                duplicates_removed,
            )

        result.stats["total_duration_seconds"] = round(time.time() - t0, 3)
        result.stats["total_inferred"] = len(result.inferred_triples)
        result.stats["total_removed"] = len(unique_triples(result.removed_triples))
        result.stats["duplicates_removed"] = duplicates_removed
        return result

    def run_tbox_reasoning(self) -> ReasoningResult:
        """Run OWL 2 RL deductive closure on the domain ontology."""
        owl_content = self._get_owl_content()
        if not owl_content:
            logger.warning("No OWL content available for T-Box reasoning")
            return ReasoningResult(
                stats={
                    "phase": "tbox",
                    "skipped": True,
                    "reason": "No OWL content generated yet",
                }
            )

        try:
            import owlrl as _owlrl  # noqa: F401
        except (ImportError, ModuleNotFoundError):
            logger.warning(
                "owlrl package is not installed — T-Box reasoning unavailable"
            )
            return ReasoningResult(
                stats={
                    "phase": "tbox",
                    "skipped": True,
                    "reason": "owlrl package not installed (pip install owlrl)",
                }
            )

        from back.core.reasoning.OWLRLReasoner import OWLRLReasoner

        reasoner = OWLRLReasoner()
        return reasoner.compute_closure(owl_content)

    def run_if_then_rules(
        self,
        materialize: bool = False,
        inference_limit: Optional[int] = None,
        progress_callback: Optional[Any] = None,
        rule_names: Optional[set] = None,
        focus: Optional[Dict[str, Any]] = None,
    ) -> ReasoningResult:
        """Execute IF-THEN rules against the triple store.

        *focus* (``{"vars": [...], "uri": "..."}``) restricts inference to the
        triples involving a single entity.
        """
        rules = self._get_if_then_rules()
        if rule_names:
            rules = [r for r in rules if r.get("name") in rule_names]
        if not rules:
            return ReasoningResult(
                stats={
                    "phase": "if_then",
                    "skipped": True,
                    "reason": "No IF-THEN rules defined in ontology",
                }
            )

        if self._store is None:
            logger.warning("No triple-store backend for IF-THEN execution")
            return ReasoningResult(
                stats={
                    "phase": "if_then",
                    "skipped": True,
                    "reason": "No triple-store backend available",
                }
            )

        from back.core.reasoning.shacl_rules.ShaclRuleEngine import ShaclRuleEngine

        ontology = self._get_ontology_dict()
        engine = ShaclRuleEngine(ontology=ontology)
        table_name = self._get_graph_name()
        return self._guard_result(
            engine.execute_rules(
                rules,
                self._store,
                table_name,
                materialize=materialize,
                inference_limit=inference_limit,
                progress_callback=progress_callback,
                focus=focus,
            )
        )

    def run_graph_reasoning(self, options: Optional[Dict] = None) -> ReasoningResult:
        """Run graph-structural reasoning (transitive closure, etc.)."""
        if self._store is None:
            return ReasoningResult(
                stats={
                    "phase": "graph",
                    "skipped": True,
                    "reason": "No triple-store backend available",
                }
            )

        t0 = time.time()
        result = ReasoningResult()
        table_name = self._get_graph_name()
        ontology = self._get_ontology_dict()

        transitive_props = self._find_properties_by_characteristic(
            ontology, "transitive"
        )
        # Modern path: transitivity declared as a self propertyChain axiom
        # (p ∘ p ⊑ p) in Expr. & Axioms, not the legacy characteristics panel.
        for prop_uri in self._find_transitive_from_axioms(ontology):
            if prop_uri not in transitive_props:
                transitive_props.append(prop_uri)
        for prop_uri in transitive_props:
            self._expand_property(
                result,
                "graph:transitive",
                prop_uri,
                lambda p=prop_uri: self._store.transitive_closure(table_name, p),
            )

        for prop_uri in self._find_properties_by_characteristic(ontology, "symmetric"):
            self._expand_property(
                result,
                "graph:symmetric",
                prop_uri,
                lambda p=prop_uri: self._store.symmetric_expand(table_name, p),
            )

        # owl:inverseOf axioms (bidirectional): for each (a, P, b) emit (b, Q, a).
        for p_uri, q_uri in self._find_inverse_pairs_from_axioms(ontology):
            self._expand_property(
                result,
                "graph:inverse",
                q_uri,
                lambda p=p_uri, q=q_uri: self._store.inverse_expand(table_name, p, q),
            )

        result.stats = {
            "phase": "graph",
            "inferred_count": len(result.inferred_triples),
            "duration_seconds": round(time.time() - t0, 3),
        }
        logger.info(
            "Graph reasoning complete: %d inferred triples (%.3fs)",
            len(result.inferred_triples),
            time.time() - t0,
        )
        return result

    def _expand_property(
        self,
        result: ReasoningResult,
        provenance: str,
        fallback_predicate: str,
        call: Callable[[], List[Dict[str, Any]]],
    ) -> None:
        """Run one store reasoning op and append its inferred triples.

        Logs the inferred count and swallows+logs any backend error so one
        property's failure does not abort the whole graph phase.
        """
        try:
            rows = call() or []
        except Exception as e:
            logger.warning(
                "%s expansion for %s failed: %s", provenance, fallback_predicate, e
            )
            return
        logger.info(
            "%s expansion for %s: %d inferred", provenance, fallback_predicate, len(rows)
        )
        for row in rows:
            result.inferred_triples.append(
                InferredTriple(
                    subject=row.get("subject", ""),
                    predicate=row.get("predicate", fallback_predicate),
                    object=row.get("object", ""),
                    provenance=provenance,
                )
            )

    def run_constraint_checks(self) -> ReasoningResult:
        """Validate instance data against ontology constraints.

        .. note:: **Placeholder — always returns ``skipped``.**

            Legacy cardinality, functional, value, and global-rule checks were
            designed for a Cypher-capable graph backend.  No such backend is
            currently registered; equivalent checks run through the SHACL
            pipeline in the Data Quality runner (``/dataquality/*``).

            To re-enable native constraint execution: implement the dispatch
            helpers for a Cypher/Gremlin backend and replace the ``skipped``
            short-circuit below with real execution logic.

        Returns:
            A :class:`ReasoningResult` with ``stats["skipped"] = True`` and
            a human-readable ``reason``.
        """
        ontology = self._get_ontology_dict()
        constraints = ontology.get("constraints", [])
        shacl_shapes = ontology.get("shacl_shapes", [])

        if not constraints and not shacl_shapes:
            return ReasoningResult(
                stats={
                    "phase": "constraints",
                    "skipped": True,
                    "reason": "No constraints or SHACL shapes defined in ontology",
                }
            )
        if self._store is None:
            return ReasoningResult(
                stats={
                    "phase": "constraints",
                    "skipped": True,
                    "reason": "No triple-store backend available",
                }
            )

        return ReasoningResult(
            stats={
                "phase": "constraints",
                "skipped": True,
                "reason": "Constraint checks require a Cypher-capable graph backend (not yet registered)",
            }
        )

    def run_sparql_rules(self, rule_names: Optional[set] = None) -> ReasoningResult:
        """Execute SPARQL CONSTRUCT rules against the triple store."""
        ontology = self._get_ontology_dict()
        rules = ontology.get("sparql_rules", [])
        if rule_names:
            rules = [r for r in rules if r.get("name") in rule_names]
        if not rules:
            return ReasoningResult(
                stats={
                    "phase": "sparql_rules",
                    "skipped": True,
                    "reason": "No SPARQL rules defined",
                }
            )
        if self._store is None:
            return ReasoningResult(
                stats={
                    "phase": "sparql_rules",
                    "skipped": True,
                    "reason": "No triple-store backend available",
                }
            )

        from back.core.reasoning.rules.SPARQLRuleEngine import SPARQLRuleEngine

        engine = SPARQLRuleEngine()
        table_name = self._get_graph_name()
        return self._guard_result(engine.execute_rules(rules, self._store, table_name, ontology))

    def _guard_result(self, result: ReasoningResult) -> ReasoningResult:
        """Drop the derived and removed triples that write a virtual entity.

        A rule may read a virtual entity's attributes but never write its type
        or attributes (relationships are local, so they are kept); the
        SQL guard already filters the consequent statements, this covers the rows
        a rule collects on its way (see ``back.core.reasoning.virtual_guard``).
        """
        ontology = self._get_ontology_dict()
        prefixes, links = virtual_prefixes(ontology), relationship_names(ontology)
        if prefixes:
            result.inferred_triples = drop_virtual_rows(result.inferred_triples, prefixes, links)
            result.removed_triples = drop_virtual_rows(result.removed_triples, prefixes, links)
        return result

    def count_sparql_removal(self, rule: Dict) -> int:
        """Number of triples *rule* would hide; 0 when no store is available."""
        if self._store is None:
            return 0
        from back.core.reasoning.rules.SPARQLRuleEngine import SPARQLRuleEngine

        return SPARQLRuleEngine().count_removals(
            rule, self._store, self._get_graph_name(), self._get_ontology_dict()
        )

    def materialize_inferred(self, result: ReasoningResult) -> int:
        """Apply *result* to the graph; returns the number of triples inserted."""
        return self.materialize_result(result)[0]

    def materialize_result(self, result: ReasoningResult) -> Tuple[int, int]:
        """Insert inferred triples, then hide the triples removal rules selected.

        Inserts run first, so a triple that one rule infers and another removes
        in the same run ends up hidden. Returns ``(inserted, hidden)``.
        """
        if self._store is None:
            return 0, 0
        from back.core.graphdb.SearchCachePolicy import SearchCachePolicy

        table_name = self._get_graph_name()
        # Read before writing: a hide marks the cache pending.
        cache_was_ready = SearchCachePolicy.graph_cache_is_ready(self._domain)
        count = self._insert_inferred(result, table_name)
        hidden = self._apply_removals(result, table_name)
        if count or hidden:
            changed = self._inferred_rows(result) + unique_triples(result.removed_triples)
            logger.info(
                "Updating graph cache after %d inferred and %d hidden triples",
                count,
                hidden,
            )
            SearchCachePolicy.refresh_graph_cache_for_triples(
                self._store, table_name, self._domain, changed, was_ready=cache_was_ready
            )
        return count, hidden

    @staticmethod
    def _inferred_rows(result: ReasoningResult) -> List[Dict[str, str]]:
        return [
            {"subject": t.subject, "predicate": t.predicate, "object": t.object}
            for t in result.inferred_triples
            if t.subject and t.subject != "(batch)"
        ]

    def _insert_inferred(self, result: ReasoningResult, table_name: str) -> int:
        triples = self._inferred_rows(result)
        if not triples:
            return 0

        count = self._store.insert_triples(table_name, triples)
        if count >= OVERRIDES_OPTIMIZE_MIN_TRIPLES:
            optimize_fn = getattr(self._store, "optimize_inferred_companion", None)
            if callable(optimize_fn):
                optimize_fn(table_name)
        logger.info("Materialised %d inferred triples into %s", count, table_name)
        return count

    def _apply_removals(self, result: ReasoningResult, table_name: str) -> int:
        """Hide the stored triples that removal rules selected (origin ``reasoning``)."""
        triples = unique_triples(result.removed_triples)
        if not triples:
            return 0
        count = self._store.delete_triples(
            table_name, triples, origin=ORIGIN_REASONING
        )
        logger.info("Removal rules hid %d triples in %s", count, table_name)
        return count

    @staticmethod
    def materialize_to_delta(
        client: Any,
        table_name: str,
        triples: List[Dict[str, str]],
    ) -> int:
        """Materialise inferred triples into a Databricks Delta table.

        Performs CREATE TABLE IF NOT EXISTS, DELETE FROM, then INSERT INTO.

        Args:
            client: A ``DatabricksClient`` instance with SQL Warehouse access.
            table_name: Fully-qualified Delta table (catalog.schema.table).
            triples: List of dicts with ``subject``, ``predicate``, ``object`` keys.

        Returns:
            Number of triples inserted.
        """
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        builder = GraphDBFactory.get_builder(None, engine="delta", client=client)
        logger.info(
            "Materialise to Delta: writing %d triples into %s",
            len(triples),
            table_name,
        )
        count = builder.materialize_triples(table_name, triples)
        logger.info(
            "Materialise to Delta: done — %d triples written to %s", count, table_name
        )
        return count

    # -- Internal helpers -------------------------------------------------

    def _get_owl_content(self) -> str:
        """Retrieve generated OWL Turtle from the domain session."""
        if hasattr(self._domain, "generated_owl"):
            return self._domain.generated_owl or ""
        data = getattr(self._domain, "_data", {})
        return data.get("generated", {}).get("owl", "")

    def _get_if_then_rules(self) -> List[Dict]:
        rules = getattr(self._domain, "if_then_rules", None)
        if rules:
            return list(rules)
        ontology = self._get_ontology_dict()
        return list(ontology.get("if_then_rules") or [])

    def _get_ontology_dict(self) -> Dict:
        if self._rule_ontology is not None:
            return self._rule_ontology
        ontology = getattr(self._domain, "ontology", None)
        if isinstance(ontology, dict):
            return ontology
        if hasattr(self._domain, "_data"):
            return self._domain._data.get("ontology", {})
        return {}

    def _get_graph_name(self) -> str:
        info = getattr(self._domain, "info", None)
        name = (
            info.get("name", DEFAULT_GRAPH_NAME)
            if isinstance(info, dict)
            else DEFAULT_GRAPH_NAME
        )
        version = getattr(self._domain, "current_version", "1") or "1"
        return f"{name}_V{version}"

    @staticmethod
    def _normalize_property_uri(
        uri: str, data_ns: str, base_uri: str, sep: str, name: str
    ) -> str:
        """Normalize a property URI to the data namespace used by R2RML.

        Mirrors the logic in ``shacl_rules.rule_uri_map.build_uri_map`` so that
        predicate URIs match those stored in the triple store.
        """
        if not uri and name:
            return (data_ns + name) if data_ns else (base_uri + sep + name)
        if data_ns and uri and not uri.startswith(data_ns):
            return data_ns + ReasoningService._local_name(uri)
        return uri

    @staticmethod
    def _find_properties_by_characteristic(
        ontology: Dict, characteristic: str
    ) -> List[str]:
        """Extract property URIs with *characteristic* (normalized to data namespace)."""
        base_uri = ontology.get("base_uri", "")
        data_ns, sep = ReasoningService._namespace_parts(base_uri)
        result = []
        target = characteristic.lower()
        for prop in ontology.get("properties", []):
            chars = prop.get("characteristics", [])
            if isinstance(chars, list) and target in [
                c.lower() for c in chars if isinstance(c, str)
            ]:
                name = prop.get("name", "") or prop.get("localName", "")
                uri = ReasoningService._normalize_property_uri(
                    prop.get("uri", ""),
                    data_ns,
                    base_uri,
                    sep,
                    name,
                )
                if uri:
                    result.append(uri)
        return result

    @staticmethod
    def _resolve_axiom_prop_uri(ref: str, data_ns: str, base_uri: str, sep: str) -> str:
        """Resolve a property reference (full URI or bare name) taken from an
        axiom to the data-namespace predicate URI stored in the triple store."""
        ref = (ref or "").strip()
        if not ref:
            return ""
        if ref.startswith("http"):
            return ReasoningService._normalize_property_uri(
                ref, data_ns, base_uri, sep, ""
            )
        # Bare name; tolerate prefixed/partial refs ("ex#p", "a/p") by keeping
        # only the local name so no stray "#" or "/" leaks into the predicate.
        name = ReasoningService._local_name(ref) if re.search(r"[#/]", ref) else ref
        return ReasoningService._normalize_property_uri("", data_ns, base_uri, sep, name)

    @staticmethod
    def _find_transitive_from_axioms(ontology: Dict) -> List[str]:
        """Property URIs made transitive by a self ``owl:propertyChainAxiom``
        (``p ∘ p ⊑ p``): a chain of exactly two elements that, with the result
        property, all resolve to the same property. Longer self-chains
        (``p ∘ p ∘ p ⊑ p``) do not imply transitivity and are ignored."""
        base_uri = ontology.get("base_uri", "")
        data_ns, sep = ReasoningService._namespace_parts(base_uri)
        out: List[str] = []
        for ax in ontology.get("axioms", []) or []:
            if ax.get("type") != "propertyChain":
                continue
            chain = ax.get("chain") or []
            result_ref = ax.get("resultProperty") or ax.get("subject") or ""
            if len(chain) != 2 or not result_ref:
                continue
            uris = {
                ReasoningService._resolve_axiom_prop_uri(r, data_ns, base_uri, sep)
                for r in (result_ref, *chain)
            }
            if len(uris) == 1 and "" not in uris:
                out.append(next(iter(uris)))
        return out

    @staticmethod
    def _find_inverse_pairs_from_axioms(ontology: Dict) -> List[Tuple[str, str]]:
        """Directed ``(property, inverse_property)`` URI pairs from
        ``owl:inverseOf`` axioms (``subject`` inverse of each of ``objects``).

        ``owl:inverseOf`` is symmetric, so each declared pair yields both
        directions — ``(P, Q)`` and ``(Q, P)`` — deduplicated. URIs are
        resolved to the data-namespace predicates stored in the triple store.
        """
        base_uri = ontology.get("base_uri", "")
        data_ns, sep = ReasoningService._namespace_parts(base_uri)
        pairs: List[Tuple[str, str]] = []
        seen: set = set()
        for ax in ontology.get("axioms", []) or []:
            if ax.get("type") != "inverseOf":
                continue
            subj = ReasoningService._resolve_axiom_prop_uri(
                ax.get("subject", ""), data_ns, base_uri, sep
            )
            if not subj:
                continue
            for obj_ref in ax.get("objects", []) or []:
                obj = ReasoningService._resolve_axiom_prop_uri(
                    obj_ref, data_ns, base_uri, sep
                )
                if not obj or obj == subj:
                    continue
                for a, b in ((subj, obj), (obj, subj)):
                    if (a, b) not in seen:
                        seen.add((a, b))
                        pairs.append((a, b))
        return pairs
