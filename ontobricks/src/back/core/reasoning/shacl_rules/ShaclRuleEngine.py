"""SHACL-AF rule execution engine.

The execution engine behind the IF/THEN business-rules UI.  Rules are
transpiled to canonical
SHACL-AF rules (:class:`IfThenToShaclTranspiler`) and executed at scale against
the triple-store backend via :class:`ShaclRuleSqlTranslator` (SQL on the flat
``(subject, predicate, object)`` table — Delta views / Lakebase Postgres).

The emitted :class:`InferredTriple` provenance (``if_then:<rule>``) and the result
``stats`` keys (``phase = "if_then"``, ``rules_count`` ...) are intentionally
identical to the legacy engine so the UI, MCP tools, and Data-Quality pipeline
observe no change.
"""

import time
from typing import Any, Dict, List, NamedTuple, Optional

from back.core.graphdb.interfaces.GraphBackend import GraphBackend
from back.core.logging import get_logger
from back.core.reasoning.results.InferredTriple import InferredTriple
from back.core.reasoning.results.ReasoningResult import ReasoningResult
from back.core.reasoning.shacl_rules.ShaclRule import ShaclRule
from back.core.reasoning.shacl_rules.ShaclRuleSqlTranslator import (
    ShaclRuleSqlTranslator,
)
from back.core.reasoning.shacl_rules.IfThenToShaclTranspiler import IfThenToShaclTranspiler
from back.core.reasoning.virtual_guard import relationship_names, virtual_prefixes

logger = get_logger(__name__)


class _RuleOutcome(NamedTuple):
    """Result of one read-only rule in the parallel path (folded in rule order)."""

    name: str
    rule: Optional[ShaclRule]
    rows: List[Dict[str, Any]]
    elapsed: float
    error: Optional[str]


class ShaclRuleEngine:
    """Execute SHACL-AF rules (transpiled from IF-THEN) against a triple store."""

    def __init__(self, ontology: Optional[Dict[str, Any]] = None) -> None:
        self._ontology = ontology or {}
        self._transpiler = IfThenToShaclTranspiler(ontology=self._ontology)

    def _build_uri_map(self) -> Dict[str, str]:
        """Canonical class/property URI map (reused by the DQ pipeline)."""
        return self._transpiler._uri_map

    def execute_rules(
        self,
        rules: List[Dict],
        store: Any,
        table_name: str,
        materialize: bool = False,
        inference_limit: Optional[int] = None,
        progress_callback: Optional[Any] = None,
        focus: Optional[Dict[str, Any]] = None,
    ) -> ReasoningResult:
        """Run all rules and collect inferred triples.

        Same arguments and result shape as the former IF-THEN engine, so callers
        and the result contract (provenance / stats) are unchanged.
        """
        t0 = time.time()
        result = ReasoningResult()
        ctx = self._rule_context(focus)
        translator = ShaclRuleSqlTranslator(self._get_flat_translator(store, table_name))

        enabled_rules = [r for r in rules if r.get("enabled", True)]
        total = len(enabled_rules)
        if not materialize and total > 1:
            errors, failed, rule_details = self._execute_rules_parallel(
                enabled_rules,
                translator,
                store,
                table_name,
                ctx,
                result,
                inference_limit=inference_limit,
                progress_callback=progress_callback,
            )
        else:
            errors, failed, rule_details = self._execute_rules_sequential(
                enabled_rules,
                translator,
                store,
                table_name,
                ctx,
                result,
                materialize=materialize,
                inference_limit=inference_limit,
                progress_callback=progress_callback,
            )

        duration = time.time() - t0
        result.stats = {
            "phase": "if_then",
            "engine": "shacl-af",
            "rules_count": total,
            "rules_total": len(rules),
            "inferred_count": len(result.inferred_triples),
            "errors": errors,
            "error_details": "; ".join(failed)[:2000],
            "duration_seconds": round(duration, 3),
            "rule_details": rule_details,
        }
        logger.info(
            "SHACL rule engine: %d/%d rules enabled, %d inferred, %d errors (%.2fs)",
            total,
            len(rules),
            len(result.inferred_triples),
            errors,
            duration,
        )
        return result

    def _rule_context(self, focus: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        ctx: Dict[str, Any] = {
            "base_uri": self._ontology.get("base_uri", ""),
            "uri_map": self._build_uri_map(),
            "virtual_prefixes": virtual_prefixes(self._ontology),
            "relationship_names": relationship_names(self._ontology),
        }
        if focus:
            ctx["focus"] = focus
        return ctx

    @staticmethod
    def _rule_detail(
        name: str,
        *,
        inferred: int = 0,
        removed: int = 0,
        duration_s: float = 0.0,
        error: Any = None,
    ) -> Dict[str, Any]:
        """One ``stats["rule_details"]`` entry (same shape for ok and error rules)."""
        detail: Dict[str, Any] = {
            "name": name,
            "type": "if_then",
            "inferred": inferred,
            "removed": removed,
            "duration_s": round(duration_s, 3),
            "status": "error" if error is not None else "ok",
        }
        if error is not None:
            detail["error"] = str(error)[:300]
        return detail

    @staticmethod
    def _notify(progress_callback: Optional[Any], idx: int, total: int, name: str) -> None:
        if not progress_callback:
            return
        try:
            progress_callback(idx, total, name)
        except Exception:
            pass

    def _execute_rules_sequential(
        self,
        enabled_rules: List[Dict],
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        ctx: Dict[str, Any],
        result: ReasoningResult,
        *,
        materialize: bool,
        inference_limit: Optional[int],
        progress_callback: Optional[Any],
    ) -> tuple[int, List[str], List[Dict[str, Any]]]:
        """Run the rules one after the other (needed when materialising)."""
        total = len(enabled_rules)
        errors = 0
        failed: List[str] = []
        rule_details: List[Dict[str, Any]] = []
        for idx, rule in enumerate(enabled_rules):
            name = rule.get("name", "unnamed")
            self._notify(progress_callback, idx, total, name)
            t_one = time.time()
            before_inf = len(result.inferred_triples)
            before_rem = len(result.removed_triples)
            try:
                shacl_rule = self._transpiler.transpile(rule)
                if shacl_rule.is_retraction:
                    # A retraction hides triples; it never infers or materialises.
                    self._retract_rule(
                        translator,
                        store,
                        table_name,
                        shacl_rule,
                        ctx,
                        result,
                        inference_limit=inference_limit,
                    )
                else:
                    self._infer_rule(
                        translator,
                        store,
                        table_name,
                        shacl_rule,
                        ctx,
                        result,
                        inference_limit=inference_limit,
                    )
                    if materialize:
                        self._materialize_rule(
                            translator, store, table_name, shacl_rule, ctx, result
                        )
                rule_details.append(
                    self._rule_detail(
                        name,
                        inferred=len(result.inferred_triples) - before_inf,
                        removed=len(result.removed_triples) - before_rem,
                        duration_s=time.time() - t_one,
                    )
                )
            except Exception as e:
                logger.error("SHACL rule '%s' failed: %s", name, e)
                errors += 1
                failed.append(f"{name}: {e}")
                rule_details.append(
                    self._rule_detail(name, duration_s=time.time() - t_one, error=e)
                )
        return errors, failed, rule_details

    _PARALLEL_MAX_WORKERS = 6

    def _execute_rules_parallel(
        self,
        enabled_rules: List[Dict],
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        ctx: Dict[str, Any],
        result: ReasoningResult,
        *,
        inference_limit: Optional[int] = None,
        progress_callback: Optional[Any] = None,
    ) -> tuple[int, List[str], List[Dict[str, Any]]]:
        """Read-only rules: build the SQL on the main thread, run it on a pool, fold in order."""
        table_ref = store.sql_table_reference(table_name)
        outcomes, runnable = self._prepare_rule_queries(
            enabled_rules, translator, table_ref, ctx, inference_limit
        )
        outcomes = self._run_rule_queries(
            outcomes, runnable, store, len(enabled_rules), progress_callback
        )
        return self._fold_rule_outcomes(outcomes, len(enabled_rules), result)

    def _prepare_rule_queries(
        self,
        enabled_rules: List[Dict],
        translator: ShaclRuleSqlTranslator,
        table_ref: str,
        ctx: Dict[str, Any],
        inference_limit: Optional[int],
    ) -> tuple[Dict[int, _RuleOutcome], List[tuple[int, str, ShaclRule, str]]]:
        """Phase 1: transpile each rule and build its query.

        Rules that fail or need no query are settled in the returned outcomes;
        the others come back as ``(idx, name, rule, sql)`` jobs.
        """
        outcomes: Dict[int, _RuleOutcome] = {}
        runnable: List[tuple[int, str, ShaclRule, str]] = []
        for idx, rule in enumerate(enabled_rules):
            name = rule.get("name", "unnamed")
            try:
                shacl_rule = self._transpiler.transpile(rule)
                query = translator.build_inference_sql(table_ref, shacl_rule, ctx)
            except Exception as e:
                logger.error("SHACL rule '%s' failed: %s", name, e)
                outcomes[idx] = _RuleOutcome(name, None, [], 0.0, f"{name}: {e}")
                continue
            if not query:
                logger.warning("Could not build inference query for rule: %s", name)
                outcomes[idx] = _RuleOutcome(name, shacl_rule, [], 0.0, None)
                continue
            if inference_limit is not None and inference_limit > 0:
                query = query.rstrip().rstrip(";") + f"\nLIMIT {inference_limit}"
            runnable.append((idx, name, shacl_rule, query))
        return outcomes, runnable

    def _run_rule_queries(
        self,
        outcomes: Dict[int, _RuleOutcome],
        runnable: List[tuple[int, str, ShaclRule, str]],
        store: Any,
        total: int,
        progress_callback: Optional[Any],
    ) -> Dict[int, _RuleOutcome]:
        """Phase 2: execute the prepared queries concurrently and settle their outcomes."""
        import concurrent.futures

        if not runnable:
            return outcomes
        execute = store.execute_query
        if getattr(store, "query_dialect", "") == "cypher":
            execute = getattr(store, "execute_reasoning_query", execute)

        completed = len(outcomes)
        workers = min(len(runnable), self._PARALLEL_MAX_WORKERS)
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [
                pool.submit(self._run_one_query, execute, idx, name, rule, sql)
                for idx, name, rule, sql in runnable
            ]
            for fut in concurrent.futures.as_completed(futures):
                idx, outcome = fut.result()
                outcomes[idx] = outcome
                self._notify(progress_callback, completed, total, outcome.name)
                completed += 1
        return outcomes

    @staticmethod
    def _run_one_query(
        execute: Any, idx: int, name: str, rule: ShaclRule, sql: str
    ) -> tuple[int, _RuleOutcome]:
        t_rule = time.time()
        try:
            rows = execute(sql) or []
            return idx, _RuleOutcome(name, rule, rows, time.time() - t_rule, None)
        except Exception as e:
            logger.error("SHACL rule '%s' failed: %s", name, e)
            return idx, _RuleOutcome(name, rule, [], time.time() - t_rule, f"{name}: {e}")

    def _fold_rule_outcomes(
        self,
        outcomes: Dict[int, _RuleOutcome],
        total: int,
        result: ReasoningResult,
    ) -> tuple[int, List[str], List[Dict[str, Any]]]:
        """Phase 3: fold the rows in original rule order, so the result is deterministic."""
        errors = 0
        failed: List[str] = []
        rule_details: List[Dict[str, Any]] = []
        for idx in range(total):
            out = outcomes[idx]
            if out.error is not None:
                errors += 1
                failed.append(out.error)
                rule_details.append(
                    self._rule_detail(out.name, duration_s=out.elapsed, error=out.error)
                )
            elif out.rule is None or not out.rows:
                rule_details.append(self._rule_detail(out.name, duration_s=out.elapsed))
            elif out.rule.is_retraction:
                removed = self._fold_removals(out, result)
                rule_details.append(
                    self._rule_detail(out.rule.name, removed=removed, duration_s=out.elapsed)
                )
            else:
                self._fold_inferences(out, result)
                rule_details.append(
                    self._rule_detail(
                        out.rule.name, inferred=len(out.rows), duration_s=out.elapsed
                    )
                )
        return errors, failed, rule_details

    @staticmethod
    def _fold_removals(out: _RuleOutcome, result: ReasoningResult) -> int:
        removed = 0
        for row in out.rows:
            subject = row.get("subject", "")
            predicate = row.get("predicate", "")
            obj = row.get("object", "")
            if subject and predicate and obj:
                result.removed_triples.append(
                    {
                        "subject": subject,
                        "predicate": predicate,
                        "object": obj,
                        "provenance": f"if_then:{out.rule.name}",
                    }
                )
                removed += 1
        logger.info(
            "SHACL retraction '%s': %d triples matched (%.2fs)",
            out.rule.name,
            len(out.rows),
            out.elapsed,
        )
        return removed

    @staticmethod
    def _fold_inferences(out: _RuleOutcome, result: ReasoningResult) -> None:
        for row in out.rows:
            result.inferred_triples.append(
                InferredTriple(
                    subject=row.get("subject", ""),
                    predicate=row.get("predicate", ""),
                    object=row.get("object", ""),
                    provenance=f"if_then:{out.rule.name}",
                    rule_name=out.rule.name,
                )
            )
        logger.info(
            "SHACL rule inference '%s' (%s): %d triples (%.2fs)",
            out.rule.name,
            out.rule.rule_type,
            len(out.rows),
            out.elapsed,
        )

    def _infer_rule(
        self,
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        rule: ShaclRule,
        ctx: Dict[str, Any],
        result: ReasoningResult,
        inference_limit: Optional[int] = None,
    ) -> None:
        """Execute the inference SELECT for a single rule."""
        t_rule = time.time()
        rows = self._select_rule_rows(
            translator, store, table_name, rule, ctx, inference_limit
        )
        for row in rows:
            result.inferred_triples.append(
                InferredTriple(
                    subject=row.get("subject", ""),
                    predicate=row.get("predicate", ""),
                    object=row.get("object", ""),
                    provenance=f"if_then:{rule.name}",
                    rule_name=rule.name,
                )
            )
        logger.info(
            "SHACL rule inference '%s' (%s): %d triples (%.2fs)",
            rule.name,
            rule.rule_type,
            len(rows),
            time.time() - t_rule,
        )

    def _retract_rule(
        self,
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        rule: ShaclRule,
        ctx: Dict[str, Any],
        result: ReasoningResult,
        inference_limit: Optional[int] = None,
    ) -> None:
        """Collect the triples a retraction matches into ``result.removed_triples``.

        The SELECT is the same one an assertion uses; its rows are the triples
        to hide. The hide itself is applied by ``ReasoningService``.
        """
        t_rule = time.time()
        rows = self._select_rule_rows(
            translator, store, table_name, rule, ctx, inference_limit
        )
        for row in rows:
            subject = row.get("subject", "")
            predicate = row.get("predicate", "")
            obj = row.get("object", "")
            if subject and predicate and obj:
                result.removed_triples.append(
                    {
                        "subject": subject,
                        "predicate": predicate,
                        "object": obj,
                        "provenance": f"if_then:{rule.name}",
                    }
                )
        logger.info(
            "SHACL retraction '%s': %d triples matched (%.2fs)",
            rule.name,
            len(rows),
            time.time() - t_rule,
        )

    def _select_rule_rows(
        self,
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        rule: ShaclRule,
        ctx: Dict[str, Any],
        inference_limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Run the rule's SELECT and return its ``subject/predicate/object`` rows."""
        query = translator.build_inference_sql(
            store.sql_table_reference(table_name), rule, ctx
        )
        if not query:
            logger.warning("Could not build inference query for rule: %s", rule.name)
            return []

        if inference_limit is not None and inference_limit > 0:
            query = query.rstrip().rstrip(";") + f"\nLIMIT {inference_limit}"

        execute = store.execute_query
        if getattr(store, "query_dialect", "") == "cypher":
            execute = getattr(store, "execute_reasoning_query", execute)
        return execute(query) or []

    def _materialize_rule(
        self,
        translator: ShaclRuleSqlTranslator,
        store: Any,
        table_name: str,
        rule: ShaclRule,
        ctx: Dict[str, Any],
        result: ReasoningResult,
    ) -> None:
        """Execute materialisation (INSERT) for a single rule."""
        try:
            t_rule = time.time()
            sql = translator.build_materialization_sql(
                store.sql_table_reference(table_name), rule, ctx
            )
            if sql:
                for stmt in sql.split(";\n"):
                    stmt = stmt.strip()
                    if stmt:
                        store.execute_query(stmt)
                result.inferred_triples.append(
                    InferredTriple(
                        subject="(batch)",
                        predicate="if_then:materialized",
                        object=rule.name,
                        provenance=f"if_then:{rule.name}",
                        rule_name=rule.name,
                    )
                )
            logger.info(
                "SHACL rule materialise '%s': %.2fs", rule.name, time.time() - t_rule
            )
        except Exception as e:
            logger.error("Materialisation for rule '%s' failed: %s", rule.name, e)

    @staticmethod
    def _get_flat_translator(store: Any, table_name: str = "") -> Any:
        """Return the flat-triple SQL backend for *store*.

        Backends override :meth:`GraphBackend.get_query_translator` to plug in
        their own translator (e.g. a future Cypher engine); otherwise the
        default Spark/Postgres flat-triple SQL backend is used.
        """
        if isinstance(store, GraphBackend):
            return store.get_query_translator(table_name)
        from back.core.reasoning.shacl_rules.ShaclFlatSqlBackend import (
            ShaclFlatSqlBackend,
        )

        return ShaclFlatSqlBackend()
