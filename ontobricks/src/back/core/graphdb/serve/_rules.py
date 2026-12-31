"""Apply selected business rules on the loaded serving backend (before companions)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.core.graphdb.overrides import ORIGIN_REASONING, unique_triples
from back.core.graphdb.serve.ServeContext import ServeContext
from back.core.graphdb.serve.serve_steps import STEP_RULES
from back.core.helpers import SQL_DIALECT_SPARK
from back.core.logging import get_logger

logger = get_logger(__name__)


class _CleanLakehouseRuleStore:
    """Read-only Spark SQL store over ``…_data`` (plus ``…_virtual`` if needed).

    Evaluates Serve business rules on the Databricks SQL Warehouse (Photon +
    Liquid Clustering) with zero Prepare overrides, avoiding slow Postgres
    scans on Lakebase and ``…_graph`` view ``LEFT ANTI JOIN`` overhead on
    Lakehouse. Results are then materialized onto ``ctx.store``.
    """

    query_dialect = "sql"

    def __init__(
        self, client: Any, data_fqn: str, virtual_fqn: Optional[str] = None
    ) -> None:
        self._client = client
        self._data_fqn = data_fqn
        self._virtual_fqn = virtual_fqn

    def sql_flavor(self) -> str:
        return SQL_DIALECT_SPARK

    def sql_table_reference(self, _table_name: str) -> str:
        if not self._virtual_fqn:
            return self._data_fqn
        return (
            f"(SELECT subject, predicate, object FROM {self._data_fqn} "
            f"UNION ALL SELECT subject, predicate, object FROM {self._virtual_fqn})"
        )

    def execute_query(self, sql: str) -> Any:
        return self._client.execute_query(sql)


def apply_serve_rules(ctx: ServeContext, *, progress_pct: int = 88) -> Dict[str, Any]:
    """Run the selected reasoning phases & rules on ``ctx.store``.

    Supports OWL 2 RL (T-Box), Simple (IF-THEN), Graph reasoning, and Complex
    (SPARQL) rules. Runs after the serving backend is loaded and before search
    companions are rebuilt, so the rebuilt companions automatically index the
    inferred triples and exclude the hidden ones.
    """
    store = ctx.store
    _clear_lakebase_overrides(ctx)
    run_tbox = bool(ctx.business_rules.get("tbox"))
    run_graph = bool(ctx.business_rules.get("graph"))
    if_then_names = set(ctx.business_rules.get("if_then") or ())
    sparql_names = set(ctx.business_rules.get("sparql") or ())
    rule_ontology = _resolve_rule_ontology(ctx)
    eval_store = _resolve_eval_store(ctx, rule_ontology)

    if ctx.backend == "neo4j" and eval_store is store and sparql_names:
        logger.warning(
            "Skipping %d Complex (SPARQL) rule(s) on Neo4j for %s (SQL backends only)",
            len(sparql_names),
            ctx.graph_name,
        )
        sparql_names = set()

    total_selected = (
        int(run_tbox) + int(run_graph) + len(if_then_names) + len(sparql_names)
    )
    if total_selected == 0:
        ctx.report(progress_pct, "No business rules selected — skipped", step=STEP_RULES)
        return {
            "rules_selected": 0,
            "inferred_count": 0,
            "removed_count": 0,
            "skipped": True,
        }

    if store is None or eval_store is None:
        logger.warning("Skipping %d serve rule(s): no store available", total_selected)
        return {
            "rules_selected": total_selected,
            "inferred_count": 0,
            "removed_count": 0,
            "skipped": True,
        }

    ctx.check_cancelled()
    ctx.report(
        progress_pct,
        f"Applying {total_selected} selected reasoning phase(s) / rule(s)…",
        step=STEP_RULES,
    )

    from back.core.reasoning.ReasoningService import ReasoningService

    # Graph reasoning requires store methods (transitive_closure, symmetric_expand,
    # inverse_expand) that only exist on the real serving store, not on
    # _CleanLakehouseRuleStore. Run it directly on ``store`` when they differ.
    graph_on_eval = run_graph and eval_store is store
    service = ReasoningService(ctx.domain, eval_store, rule_ontology=rule_ontology)
    result = service.run_full_reasoning(
        options={
            "tbox": run_tbox,
            "graph": graph_on_eval,
            "if_then": bool(if_then_names),
            "if_then_rule_names": if_then_names,
            "sparql_rules": bool(sparql_names),
            "sparql_rule_names": sparql_names,
        }
    )
    if run_graph and not graph_on_eval:
        ctx.check_cancelled()
        graph_service = ReasoningService(ctx.domain, store, rule_ontology=rule_ontology)
        graph_result = graph_service.run_full_reasoning(
            options={
                "tbox": False,
                "graph": True,
                "if_then": False,
                "sparql_rules": False,
            }
        )
        result.inferred_triples.extend(graph_result.inferred_triples)
        result.removed_triples.extend(graph_result.removed_triples)
        result.deduplicate()
        if graph_result.stats:
            for k, v in graph_result.stats.items():
                if k.startswith("graph"):
                    result.stats[k] = v
    ctx.check_cancelled()

    inserted = _write_inferred(ctx, ReasoningService._inferred_rows(result))
    hidden = _write_removals(ctx, unique_triples(result.removed_triples))
    return _summarize_serve_rules(ctx, result, total_selected, inserted, hidden, progress_pct)


def _clear_lakebase_overrides(ctx: ServeContext) -> None:
    """Drop the Lakebase overrides companion so rules start from the clean served graph."""
    store = ctx.store
    if ctx.backend != "lakebase" or store is None:
        return
    clear_fn = getattr(store, "clear_served_overrides", None)
    if callable(clear_fn):
        clear_fn(ctx.graph_name)


def _select_rule_names(ctx: ServeContext) -> tuple[set[str], set[str]]:
    """Return ``(if_then_names, sparql_names)`` to run for this serve."""
    if_then_names = set(ctx.business_rules.get("if_then") or ())
    sparql_names = set(ctx.business_rules.get("sparql") or ())
    if if_then_names or sparql_names:
        return if_then_names, sparql_names
    # When no explicit subset is configured, run all enabled ontology rules.
    return _enabled_domain_rule_names(ctx.domain)


def _summarize_serve_rules(
    ctx: ServeContext,
    result: Any,
    total_selected: int,
    inserted: int,
    hidden: int,
    progress_pct: int,
) -> Dict[str, Any]:
    """Build the serve summary (counts, per-rule details, errors) and report it."""
    errors = _collect_errors(result.stats or {})
    rule_details = list((result.stats or {}).get("rule_details") or [])
    summary: Dict[str, Any] = {
        "rules_selected": total_selected,
        "inferred_count": inserted,
        "removed_count": hidden,
        "skipped": False,
    }
    if rule_details:
        summary["details"] = rule_details
    if errors:
        summary["errors"] = errors
        logger.warning(
            "Serve business rules for %s finished with errors: %s",
            ctx.graph_name,
            "; ".join(errors),
        )
    logger.info(
        "Applied %d serve business rule(s) on %s (%s): +%d inferred, -%d removed",
        total_selected,
        ctx.graph_name,
        ctx.backend,
        inserted,
        hidden,
    )
    ctx.report(
        progress_pct,
        f"Applied {total_selected} business rule(s): +{inserted} inferred, -{hidden} removed",
        step=STEP_RULES,
    )
    return summary


def _resolve_rule_ontology(ctx: ServeContext) -> Optional[Dict[str, Any]]:
    """Enrich the ontology with live attributes of virtual entities when present."""
    if ctx.settings is None:
        return None
    try:
        from back.objects.digitaltwin.node.VirtualEntityService import (
            VirtualEntityService,
        )

        return VirtualEntityService.rule_ontology(ctx.domain, ctx.settings)
    except Exception as exc:  # noqa: BLE001
        logger.warning("serve rules: virtual rule_ontology unavailable: %s", exc)
        return None


def _has_virtual_entities(domain: Any, rule_ontology: Optional[Dict[str, Any]]) -> bool:
    ont = rule_ontology
    if not isinstance(ont, dict):
        ont = getattr(domain, "ontology", None)
    if not isinstance(ont, dict):
        return False
    return any(
        isinstance(c, dict) and bool(c.get("reference"))
        for c in (ont.get("classes") or [])
    )


def _resolve_eval_store(
    ctx: ServeContext, rule_ontology: Optional[Dict[str, Any]]
) -> Any:
    """Choose the store that evaluates rule queries.

    Always prefer the Databricks SQL Warehouse (``_CleanLakehouseRuleStore``)
    when ``ctx.client`` and the Lakehouse ``…_data`` table are available:
    - On Lakebase, Postgres lacks a ``(predicate, object)`` index (only
      ``object_hash`` is indexed), so self-join rule queries do full table
      scans; evaluating on the SQL Warehouse is orders of magnitude faster.
    - On Lakehouse, querying ``…_data`` directly avoids the ``…_graph`` view's
      ``LEFT ANTI JOIN …_overrides`` overhead (overrides were just cleared).
    - ``…_virtual`` is unioned only when the ontology actually references
      virtual entities.
    """
    if ctx.client is None:
        return ctx.store
    from back.core.graphdb.delta import _table_naming

    data_fqn = _table_naming.data_table_fqn(ctx.domain, ctx.settings)
    if not data_fqn:
        return ctx.store

    virtual_fqn: Optional[str] = None
    if _has_virtual_entities(ctx.domain, rule_ontology):
        virtual_fqn = _table_naming.virtual_view_fqn(ctx.domain, ctx.settings) or None

    logger.info(
        "Evaluating serve business rules for %s via Lakehouse (%s%s) "
        "before writing to %s",
        ctx.graph_name,
        data_fqn,
        f" UNION ALL {virtual_fqn}" if virtual_fqn else "",
        ctx.backend,
    )
    return _CleanLakehouseRuleStore(ctx.client, data_fqn, virtual_fqn)


_LAKEBASE_SERVE_BATCH_SIZE = 20_000
_LAKEHOUSE_SERVE_BATCH_SIZE = 10_000


def _write_inferred(ctx: ServeContext, rows: List[Dict[str, str]]) -> int:
    if not rows:
        return 0
    if ctx.backend == "neo4j":
        return int(ctx.store.insert_triples(ctx.graph_name, rows, derived=True) or 0)
    batch_size = (
        _LAKEBASE_SERVE_BATCH_SIZE
        if ctx.backend == "lakebase"
        else _LAKEHOUSE_SERVE_BATCH_SIZE
    )
    return int(
        ctx.store.insert_triples(
            ctx.graph_name, rows, batch_size=batch_size, origin=ORIGIN_REASONING
        )
        or 0
    )


def _write_removals(ctx: ServeContext, rows: List[Dict[str, str]]) -> int:
    if not rows:
        return 0
    if ctx.backend == "neo4j":
        return int(ctx.store.delete_triples(ctx.graph_name, rows) or 0)
    kwargs: Dict[str, Any] = {"origin": ORIGIN_REASONING}
    if ctx.backend == "lakebase":
        kwargs["batch_size"] = _LAKEBASE_SERVE_BATCH_SIZE
    return int(ctx.store.delete_triples(ctx.graph_name, rows, **kwargs) or 0)


def _enabled_domain_rule_names(domain: Any) -> tuple[set[str], set[str]]:
    """Return ``(if_then_names, sparql_names)`` for all enabled rules on *domain*."""
    ontology = getattr(domain, "ontology", None)
    if not isinstance(ontology, dict):
        data = getattr(domain, "_data", None)
        ontology = data.get("ontology", {}) if isinstance(data, dict) else {}
    raw_if_then = getattr(domain, "if_then_rules", None) or ontology.get("if_then_rules") or []
    raw_sparql = getattr(domain, "sparql_rules", None) or ontology.get("sparql_rules") or []
    if_then = {
        str(r.get("name") or "").strip()
        for r in raw_if_then
        if isinstance(r, dict) and r.get("enabled", True) and str(r.get("name") or "").strip()
    }
    sparql = {
        str(r.get("name") or "").strip()
        for r in raw_sparql
        if isinstance(r, dict) and r.get("enabled", True) and str(r.get("name") or "").strip()
    }
    return if_then, sparql


def _collect_errors(stats: Dict[str, Any]) -> List[str]:
    errors: List[str] = []
    for key in (
        "tbox_error",
        "graph_error",
        "if_then_error",
        "if_then_error_details",
        "sparql_rules_error",
        "sparql_rules_error_details",
    ):
        val = str(stats.get(key) or "").strip()
        if val:
            errors.append(val)
    return errors
