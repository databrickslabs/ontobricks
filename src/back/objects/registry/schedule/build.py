"""Scheduled Knowledge Graph build.

The same Lakehouse build the interactive Build runs (R2RML view, ``…_data``
table or pass-through view, effective-graph views, companions), executed
headless. Every version builds on the Lakehouse; serving a PUBLISHED version
from Lakebase or Neo4j is a separate scheduled ``serve_refresh``.

The Delta pipeline owns the TaskManager task and the build-run trace, so this
type is registered with ``delegates_task_lifecycle``. The persisted
``drop_existing`` option is kept for older schedule configs but no longer
changes behaviour (builds are always full).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict

from back.core.errors import InfrastructureError, ValidationError
from back.core.logging import get_logger

from back.objects.registry.schedule.TaskContext import TaskContext

logger = get_logger(__name__)


def normalize_config(config: Dict[str, Any]) -> Dict[str, Any]:
    cfg = config or {}
    return {
        "drop_existing": bool(cfg.get("drop_existing", True)),
        # Re-serve a PUBLISHED version to Lakebase / Neo4j after a good build.
        "auto_refresh_served": bool(cfg.get("auto_refresh_served", False)),
    }


def _persist_domain_metadata(svc, domain, version: str, build_ts: str, domain_name: str):
    """Stamp last_build and write the domain doc via the active store."""
    domain.last_build = build_ts
    try:
        domain_data = domain.export_for_save()
        w_ok, w_msg = svc._store.write_version(domain_name, version, domain_data)
        if w_ok:
            logger.info(
                "Scheduled build [%s]: stamped last_build=%s in registry",
                domain_name,
                build_ts,
            )
        else:
            logger.error(
                "Scheduled build [%s]: write_version returned failure: %s",
                domain_name,
                w_msg,
            )
    except Exception as save_exc:  # noqa: BLE001
        logger.warning(
            "Scheduled build [%s]: could not stamp last_build: %s",
            domain_name,
            save_exc,
        )


def run(ctx: TaskContext) -> None:
    """Rebuild the domain's Lakehouse graph (the task lifecycle is delegated)."""
    from back.core.graphdb.GraphDBFactory import GraphDBFactory
    from back.core.helpers import (
        effective_databricks_table,
        effective_view_table,
        resolve_warehouse_id,
    )
    from back.objects.digitaltwin.build._databricks_triplestore_build import (
        run_databricks_triplestore_build,
    )
    from shared.config.constants import DEFAULT_BASE_URI

    domain_name = ctx.domain_name
    ctx.progress(5, "Loading context from registry...")
    domain = ctx.domain
    version = ctx.loaded_version

    if GraphDBFactory.resolve_build_mode(domain) == "none":
        raise ValidationError("This version is ontology-only: there is no graph to build")

    view_table = effective_view_table(domain, ctx.settings)
    data_table = effective_databricks_table(domain, ctx.settings)
    if len((view_table or "").split(".")) != 3:
        raise ValidationError(f"View not fully qualified: {view_table}")
    if len((data_table or "").split(".")) != 3:
        raise ValidationError("Delta data table FQN could not be resolved")
    r2rml = domain.get_r2rml()
    if not r2rml:
        raise ValidationError("No R2RML mapping available")
    warehouse_id = resolve_warehouse_id(domain, ctx.settings)
    if not warehouse_id:
        raise InfrastructureError("No SQL warehouse configured")

    from back.objects.digitaltwin import VirtualEntityService
    from back.objects.digitaltwin.TwinResolve import TwinResolve

    virtual_sources = VirtualEntityService.resolve_sources(
        domain,
        ctx.settings,
        load_source=lambda name: TwinResolve.detach_from_service(
            ctx.registry_service, name
        ),
    )

    run_databricks_triplestore_build(
        ctx.tm,
        ctx.task_id,
        domain,
        ctx.settings,
        ctx.snapshot,
        ctx.host,
        ctx.token,
        warehouse_id,
        view_table,
        data_table,
        r2rml,
        domain.assignment,
        domain.ontology,
        domain.ontology.get("base_uri", DEFAULT_BASE_URI),
        build_kind="scheduled",
        virtual_sources=virtual_sources,
    )

    from back.core.task_manager import TaskStatus

    task = ctx.tm.get_task(ctx.task_id) if ctx.tm else None
    if task is not None and task.status == TaskStatus.COMPLETED:
        _persist_domain_metadata(
            ctx.registry_service,
            domain,
            version,
            ctx.run_ts or datetime.now(timezone.utc).isoformat(),
            domain_name,
        )
        if (ctx.config or {}).get("auto_refresh_served"):
            _refresh_served_after_build(ctx, domain)


def _refresh_served_after_build(ctx: TaskContext, domain) -> None:
    """Re-serve a PUBLISHED version from the freshly built graph (best effort).

    A refresh failure never fails the build: the previous served data stays
    online and the error is recorded on the version's serve state.
    """
    from back.core.graphdb.GraphDBFactory import GraphDBFactory
    from back.objects.registry.ServeRun import ServeRun

    status = str((domain.info or {}).get("status") or "DRAFT").upper()
    backend, overrides = GraphDBFactory.resolve_serve_target(domain)
    if status != "PUBLISHED" or backend not in ("lakebase", "neo4j"):
        return
    try:
        ServeRun.execute_exclusive(
            ctx, backend=backend, overrides=overrides, refresh=True
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Scheduled build [%s]: serve refresh to %s failed: %s",
            ctx.domain_name,
            backend,
            exc,
        )
