"""Scheduled Serve refresh.

Re-projects a PUBLISHED version's Lakehouse graph to its serving backend
(Lakebase / Neo4j) after the scheduled Knowledge Graph build, or rebuilds the
search companions for the in-place Lakehouse backend. A failure keeps the
previously served data online.
"""

from __future__ import annotations

from typing import Any, Dict

from back.core.errors import ValidationError
from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.graphdb.serve_config import (
    normalize_domain_backend_info,
    serve_business_rules,
)

from back.objects.registry.schedule.RunOutcome import RunOutcome
from back.objects.registry.schedule.TaskContext import TaskContext

_STATUS_PUBLISHED = "PUBLISHED"


def normalize_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """Serve refresh takes no type-specific options (the target is the version's)."""
    del config
    return {}


def run(ctx: TaskContext) -> RunOutcome:
    """Re-serve the scheduled domain version from its Lakehouse graph."""
    from back.objects.registry.ServeRun import ServeRun

    ctx.progress(5, "Loading context from registry...")
    domain = ctx.domain
    status = str((domain.info or {}).get("status") or "DRAFT").upper()
    if status != _STATUS_PUBLISHED:
        raise ValidationError(
            f"Serve refresh needs a PUBLISHED version (this one is {status})"
        )
    if GraphDBFactory.resolve_build_mode(domain) == "none":
        raise ValidationError("This version is ontology-only: there is no graph to serve")
    backend, overrides = GraphDBFactory.resolve_serve_target(domain)
    if backend == "none":
        raise ValidationError("This version has no serving backend")
    norm_cfg = normalize_domain_backend_info(domain.info or {})["serve_config"]
    business_rules = serve_business_rules(norm_cfg)

    result = ServeRun.execute_exclusive(
        ctx,
        backend=backend,
        overrides=overrides,
        business_rules=business_rules,
        refresh=True,
    )
    return RunOutcome(
        status="success",
        message=f"Served to {backend}",
        count=int(result.get("triple_count") or result.get("triples") or 0),
        task_result={"backend": backend, **result},
    )
