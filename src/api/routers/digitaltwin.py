"""
Knowledge Graph External REST API

Provides programmatic access to the triple store: status, insights,
build trigger, and triple retrieval.

Domain registry listing, versions, design status, and artifacts (OWL, R2RML, Spark SQL) live under
``/api/v1/domains`` and ``/api/v1/domain/...`` (see ``api.routers.domains``).

All endpoints accept an optional domain query parameter (``domain_name``,
with legacy alias ``project_name``). When supplied the API loads the named
domain from the registry instead of relying on the current browser session.
An optional version parameter (``domain_version``, legacy ``project_version``)
targets a specific version; when omitted, the latest version is used.

Use ``GET /api/v1/domain/versions?domain_name=...`` to discover available versions.
"""

import time

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AliasChoices, BaseModel, Field
from typing import Any, Dict, List, Optional

from back.core.logging import get_logger
from back.core.errors import ValidationError, NotFoundError, InfrastructureError
from api.constants import DEFAULT_BASE_URI
from back.objects.session import SessionManager, get_session_manager
from shared.config.settings import get_settings, Settings
from back.core.graphdb import get_graphdb
from back.core.graphdb.search_cache import (
    apply_search_cache_to_store,
    parse_cache_param,
    search_cache_usage,
)
from back.core.helpers import (
    get_triplestore_sql_credentials,
    get_databricks_client,
    sql_escape,
    effective_databricks_table,
    effective_view_table,
    effective_graph_name,
    effective_graph_query_table,
    run_blocking,
)
from back.objects.digitaltwin.cache.TwinStoreCache import TwinStoreCache
from back.objects.digitaltwin import (
    CohortService,
    DigitalTwin,
    DomainSnapshot,
    NodeContextService,
    NodeShaclResponse,
    NodeShaclService,
    VirtualEntityService,
)
from back.objects.digitaltwin.TwinGraphAccess import TwinGraphAccess
from back.objects.ontology.Enumeration import Enumeration

# Tests may patch ``api.routers.digitaltwin`` for registry resolution helpers.
_resolve_registry = DigitalTwin.resolve_registry
_extract_local_id = DigitalTwin.extract_local_id
_expand_uri_aliases = DigitalTwin.expand_uri_aliases
# Re-exported for tests that assert against the RDF type constant.
_RDF_TYPE = NodeContextService.RDF_TYPE

logger = get_logger(__name__)

router = APIRouter()


def assert_public_graph_read(request, domain, settings) -> None:
    """Team gate for the public graph-read surface (see ``_graph_access``).

    Imported lazily to avoid an import cycle: this external (Block A) module
    is imported *by* the ``api.routers.internal`` package during its own
    initialization, so a top-level import of the internal gate would recurse.
    """
    from api.routers.internal._graph_access import (
        assert_public_graph_read as _impl,
    )

    _impl(request, domain, settings)


def assert_public_graph_write(request, domain, settings) -> None:
    """Builder gate for public routes that write to the graph (lazy import, see above)."""
    from api.routers.internal._graph_access import (
        assert_public_graph_write as _impl,
    )

    _impl(request, domain, settings)

# Short-TTL, in-process cache for ``GET /stats`` results keyed by the graph
# query table. Triple-store stats only change on a build, so a small TTL
# removes the 3–4 full-table aggregate scans from repeated read-only tool
# calls (e.g. an agent probing ``list_entity_types`` several times) while
# staying fresh within a working session.
_STATS_CACHE_TTL_SECONDS = 60
_stats_cache: Dict[str, Dict[str, Any]] = {}


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------


class StatusResponse(BaseModel):
    success: bool
    view_table: Optional[str] = None
    graph_name: Optional[str] = None
    has_data: bool = False
    count: int = 0
    count_kind: Optional[str] = Field(
        None,
        description=(
            "'exact' when count is the real triple count, 'exists_only' when the "
            "graph has rows but no count is available, 'empty' when it has none."
        ),
    )
    last_modified: Optional[str] = None
    reason: Optional[str] = None
    message: Optional[str] = None


class EntityTypeStat(BaseModel):
    uri: str
    count: int


class PredicateStat(BaseModel):
    uri: str
    count: int


class StatsResponse(BaseModel):
    success: bool
    total_triples: int = 0
    distinct_subjects: int = 0
    distinct_predicates: int = 0
    entity_types: List[EntityTypeStat] = []
    top_predicates: List[PredicateStat] = []
    label_count: int = 0
    type_assertion_count: int = 0
    relationship_count: int = 0
    inferred_triples: int = 0
    message: Optional[str] = None


class BuildRequest(BaseModel):
    build_mode: str = Field(
        "incremental",
        description="'incremental' (detect changes, apply diff) or 'full' (drop and recreate)",
    )
    drop_existing: bool = Field(
        False, description="Deprecated: use build_mode='full' instead"
    )


class BuildStartedResponse(BaseModel):
    success: bool
    task_id: Optional[str] = None
    message: Optional[str] = None


class TaskProgressResponse(BaseModel):
    """Generic task-polling response used by all async task endpoints."""

    success: bool
    task_id: str
    status: str = Field(
        ..., description="pending | running | completed | failed | cancelled"
    )
    progress: int = Field(0, ge=0, le=100)
    message: Optional[str] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None


BuildProgressResponse = TaskProgressResponse


def _poll_task(task_id: str) -> TaskProgressResponse:
    """Shared helper: look up a task and return its progress response."""
    from back.core.task_manager import get_task_manager

    task = get_task_manager().get_task(task_id)
    if not task:
        raise NotFoundError("Task not found")
    return TaskProgressResponse(
        success=True,
        task_id=task.id,
        status=task.status,
        progress=task.progress or 0,
        message=task.message or "",
        result=task.result,
        error=task.error,
    )


class TripleRow(BaseModel):
    subject: str
    predicate: str
    object: str


class TriplesResponse(BaseModel):
    success: bool
    triples: List[TripleRow] = []
    count: int = 0
    total: Optional[int] = None
    message: Optional[str] = None


class FindResponse(BaseModel):
    success: bool
    seed_count: int = Field(
        0, description="Number of entities matching the initial search"
    )
    depth: int = Field(1, description="Traversal depth used")
    triples: List[TripleRow] = []
    count: int = Field(0, description="Triples returned in this page")
    total: int = Field(0, description="Total triples found across all pages")
    has_more: bool = Field(
        False, description="Whether more triples exist beyond this page"
    )
    limit: int = Field(1000, description="Page size used")
    offset: int = Field(0, description="Offset used")
    entity_count: int = 0
    message: Optional[str] = None
    cache_used: bool = Field(
        False, description="Whether adjacency/entity-search companions were read"
    )
    cache_mode: str = Field(
        "auto",
        description="Resolved cache mode: auto, force_on, or force_off",
    )


class NodeContextDataset(BaseModel):
    fullName: str
    type: Optional[str] = None
    key_column: Optional[str] = None
    key_column_missing: Optional[bool] = None
    description: Optional[str] = None
    rows: Optional[List[Dict[str, Any]]] = None


class NodeContextBridge(BaseModel):
    target_domain: str
    target_domain_description: str = ""
    target_class_name: str
    target_class_uri: str = ""
    label: str = ""
    entities: Optional[List[Dict[str, Any]]] = None


class NodeContextAction(BaseModel):
    """A class action: Unity Catalog function or Databricks Job.

    UC functions take exactly one parameter (entity ID). Jobs are identified
    as ``job:<job_id>`` and must declare an ``entity_id`` job parameter.
    """

    fullName: str
    function: str = ""
    description: Optional[str] = None
    returns_table: bool = False
    kind: Optional[str] = None
    job_id: Optional[int] = None
    job_name: Optional[str] = None


class NodeContextBusinessRule(BaseModel):
    """A IF-THEN rule declared on the node's ontology class, runnable on the node."""

    name: str
    description: Optional[str] = None
    antecedent: str = ""
    consequent: str = ""


class NodeContextVirtualAttribute(BaseModel):
    name: str
    column: str = ""
    label: str = ""
    dataType: Optional[str] = None


class NodeContextVirtualAttributeGroup(BaseModel):
    """The virtual attributes produced by one Unity Catalog function.

    ``values`` is absent until the caller asks for the computation; the
    declaration is always available.
    """

    fullName: str
    function: str = ""
    description: Optional[str] = None
    returns_table: bool = False
    attributes: List[NodeContextVirtualAttribute] = []
    values: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    message: Optional[str] = None


class NodeContextResponse(BaseModel):
    success: bool
    entity_uri: str = ""
    entity_local_id: str = ""
    class_name: Optional[str] = None
    datasets: Optional[List[NodeContextDataset]] = None
    dataset: Optional[NodeContextDataset] = None
    bridges: Optional[List[NodeContextBridge]] = None
    actions: Optional[List[NodeContextAction]] = None
    business_rules: Optional[List[NodeContextBusinessRule]] = None
    virtual_attributes: Optional[List[NodeContextVirtualAttributeGroup]] = None
    dashboard: Optional[Dict[str, Any]] = None
    shacl_shape_count: Optional[int] = None
    message: Optional[str] = None


class NodeActionRequest(BaseModel):
    entity_uri: str = Field(..., description="Instance URI of the node to act on")
    action_full_name: str = Field(
        ...,
        description="UC function FQN (catalog.schema.function) or job:<job_id>",
    )
    domain_name: Optional[str] = Field(None, description="Context name in the registry")
    domain_version: Optional[str] = Field(None, description="Context version to load")
    registry_catalog: Optional[str] = None
    registry_schema: Optional[str] = None
    registry_volume: Optional[str] = None


class NodeActionResponse(BaseModel):
    success: bool
    entity_uri: str = ""
    entity_local_id: str = ""
    class_name: Optional[str] = None
    action: Optional[str] = None
    kind: Optional[str] = None
    returns_table: bool = False
    rows: Optional[List[Dict[str, Any]]] = None
    task_id: Optional[str] = None
    run_id: Optional[int] = None
    run_state: Optional[str] = None
    run_page_url: Optional[str] = None
    message: Optional[str] = None


class NodeBusinessRuleRequest(BaseModel):
    entity_uri: str = Field(..., description="Instance URI of the node to apply the rule to")
    rule: str = Field(..., description="Name of an IF-THEN business rule declared on the class")
    domain_name: Optional[str] = Field(None, description="Context name in the registry")
    domain_version: Optional[str] = Field(None, description="Context version to load")
    registry_catalog: Optional[str] = None
    registry_schema: Optional[str] = None
    registry_volume: Optional[str] = None


class InferredTripleOut(BaseModel):
    subject: str
    predicate: str
    object: str


class NodeBusinessRuleResponse(BaseModel):
    success: bool
    entity_uri: str = ""
    entity_local_id: str = ""
    class_name: Optional[str] = None
    rule: Optional[str] = None
    graph_target: str = "live"
    inferred_count: int = 0
    materialized_count: int = 0
    triples: List[InferredTripleOut] = []
    truncated: bool = False
    message: Optional[str] = None


class DataQualityRequest(BaseModel):
    category: Optional[str] = Field(
        None, description="Filter shapes by category (e.g. 'cardinality', 'value')"
    )
    backend: str = Field(
        "view",
        deprecated=True,
        description=(
            "Deprecated and ignored. Checks always run as SQL against the "
            "triple-store VIEW, which every graph engine builds."
        ),
    )


class DataQualityStartedResponse(BaseModel):
    success: bool
    task_id: Optional[str] = None
    shape_count: int = 0
    message: Optional[str] = None


class InferenceRequest(BaseModel):
    tbox: bool = Field(True, description="Run T-Box (OWL 2 RL) inference")
    if_then: bool = Field(True, description="Run IF-THEN rule execution")
    graph: bool = Field(True, description="Run graph-structural reasoning")
    constraints: bool = Field(True, description="Run constraint checks")
    sparql_rules: bool = Field(
        False, description="Run SPARQL CONSTRUCT inference rules"
    )
    append_graph: bool = Field(
        False,
        description="Append inferred triples to the knowledge graph after inference completes",
    )
    materialize: bool = Field(
        False, description="Write inferred triples to a Delta table"
    )
    materialize_table: Optional[str] = Field(
        None,
        description="Fully-qualified table name for materialization (catalog.schema.table)",
    )


class InferenceStartedResponse(BaseModel):
    success: bool
    task_id: Optional[str] = None
    message: Optional[str] = None


class InferenceResultResponse(BaseModel):
    success: bool
    inferred_count: int = 0
    violations_count: int = 0
    reasoning: Optional[Dict[str, Any]] = None
    message: Optional[str] = None


# ---------------------------------------------------------------------------
# GET /registry  — stateless registry discovery for external clients (MCP)
# ---------------------------------------------------------------------------


@router.get(
    "/registry",
    summary="Get registry configuration",
    description="Return the context registry location (catalog.schema.volume). "
    "Reads from the current session if available, otherwise from "
    "environment variables (REGISTRY_CATALOG, REGISTRY_SCHEMA, REGISTRY_VOLUME).",
)
async def dt_registry(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    reg = DigitalTwin.resolve_registry(session_mgr, settings)
    catalog, schema, volume = reg["catalog"], reg["schema"], reg["volume"]
    return {
        "catalog": catalog,
        "schema": schema,
        "volume": volume,
        "configured": bool(catalog and schema),
    }


# ---------------------------------------------------------------------------
# GET /status
# ---------------------------------------------------------------------------


@router.get(
    "/status",
    response_model=StatusResponse,
    summary="Triple store status",
    description="Check whether the triple store is configured, which backend is used, "
    "and how many triples it currently contains.",
)
async def dt_status(
    request: Request,
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
        read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    view_table = effective_view_table(domain, settings).strip()
    graph_name = effective_graph_name(domain)

    graph_store = get_graphdb(domain, settings)
    if not graph_store:
        return StatusResponse(
            success=True,
            view_table=view_table,
            graph_name=graph_name,
            reason="Graph backend not configured",
        )

    query_table = effective_graph_query_table(domain, settings, store=graph_store)

    try:
        if not graph_store.table_exists(query_table):
            return StatusResponse(
                success=True,
                view_table=view_table,
                graph_name=graph_name,
                reason="Graph does not exist yet",
            )
        if TwinStoreCache(domain).is_confirmed_never_built(settings):
            return StatusResponse(
                success=True,
                view_table=view_table,
                graph_name=graph_name,
                reason="This version has not been built yet",
            )
        status = graph_store.get_status(query_table)
        count = status.get("count", 0)
        last_mod = status.get("last_modified")
        return StatusResponse(
            success=True,
            view_table=view_table,
            graph_name=graph_name,
            has_data=bool(status.get("has_data", count > 0)),
            count=count,
            count_kind=status.get("count_kind", "exact"),
            last_modified=str(last_mod) if last_mod else None,
        )
    except Exception as e:
        logger.exception("dt_status failed: %s", e)
        raise InfrastructureError(
            "Knowledge Graph status check failed", detail=str(e)
        ) from e


def _graph_read_table(
    domain,
    settings,
    store,
    include_inferred,
    simulation_id,
    backend=None,
) -> str:
    """Live inferred/asserted graph, a ready sandbox, or the R2RML view."""
    if backend == "view" and not TwinGraphAccess.sandbox_id(simulation_id):
        return effective_view_table(domain, settings).strip()
    return TwinGraphAccess.graph_query_table(
        domain,
        settings,
        store=store,
        include_inferred=include_inferred,
        simulation_id=simulation_id,
    )


# ---------------------------------------------------------------------------
# GET /stats
# ---------------------------------------------------------------------------


@router.get(
    "/stats",
    response_model=StatsResponse,
    summary="Triple store insights",
    description="Return content statistics: entity type breakdown, predicate counts, "
    "label/relationship totals.",
)
async def dt_stats(
    request: Request,
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    include_inferred: bool = True,
    simulation_id: Optional[str] = None,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
        read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    graph_name = effective_graph_name(domain)

    if not graph_name:
        raise ValidationError("Graph name not configured")

    store = get_graphdb(domain, settings)
    if not store:
        raise ValidationError("Graph backend not configured")

    query_table = _graph_read_table(
        domain, settings, store, include_inferred, simulation_id
    )

    cached = _stats_cache.get(query_table)
    if cached and (time.monotonic() - cached["_ts"]) < _STATS_CACHE_TTL_SECONDS:
        logger.info("dt_stats: cache hit for %s", query_table)
        return cached["resp"]

    def _compute_stats() -> StatsResponse:
        stats = store.get_aggregate_stats(query_table)
        total = stats["total"]
        type_cnt = stats["type_assertion_count"]
        lbl = stats["label_count"]

        entity_rows = store.get_type_distribution(query_table)
        pred_rows = store.get_predicate_distribution(query_table)

        return StatsResponse(
            success=True,
            total_triples=total,
            distinct_subjects=stats["distinct_subjects"],
            distinct_predicates=stats["distinct_predicates"],
            entity_types=[
                EntityTypeStat(uri=r["type_uri"], count=int(r["cnt"]))
                for r in entity_rows
            ],
            top_predicates=[
                PredicateStat(uri=r["predicate"], count=int(r["cnt"]))
                for r in pred_rows
            ],
            label_count=lbl,
            type_assertion_count=type_cnt,
            relationship_count=max(total - type_cnt - lbl, 0),
            inferred_triples=store.get_inferred_triple_count(query_table),
        )

    try:
        t0 = time.perf_counter()
        # Run the (blocking) SQL off the event loop so a slow scan does not
        # stall other concurrent MCP tool calls.
        resp = await run_blocking(_compute_stats)
        logger.info(
            "dt_stats: computed for %s in %.0fms",
            query_table,
            (time.perf_counter() - t0) * 1000,
        )
        _stats_cache[query_table] = {"resp": resp, "_ts": time.monotonic()}
        return resp
    except Exception as e:
        logger.exception("dt_stats failed: %s", e)
        raise InfrastructureError(
            "Triple store stats retrieval failed", detail=str(e)
        ) from e


# ---------------------------------------------------------------------------
# POST /build
# ---------------------------------------------------------------------------


def _validate_api_build(domain, settings):
    """Resolve and validate everything an API build needs before it is queued."""
    from back.core.graphdb.GraphDBFactory import GraphDBFactory

    if GraphDBFactory.resolve_build_mode(domain) == "none":
        raise ValidationError(
            "This version is ontology-only (build mode 'none'): "
            "there is no graph to build"
        )
    view_table = effective_view_table(domain, settings).strip()
    data_table = effective_databricks_table(domain, settings)
    if not view_table:
        raise ValidationError("View location not configured")
    if len(view_table.split(".")) != 3:
        raise ValidationError("View must be fully qualified: catalog.schema.view_name")
    if len((data_table or "").split(".")) != 3:
        raise ValidationError("Delta data table FQN could not be resolved")

    domain.ensure_generated_content()
    r2rml = domain.get_r2rml()
    if not r2rml:
        raise ValidationError("No R2RML mapping available")

    host, token, warehouse_id = get_triplestore_sql_credentials(domain, settings)
    if not host or not token:
        raise ValidationError("Databricks not configured")
    if not warehouse_id:
        raise ValidationError("No SQL warehouse configured")

    base_uri = domain.ontology.get("base_uri", DEFAULT_BASE_URI)
    return view_table, data_table, r2rml, base_uri, host, token, warehouse_id


@router.post(
    "/build",
    response_model=BuildStartedResponse,
    summary="Start a Knowledge Graph build",
    description="Generate all triples from the current ontology + mapping configuration "
    "and write them to the configured triple store backend. "
    "Returns a `task_id` that can be polled via `GET /build/{task_id}`.",
)
async def dt_build(
    body: BuildRequest = BuildRequest(),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    import threading
    from back.core.task_manager import get_task_manager

    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    from back.core.graphdb.GraphDBFactory import GraphDBFactory
    from back.objects.digitaltwin.build._databricks_triplestore_build import (
        run_databricks_triplestore_build,
    )

    view_table, data_table, r2rml, base_uri, host, token, warehouse_id = (
        _validate_api_build(domain, settings)
    )
    snap = DomainSnapshot(domain)
    virtual_sources = await run_blocking(
        VirtualEntityService.resolve_sources,
        domain,
        settings,
        load_source=lambda name: DigitalTwin.load_detached_domain(
            name, session_mgr, settings
        ),
    )

    builder = GraphDBFactory.get_builder(domain, settings, engine="delta")
    tm = get_task_manager()
    task = tm.create_task(
        name="Knowledge Graph Build (API)",
        task_type="triplestore_sync",
        steps=builder.build_steps(
            GraphDBFactory.resolve_lakehouse_materialization(domain, settings)
        ),
    )

    def _run():
        run_databricks_triplestore_build(
            tm,
            task.id,
            domain,
            settings,
            snap,
            host,
            token,
            warehouse_id,
            view_table,
            data_table,
            r2rml,
            domain.assignment,
            domain.ontology,
            base_uri,
            build_kind="api",
            virtual_sources=virtual_sources,
        )

    threading.Thread(target=_run, daemon=True).start()
    return BuildStartedResponse(success=True, task_id=task.id, message="Build started")


# ---------------------------------------------------------------------------
# GET /build/{task_id}
# ---------------------------------------------------------------------------


@router.get(
    "/build/{task_id}",
    response_model=BuildProgressResponse,
    summary="Poll build progress",
    description="Check the progress of a previously started build. "
    "Returns status, progress percentage, and result when completed.",
)
async def dt_build_progress(task_id: str):
    return _poll_task(task_id)


# ---------------------------------------------------------------------------
# GET /triples/find
# ---------------------------------------------------------------------------


@router.get(
    "/triples/find",
    response_model=FindResponse,
    summary="Find entities and traverse relationships",
    description="Search for entities by type and/or label text, then traverse "
    "their relationships up to N levels deep (BFS graph walk). "
    "Returns all triples discovered during traversal. "
    "Query param ``cache`` (true/false) overrides the context Search cache "
    "switch; omitted uses the context policy.",
)
async def dt_triples_find(
    request: Request,
    entity_type: Optional[str] = None,
    search: Optional[str] = None,
    depth: int = 1,
    limit: int = 1000,
    offset: int = 0,
    cache: Optional[str] = Query(
        None,
        description="true/false: force search companions on or off. "
        "Omitted uses Configuration → Backend → Search cache.",
    ),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    include_inferred: bool = True,
    simulation_id: Optional[str] = None,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    if not entity_type and not search:
        raise ValidationError("Provide at least entity_type or search")
    depth = max(1, min(depth, 10))
    limit = max(1, min(limit, 10000))
    offset = max(0, offset)

    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
        read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    store = get_graphdb(domain, settings)
    if not store:
        raise ValidationError("Graph backend not configured")

    request_cache = parse_cache_param(cache)
    apply_search_cache_to_store(store, domain, request_cache)

    table = _graph_read_table(
        domain, settings, store, include_inferred, simulation_id
    )
    if not table:
        raise ValidationError("Graph name not configured")

    def _run_find() -> FindResponse:
        result = DigitalTwin.find_triples_bfs(
            store,
            table,
            entity_type=entity_type,
            search=search,
            depth=depth,
            limit=limit,
            offset=offset,
        )
        if result.get("message") and not result.get("triples"):
            mode, used = search_cache_usage(store, table)
            return FindResponse(
                success=True,
                seed_count=0,
                depth=depth,
                message=result["message"],
                cache_used=used,
                cache_mode=mode,
            )
        mode, used = search_cache_usage(store, table)
        return FindResponse(
            success=True,
            seed_count=result["seed_count"],
            depth=depth,
            triples=[
                TripleRow(
                    subject=r.get("subject", ""),
                    predicate=r.get("predicate", ""),
                    object=r.get("object", ""),
                )
                for r in result["triples"]
            ],
            count=result["count"],
            total=result["total"],
            has_more=bool(result.get("has_more", False)),
            limit=limit,
            offset=offset,
            entity_count=result["entity_count"],
            cache_used=used,
            cache_mode=mode,
        )

    try:
        t0 = time.perf_counter()
        # BFS traversal + alias expansion + bulk triple fetch are all
        # blocking SQL; run them off the event loop so a dense neighbourhood
        # walk does not stall other concurrent MCP tool calls.
        resp = await run_blocking(_run_find)
        logger.info(
            "dt_triples_find: search=%r type=%r depth=%d → %d triples in %.0fms",
            search,
            entity_type,
            depth,
            resp.total,
            (time.perf_counter() - t0) * 1000,
        )
        return resp
    except (ValidationError, InfrastructureError, NotFoundError):
        raise
    except Exception as e:
        logger.exception("dt_triples_find failed: %s", e)
        raise InfrastructureError("Triple search failed", detail=str(e)) from e


# ---------------------------------------------------------------------------
# GET /triples
# ---------------------------------------------------------------------------


@router.get(
    "/triples",
    response_model=TriplesResponse,
    summary="Retrieve triples",
    description="Query triples from the configured triple store with optional filters. "
    "Supports filtering by entity type, predicate, subject/object text search, "
    "and pagination via limit/offset.",
)
async def dt_triples(
    request: Request,
    subject: Optional[str] = None,
    predicate: Optional[str] = None,
    object: Optional[str] = None,
    entity_type: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 1000,
    offset: int = 0,
    backend: Optional[str] = Query(
        "graph", description="Backend: 'view' or 'graph' (default graph)"
    ),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    include_inferred: bool = True,
    simulation_id: Optional[str] = None,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    assert_public_graph_read(request, domain, settings)
    engine = None if (backend or "graph") == "graph" else backend
    store = get_graphdb(domain, settings, engine=engine)
    if not store:
        raise ValidationError("Backend not configured")

    table = _graph_read_table(
        domain, settings, store, include_inferred, simulation_id, backend=backend
    )
    if not table:
        raise ValidationError("Triple store not configured")

    try:
        conditions = []
        if subject:
            conditions.append(f"subject LIKE '%{sql_escape(subject)}%'")
        if predicate:
            conditions.append(f"predicate = '{sql_escape(predicate)}'")
        if object:
            conditions.append(f"object LIKE '%{sql_escape(object)}%'")
        if entity_type:
            rdf_type = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
            conditions.append(
                f"subject IN (SELECT subject FROM {table} "
                f"WHERE predicate = '{rdf_type}' AND object LIKE '%{sql_escape(entity_type)}%')"
            )
        if search:
            escaped = sql_escape(search)
            conditions.append(
                f"(subject LIKE '%{escaped}%' OR predicate LIKE '%{escaped}%' OR object LIKE '%{escaped}%')"
            )

        total = store.paginated_count(table, conditions)
        rows = store.paginated_triples(table, conditions, limit, offset)

        return TriplesResponse(
            success=True,
            triples=[
                TripleRow(
                    subject=r.get("subject", ""),
                    predicate=r.get("predicate", ""),
                    object=r.get("object", ""),
                )
                for r in rows
            ],
            count=len(rows),
            total=total,
        )
    except Exception as e:
        logger.exception("dt_triples failed: %s", e)
        error_msg = str(e)
        if (
            "TABLE_OR_VIEW_NOT_FOUND" in error_msg
            or "does not exist" in error_msg.lower()
        ):
            raise NotFoundError(f"{table} does not exist. Run build first.") from e
        raise InfrastructureError("Triple retrieval failed", detail=error_msg) from e


# ---------------------------------------------------------------------------
# POST /dataquality/start
# ---------------------------------------------------------------------------


@router.post(
    "/dataquality/start",
    response_model=DataQualityStartedResponse,
    summary="Run data quality checks",
    description="Start SHACL-based data quality checks as an asynchronous task. "
    "Evaluates all enabled SHACL shapes (or a filtered category) against "
    "the triple store and returns a task_id to poll for progress.",
)
async def dt_dataquality_start(
    body: DataQualityRequest = DataQualityRequest(),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    import threading
    from back.core.task_manager import get_task_manager

    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )

    shapes = Enumeration.effective_shapes(domain)
    if body.category:
        shapes = [s for s in shapes if s.get("category") == body.category]
    shapes = [s for s in shapes if s.get("enabled", True)]

    if_then_rules = domain.if_then_rules or []
    ontology_dict = getattr(domain, "ontology", None)
    if not isinstance(ontology_dict, dict):
        ontology_dict = (
            domain._data.get("ontology", {}) if hasattr(domain, "_data") else {}
        )

    if not shapes and not if_then_rules:
        return DataQualityStartedResponse(
            success=False,
            message="No enabled shapes or IF-THEN rules to check"
            + (f" (category={body.category})" if body.category else ""),
        )

    triplestore_table = effective_view_table(domain, settings).strip()
    if not triplestore_table:
        raise ValidationError(
            "The triple-store VIEW is not available. Build the Knowledge Graph first."
        )

    total = len(shapes) + len(if_then_rules)
    domain_snap = DigitalTwin.make_snapshot(domain)

    tm = get_task_manager()
    task = tm.create_task(
        name="Data Quality Checks (API)",
        task_type="dataquality_checks",
        steps=[{"name": "running", "description": f"Running {total} quality checks"}],
    )

    def _run():
        DigitalTwin.run_data_quality_task(
            tm,
            task.id,
            settings,
            domain_snap,
            shapes,
            triplestore_table,
            total,
            if_then_rules=if_then_rules,
            ontology_dict=ontology_dict,
            use_exception_message_on_failure=True,
        )

    threading.Thread(target=_run, daemon=True).start()

    return DataQualityStartedResponse(
        success=True,
        task_id=task.id,
        shape_count=total,
        message=f"Data quality checks started ({total} shapes)",
    )


# ---------------------------------------------------------------------------
# GET /dataquality/{task_id}
# ---------------------------------------------------------------------------


@router.get(
    "/dataquality/{task_id}",
    response_model=TaskProgressResponse,
    summary="Poll data quality progress",
    description="Check the progress of a previously started data quality check. "
    "Returns status, progress percentage, and results when completed.",
)
async def dt_dataquality_progress(task_id: str):
    return _poll_task(task_id)


# ---------------------------------------------------------------------------
# POST /inference/start
# ---------------------------------------------------------------------------


@router.post(
    "/inference/start",
    response_model=InferenceStartedResponse,
    summary="Run inference",
    description="Start OWL 2 RL inference, Simple (IF/THEN, SHACL-AF) rules, "
    "graph reasoning, constraint checking, and Complex (SPARQL CONSTRUCT) "
    "rules as an asynchronous task. "
    "Each phase can be toggled on or off. Optionally append inferred "
    "triples to the knowledge graph via ``append_graph``. "
    "Returns a task_id to poll.",
)
async def dt_inference_start(
    body: InferenceRequest = InferenceRequest(),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    import threading
    from back.core.task_manager import get_task_manager

    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    domain.ensure_generated_content()
    domain_snap = DigitalTwin.make_snapshot(domain)
    if body.materialize:
        from back.objects.digitaltwin.build.TwinInferredMaterialize import (
            TwinInferredMaterialize,
        )

        TwinInferredMaterialize.check_delta_target(
            domain_snap, settings, (body.materialize_table or "").strip()
        )

    options = {
        "tbox": body.tbox,
        "if_then": body.if_then,
        "graph": body.graph,
        "constraints": body.constraints,
        "sparql_rules": body.sparql_rules,
        "append_graph": body.append_graph,
        "materialize": body.materialize,
        "materialize_table": (body.materialize_table or "").strip(),
    }

    tm = get_task_manager()
    task = tm.create_task(
        name="Inference (API)",
        task_type="reasoning",
        steps=[{"name": "running", "description": "Running inference phases"}],
    )

    def _run():
        DigitalTwin.run_inference_task(
            tm,
            task.id,
            settings,
            domain_snap,
            options,
            build_kind="api",
        )

    threading.Thread(target=_run, daemon=True).start()

    enabled = [k for k in ("tbox", "if_then", "graph", "constraints") if options.get(k)]
    return InferenceStartedResponse(
        success=True,
        task_id=task.id,
        message=f"Inference started (phases: {', '.join(enabled)})",
    )


# ---------------------------------------------------------------------------
# GET /inference/results  (registered before {task_id} to avoid path collision)
# ---------------------------------------------------------------------------


@router.get(
    "/inference/results",
    response_model=InferenceResultResponse,
    summary="Get inference results (stub)",
    description="Inference results are not persisted in the context session. "
    "Poll ``GET /digitaltwin/inference/{task_id}`` for the completed run payload.",
)
async def dt_inference_results(
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    _ = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    return InferenceResultResponse(
        success=True,
        message="Inference results are not stored in the session. Use GET /digitaltwin/inference/{task_id} after the run completes.",
        inferred_count=0,
        violations_count=0,
        reasoning=None,
    )


# ---------------------------------------------------------------------------
# GET /inference/{task_id}
# ---------------------------------------------------------------------------


@router.get(
    "/inference/{task_id}",
    response_model=TaskProgressResponse,
    summary="Poll inference progress",
    description="Check the progress of a previously started inference task. "
    "Returns status, progress percentage, and results when completed.",
)
async def dt_inference_progress(task_id: str):
    return _poll_task(task_id)


# ===========================================================================
# Cohort Discovery
# ===========================================================================
#
# Stateless cohort operations on a domain loaded from the registry. Mirrors
# the internal ``/dtwin/cohorts/*`` surface (see
# ``api.routers.internal.dtwin``) without requiring a browser session, and
# scopes by the standard ``domain_name`` / ``domain_version`` query
# parameters used by the rest of this router.
#
# Why under ``/digitaltwin``:
#   The cohort engine writes to the *knowledge graph's* graph store (and
#   optionally a UC Delta table). Grouping the routes here keeps a single
#   resource path for everything that operates on the materialised twin —
#   ``status``, ``stats``, ``triples``, ``inference``, and now ``cohorts``.


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------


class CohortRuleSummary(BaseModel):
    """Compact view of a saved cohort rule (full dict in ``rule``).

    The ``rule`` field carries the full ``CohortRule.to_dict()`` payload so
    callers that need links/compatibility/output don't need a second
    round-trip; the flat fields above are convenience accessors for
    listings.
    """

    id: str
    label: str
    class_uri: str
    enabled: bool = True
    description: str = ""
    rule: Dict[str, Any] = Field(
        default_factory=dict,
        description="Full saved rule payload (links, compatibility, output, ...).",
    )


class CohortRulesResponse(BaseModel):
    """Response for ``GET /cohorts/rules``."""

    success: bool = True
    rules: List[CohortRuleSummary] = []
    count: int = 0


class CohortRuleResponse(BaseModel):
    """Response for ``GET /cohorts/rules/{rule_id}``."""

    success: bool = True
    rule: Dict[str, Any]


class CohortDryRunRequest(BaseModel):
    """Body for ``POST /cohorts/dry-run`` — runs the engine without writing."""

    rule: Dict[str, Any] = Field(
        ...,
        description="Candidate cohort rule (same shape as a saved rule).",
        examples=[
            {
                "id": "candidate",
                "label": "Candidate cohort",
                "class_uri": "http://example.org/onto#Person",
                "links": [],
                "compatibility": [],
                "group_type": "connected",
                "min_size": 2,
            }
        ],
    )


class CohortStatsModel(BaseModel):
    """Engine statistics returned by dry-run."""

    rule_id: str = ""
    class_member_count: int = 0
    survivor_count: int = 0
    edge_count: int = 0
    cohort_count: int = 0
    grouped_member_count: int = 0
    elapsed_ms: int = 0


class CohortDryRunResponse(BaseModel):
    """Response for ``POST /cohorts/dry-run``."""

    success: bool = True
    rule_id: str = ""
    cohorts: List[Dict[str, Any]] = Field(
        default_factory=list,
        description="Discovered cohorts; each member is ``{uri, id, label}``.",
    )
    stats: CohortStatsModel = Field(default_factory=CohortStatsModel)


class CohortMaterializeRequest(BaseModel):
    """Body for ``POST /cohorts/materialize`` — re-run a saved rule."""

    rule_id: str = Field(..., description="Id of the saved cohort rule to run.")
    output_graph: Optional[bool] = Field(
        None,
        description="Override the rule's ``output.graph`` flag for this run "
        "only. ``None`` honours the saved rule.",
    )
    output_uc: Optional[bool] = Field(
        None,
        description="Override the rule's UC-table output for this run only. "
        "``None`` defaults to *write* when the rule has a target configured.",
    )


class CohortMaterializeResponse(BaseModel):
    """Response for ``POST /cohorts/materialize``."""

    success: bool = True
    rule_id: str
    cohort_count: int = 0
    grouped_member_count: int = 0
    elapsed_ms: int = 0
    materialized_triples: int = 0
    uc_rows_written: int = 0
    uc_table: Optional[Dict[str, str]] = None
    materialize_graph_error: Optional[str] = None
    materialize_uc_error: Optional[str] = None


# ---------------------------------------------------------------------------
# Helper — resolve domain + graph store + cohort service for one request
# ---------------------------------------------------------------------------


def _resolve_cohort_context(
    domain_name: Optional[str],
    domain_version: Optional[str],
    registry_catalog: Optional[str],
    registry_schema: Optional[str],
    registry_volume: Optional[str],
    session_mgr: SessionManager,
    settings: Settings,
):
    """Resolve ``(domain, store, graph_name, service)`` for the active request.

    Centralised so every cohort handler reads the same way — load the
    domain from the registry (or session fallback), pick the configured
    graph backend, and bind a ``CohortService``. Mirrors the internal
    ``cohort_engine_context`` dependency used by the in-app router.
    """
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    graph_name = effective_graph_name(domain)
    if not graph_name:
        raise ValidationError("Graph name is not configured")
    store = get_graphdb(domain, settings)
    if not store:
        raise InfrastructureError("Graph backend is not configured")
    query_table = effective_graph_query_table(domain, settings, store=store)
    return domain, store, query_table, CohortService(domain)


# ---------------------------------------------------------------------------
# GET /cohorts/rules — list saved cohort rules
# ---------------------------------------------------------------------------


@router.get(
    "/cohorts/rules",
    response_model=CohortRulesResponse,
    summary="List saved cohort rules",
    description="Return every cohort rule saved on the active context. "
    "Each entry includes the full rule payload so callers can re-run, "
    "preview, or materialise without a second round-trip.",
    tags=["Cohort"],
)
async def dt_cohort_list_rules(
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    rules = CohortService(domain).list_rules()
    summaries = [
        CohortRuleSummary(
            id=str(r.get("id", "")),
            label=str(r.get("label", "") or r.get("id", "")),
            class_uri=str(r.get("class_uri", "")),
            enabled=bool(r.get("enabled", True)),
            description=str(r.get("description", "") or ""),
            rule=r,
        )
        for r in rules
    ]
    return CohortRulesResponse(rules=summaries, count=len(summaries))


# ---------------------------------------------------------------------------
# GET /cohorts/rules/{rule_id} — fetch one saved rule
# ---------------------------------------------------------------------------


@router.get(
    "/cohorts/rules/{rule_id}",
    response_model=CohortRuleResponse,
    summary="Get a saved cohort rule",
    description="Return the full payload for a single saved cohort rule.",
    tags=["Cohort"],
)
async def dt_cohort_get_rule(
    rule_id: str,
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )
    rules = CohortService(domain).list_rules()
    match = next((r for r in rules if r.get("id") == rule_id), None)
    if not match:
        raise NotFoundError(f"Cohort rule '{rule_id}' was not found")
    return CohortRuleResponse(rule=match)


# ---------------------------------------------------------------------------
# POST /cohorts/dry-run — preview a candidate rule without writing
# ---------------------------------------------------------------------------


@router.post(
    "/cohorts/dry-run",
    response_model=CohortDryRunResponse,
    summary="Preview a cohort rule",
    description="Run the cohort engine on a candidate rule and return the "
    "discovered cohorts (with member ``{uri, id, label}``) and engine "
    "statistics. Nothing is persisted.",
    tags=["Cohort"],
)
async def dt_cohort_dry_run(
    body: CohortDryRunRequest,
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    _, store, graph_name, service = _resolve_cohort_context(
        domain_name,
        domain_version,
        registry_catalog,
        registry_schema,
        registry_volume,
        session_mgr,
        settings,
    )
    try:
        result = await run_blocking(service.dry_run, body.rule, store, graph_name)
    except ValueError as exc:
        raise ValidationError("Cohort rule is invalid", detail=str(exc))
    return CohortDryRunResponse(
        rule_id=str(result.get("rule_id", "")),
        cohorts=list(result.get("cohorts", []) or []),
        stats=CohortStatsModel(**(result.get("stats", {}) or {})),
    )


# ---------------------------------------------------------------------------
# POST /cohorts/materialize — re-run a saved rule and write outputs
# ---------------------------------------------------------------------------


@router.post(
    "/cohorts/materialize",
    response_model=CohortMaterializeResponse,
    summary="Materialise a saved cohort rule",
    description="Re-run a saved cohort rule and persist the outputs as "
    "configured by the rule (graph triples, UC Delta table). "
    "Use ``output_graph`` / ``output_uc`` to skip a target for this "
    "run only — the saved rule is unchanged.",
    tags=["Cohort"],
)
async def dt_cohort_materialize(
    body: CohortMaterializeRequest,
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_version", "project_version"),
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(
        None, description="Override registry catalog"
    ),
    registry_schema: Optional[str] = Query(
        None, description="Override registry schema"
    ),
    registry_volume: Optional[str] = Query(
        None, description="Override registry volume"
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    rule_id = (body.rule_id or "").strip()
    if not rule_id:
        raise ValidationError("Missing rule_id")

    domain, store, graph_name, service = _resolve_cohort_context(
        domain_name,
        domain_version,
        registry_catalog,
        registry_schema,
        registry_volume,
        session_mgr,
        settings,
    )

    client = get_databricks_client(domain, settings)
    domain_version_str = getattr(domain, "current_version", "1") or "1"

    def _label_resolver(uris):
        try:
            metadata = store.get_entity_metadata(graph_name, list(uris))
        except Exception as exc:
            logger.debug("Label resolver: entity metadata unavailable: %s", exc)
            return {}
        return {row.get("uri", ""): row.get("label", "") for row in metadata or []}

    try:
        result = await run_blocking(
            service.materialize,
            rule_id,
            store,
            graph_name,
            client,
            str(domain_version_str),
            _label_resolver,
            body.output_graph,
            body.output_uc,
        )
    except NotFoundError:
        raise
    except ValueError as exc:
        raise ValidationError("Cohort rule is invalid", detail=str(exc))

    return CohortMaterializeResponse(
        rule_id=str(result.get("rule_id", rule_id)),
        cohort_count=int(result.get("cohort_count", 0) or 0),
        grouped_member_count=int(result.get("grouped_member_count", 0) or 0),
        elapsed_ms=int(result.get("elapsed_ms", 0) or 0),
        materialized_triples=int(result.get("materialized_triples", 0) or 0),
        uc_rows_written=int(result.get("uc_rows_written", 0) or 0),
        uc_table=result.get("uc_table"),
        materialize_graph_error=result.get("materialize_graph_error"),
        materialize_uc_error=result.get("materialize_uc_error"),
    )


# ---------------------------------------------------------------------------
# GET /nodes/context
# ---------------------------------------------------------------------------


@router.get(
    "/nodes/context",
    response_model=NodeContextResponse,
    response_model_exclude_none=True,
    summary="Complete node context (dataset + bridges + virtual attributes)",
    description="Resolve the ontology class for an entity URI and return linked "
    "dataset metadata (with optional row retrieval), bridge definitions "
    "(with optional cross-context entity traversal) and the virtual attributes "
    "declared on the class (with optional on-demand computation).",
)
async def dt_nodes_context(
    request: Request,
    entity_uri: str = Query(..., description="Full URI of the entity node"),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry",
    ),
    domain_version: Optional[str] = Query(None),
    fetch_dataset_rows: bool = Query(False, description="Fetch rows from the linked UC table/view"),
    dataset_row_limit: int = Query(5, ge=1, le=20, description="Max rows to return (1–20)"),
    follow_bridges: bool = Query(False, description="Traverse bridge target contexts"),
    bridge_depth: int = Query(
        1,
        ge=1,
        le=5,
        description="Bridge traversal depth (BFS hops in the target context graph)",
    ),
    compute_virtual_attributes: bool = Query(
        False,
        description="Run the class's virtual attribute functions and return "
        "their values. Declarations are returned either way.",
    ),
    include_dashboard: bool = Query(
        False,
        description="Resolve the class's linked Databricks AI/BI dashboard "
        "with an entity-bound embed URL.",
    ),
    registry_catalog: Optional[str] = Query(None),
    registry_schema: Optional[str] = Query(None),
    registry_volume: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name, session_mgr, settings,
        registry_catalog, registry_schema, registry_volume,
        domain_version, read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    payload = await NodeContextService.resolve_context(
        domain,
        settings,
        entity_uri=entity_uri,
        session_mgr=session_mgr,
        fetch_dataset_rows=fetch_dataset_rows,
        dataset_row_limit=dataset_row_limit,
        follow_bridges=follow_bridges,
        bridge_depth=bridge_depth,
        compute_virtual_attributes=compute_virtual_attributes,
        include_dashboard=include_dashboard,
        registry_catalog=registry_catalog,
        registry_schema=registry_schema,
        registry_volume=registry_volume,
        context_policy=NodeContextService.resolve_context_policy(domain),
    )
    return NodeContextResponse(**payload)


# ---------------------------------------------------------------------------
# POST /nodes/action
# ---------------------------------------------------------------------------


@router.post(
    "/nodes/action",
    response_model=NodeActionResponse,
    response_model_exclude_none=True,
    summary="Invoke a Unity Catalog function action on a node",
    description="Run one of the ontology class's configured Unity Catalog "
    "function actions against a node. The function receives exactly one "
    "argument: the entity's local ID. Only functions declared on the resolved "
    "class may be invoked.",
)
async def dt_nodes_action(
    payload: NodeActionRequest,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        payload.domain_name, session_mgr, settings,
        payload.registry_catalog, payload.registry_schema, payload.registry_volume,
        payload.domain_version, read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    result = await NodeContextService.invoke_action(
        domain,
        settings,
        entity_uri=payload.entity_uri,
        action_full_name=payload.action_full_name,
        context_policy=NodeContextService.resolve_context_policy(domain),
    )
    return NodeActionResponse(**result)


# ---------------------------------------------------------------------------
# POST /nodes/business-rule
# ---------------------------------------------------------------------------


@router.post(
    "/nodes/business-rule",
    response_model=NodeBusinessRuleResponse,
    response_model_exclude_none=True,
    summary="Trigger an IF-THEN business rule on a node",
    description="Run one of the IF-THEN business rules declared on the node's "
    "ontology class, restricted to that node, and write the inferred triples "
    "to the graph. Requires the Builder role on the context. Only rules "
    "declared on the resolved class may be triggered.",
)
async def dt_nodes_business_rule(
    payload: NodeBusinessRuleRequest,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        payload.domain_name, session_mgr, settings,
        payload.registry_catalog, payload.registry_schema, payload.registry_volume,
        payload.domain_version, read_only=True,
    )
    assert_public_graph_write(request, domain, settings)
    result = await NodeContextService.run_business_rule(
        domain,
        settings,
        entity_uri=payload.entity_uri,
        rule_name=payload.rule,
        context_policy=NodeContextService.resolve_context_policy(domain),
    )
    return NodeBusinessRuleResponse(**result)


# ---------------------------------------------------------------------------
# GET /nodes/shacl
# ---------------------------------------------------------------------------


@router.get(
    "/nodes/shacl",
    response_model=NodeShaclResponse,
    response_model_exclude_none=True,
    summary="Evaluate the SHACL shapes related to a node",
    description="Check every enabled SHACL shape that targets the entity's "
    "class, one of its ancestors, or no class, against that entity only. "
    "Each facet reports pass, fail, not_applicable, not_evaluated or error, "
    "with the values the entity carries on the constrained property. "
    "Read-only; shapes are always read from the context.",
)
async def dt_nodes_shacl(
    request: Request,
    entity_uri: str = Query(..., description="Full URI of the entity node"),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry",
    ),
    domain_version: Optional[str] = Query(None),
    registry_catalog: Optional[str] = Query(None),
    registry_schema: Optional[str] = Query(None),
    registry_volume: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name, session_mgr, settings,
        registry_catalog, registry_schema, registry_volume,
        domain_version, read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    payload = await NodeShaclService.evaluate(domain, settings, entity_uri=entity_uri)
    return NodeShaclResponse(**payload)


# ---------------------------------------------------------------------------
# GET /nodes/virtual-attributes
# ---------------------------------------------------------------------------


class ComputeVirtualAttributesResponse(BaseModel):
    success: bool
    entity_uri: str = ""
    entity_local_id: str = ""
    class_name: Optional[str] = None
    virtual_attributes: Optional[List[NodeContextVirtualAttributeGroup]] = None
    message: Optional[str] = None


@router.get(
    "/nodes/virtual-attributes",
    response_model=ComputeVirtualAttributesResponse,
    response_model_exclude_none=True,
    summary="Compute virtual attributes for a node",
    description="Run the Unity Catalog functions declared as virtual attributes "
    "on the entity's ontology class. Omit *function* to compute every group; "
    "pass a fully qualified name to compute one group only. Each function "
    "receives exactly one argument: the entity's local ID.",
)
async def dt_nodes_virtual_attributes(
    request: Request,
    entity_uri: str = Query(..., description="Full URI of the entity node"),
    function: Optional[str] = Query(
        None,
        description="Fully qualified UC function name (catalog.schema.function). "
        "When omitted, every virtual attribute group on the class is computed.",
    ),
    domain_name: Optional[str] = Query(
        None,
        validation_alias=AliasChoices("domain_name", "project_name"),
        description="Context name in the registry",
    ),
    domain_version: Optional[str] = Query(None),
    registry_catalog: Optional[str] = Query(None),
    registry_schema: Optional[str] = Query(None),
    registry_volume: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name, session_mgr, settings,
        registry_catalog, registry_schema, registry_volume,
        domain_version, read_only=True,
    )
    assert_public_graph_read(request, domain, settings)
    payload = await NodeContextService.compute_virtual_attributes(
        domain,
        settings,
        entity_uri=entity_uri,
        function_full_name=function,
        context_policy=NodeContextService.resolve_context_policy(domain),
    )
    return ComputeVirtualAttributesResponse(**payload)
