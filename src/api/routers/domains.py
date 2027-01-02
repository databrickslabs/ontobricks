"""External domain API: registry listing, versions, design readiness, and artifacts (OWL, R2RML, Spark SQL).

Mounted at ``/api/v1/domains`` and ``/api/v1/domain/...`` (prefix ``/v1`` on the sub-app).
"""

from typing import Any, Dict, List, Literal, Optional

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field

from api.constants import DEFAULT_BASE_URI
from shared.config.settings import Settings, get_settings
from back.core.errors import (
    OntoBricksError,
    ValidationError,
    InfrastructureError,
    NotFoundError,
)
from back.core.logging import get_logger
from back.core.w3c.PropertyUsages import PropertyUsages
from back.objects.digitaltwin import DigitalTwin
from back.objects.digitaltwin.node.NodeBridgeRegistry import NodeBridgeRegistry
from back.objects.digitaltwin.node.NodeContextService import NodeContextService
from back.objects.digitaltwin.node.NodeBusinessRuleService import (
    BUSINESS_RULES_FEATURE,
    NodeBusinessRuleService,
)
from back.objects.digitaltwin.node.NodeShaclService import NodeShaclService
from back.objects.digitaltwin.node.VirtualAttributeService import VirtualAttributeService
from back.objects.ontology.ClassModel import ClassModel
from back.objects.registry import RegistryCfg, RegistryService
from back.objects.session import SessionManager, get_domain, get_session_manager

logger = get_logger(__name__)

router = APIRouter()


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------


class OWLResponse(BaseModel):
    success: bool
    format: str = "turtle"
    content: str = ""
    base_uri: Optional[str] = None
    class_count: int = 0
    property_count: int = 0
    message: Optional[str] = None


class R2RMLResponse(BaseModel):
    success: bool
    format: str = "turtle"
    content: str = ""
    base_uri: Optional[str] = None
    entity_count: int = 0
    relationship_count: int = 0
    message: Optional[str] = None


class SparkSQLResponse(BaseModel):
    success: bool
    sql: str = ""
    base_uri: Optional[str] = None
    dialect: str = "spark"
    message: Optional[str] = None


class DomainInfo(BaseModel):
    name: str
    description: str = ""
    graph_backend: Literal["none", "lakebase", "databricks", "neo4j"] = Field(
        default="lakebase",
        description="Backend configured on the numeric-latest version; "
        "'none' denotes an ontology-only context.",
    )
    # Per-domain MCP surface policy. Empty means "every tool exposed, every
    # ontology attachment surfaced normally".
    mcp_policy: Dict[str, Any] = Field(default_factory=dict)
    # Highest PUBLISHED version (None when the context has none). The MCP
    # surface reads only this version, pinned on every call.
    published_version: Optional[str] = None
    # False when the numeric-latest version has never been built:
    # the domain is ontology-only, so the MCP surface exposes describe_ontology
    # (plus the registry tools) and hides every graph tool. Defaults True so a
    # client that predates the field keeps the full surface.
    has_graph: bool = True


class DomainsResponse(BaseModel):
    success: bool
    domains: List[DomainInfo] = Field(default_factory=list)
    message: Optional[str] = None


class OntologyStatus(BaseModel):
    ready: bool = False
    base_uri: Optional[str] = None
    class_count: int = 0
    property_count: int = 0
    constraint_count: int = 0
    has_owl: bool = False


class MetadataStatus(BaseModel):
    ready: bool = False
    table_count: int = 0


class AssignmentStatus(BaseModel):
    ready: bool = False
    entity_total: int = 0
    entity_mapped: int = 0
    relationship_total: int = 0
    relationship_mapped: int = 0
    attribute_total: int = 0
    attribute_mapped: int = 0
    progress_percent: int = 0
    status: str = "not_started"
    has_r2rml: bool = False


class DesignStatusResponse(BaseModel):
    success: bool
    domain_name: Optional[str] = None
    ontology: Optional[OntologyStatus] = None
    metadata: Optional[MetadataStatus] = None
    assignment: Optional[AssignmentStatus] = None
    build_ready: bool = False
    message: Optional[str] = None


class VersionInfo(BaseModel):
    version: str
    is_latest: bool = False
    status: str = "DRAFT"
    is_published: bool = False


class VersionsResponse(BaseModel):
    success: bool
    domain_name: Optional[str] = None
    versions: List[VersionInfo] = Field(default_factory=list)
    latest_version: Optional[str] = None
    message: Optional[str] = None


class ClassActionsItem(BaseModel):
    name: str
    uri: str
    datasets: List[dict] = Field(default_factory=list)
    dataset: Optional[dict] = None
    bridges: List[dict] = Field(default_factory=list)
    actions: List[dict] = Field(default_factory=list)
    business_rules: List[dict] = Field(default_factory=list)
    virtualAttributes: List[dict] = Field(default_factory=list)
    shacl_shape_count: int = 0
    dashboard: Optional[str] = None
    dashboardParams: Optional[dict] = None
    # Virtual entity (reference class): True, and its source {domain, version}.
    reference: bool = False
    importedFrom: Optional[dict] = None


def _virtual_fields(cls: dict) -> dict:
    """``reference`` flag and source ``{domain, version}`` of a virtual class.

    Only these two keys leave the backend: the URI and segment of the source
    are internal bookkeeping. Local classes get ``reference=False``, no origin.
    """
    origin = (cls.get("importedFrom") or {}) if cls.get("reference") else {}
    return {
        "reference": bool(cls.get("reference")),
        "importedFrom": {k: origin[k] for k in ("domain", "version") if origin.get(k)} or None,
    }


class ClassActionsResponse(BaseModel):
    success: bool
    domain_name: Optional[str] = None
    classes: List[ClassActionsItem] = Field(default_factory=list)
    message: Optional[str] = None


# ---------------------------------------------------------------------------
# GET /domains
# ---------------------------------------------------------------------------


@router.get(
    "/domains",
    response_model=DomainsResponse,
    summary="List registry contexts",
    description="Return all contexts stored in the registry with their name and description.",
)
async def list_registry_domains(
    published_only: bool = Query(
        False,
        description="Only contexts with a PUBLISHED version (the MCP surface); "
        "graph availability then describes that published version",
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
    domain = get_domain(session_mgr)
    base_cfg = RegistryCfg.from_session(session_mgr, settings)
    cfg = RegistryCfg(
        catalog=registry_catalog or base_cfg.catalog,
        schema=registry_schema or base_cfg.schema,
        volume=registry_volume or base_cfg.volume,
        lakebase_schema=base_cfg.lakebase_schema,
        lakebase_database=base_cfg.lakebase_database,
    )
    if not cfg.is_configured:
        raise ValidationError("Registry not configured")

    svc = RegistryService(cfg, DigitalTwin.uc_from_domain(domain, settings))
    ok, items, msg = svc.list_mcp_domains(published_only=published_only)
    if not ok:
        raise InfrastructureError(msg or "Failed to list contexts")
    return DomainsResponse(
        success=True,
        domains=[
            DomainInfo(
                name=p["name"],
                description=p["description"],
                graph_backend=p.get("graph_backend", "lakebase"),
                mcp_policy=p.get("mcp_policy") or {},
                has_graph=p.get("has_graph", True),
                published_version=p.get("published_version"),
            )
            for p in items
        ],
    )


# ---------------------------------------------------------------------------
# GET /domain/versions
# ---------------------------------------------------------------------------


@router.get(
    "/domain/versions",
    response_model=VersionsResponse,
    summary="List context versions",
    description="Return all versions available for a given context in the registry, "
    "sorted from latest to oldest.",
)
async def list_domain_versions(
    domain_name: str = Query(
        ...,
        description="Context name in the registry",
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
    sess_domain = get_domain(session_mgr)
    base_cfg = RegistryCfg.from_session(session_mgr, settings)
    cfg = RegistryCfg(
        catalog=registry_catalog or base_cfg.catalog,
        schema=registry_schema or base_cfg.schema,
        volume=registry_volume or base_cfg.volume,
        lakebase_schema=base_cfg.lakebase_schema,
        lakebase_database=base_cfg.lakebase_database,
    )
    if not cfg.is_configured:
        raise ValidationError("Registry not configured")

    svc = RegistryService(cfg, DigitalTwin.uc_from_domain(sess_domain, settings))

    versions_sorted = svc.list_versions_sorted(domain_name, reverse=True)
    if not versions_sorted:
        raise NotFoundError(f"No versions found for context '{domain_name}'")

    latest = versions_sorted[0]

    def _status_for(version: str) -> str:
        # Cheap single-column status lookup instead of loading the full
        # version document (ontology + assignment + layout + metadata)
        # just to read one field.
        status = svc.get_version_status(domain_name, version)
        return (status or "DRAFT").upper()

    versions = []
    for v in versions_sorted:
        status = _status_for(v)
        versions.append(
            VersionInfo(
                version=v,
                is_latest=(v == latest),
                status=status,
                is_published=(status == "PUBLISHED"),
            )
        )
    return VersionsResponse(
        success=True,
        domain_name=domain_name,
        versions=versions,
        latest_version=latest,
    )


# ---------------------------------------------------------------------------
# GET /domain/design-status
# ---------------------------------------------------------------------------


@router.get(
    "/domain/design-status",
    response_model=DesignStatusResponse,
    summary="Get design status",
    description="Return the readiness status of the context's ontology, metadata, "
    "and assignment. Indicates whether the context is ready to build "
    "(sync triples to the triple store).",
)
async def get_domain_design_status(
    domain_name: Optional[str] = Query(
        None,
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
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

    dname = domain.domain_folder or (domain.info or {}).get("name", "")

    classes = domain.get_classes() or []
    properties = domain.ontology.get("properties", [])
    constraints = domain.constraints or []
    base_uri = domain.ontology.get("base_uri", "")
    ontology_valid = domain.is_ontology_valid()

    domain.ensure_generated_content()
    has_owl = bool(domain.generated.get("owl"))

    ontology_status = OntologyStatus(
        ready=ontology_valid,
        base_uri=base_uri or None,
        class_count=len(classes),
        property_count=len(properties),
        constraint_count=len(constraints),
        has_owl=has_owl,
    )

    meta = domain._data["domain"].get("metadata", {})
    tables = meta.get("tables", [])
    metadata_status = MetadataStatus(
        ready=len(tables) > 0,
        table_count=len(tables),
    )

    all_entities = domain.get_entity_mappings() or []
    all_relationships = domain.get_relationship_mappings() or []

    excluded_class_uris = {
        m.get("ontology_class") for m in all_entities if m.get("excluded")
    }
    active_classes = [
        c for c in classes if c.get("uri") and c["uri"] not in excluded_class_uris
    ]

    obj_properties = [
        p
        for p in PropertyUsages.expand(properties)
        if p.get("type") in ("ObjectProperty", "owl:ObjectProperty")
        or (
            not p.get("type")
            and p.get("range")
            and not DigitalTwin.is_datatype_range(p.get("range", ""))
        )
    ]
    excluded_class_names = {
        c.get("name") or c.get("localName", "")
        for c in classes
        if c.get("uri") in excluded_class_uris
    }
    active_properties = [
        p
        for p in obj_properties
        if not p.get("excluded")
        and p.get("domain", "") not in excluded_class_names
        and p.get("range", "") not in excluded_class_names
    ]

    entity_total = len(active_classes)
    relationship_total = len(active_properties)

    active_class_uris = {c["uri"] for c in active_classes}
    entity_mapped = 0
    mapping_by_class = {}
    for m in all_entities:
        uri = m.get("ontology_class") or m.get("class_uri", "")
        if uri in active_class_uris and (m.get("sql_query") or m.get("table_name")):
            entity_mapped += 1
            mapping_by_class[uri] = m

    relationship_mapped = sum(
        1 for p in active_properties if PropertyUsages.mapping_of(p, all_relationships, classes)
    )

    attribute_total = 0
    attribute_mapped = 0
    for cls in active_classes:
        data_props = cls.get("dataProperties", [])
        attribute_total += len(data_props)
        em = mapping_by_class.get(cls.get("uri", ""))
        if em:
            attr_map = em.get("attribute_mappings", {})
            for dp in data_props:
                attr_name = dp.get("name") or dp.get("localName", "")
                if attr_name and attr_map.get(attr_name):
                    attribute_mapped += 1

    total_items = entity_total + relationship_total + attribute_total
    mapped_items = entity_mapped + relationship_mapped + attribute_mapped
    progress = round((mapped_items / total_items) * 100) if total_items > 0 else 0

    if total_items == 0:
        status_label = "not_started"
    elif mapped_items == 0:
        status_label = "not_started"
    elif mapped_items >= total_items:
        status_label = "complete"
    else:
        status_label = "in_progress"

    has_r2rml = bool(domain.get_r2rml())

    assignment_status = AssignmentStatus(
        ready=status_label == "complete",
        entity_total=entity_total,
        entity_mapped=entity_mapped,
        relationship_total=relationship_total,
        relationship_mapped=relationship_mapped,
        attribute_total=attribute_total,
        attribute_mapped=attribute_mapped,
        progress_percent=progress,
        status=status_label,
        has_r2rml=has_r2rml,
    )

    build_ready = ontology_valid and status_label == "complete" and has_r2rml

    logger.info(
        "API: design-status for '%s' — ontology=%s, metadata=%d tables, "
        "assignment=%s (%d%%), build_ready=%s",
        dname,
        ontology_valid,
        len(tables),
        status_label,
        progress,
        build_ready,
    )

    return DesignStatusResponse(
        success=True,
        domain_name=dname,
        ontology=ontology_status,
        metadata=metadata_status,
        assignment=assignment_status,
        build_ready=build_ready,
    )


# ---------------------------------------------------------------------------
# GET /domain/classes
# ---------------------------------------------------------------------------


@router.get(
    "/domain/classes",
    response_model=ClassActionsResponse,
    response_model_exclude_none=True,
    summary="List class Actions (dataset + bridges + actions + virtual attributes)",
    description="Return per-class dataset, bridge, Unity Catalog function "
    "action and virtual attribute metadata for all classes in the context's "
    "published ontology. Virtual attributes are declarations only — their "
    "values come from the node-context endpoint. Only non-empty values are "
    "included.",
)
async def get_domain_classes(
    domain_name: Optional[str] = Query(
        None,
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
        description="Context version to load (uses latest version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(None, description="Override registry catalog"),
    registry_schema: Optional[str] = Query(None, description="Override registry schema"),
    registry_volume: Optional[str] = Query(None, description="Override registry volume"),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = DigitalTwin.resolve_domain(
        domain_name, session_mgr, settings,
        registry_catalog, registry_schema, registry_volume, domain_version,
    )
    _raw_dname = domain.domain_folder or (domain.info or {}).get("name", "")
    dname = _raw_dname if isinstance(_raw_dname, str) else ""
    raw_classes = domain.get_classes() or []

    # External surface: honour the domain's MCP context policy so a disabled
    # attachment is never handed to an MCP client.
    policy = NodeContextService.resolve_context_policy(domain)
    disabled = NodeContextService.context_feature_disabled
    if_then_rules = NodeBusinessRuleService.domain_if_then_rules(domain)

    inherited = (
        {}
        if disabled(policy, "bridges")
        else NodeBridgeRegistry.for_classes(
            raw_classes,
            dname,
            session_mgr=session_mgr,
            settings=settings,
            registry_catalog=registry_catalog,
            registry_schema=registry_schema,
            registry_volume=registry_volume,
        )
    )

    items: List[ClassActionsItem] = []
    for cls in raw_classes:
        name = cls.get("name", "")
        datasets = [] if disabled(policy, "dataset") else ClassModel.normalize_datasets(cls)
        dataset = datasets[0] if datasets else None
        bridges = (
            []
            if disabled(policy, "bridges")
            else NodeContextService.enrich_bridge_targets(
                # Authored bridges plus, for a virtual (reference) class, the
                # derived "Mapped in" bridge and the ones its source context
                # declared on the entity; none of them is stored.
                NodeContextService.class_bridge_entries(
                    cls, inherited.get(cls.get("name", ""))
                ),
                session_mgr=session_mgr,
                settings=settings,
                registry_catalog=registry_catalog,
                registry_schema=registry_schema,
                registry_volume=registry_volume,
            )
        )
        actions = [] if disabled(policy, "actions") else cls.get("actions") or []
        business_rules = (
            []
            if disabled(policy, BUSINESS_RULES_FEATURE)
            else NodeBusinessRuleService.class_entries(cls, if_then_rules)
        )
        virtual_attributes = (
            []
            if disabled(policy, "virtual_attributes")
            else VirtualAttributeService.class_entries(cls)
        )
        items.append(
            ClassActionsItem(
                name=name,
                uri=cls.get("uri", ""),
                datasets=datasets,
                dataset=dataset,
                bridges=bridges,
                actions=actions,
                business_rules=business_rules,
                virtualAttributes=virtual_attributes,
                shacl_shape_count=NodeShaclService.count_applicable(domain, name),
                dashboard=cls.get("dashboard") or None,
                dashboardParams=cls.get("dashboardParams") or None,
                **_virtual_fields(cls),
            )
        )

    logger.info(
        "API: domain/classes for '%s' — %d classes", dname, len(items)
    )
    return ClassActionsResponse(success=True, domain_name=dname, classes=items)


# ---------------------------------------------------------------------------
# GET /domain/ontology, /domain/r2rml, /domain/sparksql
# ---------------------------------------------------------------------------


def _owl_document_for_domain(domain: Any, fmt: str) -> str:
    """Serialize the domain ontology as Turtle (cached) or JSON-LD."""
    from back.objects.ontology import Ontology

    kwargs = dict(
        data=domain.ontology,
        constraints=domain.constraints,
        if_then_rules=domain.if_then_rules,
        axioms=domain.axioms,
        expressions=domain.expressions,
        groups=domain.groups,
    )
    if fmt == "json-ld":
        try:
            return Ontology.generate_owl(**kwargs, output_format="json-ld")
        except Exception as e:
            logger.exception("OWL JSON-LD generation failed: %s", e)
            raise InfrastructureError(f"OWL generation failed: {e}") from e

    domain.ensure_generated_content()
    owl_content = domain.generated.get("owl", "")
    if owl_content:
        return owl_content
    try:
        owl_content = Ontology.generate_owl(**kwargs)
        domain.generated["owl"] = owl_content
        return owl_content
    except Exception as e:
        logger.exception("OWL generation failed: %s", e)
        raise InfrastructureError(f"OWL generation failed: {e}") from e


@router.get(
    "/domain/ontology",
    response_model=OWLResponse,
    summary="Get context ontology (OWL)",
    description="Return the context ontology as OWL (Turtle default, or JSON-LD).",
)
async def get_domain_ontology(
    domain_name: Optional[str] = Query(
        None,
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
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
    format: str = Query(
        "turtle",
        description="Serialization format: turtle (default) or json-ld",
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    fmt = (format or "turtle").strip().lower()
    if fmt not in ("turtle", "json-ld"):
        raise ValidationError(
            f"Unsupported ontology format: {format}",
            detail="Supported formats: turtle, json-ld",
        )

    domain = DigitalTwin.resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog,
        registry_schema,
        registry_volume,
        domain_version,
    )

    classes = domain.get_classes()
    properties = domain.ontology.get("properties", [])
    if not classes:
        raise ValidationError("Context has no ontology classes defined")

    owl_content = _owl_document_for_domain(domain, fmt)
    if not owl_content:
        raise InfrastructureError("Could not generate OWL content")

    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI
    logger.info(
        "API: returning OWL (%s) for context '%s' (%d classes, %d properties)",
        fmt,
        domain.domain_folder or "(session)",
        len(classes),
        len(properties),
    )
    return OWLResponse(
        success=True,
        format=fmt,
        content=owl_content,
        base_uri=base_uri,
        class_count=len(classes),
        property_count=len(properties),
    )


@router.get(
    "/domain/r2rml",
    response_model=R2RMLResponse,
    summary="Get R2RML mapping",
    description="Return the context's R2RML mapping document in Turtle format. "
    "R2RML defines how relational tables map to RDF triples.",
)
async def get_domain_r2rml(
    domain_name: Optional[str] = Query(
        None,
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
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

    entities = domain.get_entity_mappings()
    relationships = domain.get_relationship_mappings()
    if not entities:
        raise ValidationError("Context has no entity mappings defined")

    domain.ensure_generated_content()
    r2rml_content = domain.get_r2rml()

    if not r2rml_content:
        try:
            from back.core.w3c import R2RMLGenerator

            base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI
            generator = R2RMLGenerator(base_uri)
            r2rml_content = generator.generate_mapping(
                domain.assignment, domain.ontology
            )
            domain.set_r2rml(r2rml_content)
        except Exception as e:
            logger.exception("R2RML generation failed: %s", e)
            raise InfrastructureError(f"R2RML generation failed: {e}") from e

    if not r2rml_content:
        raise InfrastructureError("Could not generate R2RML content")

    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI
    logger.info(
        "API: returning R2RML for context '%s' (%d entities, %d relationships)",
        domain.domain_folder or "(session)",
        len(entities),
        len(relationships),
    )

    return R2RMLResponse(
        success=True,
        format="turtle",
        content=r2rml_content,
        base_uri=base_uri,
        entity_count=len(entities),
        relationship_count=len(relationships),
    )


@router.get(
    "/domain/sparksql",
    response_model=SparkSQLResponse,
    summary="Get generated Spark SQL",
    description="Return the Spark SQL query generated from the context's R2RML mappings. "
    "This is the SQL that produces (subject, predicate, object) triples when "
    "executed against the source tables.",
)
async def get_domain_sparksql(
    domain_name: Optional[str] = Query(
        None,
        description="Context name in the registry (uses current session context if omitted)",
    ),
    domain_version: Optional[str] = Query(
        None,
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
    from back.core.w3c import sparql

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

    r2rml_content = domain.get_r2rml()
    if not r2rml_content:
        raise ValidationError("No R2RML mapping available. Configure mappings first.")

    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI
    try:
        entity_mappings, relationship_mappings = sparql.extract_r2rml_mappings(
            r2rml_content
        )
        entity_mappings = DigitalTwin.augment_mappings_from_config(
            entity_mappings, domain.assignment, base_uri, domain.ontology
        )
        relationship_mappings = DigitalTwin.augment_relationships_from_config(
            relationship_mappings, domain.assignment, base_uri, domain.ontology
        )

        if not entity_mappings and not relationship_mappings:
            raise ValidationError("No valid mappings found in R2RML")

        sparql_query = (
            f"PREFIX : <{base_uri}>\n"
            "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n"
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n\n"
            "SELECT ?subject ?predicate ?object\n"
            "WHERE {\n"
            "    ?subject ?predicate ?object .\n"
            "}"
        )

        result = sparql.translate_sparql_to_spark(
            sparql_query,
            entity_mappings,
            None,
            relationship_mappings,
        )

        sql_content = result.get("sql", "")
        logger.info(
            "API: returning Spark SQL for context '%s' (%d chars)",
            domain.domain_folder or "(session)",
            len(sql_content),
        )

        return SparkSQLResponse(
            success=True,
            sql=sql_content,
            base_uri=base_uri,
        )
    except OntoBricksError:
        raise
    except Exception as e:
        logger.exception("Spark SQL generation failed: %s", e)
        raise InfrastructureError(f"SQL generation failed: {e}") from e
