"""External REST API router for Databricks AI/BI Dashboards linked to ontology classes.

Mounted on the external sub-app at ``/api/v1`` (tag ``Dashboards``):
- ``GET /api/v1/domain/dashboards`` — list dashboards linked to classes in a context.
- ``GET /api/v1/dashboards/{dashboard_id}`` — detail (parameters, datasets, embed URL)
  for a dashboard linked in a context the caller can read.

``domain_name`` is **required** on both routes so ``DigitalTwin.resolve_domain``
always enforces version/RBAC rules and never falls back to the unfiltered session
domain or exposes arbitrary workspace dashboards visible to the service principal.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field

from back.core.databricks import DatabricksClient
from back.core.databricks.DashboardService import DashboardService
from back.core.errors import InfrastructureError, NotFoundError, ValidationError
from back.core.helpers import get_databricks_host_and_token, run_blocking
from back.core.logging import get_logger
from back.objects.digitaltwin import DigitalTwin
from back.objects.session import SessionManager, get_session_manager
from shared.config.settings import Settings, get_settings

logger = get_logger(__name__)

router = APIRouter()


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------


class _ClassDashboardItem(BaseModel):
    class_name: str
    class_uri: str
    dashboard_id: str
    base_url: str
    embed_url: str
    name: Optional[str] = None
    parameters: List[Dict[str, Any]] = Field(default_factory=list)
    dashboardParams: Dict[str, Any] = Field(default_factory=dict)
    datasets: List[Dict[str, Any]] = Field(default_factory=list)


class _DomainDashboardsResponse(BaseModel):
    success: bool
    domain_name: str
    dashboards: List[_ClassDashboardItem] = Field(default_factory=list)
    message: Optional[str] = None


class _DashboardDetailResponse(BaseModel):
    success: bool
    id: str
    name: str = ""
    path: str = ""
    embed_url: str = ""
    parameters: List[Dict[str, Any]] = Field(default_factory=list)
    datasets: List[Dict[str, Any]] = Field(default_factory=list)
    message: Optional[str] = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _domain_linked_dashboard_ids(domain: Any) -> set[str]:
    """Return the set of dashboard IDs linked to at least one class in *domain*."""
    ids: set[str] = set()
    for cls in domain.get_classes() or []:
        url = cls.get("dashboard") or ""
        if url:
            did = DashboardService.extract_dashboard_id(url)
            if did:
                ids.add(did)
    return ids


async def _fetch_dashboard_metadata(
    domain: Any, settings: Settings, dashboard_id: str
) -> Optional[Dict[str, Any]]:
    """Fetch dashboard parameters/datasets from Databricks, returning None on soft failure."""
    if not dashboard_id:
        return None
    host, token = get_databricks_host_and_token(domain, settings)
    if not host:
        return None
    client = DatabricksClient(host=host, token=token)
    result = await run_blocking(client.get_dashboard_parameters, dashboard_id)
    if not result or result.get("error"):
        return None
    return result


# ---------------------------------------------------------------------------
# GET /domain/dashboards
# ---------------------------------------------------------------------------


@router.get(
    "/domain/dashboards",
    response_model=_DomainDashboardsResponse,
    response_model_exclude_none=True,
    summary="List dashboards linked to ontology classes in a context",
    description=(
        "Return every ontology class in the requested context that carries a "
        "Databricks AI/BI dashboard, with its dashboard ID, base URL, embed URL, "
        "extracted parameters, ``dashboardParams`` bindings, and linked datasets. "
        "``domain_name`` is required."
    ),
)
async def list_domain_dashboards(
    domain_name: str = Query(
        ...,
        description="Context name in the registry (required)",
    ),
    domain_version: Optional[str] = Query(
        None,
        description="Context version to load (uses latest published/accessible version if omitted)",
    ),
    registry_catalog: Optional[str] = Query(None, description="Override registry catalog"),
    registry_schema: Optional[str] = Query(None, description="Override registry schema"),
    registry_volume: Optional[str] = Query(None, description="Override registry volume"),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    if not domain_name or not domain_name.strip():
        raise ValidationError("domain_name is required")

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
    _raw_dname = domain.domain_folder or (domain.info or {}).get("name", "") or domain_name
    dname = _raw_dname if isinstance(_raw_dname, str) else domain_name

    # Cache metadata per dashboard_id so multiple classes sharing one dashboard
    # only trigger a single Databricks API round-trip.
    meta_cache: Dict[str, Optional[Dict[str, Any]]] = {}
    items: List[_ClassDashboardItem] = []

    for cls in domain.get_classes() or []:
        base_url = (cls.get("dashboard") or "").strip()
        if not base_url:
            continue
        dashboard_id = DashboardService.extract_dashboard_id(base_url)
        if dashboard_id and dashboard_id not in meta_cache:
            meta_cache[dashboard_id] = await _fetch_dashboard_metadata(
                domain, settings, dashboard_id
            )
        meta = meta_cache.get(dashboard_id) if dashboard_id else None
        items.append(
            _ClassDashboardItem(
                class_name=cls.get("name", ""),
                class_uri=cls.get("uri", ""),
                dashboard_id=dashboard_id,
                base_url=base_url,
                embed_url=DashboardService.build_embed_url(base_url),
                name=(meta.get("name") or None) if meta else None,
                parameters=(meta.get("parameters") or []) if meta else [],
                dashboardParams=cls.get("dashboardParams") or {},
                datasets=(meta.get("datasets") or []) if meta else [],
            )
        )

    logger.info("API: domain/dashboards for '%s' — %d dashboard(s)", dname, len(items))
    return _DomainDashboardsResponse(
        success=True,
        domain_name=dname,
        dashboards=items,
    )


# ---------------------------------------------------------------------------
# GET /dashboards/{dashboard_id}
# ---------------------------------------------------------------------------


@router.get(
    "/dashboards/{dashboard_id}",
    response_model=_DashboardDetailResponse,
    response_model_exclude_none=True,
    summary="Get detail for a dashboard linked in a context",
    description=(
        "Return name, path, embed URL, extracted parameters and linked datasets "
        "for a Databricks AI/BI dashboard. Only dashboards linked to a class in "
        "the specified context are accessible."
    ),
)
async def get_dashboard_detail(
    dashboard_id: str,
    domain_name: str = Query(
        ...,
        description="Context name in the registry that links this dashboard (required)",
    ),
    domain_version: Optional[str] = Query(
        None,
        description="Context version to load",
    ),
    registry_catalog: Optional[str] = Query(None, description="Override registry catalog"),
    registry_schema: Optional[str] = Query(None, description="Override registry schema"),
    registry_volume: Optional[str] = Query(None, description="Override registry volume"),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    if not domain_name or not domain_name.strip():
        raise ValidationError("domain_name is required")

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

    linked_ids = _domain_linked_dashboard_ids(domain)
    if dashboard_id not in linked_ids:
        raise NotFoundError(
            f"Dashboard '{dashboard_id}' is not linked in context '{domain_name}'"
        )

    host, token = get_databricks_host_and_token(domain, settings)
    if not host:
        raise ValidationError("Databricks host not configured")

    client = DatabricksClient(host=host, token=token)
    result = await run_blocking(client.get_dashboard_parameters, dashboard_id)

    if result.get("error"):
        raise InfrastructureError(
            "Failed to load dashboard details",
            detail=str(result["error"]),
        )

    return _DashboardDetailResponse(
        success=True,
        id=result.get("id", dashboard_id),
        name=result.get("name", ""),
        path=result.get("path", ""),
        embed_url=result.get("embed_url", ""),
        parameters=result.get("parameters") or [],
        datasets=result.get("datasets") or [],
    )
