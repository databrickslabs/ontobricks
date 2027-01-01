"""
Internal API -- Semantic workspace, entities of every context.

Thin HTTP layer over :class:`back.objects.semantic.EntityAtlas`.
"""

from fastapi import APIRouter, Depends, Request

from api.routers.internal._helpers import map_route_errors
from api.routers.internal._permissions import filter_visible_domains
from back.core.errors import InfrastructureError, ValidationError
from back.core.helpers import run_blocking
from back.core.logging import get_logger
from back.objects.registry import RegistryService
from back.objects.semantic import EntityAtlas
from back.objects.session import SessionManager, get_domain, get_session_manager
from shared.config.settings import Settings, get_settings

logger = get_logger(__name__)

router = APIRouter(prefix="/semantic", tags=["Semantic"])


_VERSION_MODES = ("published", "latest", "all")


@router.get("/entities")
async def list_entities(
    request: Request,
    version: str = "published",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Entities of every context the caller can see, grouped by concept.

    *version* selects which context versions to include: ``published`` (latest
    published per context, default), ``latest`` (numeric-latest per context),
    or ``all`` (every version of every context, grouped by context).
    """
    domain = get_domain(session_mgr)

    def _work():
        if version not in _VERSION_MODES:
            raise ValidationError(f"Invalid version filter: {version}")
        service = RegistryService.from_context(domain, settings)
        if not service.cfg.is_configured:
            raise ValidationError("Registry not configured")
        ok, rows, msg = service.store.list_ontologies(version_mode=version)
        if not ok:
            raise InfrastructureError("Listing the entities failed", detail=msg)
        rows = [row for row in rows if not row["name"].startswith(".")]
        return EntityAtlas.build(filter_visible_domains(request, session_mgr, settings, rows))

    with map_route_errors("Listing the entities failed", logger):
        # Blocking registry I/O: run off the event loop.
        atlas = await run_blocking(_work)
        return {
            "success": True,
            "current_context": domain.domain_folder or "",
            "version_mode": version,
            **atlas,
        }
