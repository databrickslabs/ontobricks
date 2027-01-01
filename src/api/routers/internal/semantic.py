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


@router.get("/entities")
async def list_entities(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Entities of every context the caller can see, grouped by concept.

    Reads the latest published version of each context, or its latest version
    when none is published.
    """
    domain = get_domain(session_mgr)

    def _work():
        service = RegistryService.from_context(domain, settings)
        if not service.cfg.is_configured:
            raise ValidationError("Registry not configured")
        ok, rows, msg = service.store.list_latest_ontologies()
        if not ok:
            raise InfrastructureError("Listing the entities failed", detail=msg)
        rows = [row for row in rows if not row["name"].startswith(".")]
        return EntityAtlas.build(filter_visible_domains(request, session_mgr, settings, rows))

    with map_route_errors("Listing the entities failed", logger):
        # Blocking registry I/O: run off the event loop.
        atlas = await run_blocking(_work)
        return {"success": True, "current_context": domain.domain_folder or "", **atlas}
