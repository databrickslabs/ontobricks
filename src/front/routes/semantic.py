"""Frontend HTML route -- Semantic page (entities across contexts, code lists)."""

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse

from back.objects.domain import WorkspacePresence
from back.objects.session import SessionManager, get_domain, get_session_manager
from front.fastapi.dependencies import templates

router = APIRouter(prefix="/semantic", tags=["Semantic"])


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def semantic_page(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Semantic page (Home + Entities + Code lists).

    Admin-only (``PermissionMiddleware``) and, like Settings, reachable without
    a loaded context. Code lists belong to a context, so that section asks for one.
    """
    return templates.TemplateResponse(
        request,
        "semantic.html",
        {"context_loaded": WorkspacePresence.is_loaded(get_domain(session_mgr))},
    )
