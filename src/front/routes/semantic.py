"""Frontend HTML route -- Semantic page (shared vocabularies & code lists)."""

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse

from back.objects.session import SessionManager, get_session_manager, get_domain
from front.fastapi.dependencies import home_redirect_if_unloaded, templates

router = APIRouter(prefix="/semantic", tags=["Semantic"])


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def semantic_page(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Semantic workspace page (Home + Entities + Code lists)."""
    domain_session = get_domain(session_mgr)
    redirect = home_redirect_if_unloaded(domain_session)
    if redirect is not None:
        return redirect

    return templates.TemplateResponse(
        request,
        "semantic.html",
        {
            "domain_name": (domain_session.info or {}).get("name", "NewDomain"),
            "current_version": domain_session.current_version or "1",
        },
    )
