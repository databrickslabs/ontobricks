"""Frontend HTML route -- Registry (legacy URL → Home + modal, shared popup fragment)."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from front.fastapi.dependencies import templates

router = APIRouter(prefix="/registry", tags=["Registry"])


@router.get("/", include_in_schema=False)
async def registry_page(request: Request):
    """Legacy /registry/ bookmarks land on the Registry tabs of Home."""
    return RedirectResponse(url="/?section=domains", status_code=302)


@router.get("/modal", response_class=HTMLResponse, include_in_schema=False)
async def registry_modal(request: Request):
    """Shared Contexts / My tasks popup fragment (same markup as on Home)."""
    return templates.TemplateResponse(
        request, "partials/registry/_registry_modal.html"
    )
