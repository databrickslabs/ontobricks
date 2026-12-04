"""Frontend HTML route -- Registry (legacy URL → Home + modal, Contexts popup fragment)."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from front.fastapi.dependencies import templates

router = APIRouter(prefix="/registry", tags=["Registry"])


@router.get("/", include_in_schema=False)
async def registry_page(request: Request):
    """Legacy /registry/ bookmarks land on the Registry tabs of Home."""
    return RedirectResponse(url="/?section=domains", status_code=302)


@router.get("/contexts-popup", response_class=HTMLResponse, include_in_schema=False)
async def contexts_popup(request: Request):
    """Contexts popup fragment, inserted in place by the top-bar Open action."""
    return templates.TemplateResponse(
        request, "partials/registry/_contexts_popup.html"
    )
