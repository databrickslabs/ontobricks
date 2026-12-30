"""Frontend HTML route -- legacy Mapping page.

The Mapping page was merged into Graph → Management → Prepare: Visual and List
are Prepare tabs and the former Informations content is the Prepare tab.
``/mapping/`` and the legacy ``/dtwin/?section=design`` deep-links redirect there.
"""

from typing import Mapping, Optional
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from back.core.graphdb.GraphDBFactory import is_graphless_backend
from back.objects.session import SessionManager, get_domain, get_session_manager
from front.fastapi.dependencies import home_redirect_if_unloaded

router = APIRouter(prefix="/mapping", tags=["Mapping"])

# Legacy Mapping sections that now live on Prepare, and the Prepare tab each opens.
_LEGACY_SECTIONS = frozenset({"design", "information", "import", "manual"})
_LEGACY_DESIGN_TABS = {
    "informations": "build",
    "visual": "visual",
    "list": "list",
    "manual": "list",
}
PREPARE_URL = "/dtwin/?section=sync&tab=build"


def legacy_prepare_url(query_params: Mapping[str, str]) -> Optional[str]:
    """Return the Prepare URL for a legacy Mapping deep-link, else ``None``.

    Other query parameters (``select``, ``type``, ...) are preserved. A
    ``select`` deep-link opens the item's mapping panel, which only exists on
    the Visual / List tabs, so it defaults to Visual.
    """
    section = query_params.get("section")
    if section not in _LEGACY_SECTIONS:
        return None
    extra = {k: v for k, v in query_params.items() if k not in ("section", "tab")}
    if section == "design":
        default = "visual" if "select" in extra else "build"
        tab = _LEGACY_DESIGN_TABS.get(query_params.get("tab", ""), default)
    elif section == "manual":
        tab = "list"
    else:
        tab = "build"
    return "/dtwin/?" + urlencode({"section": "sync", "tab": tab, **extra})


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def mapping_page(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Legacy Mapping URL — redirect into Graph → Management → Prepare.

    Ontology-only ("No Backend") domains have no graph, so Mapping is
    disabled: fall back to the Domain → General page.
    """
    domain_session = get_domain(session_mgr)
    redirect = home_redirect_if_unloaded(domain_session)
    if redirect is not None:
        return redirect
    if is_graphless_backend((domain_session.info or {}).get("graph_backend")):
        return RedirectResponse("/domain/?section=home", status_code=303)

    query = request.url.query
    if query:
        target = legacy_prepare_url(request.query_params) or f"/dtwin/?{query}"
    else:
        target = PREPARE_URL
    return RedirectResponse(target, status_code=303)
