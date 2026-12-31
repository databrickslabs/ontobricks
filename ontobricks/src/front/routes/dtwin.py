"""Frontend HTML route -- Knowledge Graph / Query page."""

from fastapi import APIRouter, Request, Depends
from fastapi.responses import HTMLResponse, RedirectResponse

from front.fastapi.dependencies import (
    home_redirect_if_unloaded,
    templates,
    triplestore_page_context,
)
from front.routes.mapping import legacy_prepare_url
from back.objects.session import SessionManager, get_session_manager, get_domain
from back.core.graphdb.GraphDBFactory import GraphDBFactory, is_graphless_backend
from back.core.helpers import effective_view_table
from back.objects.digitaltwin import DigitalTwin
from back.objects.digitaltwin.cache.TwinStoreCache import is_context_prepared
from shared.config.settings import Settings, get_settings

router = APIRouter(prefix="/dtwin", tags=["Query"])

# Graph sections that compute on the prepared Lakehouse graph. A PUBLISHED
# version reads from its serve backend only, so these are disabled for it.
_SECTIONS_DISABLED_WHEN_PUBLISHED = frozenset({"dataquality", "reasoning"})


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
async def query_page(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Query page.

    Ontology-only ("No Backend") domains have no graph, so the Knowledge
    Graph page is disabled: fall back to the Domain → General page. A
    PUBLISHED version reads from its serve backend, so the Data Quality and
    Business rules sections (which compute on the prepared graph) redirect home.
    """
    domain_session = get_domain(session_mgr)
    redirect = home_redirect_if_unloaded(domain_session)
    if redirect is not None:
        return redirect
    if is_graphless_backend((domain_session.info or {}).get("graph_backend")):
        return RedirectResponse("/domain/?section=home", status_code=303)
    published = GraphDBFactory.is_published(domain_session)
    if published and (
        request.query_params.get("section") in _SECTIONS_DISABLED_WHEN_PUBLISHED
    ):
        return RedirectResponse("/dtwin/?section=home", status_code=303)
    if request.query_params.get("section") == "cohorts":
        dest = "/intelligence/?section=cohorts&tab=runs"
        rule = request.query_params.get("rule")
        if rule:
            dest += f"&rule={rule}"
        return RedirectResponse(dest, status_code=303)
    # Runs moved under Build as a tab (build history only).
    if request.query_params.get("section") == "runs":
        return RedirectResponse("/dtwin/?section=sync&tab=runs", status_code=303)
    # The Mapping page was merged into Prepare (Visual / List tabs; the former
    # Informations content is the Prepare tab): legacy deep-links land there.
    legacy_target = legacy_prepare_url(request.query_params)
    if legacy_target:
        return RedirectResponse(legacy_target, status_code=303)
    if (
        request.query_params.get("section") != "sync"
        and not is_context_prepared(domain_session)
    ):
        target = "/dtwin/?section=sync&tab=build"
        open_param = request.query_params.get("open")
        if open_param:
            target += f"&open={open_param}"
        return RedirectResponse(target, status_code=303)

    ont = domain_session.ontology or {}
    props = ont.get("properties", [])
    view_table = effective_view_table(domain_session)
    reasoning_ctx = {
        "classes_count": len(ont.get("classes", [])),
        "properties_count": len(props),
        "if_then_rules_count": len(ont.get("if_then_rules", [])),
        "object_properties_count": sum(
            1 for p in props if p.get("type") == "ObjectProperty"
        ),
        "sparql_rules_count": len(ont.get("sparql_rules", [])),
        "cohort_rules_count": len(ont.get("cohort_rules", [])),
        "owlrl_available": DigitalTwin.is_owlrl_available(),
        "backend_type": DigitalTwin(domain_session).effective_backend_label(),
        "materialize_table": f"{view_table}_inferred_export" if view_table else "",
    }

    return templates.TemplateResponse(
        request,
        "dtwin.html",
        {
            **triplestore_page_context(domain_session, settings),
            "reasoning_ctx": reasoning_ctx,
            "version_published": published,
            "read_backend": GraphDBFactory.resolve_read_backend(domain_session),
            "domain_name": (domain_session.info or {}).get("name", "NewDomain"),
            "current_version": domain_session.current_version or "1",
        },
    )
