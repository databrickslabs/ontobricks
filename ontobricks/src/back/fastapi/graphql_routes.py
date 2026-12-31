"""GraphQL API endpoint for OntoBricks.

Mounts a per-domain GraphQL endpoint that auto-generates a typed
schema from the domain's ontology and resolves queries against the
triple store.

Routes (mounted at ``/graphql`` on the main app and at the external prefix from ``api.constants.EXTERNAL_GRAPHQL_PUBLIC_PREFIX``):

    GET  …/graphql              — list domains with GraphQL available
    GET  …/graphql/{domain_name}    — GraphiQL playground
    POST …/graphql/{domain_name}    — execute a GraphQL query
"""

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from graphql import GraphQLError
from pydantic import BaseModel, Field
from html import escape
import json
from typing import Any, Dict, List, Optional

from api.constants import EXTERNAL_GRAPHQL_PUBLIC_PREFIX
from shared.config.settings import get_settings, Settings
from back.objects.session import SessionManager, get_session_manager, get_domain
from back.core.graphql import DEFAULT_DEPTH, MAX_DEPTH
from back.core.logging import get_logger
from back.core.errors import (
    OntoBricksError,
    ValidationError,
    NotFoundError,
    InfrastructureError,
)
from back.objects.registry import RegistryService
from back.core.graphdb import get_graphdb
from shared.config.constants import DEFAULT_BASE_URI
from back.objects.digitaltwin import TwinGraphAccess
from shared.fastapi.ui_branding import (
    get_request_ui_branding,
    render_ui_branding_css_vars,
)

logger = get_logger(__name__)

router = APIRouter()


def assert_public_graph_read(request, domain, settings) -> None:
    """Team gate for the public GraphQL graph-read surface.

    Imported lazily to avoid an import cycle with the ``api.routers.internal``
    package (which transitively imports the external routers)."""
    from api.routers.internal._graph_access import (
        assert_public_graph_read as _impl,
    )

    _impl(request, domain, settings)


def _graphql_safe_error_message(exc: BaseException) -> str:
    """Return a client-safe GraphQL error message (no raw exception strings).

    Shown as is: ``OntoBricksError`` messages, and errors graphql-core raised
    itself (validation, syntax, variable coercion). The latter name the
    offending field and the closest valid one, which a client needs to correct
    its query. Anything else (resolver or database exceptions) stays masked.

    The split is by root cause, not by message text. A resolver must therefore
    raise ``OntoBricksError`` for anything a client may read: a ``GraphQLError``
    raised from a resolver would pass through unmasked.
    """
    root = exc
    while isinstance(root, GraphQLError) and root.original_error is not None:
        root = root.original_error
    if isinstance(root, OntoBricksError):
        return root.message
    if isinstance(root, GraphQLError):
        return exc.message
    return "The query could not be executed."


def _is_external_request(request: Request) -> bool:
    """Whether the request hit the public external GraphQL mount.

    Reads the raw routed path (``scope["path"]``) rather than
    ``request.url.path``: the latter is reconstructed from the Host header and
    could be poisoned to flip the external/internal gate (BadHost /
    CVE-2026-48710).
    """
    return request.scope["path"].startswith(EXTERNAL_GRAPHQL_PUBLIC_PREFIX)


# ------------------------------------------------------------------
# Request / response models
# ------------------------------------------------------------------


class GraphQLRequest(BaseModel):
    query: str = Field(..., description="GraphQL query string")
    variables: Optional[Dict[str, Any]] = Field(None, description="Query variables")
    operationName: Optional[str] = Field(None, description="Operation name")
    depth: Optional[int] = Field(
        None, description="Relationship traversal depth (1–5, default 2)"
    )
    include_inferred: Optional[bool] = Field(
        True,
        description="Original Graph only: inferred (true) or asserted triples. Ignored when simulation_id is set.",
    )
    simulation_id: Optional[str] = Field(
        None,
        description="Ready simulation sandbox id; reads the inferred overlay. Omitted reads the Original Graph.",
    )


class GraphQLDomainInfo(BaseModel):
    name: str
    description: str = ""


class GraphQLDomainsResponse(BaseModel):
    success: bool
    domains: List[GraphQLDomainInfo] = []
    message: Optional[str] = None


# ------------------------------------------------------------------
# Helpers (reuse patterns from digitaltwin API)
# ------------------------------------------------------------------


def _load_domain_from_registry(
    domain_name, session_mgr, settings, *, external=False, domain_version=None
):
    """Load a domain by name from the registry and return a DomainSession.

    When *external* is ``True`` (the public ``/api/v1/graphql`` mount) the
    session-folder shortcut is skipped and the requested version (or the
    numeric-latest version of any lifecycle status) is served. Internal UI
    GraphiQL (*external* ``False``) keeps the session shortcut and falls
    back to the latest version when nothing is open.
    """
    domain = get_domain(session_mgr)

    svc = RegistryService.from_context(domain, settings)
    if not svc.cfg.is_configured:
        raise ValidationError("Registry not configured")

    if external or domain_version:
        from back.objects.digitaltwin import TwinResolve

        return TwinResolve.resolve_domain(
            domain_name,
            session_mgr,
            settings,
            domain_version=domain_version,
            read_only=True,
        )

    # If the user already has this registry folder open at a chosen version,
    # keep it. Otherwise GraphQL would resolve to the latest PUBLISHED
    # version — often an older v3 while the user is on v4 — and would open
    # the wrong graph store snapshot for subsequent Knowledge Graph /
    # data-quality calls.
    session_folder = (getattr(domain, "domain_folder", None) or "").strip()
    session_ver = (getattr(domain, "current_version", None) or "").strip()
    if session_folder == domain_name and session_ver:
        ok_session, data_session, msg_session = svc.read_version(
            domain_name, session_ver
        )
        if ok_session:
            domain.clear_generated_content()
            domain.import_from_file(data_session, version=session_ver)
            domain.domain_folder = domain_name
            domain.save()
            logger.info(
                "GraphQL: using session context '%s' at version %s",
                domain_name,
                session_ver,
            )
            return domain
        logger.warning(
            "GraphQL: cannot read session version %s for '%s' (%s) — "
            "falling back to PUBLISHED / latest version",
            session_ver,
            domain_name,
            msg_session,
        )

    ok, data, version, err = svc.load_published_domain_data(domain_name)
    if not ok:
        # Internal UI fallback: serve the latest version even if not
        # PUBLISHED (the UI operates on the session-loaded version).
        ok, data, version, err = svc.load_latest_domain_data(domain_name)
        if not ok:
            if "not found" in err.lower() or "no versions" in err.lower():
                raise NotFoundError(err)
            raise InfrastructureError(err)

    domain.clear_generated_content()
    domain.import_from_file(data, version=version)
    domain.domain_folder = domain_name
    domain.save()

    logger.info(
        "GraphQL: loaded context '%s' version %s from registry",
        domain_name,
        version,
    )

    return domain


def _diagnose_empty_ontology(classes, properties_list):
    """Return a structured ``(reason, message)`` tuple when the ontology
    cannot back a GraphQL schema, else ``None``.

    Surfaces the SAME information the route layer used to swallow into
    a 400 — but now consumers (UI Playground, MCP introspection) can
    branch on ``reason`` and render a friendly state instead of a
    blunt "HTTP 400".

    Reasons:
    - ``"no_classes"`` — ontology has zero classes (nothing to query).
    - ``"no_properties"`` — classes exist but no relationships/data
      properties. The auto-generated schema would have no fields to
      traverse beyond the bare type list; we treat this as
      "GraphQL not ready" rather than serve a degenerate schema.
    """
    if not classes:
        return ("no_classes",
                "Ontology has no classes — add classes in the Designer "
                "before querying the knowledge graph via GraphQL.")
    if not properties_list:
        return ("no_properties",
                "Ontology has classes but no relationships or data "
                "properties — GraphQL needs at least one property to "
                "expose meaningful query fields. Add properties in the "
                "Designer or via OWL import.")
    return None


def _get_schema_and_context(
    domain,
    settings,
    *,
    include_inferred: bool = True,
    simulation_id: Optional[str] = None,
):
    """Build (or retrieve cached) GraphQL schema and execution context.

    Raises :class:`ValidationError` only when the ontology is genuinely
    unusable. For the "no classes / no properties" cases the caller
    should prefer :func:`_diagnose_empty_ontology` to render a friendly
    state instead of catching the exception.
    """
    from back.core.graphql import build_schema_for_domain

    ontology = domain.ontology or {}
    classes = ontology.get("classes", [])
    properties_list = ontology.get("properties", [])
    base_uri = ontology.get("base_uri", DEFAULT_BASE_URI)
    display_name = (domain.info or {}).get("name", "")

    diag = _diagnose_empty_ontology(classes, properties_list)
    if diag is not None:
        # Route handlers call ``_diagnose_empty_ontology`` first and
        # return early; if we still got here, the caller chose to keep
        # the legacy "raise" behaviour (e.g. ``/execute``).
        reason, message = diag
        raise ValidationError(message, detail=reason)

    result = build_schema_for_domain(classes, properties_list, base_uri, display_name)
    if not result:
        raise ValidationError(
            "Could not generate GraphQL schema — ontology may be empty."
        )

    schema, metadata = result

    store = get_graphdb(domain, settings)
    if not store:
        raise InfrastructureError(
            "Graph backend not configured or unreachable."
        )

    table = TwinGraphAccess.graph_query_table(
        domain,
        settings,
        store,
        include_inferred=include_inferred,
        simulation_id=simulation_id,
    )

    logger.info(
        "GraphQL context: table=%s, store=%s, classes=%d",
        table,
        type(store).__name__,
        len(classes),
    )

    context = {
        "triplestore": store,
        "table_name": table,
        "base_uri": base_uri,
    }

    return schema, context


# ------------------------------------------------------------------
# Routes
# ------------------------------------------------------------------


@router.get(
    "",
    response_model=GraphQLDomainsResponse,
    summary="List GraphQL-enabled contexts",
    description="Returns contexts that have both MCP/API enabled and a "
    "populated ontology — prerequisites for a GraphQL schema.",
)
async def graphql_list_domains(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = get_domain(session_mgr)
    svc = RegistryService.from_context(domain, settings)
    if not svc.cfg.is_configured:
        return GraphQLDomainsResponse(success=False, message="Registry not configured")

    ok, items, msg = svc.list_mcp_domains(require_ontology=True)
    if not ok:
        return GraphQLDomainsResponse(success=False, message=msg)
    return GraphQLDomainsResponse(
        success=True,
        domains=[
            GraphQLDomainInfo(name=p["name"], description=p["description"])
            for p in items
            if p.get("has_graph", True)
        ],
    )


@router.get(
    "/settings/depth",
    summary="GraphQL depth settings",
    description="Returns the default and maximum relationship traversal depth.",
)
async def graphql_depth_settings():
    return JSONResponse(
        content={
            "default": DEFAULT_DEPTH,
            "max": MAX_DEPTH,
        }
    )


@router.get(
    "/{domain_name}",
    response_class=HTMLResponse,
    summary="GraphiQL playground",
    description="Interactive GraphQL playground for a context's knowledge graph.",
)
async def graphql_playground(
    request: Request,
    domain_name: str,
    domain_version: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    is_external = _is_external_request(request)
    domain = _load_domain_from_registry(
        domain_name,
        session_mgr,
        settings,
        external=is_external,
        domain_version=domain_version,
    )
    _get_schema_and_context(domain, settings)

    display_name = (domain.info or {}).get("name", domain_name)
    api_prefix = (
        EXTERNAL_GRAPHQL_PUBLIC_PREFIX if is_external else "/graphql"
    )
    branding = get_request_ui_branding(request)
    return HTMLResponse(
        _graphiql_html(
            domain_name=domain_name,
            display_name=display_name,
            graphql_api_prefix=api_prefix,
            page_title=f"{branding.get('app_title', 'OntoBricks')} GraphQL - {display_name}",
            logo_url=str(branding.get("logo_url", "/static/global/img/favicon.svg")),
            css_vars=render_ui_branding_css_vars(branding),
        )
    )


@router.post(
    "/{domain_name}",
    summary="Execute GraphQL query",
    description="Execute a GraphQL query against a context's knowledge graph. "
    "The schema is auto-generated from the context's ontology. "
    "Query param ``cache`` (true/false) overrides the context Search cache switch.",
)
async def graphql_execute(
    request: Request,
    domain_name: str,
    body: GraphQLRequest,
    cache: Optional[str] = Query(
        None,
        description="true/false: force search companions on or off. "
        "Omitted uses Configuration → Backend → Search cache.",
    ),
    domain_version: Optional[str] = Query(
        None, description="Registry version (any lifecycle status)."
    ),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    is_external = _is_external_request(request)
    domain = _load_domain_from_registry(
        domain_name,
        session_mgr,
        settings,
        external=is_external,
        domain_version=domain_version,
    )
    assert_public_graph_read(request, domain, settings)
    include_inferred, simulation_id = TwinGraphAccess.source_from_payload(
        {
            "include_inferred": body.include_inferred,
            "simulation_id": body.simulation_id,
        }
    )
    schema, context = _get_schema_and_context(
        domain,
        settings,
        include_inferred=include_inferred,
        simulation_id=simulation_id,
    )
    store = context.get("triplestore")
    if store is not None:
        from back.core.graphdb.search_cache import (
            apply_search_cache_to_store,
            parse_cache_param,
        )

        apply_search_cache_to_store(store, domain, parse_cache_param(cache))

    if body.depth is not None:
        context["depth"] = min(max(body.depth, 1), MAX_DEPTH)

    logger.debug(
        "GraphQL query for '%s' (depth=%s): %s",
        domain_name,
        context.get("depth", DEFAULT_DEPTH),
        body.query[:200],
    )

    result = schema.execute_sync(
        body.query,
        variable_values=body.variables,
        operation_name=body.operationName,
        context_value=context,
    )

    response: Dict[str, Any] = {}
    if result.data is not None:
        response["data"] = result.data
    if result.errors:
        response["errors"] = [
            {
                "message": _graphql_safe_error_message(e),
                "path": getattr(e, "path", None),
            }
            for e in result.errors
        ]

    status = 200 if not result.errors else 400
    return JSONResponse(content=response, status_code=status)


@router.get(
    "/{domain_name}/schema",
    summary="Introspect GraphQL schema (SDL)",
    description="Return the auto-generated GraphQL schema in SDL format.",
)
async def graphql_sdl(
    request: Request,
    domain_name: str,
    domain_version: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    is_external = _is_external_request(request)
    domain = _load_domain_from_registry(
        domain_name,
        session_mgr,
        settings,
        external=is_external,
        domain_version=domain_version,
    )

    # Friendly fallback: when the ontology is too thin to back a GraphQL
    # schema, return a 200 with ``sdl=null`` + a typed ``reason`` + a
    # human message. The Playground JS branches on this to render an
    # in-context hint instead of a blunt "HTTP 400" toast.
    ontology = domain.ontology or {}
    classes = ontology.get("classes", []) or []
    properties_list = ontology.get("properties", []) or []
    diag = _diagnose_empty_ontology(classes, properties_list)
    if diag is not None:
        reason, message = diag
        return JSONResponse(content={
            "sdl": None,
            "ready": False,
            "reason": reason,
            "message": message,
            "stats": {
                "classes": len(classes),
                "properties": len(properties_list),
            },
        })

    schema, _ = _get_schema_and_context(domain, settings)

    from strawberry.printer import print_schema

    sdl = print_schema(schema)
    return JSONResponse(content={"sdl": sdl, "ready": True})


@router.get(
    "/{domain_name}/debug",
    summary="Debug predicate mapping",
    description="Compare triple-store predicates with GraphQL schema expectations. "
    "Also returns subject counts and optional search diagnostics.",
)
async def graphql_debug(
    request: Request,
    domain_name: str,
    type_name: str = Query(None, description="Type to inspect (e.g. Customer)"),
    search: str = Query(None, description="Test search string (e.g. Martinez)"),
    domain_version: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    is_external = _is_external_request(request)
    domain = _load_domain_from_registry(
        domain_name,
        session_mgr,
        settings,
        external=is_external,
        domain_version=domain_version,
    )
    assert_public_graph_read(request, domain, settings)
    schema, context = _get_schema_and_context(domain, settings)

    from back.core.graphql import build_schema_for_domain

    ontology = domain.ontology or {}
    classes = ontology.get("classes", [])
    base_uri = ontology.get("base_uri", "")

    result = build_schema_for_domain(
        classes,
        ontology.get("properties", []),
        base_uri,
        (domain.info or {}).get("name", ""),
    )
    if not result:
        return JSONResponse({"error": "no schema"})

    _, metadata = result
    store = context["triplestore"]
    table = context["table_name"]

    debug_info: dict = {
        "_backend": "graph",
        "_table": table,
        "_store": type(store).__name__,
    }

    for tname, tinfo in metadata.types.items():
        if type_name and tname.lower() != type_name.lower():
            continue
        try:
            store_preds = sorted(store.get_predicates_for_type(table, tinfo.cls_uri))
        except Exception as e:
            store_preds = [f"ERROR: {e}"]

        entry: dict = {
            "class_uri": tinfo.cls_uri,
            "schema_predicate_to_field": tinfo.predicate_to_field,
            "triplestore_predicates": store_preds,
        }

        try:
            all_uris = store.find_subjects_by_type(
                table, tinfo.cls_uri, limit=5, offset=0
            )
            entry["subject_count_sample"] = len(all_uris)
            entry["sample_subjects"] = all_uris[:3]
        except Exception as e:
            entry["subject_count_sample"] = f"ERROR: {e}"

        if search:
            try:
                found = store.find_subjects_by_type(
                    table, tinfo.cls_uri, limit=5, offset=0, search=search
                )
                entry["search_results"] = found
            except Exception as e:
                entry["search_results"] = f"ERROR: {e}"

        debug_info[tname] = entry

    return JSONResponse(content=debug_info)


# ------------------------------------------------------------------
# GraphiQL HTML
# ------------------------------------------------------------------


def _graphiql_html(
    domain_name: str,
    display_name: str,
    graphql_api_prefix: str,
    page_title: str,
    logo_url: str,
    css_vars: str,
) -> str:
    """*graphql_api_prefix* is ``/graphql`` or ``EXTERNAL_GRAPHQL_PUBLIC_PREFIX`` so GraphiQL POSTs to the same mount."""
    escaped_title = escape(page_title, quote=True)
    escaped_logo_url = escape(logo_url, quote=True)
    escaped_css_vars = escape(css_vars, quote=False)
    depth_url_js = json.dumps(f"{graphql_api_prefix}/settings/depth")
    execute_url_js = json.dumps(f"{graphql_api_prefix}/{domain_name}")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>{escaped_title}</title>
  <link rel="icon" href="{escaped_logo_url}" />
  <link href="https://unpkg.com/graphiql@3/graphiql.min.css" rel="stylesheet" />
  <style>
    {escaped_css_vars}
    body {{ margin: 0; overflow: hidden; }}
    #graphiql {{ height: 100vh; }}
    .graphiql-container .topBar {{
      background: #1b3a4b;
    }}
    #depthBar {{
      position: fixed; top: 8px; right: 16px; z-index: 100;
      display: flex; align-items: center; gap: 6px;
      background: rgba(255,255,255,0.9); padding: 4px 10px;
      border-radius: 6px; font-size: 13px; box-shadow: 0 1px 4px rgba(0,0,0,0.15);
    }}
    #depthBar select {{ padding: 2px 6px; border-radius: 4px; border: 1px solid #ccc; }}
  </style>
</head>
<body>
  <div id="depthBar">
    <label for="depthSel">Depth</label>
    <select id="depthSel"></select>
  </div>
  <div id="graphiql"></div>
  <script crossorigin src="https://unpkg.com/react@18/umd/react.production.min.js"></script>
  <script crossorigin src="https://unpkg.com/react-dom@18/umd/react-dom.production.min.js"></script>
  <script crossorigin src="https://unpkg.com/graphiql@3/graphiql.min.js"></script>
  <script>
    (async function() {{
      var dflt = {DEFAULT_DEPTH}, mx = {MAX_DEPTH};
      try {{
        var r = await fetch({depth_url_js});
        if (r.ok) {{ var d = await r.json(); dflt = d.default || dflt; mx = d.max || mx; }}
      }} catch {{}}
      var sel = document.getElementById('depthSel');
      for (var i = 1; i <= mx; i++) {{
        var o = document.createElement('option');
        o.value = i; o.textContent = i;
        if (i === dflt) o.selected = true;
        sel.appendChild(o);
      }}
      function fetcher(params) {{
        var depth = parseInt(sel.value || dflt, 10);
        var body = Object.assign({{}}, params, {{ depth: depth }});
        return fetch({execute_url_js}, {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          credentials: 'same-origin',
          body: JSON.stringify(body),
        }}).then(function(r) {{ return r.json(); }});
      }}
      ReactDOM.createRoot(document.getElementById('graphiql')).render(
        React.createElement(GraphiQL, {{
          fetcher: fetcher,
          defaultEditorToolsVisibility: true,
        }})
      );
    }})();
  </script>
</body>
</html>"""
