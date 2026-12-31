"""
Internal API -- Settings / configuration JSON endpoints.

Moved from app/frontend/settings/routes.py during the front/back split.
"""

import asyncio
import json

from typing import Optional

from fastapi import APIRouter, Request, Depends, Query, Response, Form, File, UploadFile
from fastapi.responses import PlainTextResponse

from shared.config.settings import get_settings, Settings
from shared.config.constants import DEFAULT_BASE_URI
from back.core.errors import ValidationError
from back.objects.session import SessionManager, get_session_manager
from back.core.helpers import resolve_default_base_uri, resolve_default_emoji, run_blocking
from back.objects.session import get_domain
from api.routers.internal._guards import require
from back.objects.registry import ROLE_ADMIN

from api.routers.internal._permissions import filter_visible_domains
from api.routers.internal._helpers import map_route_errors
from back.core.logging import get_logger, LogManager

from back.objects.domain import SettingsService as config_service
from back.objects.domain.settings import (
    GitHubSettings,
    RegistryDomainSettings,
    RegistrySettings,
    WorkspaceUiSettings,
)

router = APIRouter(prefix="/settings", tags=["Settings"])
logger = get_logger(__name__)


def _settings_request_identity(request: Request) -> tuple[str, str, str, str, str]:
    """Extract user identity primitives for :class:`SettingsService` (no FastAPI types in domain layer)."""
    email = getattr(request.state, "user_email", "") or request.headers.get(
        "x-forwarded-email", ""
    )
    display_name = request.headers.get("x-forwarded-preferred-username", email) or ""
    user_token = request.headers.get("x-forwarded-access-token", "") or ""
    user_role = getattr(request.state, "user_role", "") or ""
    user_domain_role = getattr(request.state, "user_domain_role", "") or ""
    return email, display_name, user_token, user_role, user_domain_role


# ===========================================
# Main Configuration
# ===========================================


@router.get("/current")
async def get_current_config(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get current Databricks configuration."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.build_current_config, session_mgr, settings)


@router.post("/save")
async def save_config(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save Databricks configuration.

    Host/token are per-session.  Warehouse ID is instance-global (admin only).
    Catalog/schema are NOT stored -- they are selected dynamically when needed.
    """
    data = await request.json()
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.apply_config_save(
        data, email, user_token, session_mgr, settings
    )


@router.post("/test-connection")
async def test_connection_post(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Test Databricks connection (POST)."""
    return await config_service.test_connection(session_mgr, settings)


# ===========================================
# Warehouse Selection
# ===========================================


@router.get("/warehouses")
async def get_warehouses(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get available SQL warehouses."""
    return await config_service.fetch_warehouses(session_mgr, settings)


@router.post("/select-warehouse")
async def select_warehouse(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Select a SQL warehouse.

    Tries to persist the choice globally (UC Volume) so all users
    share it.  When the registry is not configured yet (bootstrap
    scenario), falls back to storing in the session so the user
    can immediately browse catalogs and set up the registry.
    """
    data = await request.json()
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.select_warehouse(
        data.get("warehouse_id"),
        email,
        user_token,
        session_mgr,
        settings,
    )


@router.post("/select-build-warehouse")
async def select_build_warehouse(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Select the non-RT SQL warehouse used for build DDL and writes."""
    data = await request.json()
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.select_build_warehouse(
        data.get("warehouse_id"),
        data.get("warehouse_type"),
        False,
        email,
        user_token,
        session_mgr,
        settings,
    )


@router.post("/select-delta-warehouse")
async def select_delta_warehouse(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Select the SQL warehouse used for Delta triple-store graph queries."""
    data = await request.json()
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.select_delta_warehouse(
        data.get("warehouse_id"),
        email,
        user_token,
        session_mgr,
        settings,
        use_sea=bool(data.get("use_sea", False)),
    )


# ===========================================
# Catalog/Schema/Volume Navigation
# ===========================================


@router.get("/catalogs")
async def get_catalogs(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get available Unity Catalog catalogs."""
    return await config_service.fetch_catalogs(session_mgr, settings)


@router.get("/schemas")
async def get_schemas(
    catalog: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get schemas in a catalog (query param version)."""
    return await config_service.fetch_schemas(catalog, session_mgr, settings)


@router.get("/schemas/{catalog}")
async def get_schemas_path(
    catalog: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get schemas in a catalog (path param version)."""
    return await config_service.fetch_schemas(
        catalog,
        session_mgr,
        settings,
        log_label="Get schemas (path)",
    )


@router.get("/volumes")
async def get_volumes(
    catalog: str,
    schema: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get volumes in a schema (query param version)."""
    return await config_service.fetch_volumes(catalog, schema, session_mgr, settings)


@router.get("/volumes/{catalog}/{schema}")
async def get_volumes_path(
    catalog: str,
    schema: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get volumes in a schema (path param version)."""
    return await config_service.fetch_volumes(
        catalog,
        schema,
        session_mgr,
        settings,
        log_label="Get volumes (path)",
    )


@router.get("/uc-assets")
async def get_uc_assets(
    catalog: str,
    schema: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Unity Catalog tables and views in a schema (with table_type)."""
    return await config_service.fetch_uc_assets(catalog, schema, session_mgr, settings)


@router.get("/uc-functions")
async def get_uc_functions(
    catalog: str,
    schema: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Unity Catalog functions in a schema (with parameter metadata)."""
    return await config_service.fetch_uc_functions(
        catalog, schema, session_mgr, settings
    )


@router.get("/jobs")
async def get_entity_jobs(
    q: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Databricks Jobs that declare an entity_id parameter (class Job picker)."""
    from back.objects.domain.settings.RegistrySettings import RegistrySettings

    return await RegistrySettings.fetch_entity_jobs(
        session_mgr, settings, query=q
    )


# ===========================================
# Domain Registry
# ===========================================


@router.get("/registry")
async def get_registry(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return current domain-registry configuration and initialization status."""
    return await run_blocking(config_service.build_registry_get_payload, session_mgr, settings)


@router.get("/registry/check")
async def check_registry_access(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Probe UC schema/Volume existence + Lakebase registry permissions.

    Combines three independent checks:
    - UC schema: exists + USE SCHEMA privilege (REST API, no warehouse needed)
    - UC Volume: exists + READ VOLUME privilege (REST API, no warehouse needed)
    - Lakebase: connection, schema USAGE/CREATE, and per-table CRUD privileges

    Each check runs independently; a failure in one does not stop the others.
    """
    uc_result, lb_result = await asyncio.gather(
        config_service.check_registry_access(session_mgr, settings),
        config_service.check_lakebase_permissions(session_mgr, settings),
        return_exceptions=True,
    )
    # Unwrap exceptions from gather — surface as error payloads
    if isinstance(uc_result, Exception):
        uc_result = {"success": False, "error": str(uc_result)}
    if isinstance(lb_result, Exception):
        lb_result = {"success": False, "error": str(lb_result)}

    return {
        "success": True,
        "uc": uc_result,
        "lakebase": lb_result,
    }


@router.post("/registry/initialize")
async def initialize_registry(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Create the registry Volume (and root marker) if they do not exist.

    On the Lakebase backend this also self-serves the project/schema/UC
    grants the app + MCP service principals need (in-app port of
    ``scripts/bootstrap-lakebase-perms.sh``); the per-SP outcome is
    returned under the ``permissions`` key.
    """
    return await run_blocking(
        config_service.initialize_registry_result, session_mgr, settings
    )


@router.post("/registry/setup", dependencies=[Depends(require(ROLE_ADMIN))])
async def setup_registry(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """First-run setup: create the registry schema as the caller, then Initialize.

    Body: ``{"catalog": "...", "schema": "..."}``. For installs with no
    deploy-time registry location (Databricks Marketplace).
    """
    return await _run_registry_setup(
        RegistrySettings.setup_registry_result, request, session_mgr, settings
    )


@router.post("/registry/setup/check", dependencies=[Depends(require(ROLE_ADMIN))])
async def check_registry_setup(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Dry-run the first-run setup as the caller; changes nothing.

    Body: ``{"catalog": "...", "schema": "..."}``. Returns ``{"checks": [...]}``,
    each with a status and, when it fails, the fix.
    """
    return await _run_registry_setup(
        RegistrySettings.setup_check_result, request, session_mgr, settings
    )


async def _run_registry_setup(
    fn, request: Request, session_mgr: SessionManager, settings: Settings
):
    """Call *fn* with the body's catalog/schema and the caller's token and email."""
    try:
        data = await request.json()
    except ValueError as exc:
        raise ValidationError("Expected a JSON body with catalog and schema") from exc
    if not isinstance(data, dict):
        raise ValidationError("Expected a JSON body with catalog and schema")
    email, _name, user_token, _role, _domain_role = _settings_request_identity(request)
    return await run_blocking(
        fn,
        session_mgr,
        settings,
        str(data.get("catalog") or "").strip(),
        str(data.get("schema") or "").strip(),
        user_token,
        email,
    )


@router.post(
    "/registry/grant-permissions",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def grant_registry_permissions(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Re-apply Lakebase grants for the registry schema to the app SPs.

    Admin-only, in-app equivalent of ``scripts/bootstrap-lakebase-perms.sh``:
    grants ``CAN_USE`` on the project, ``USAGE``/DML on the registry schema,
    and ``ALL_PRIVILEGES`` on the UC catalog to the app + MCP service
    principals. Idempotent — safe to re-run after a rebind/redeploy that
    dropped the schema GRANTs. Control-plane grants are best-effort.
    """
    with map_route_errors("registry grant permissions", logger):
        return await config_service.grant_registry_permissions_result(
            session_mgr, settings
        )


@router.get("/registry/domains")
async def list_registry_domains(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List domains in the registry with name and description.

    Non-admin users only see domains they have a role on; admins see all.
    """
    def _work():
        result = config_service.list_registry_domains_result(
            session_mgr,
            settings,
            user_role=getattr(request.state, "user_role", "") or "",
        )
        result["domains"] = filter_visible_domains(
            request, session_mgr, settings, result.get("domains", [])
        )
        return result

    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(_work)


@router.get("/registry/bridges")
async def list_registry_bridges(
    published_only: bool = Query(False),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List every domain with its bridges and virtual links (Home context ecosystem)."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(
        config_service.list_registry_bridges_result,
        session_mgr,
        settings,
        published_only=published_only,
    )


@router.get("/registry/domains/{domain_name}/graph-objects")
async def list_registry_domain_graph_objects(
    domain_name: str,
    version: str = Query(""),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Unity Catalog graph objects associated with a context (or one version)."""
    return await run_blocking(
        RegistryDomainSettings.list_domain_graph_objects_result,
        domain_name,
        session_mgr,
        settings,
        version=version,
    )


@router.delete("/registry/domains/{domain_name}")
async def delete_registry_domain(
    domain_name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
    delete_github: bool = Query(False),
    delete_graph_objects: bool = Query(False),
):
    """Delete a domain folder and all its versions from the registry."""
    return config_service.delete_registry_domain_result(
        domain_name,
        session_mgr,
        settings,
        delete_github=delete_github,
        delete_graph_objects=delete_graph_objects,
    )


@router.post(
    "/registry/domains/{domain_name}/clone",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def clone_registry_domain(
    domain_name: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Clone one version of a context into a new context (admin only).

    Body: ``{"new_name": str, "version": str (default: latest),
    "base_uri": str (default: auto from the name), "base_uri_auto": bool}``.
    The clone has a single version ``1`` in DRAFT; the graph is not copied.
    """
    payload = await request.json()
    if not isinstance(payload, dict):
        raise ValidationError("Request body must be a JSON object")
    with map_route_errors("clone registry context", logger):
        return await run_blocking(
            RegistryDomainSettings.clone_registry_domain_result,
            domain_name,
            str(payload.get("version") or ""),
            str(payload.get("new_name") or ""),
            str(payload.get("base_uri") or ""),
            bool(payload.get("base_uri_auto", False)),
            session_mgr,
            settings,
        )


@router.delete("/registry/domains/{domain_name}/versions/{version}")
async def delete_registry_version(
    domain_name: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
    delete_github: bool = Query(False),
    delete_graph_objects: bool = Query(False),
):
    """Delete a single version file from a domain in the registry."""
    return config_service.delete_registry_version_result(
        domain_name,
        version,
        user_role=getattr(request.state, "user_role", "") or "",
        session_mgr=session_mgr,
        settings=settings,
        delete_github=delete_github,
        delete_graph_objects=delete_graph_objects,
    )


# ===========================================
# Registry OBX export / import
# ===========================================


@router.post("/registry/export")
async def export_registry_obx(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Export one or several registry domains as a `.obx` (JSON) file.

    Body shape::

        {
            "domains": [
                {"name": "claims", "mode": "all" | "active" | "latest" | "selected",
                 "versions": ["1", "2"]}
            ]
        }

    The response is a streamed JSON body with a ``Content-Disposition``
    attachment header so the browser saves it as ``ontobricks-YYYY-MM-DD.obx``.
    Domains the caller cannot see (per :func:`filter_visible_domains`) are
    silently dropped before the export runs.
    """
    from fastapi.responses import StreamingResponse
    import io

    spec = await request.json()
    requested = spec.get("domains") or []
    if requested:
        visible = filter_visible_domains(
            request, session_mgr, settings, requested
        )
        visible_names = {
            (e.get("name") if isinstance(e, dict) else str(e)) for e in visible
        }
        spec = {
            **spec,
            "domains": [d for d in requested if d.get("name") in visible_names],
        }

    email, _, _, _, _ = _settings_request_identity(request)
    result = config_service.export_registry_obx_result(
        spec, session_mgr, settings, exported_by=email
    )

    envelope = result["envelope"]
    body = json.dumps(envelope, indent=2).encode("utf-8")
    headers = {
        "Content-Disposition": f'attachment; filename="{result["filename"]}"',
        "X-OBX-Format-Version": str(envelope.get("format_version", "")),
        "X-OBX-Ontobricks-Version": envelope.get("ontobricks_version", ""),
        "X-OBX-Domain-Count": str(result.get("domain_count", 0)),
    }
    return StreamingResponse(
        io.BytesIO(body), media_type="application/json", headers=headers
    )


@router.post("/registry/import/preview")
async def preview_registry_obx_import(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Inspect an uploaded `.obx` file and report per-domain conflicts.

    Accepts multipart/form-data with a ``file`` field. Returns the envelope
    metadata (``format_version``, ``ontobricks_version``, …) plus a list of
    incoming domains annotated with ``exists``, ``conflicting_versions``,
    and a ``suggested_new_name`` for the rename action.
    """
    form = await request.form()
    upload = form.get("file")
    if upload is None:
        raise ValidationError("No file provided")
    file_bytes = await upload.read()
    return config_service.preview_obx_import_result(
        file_bytes, session_mgr, settings
    )


@router.post(
    "/registry/import",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def import_registry_obx(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Import a `.obx` file into the registry (admin only).

    Multipart fields:

    * ``file`` -- the uploaded `.obx` JSON body.
    * ``from_github`` -- ``1`` to rebuild and import from the GitHub
      repository (no file; blobs are read at confirm time).
    * ``decisions`` -- JSON string ``[{"name": <folder>,
      "action": "skip"|"overwrite"|"add_missing"|"rename",
      "new_name": <str>}]``. ``overwrite`` and ``add_missing`` both write
      only versions that do not exist locally. Missing entries default
      to ``"skip"``.
    """
    form = await request.form()
    from_github = str(form.get("from_github") or "").lower() in ("1", "true", "yes")
    if from_github:
        email, _, _, _, _ = _settings_request_identity(request)
        file_bytes = await run_blocking(
            GitHubSettings.github_import_bytes, email, session_mgr, settings
        )
    else:
        upload = form.get("file")
        if upload is None:
            raise ValidationError("No file provided")
        file_bytes = await upload.read()

    decisions_raw = form.get("decisions") or "[]"
    try:
        decisions = json.loads(decisions_raw)
    except json.JSONDecodeError as exc:
        raise ValidationError(
            f"Invalid 'decisions' field: not valid JSON ({exc})"
        ) from exc
    if not isinstance(decisions, list):
        raise ValidationError("'decisions' must be a JSON array")

    return config_service.import_registry_obx_result(
        file_bytes, decisions, session_mgr, settings
    )


# ===========================================
# GitHub repository mirror (one repository per instance)
# ===========================================


@router.get("/github", dependencies=[Depends(require(ROLE_ADMIN))])
async def get_github_settings(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the GitHub mirror settings and the last sync status."""
    return await run_blocking(GitHubSettings.get_github_result, session_mgr, settings)


@router.post("/github", dependencies=[Depends(require(ROLE_ADMIN))])
async def save_github_settings(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the GitHub mirror settings (the token stays in a Databricks secret)."""
    data = await request.json()
    if not isinstance(data, dict):
        raise ValidationError("Body must be a JSON object")
    return await run_blocking(
        GitHubSettings.save_github_result, data, session_mgr, settings
    )


@router.post("/github/test", dependencies=[Depends(require(ROLE_ADMIN))])
async def test_github_settings(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Check repository access and claim it for this instance.

    Body (optional): ``{"take_over": true}`` to claim a repository already
    used by another OntoBricks instance.
    """
    try:
        data = await request.json()
    except Exception:  # noqa: BLE001
        data = {}
    take_over = bool(data.get("take_over")) if isinstance(data, dict) else False
    with map_route_errors("GitHub connection test", logger):
        return await run_blocking(
            GitHubSettings.test_github_result, take_over, session_mgr, settings
        )


@router.post("/github/sync-all", dependencies=[Depends(require(ROLE_ADMIN))])
async def sync_all_github(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Rewrite every registry domain/version into the repository in one commit."""
    email, _, _, _, _ = _settings_request_identity(request)
    with map_route_errors("GitHub sync all", logger):
        return await run_blocking(
            GitHubSettings.sync_all_github_result, email, session_mgr, settings
        )


@router.get("/github/obx", dependencies=[Depends(require(ROLE_ADMIN))])
async def github_obx_envelope(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List domains/versions in the GitHub repository (feeds the import modal)."""
    email, _, _, _, _ = _settings_request_identity(request)
    with map_route_errors("GitHub import read", logger):
        return await run_blocking(
            GitHubSettings.github_obx_envelope_result, email, session_mgr, settings
        )


# ===========================================
# Emoji & Base URI Settings
# ===========================================


@router.get("/get-default-emoji")
async def get_default_emoji(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get default emoji setting (instance-global)."""
    def _work():
        domain = get_domain(session_mgr)
        return {"success": True, "emoji": resolve_default_emoji(domain, settings)}

    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(_work)


@router.post("/set-default-emoji")
async def set_default_emoji(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Set default emoji (admin only, stored globally)."""
    data = await request.json()
    emoji = data.get("emoji", "📦")
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.set_default_emoji_result(
        emoji, email, user_token, session_mgr, settings
    )


@router.get("/get-base-uri")
async def get_base_uri(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get default base URI domain (instance-global)."""
    domain = get_domain(session_mgr)
    return {"success": True, "base_uri": resolve_default_base_uri(domain, settings)}


@router.post("/save-base-uri")
async def save_base_uri(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save default base URI domain (admin only, stored globally)."""
    data = await request.json()
    base_uri = data.get("base_uri", DEFAULT_BASE_URI.rstrip("/"))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_base_uri_result(
        base_uri, email, user_token, session_mgr, settings
    )



# ===========================================
# Branding (Navbar Logo)
# ===========================================


@router.get("/ui-branding")
async def get_ui_branding(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
    _role: str = Depends(require(ROLE_ADMIN)),
):
    """Return normalized UI branding settings (admin only)."""
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.get_ui_branding_result(
        email, user_token, session_mgr, settings
    )


@router.post("/ui-branding")
async def save_ui_branding(
    request: Request,
    app_title: str = Form(""),
    primary_color: str = Form(""),
    aurora_color: str = Form(""),
    button_primary_color: str = Form(""),
    button_secondary_color: str = Form(""),
    reset_logo: bool = Form(False),
    logo_file: UploadFile | None = File(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save title/color/Aurora/logo atomically from multipart form data (admin only)."""
    logo_content = None
    logo_mime = None
    if logo_file is not None:
        filename = (getattr(logo_file, "filename", "") or "").strip()
        content = await logo_file.read()
        # Match legacy upload behavior: ignore placeholder/empty file parts.
        if filename and content:
            logo_content = content
            logo_mime = (getattr(logo_file, "content_type", "") or "")
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_ui_branding_result(
        app_title=app_title,
        primary_color=primary_color,
        aurora_color=aurora_color,
        button_primary_color=button_primary_color,
        button_secondary_color=button_secondary_color,
        logo_content=logo_content,
        logo_mime=logo_mime,
        reset_logo=reset_logo,
        email=email,
        user_token=user_token,
        session_mgr=session_mgr,
        settings=settings,
    )


@router.get("/navbar-logo")
async def get_navbar_logo(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the configured navbar logo (or the bundled default)."""
    return config_service.get_navbar_logo_result(session_mgr, settings)


@router.post("/navbar-logo")
async def upload_navbar_logo(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Upload a custom navbar logo (admin only, stored globally).

    Multipart form with a single field ``file``. The image is base64-
    encoded and stored as a ``data:`` URL inside the global config
    blob, so it works identically in local and Databricks App modes
    without touching Volumes or local disk. Recommended source size:
    64×64 px (square).
    """
    form = await request.form()
    upload = form.get("file")
    if upload is None or not hasattr(upload, "read"):
        raise ValidationError("Missing 'file' field in upload")
    content = await upload.read()
    content_type = getattr(upload, "content_type", "") or ""
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.upload_navbar_logo_result(
        content, content_type, email, user_token, session_mgr, settings
    )


@router.delete("/navbar-logo")
async def reset_navbar_logo(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Reset the navbar logo to the bundled default (admin only)."""
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.reset_navbar_logo_result(
        email, user_token, session_mgr, settings
    )


@router.get("/get-registry-cache-ttl")
async def get_registry_cache_ttl(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get registry cache TTL in seconds (instance-global)."""
    return config_service.get_registry_cache_ttl_result(session_mgr, settings)


@router.post("/save-registry-cache-ttl")
async def save_registry_cache_ttl(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save registry cache TTL in seconds (admin only, stored globally)."""
    data = await request.json()
    ttl = int(data.get("registry_cache_ttl", 300))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_registry_cache_ttl_result(
        ttl, email, user_token, session_mgr, settings
    )


@router.get("/graph-limits")
async def get_graph_limits(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get effective graph-read bounds (statement timeout + chat result cap)."""
    return config_service.get_graph_limits_result(session_mgr, settings)


@router.post("/save-graph-limits")
async def save_graph_limits(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save graph-read bounds (admin only, stored globally). ``0`` = unset."""
    data = await request.json()

    def _opt_int(key: str):
        if key not in data or data[key] is None or data[key] == "":
            return None
        try:
            return int(data[key])
        except (TypeError, ValueError) as exc:
            raise ValidationError(f"{key} must be an integer") from exc

    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_graph_limits_result(
        _opt_int("graph_query_timeout_s"),
        _opt_int("graph_chat_result_cap"),
        email,
        user_token,
        session_mgr,
        settings,
    )


@router.get("/data-assets-import-limit")
async def get_data_assets_import_limit(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get the max number of Unity Catalog data assets a domain may import."""
    return config_service.get_data_assets_import_limit_result(session_mgr, settings)


@router.post("/save-data-assets-import-limit")
async def save_data_assets_import_limit(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the data-assets import cap (admin only, stored globally). Default 40."""
    data = await request.json()
    try:
        limit = int(data.get("data_assets_import_limit", 40))
    except (TypeError, ValueError) as exc:
        raise ValidationError("data_assets_import_limit must be an integer") from exc
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_data_assets_import_limit_result(
        limit, email, user_token, session_mgr, settings
    )


@router.get("/explorer-per-type-cap")
async def get_explorer_per_type_cap(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get the default Explorer per-type cap (0 = no cap)."""
    return await run_blocking(
        WorkspaceUiSettings.get_explorer_per_type_cap_result, session_mgr, settings
    )


@router.post("/save-explorer-per-type-cap")
async def save_explorer_per_type_cap(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the default Explorer per-type cap (admin only, stored globally). Default 20."""
    data = await request.json()
    try:
        cap = int(data.get("explorer_per_type_cap", 20))
    except (TypeError, ValueError) as exc:
        raise ValidationError("explorer_per_type_cap must be an integer") from exc
    email, _display_name, user_token, _user_role, _user_domain_role = _settings_request_identity(
        request
    )
    return WorkspaceUiSettings.save_explorer_per_type_cap_result(
        cap, email, user_token, session_mgr, settings
    )


@router.get("/edit-lock-ttl")
async def get_edit_lock_ttl(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get the effective DRAFT edit-lock lease TTL in seconds (0 = disabled)."""
    return config_service.get_edit_lock_ttl_result(session_mgr, settings)


@router.post("/save-edit-lock-ttl")
async def save_edit_lock_ttl(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the DRAFT edit-lock lease TTL in seconds (admin only, global; 0 disables)."""
    data = await request.json()
    ttl_s = int(data.get("edit_lock_ttl_s", 600))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_edit_lock_ttl_result(
        ttl_s, email, user_token, session_mgr, settings
    )


@router.get("/analytics-job-enabled")
async def get_analytics_job_enabled(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get whether oversized graphs may use the serverless analytics job."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.get_analytics_job_enabled_result, session_mgr, settings)


@router.post("/save-analytics-job-enabled")
async def save_analytics_job_enabled(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the serverless analytics job toggle (admin only, global)."""
    data = await request.json()
    enabled = bool(data.get("analytics_job_enabled", False))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_analytics_job_enabled_result(
        enabled, email, user_token, session_mgr, settings
    )


@router.get("/evolution-enabled")
async def get_evolution_enabled(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get whether Ontology → Evolve is turned on (off by default)."""
    return await run_blocking(WorkspaceUiSettings.get_evolution_enabled_result, session_mgr, settings)


@router.post("/save-evolution-enabled")
async def save_evolution_enabled(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the Ontology → Evolve toggle (admin only, global)."""
    data = await request.json()
    enabled = bool(data.get("evolution_enabled", False))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return WorkspaceUiSettings.save_evolution_enabled_result(
        enabled, email, user_token, session_mgr, settings
    )


@router.get("/communities-enabled")
async def get_communities_enabled(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get whether Intelligence → Communities is turned on (on by default)."""
    return await run_blocking(
        WorkspaceUiSettings.get_communities_enabled_result, session_mgr, settings
    )


@router.post("/save-communities-enabled")
async def save_communities_enabled(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the Intelligence → Communities toggle (admin only, global)."""
    data = await request.json()
    enabled = bool(data.get("communities_enabled", True))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return WorkspaceUiSettings.save_communities_enabled_result(
        enabled, email, user_token, session_mgr, settings
    )


@router.get("/patterns-enabled")
async def get_patterns_enabled(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get whether Intelligence → Patterns is turned on (on by default)."""
    return await run_blocking(
        WorkspaceUiSettings.get_patterns_enabled_result, session_mgr, settings
    )


@router.post("/save-patterns-enabled")
async def save_patterns_enabled(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the Intelligence → Patterns toggle (admin only, global)."""
    data = await request.json()
    enabled = bool(data.get("patterns_enabled", True))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return WorkspaceUiSettings.save_patterns_enabled_result(
        enabled, email, user_token, session_mgr, settings
    )


@router.get("/allowed-llm-endpoints")
async def get_allowed_llm_endpoints(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get the admin-configured allowlist of LLM endpoints (empty = allow all)."""
    return await run_blocking(
        WorkspaceUiSettings.get_allowed_llm_endpoints_result, session_mgr, settings
    )


@router.post("/save-allowed-llm-endpoints")
async def save_allowed_llm_endpoints(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the global LLM allowlist (admin only)."""
    data = await request.json()
    endpoints = data.get("allowed_llm_endpoints", [])
    if not isinstance(endpoints, list):
        raise ValidationError("allowed_llm_endpoints must be a list")
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return WorkspaceUiSettings.save_allowed_llm_endpoints_result(
        endpoints, email, user_token, session_mgr, settings
    )


@router.post("/save-cloud-fetch")
async def save_cloud_fetch(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save the global CloudFetch toggle (admin only)."""
    data = await request.json()
    enabled = bool(data.get("use_cloud_fetch", False))
    email, _display_name, user_token, _user_role, _user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.save_use_cloud_fetch_result(
        enabled, email, user_token, session_mgr, settings
    )


# ===========================================
# Permissions Management
# ===========================================


@router.get("/permissions/me")
async def permissions_me(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the current user's identity and resolved role."""
    email, display_name, user_token, user_role, user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.build_permissions_me(
        email,
        display_name,
        user_token,
        user_role,
        user_domain_role,
        session_mgr,
        settings,
    )


@router.get("/permissions/diag")
async def permissions_diag(
    request: Request,
    settings: Settings = Depends(get_settings),
):
    """Diagnostic: run the admin check in detail and return raw results."""
    email = request.headers.get("x-forwarded-email", "")
    _, display_name, user_token, user_role, user_domain_role = (
        _settings_request_identity(request)
    )
    return config_service.build_permissions_diag(
        email,
        display_name,
        user_token,
        user_role,
        user_domain_role,
        settings,
    )


@router.get(
    "/permissions",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def list_app_permissions(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the Databricks App principals (users + groups).

    Read-only mirror of the App's ACL. Used as the row source for
    Settings → Admin → Teams.
    """
    return config_service.list_app_principals_result(session_mgr, settings)


@router.get(
    "/permissions/principals",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def list_principals(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List users and groups from the Databricks App permissions for the picker.

    Always fetches fresh data (bypasses cache) so newly added app users
    appear immediately in the dropdown.
    """
    return config_service.list_principals_result(session_mgr, settings)


@router.get(
    "/permissions/search",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def search_principals(
    q: str = "",
    type: str = "user",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Search all workspace users or groups via SCIM.

    Query parameter ``q`` is the search term (min 2 chars).
    Query parameter ``type`` is ``user`` or ``group``.
    """
    if len(q.strip()) < 2:
        return {"success": True, "results": []}
    return config_service.search_workspace_principals(
        q.strip(), type, session_mgr, settings
    )


# ===========================================
# Domain-Level Permissions
# ===========================================


@router.get(
    "/domain-permissions/{domain_name}",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def list_domain_permissions(
    domain_name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List permission entries for a specific domain (admin only)."""
    return config_service.list_domain_permissions_result(
        domain_name, session_mgr, settings
    )


@router.post(
    "/domain-permissions/{domain_name}",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def add_domain_permission(
    domain_name: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Add or update a permission entry for a specific domain (admin only)."""
    data = await request.json()
    return config_service.add_domain_permission_result(
        domain_name, data, session_mgr, settings
    )


@router.delete(
    "/domain-permissions/{domain_name}/{principal:path}",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def delete_domain_permission(
    domain_name: str,
    principal: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Remove a permission entry for a specific domain (admin only)."""
    return config_service.delete_domain_permission_result(
        domain_name, principal, session_mgr, settings
    )


# ===========================================
# Teams (Settings → Admin → Teams matrix)
# ===========================================


@router.get(
    "/teams",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def teams_matrix(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the Teams matrix payload: domains, principals, and assignments."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.build_teams_matrix_result, session_mgr, settings)


@router.post(
    "/teams",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def teams_save_batch(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Persist a batch of team changes across multiple domains (admin only)."""
    data = await request.json()
    return config_service.save_teams_batch_result(data, session_mgr, settings)


# ===========================================
# Graph DB Engine
# ===========================================


# NOTE: The graph backend *selection* (formerly GET/POST /graph-engine and
# GET/POST /triple-store-backend) moved to a mandatory per-domain choice — see
# the Domain -> General -> Knowledge Graph tab (POST /domain/info). Only the
# Delta connection info (which SQL warehouse) remains a workspace-global read.


@router.get("/delta-warehouse")
async def get_delta_warehouse(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the Delta SQL-warehouse selection + registry location."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.get_delta_warehouse_result, session_mgr, settings)


@router.get("/triple-store/databricks-health")
async def get_triple_store_databricks_health(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Report effective permissions on the Registry UC schema for the app principal."""
    with map_route_errors("Databricks triple store health", logger):
        return config_service.triple_store_databricks_health_result(
            session_mgr, settings
        )


@router.get("/triple-store/databricks-objects")
async def get_triple_store_databricks_objects(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List UC triple-store objects in the Registry schema, grouped by domain."""
    with map_route_errors("Databricks triple store objects", logger):
        return config_service.triple_store_databricks_objects_result(
            session_mgr, settings
        )


@router.get("/graph-engine-config")
async def get_graph_engine_config(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the engine-specific JSON configuration."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.get_graph_engine_config_result, session_mgr, settings)


@router.get("/graph-engine/lakebase-health")
async def get_graph_engine_lakebase_health(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Probe Lakebase connectivity and graph schema (saved global config)."""
    with map_route_errors("graph engine Lakebase health", logger):
        return config_service.graph_engine_lakebase_health_result(session_mgr, settings)


@router.post("/graph-engine/neo4j-test")
async def post_graph_engine_neo4j_test(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Probe Neo4j Bolt connectivity for a named connection or draft fields.

    Body (optional JSON)::

        {
          "connection_name": "Aura Prod",
          "draft": { "name": "...", "uri": "...", "username": "...", ... }
        }
    """
    with map_route_errors("graph engine Neo4j connection test", logger):
        try:
            data = await request.json()
        except Exception:  # noqa: BLE001
            data = {}
        if not isinstance(data, dict):
            data = {}
        draft = data.get("draft") if isinstance(data.get("draft"), dict) else None
        return config_service.graph_engine_neo4j_test_result(
            session_mgr,
            settings,
            connection_name=str(data.get("connection_name") or "").strip(),
            draft=draft,
        )


@router.get(
    "/graph-engine/neo4j-secret-scopes",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def get_graph_engine_neo4j_secret_scopes(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Databricks secret scopes for the Neo4j password "Secret scope" dropdown."""
    with map_route_errors("graph engine Neo4j secret scopes", logger):
        return config_service.graph_engine_neo4j_secret_scopes_result(session_mgr, settings)


@router.get(
    "/graph-engine/neo4j-secret-keys",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def get_graph_engine_neo4j_secret_keys(
    scope: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List secret keys within ``scope`` for the Neo4j password "Secret key" dropdown."""
    with map_route_errors("graph engine Neo4j secret keys", logger):
        return config_service.graph_engine_neo4j_secret_keys_result(
            scope, session_mgr, settings
        )


@router.get("/graph-engine/neo4j-connections")
async def get_graph_engine_neo4j_connections(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List named Neo4j connection profiles from Settings (no passwords)."""
    with map_route_errors("graph engine Neo4j connections", logger):
        return config_service.graph_engine_neo4j_connections_result(
            session_mgr, settings
        )


@router.get("/graph-engine/neo4j-databases")
async def get_graph_engine_neo4j_databases(
    connection_name: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Neo4j databases on the server for a named connection (admin)."""
    with map_route_errors("graph engine Neo4j databases", logger):
        return config_service.graph_engine_neo4j_databases_result(
            session_mgr, settings, connection_name=connection_name
        )


@router.get("/graph-engine/neo4j-labels")
async def get_graph_engine_neo4j_labels(
    connection_name: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List materialised Neo4j graphs (marker labels) with node/edge counts."""
    with map_route_errors("graph engine Neo4j labels", logger):
        return config_service.graph_engine_neo4j_labels_result(
            session_mgr, settings, connection_name=connection_name
        )


@router.get("/graph-engine/neo4j-health")
async def get_graph_engine_neo4j_health(
    connection_name: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Bolt health probe for the Neo4j admin Health tab."""
    with map_route_errors("graph engine Neo4j health", logger):
        return config_service.graph_engine_neo4j_health_result(
            session_mgr, settings, connection_name=connection_name
        )


@router.post(
    "/graph-engine/neo4j-drop-label",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def post_graph_engine_neo4j_drop_label(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Drop one Neo4j graph (marker label) and its schema map (admin).

    Body: ``{ "label": "<marker label>", "connection_name": "..." }``
    """
    with map_route_errors("graph engine Neo4j drop label", logger):
        data = await request.json()
        return config_service.graph_engine_neo4j_drop_label_result(
            (data.get("label") or "").strip(),
            session_mgr,
            settings,
            connection_name=str(data.get("connection_name") or "").strip(),
        )


@router.get("/graph-engine/uc-catalogs")
async def get_graph_engine_uc_catalogs(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Unity Catalog names for the Lakebase managed-sync UC catalog picker (read-only)."""
    with map_route_errors("graph engine UC catalogs", logger):
        return config_service.graph_engine_uc_catalogs_result(session_mgr, settings)


@router.get("/graph-engine/uc-schemas")
async def get_graph_engine_uc_schemas(
    catalog: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Unity Catalog schemas within a catalog for the managed-sync UC schema picker."""
    with map_route_errors("graph engine UC schemas", logger):
        return config_service.graph_engine_uc_schemas_result(catalog, session_mgr, settings)


@router.get("/graph-engine/lakebase-projects")
async def get_graph_engine_lakebase_projects(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Lakebase Autoscaling projects visible in the workspace."""
    with map_route_errors("graph engine Lakebase projects", logger):
        return config_service.graph_engine_lakebase_projects_result(session_mgr, settings)


@router.get("/graph-engine/lakebase-branches")
async def get_graph_engine_lakebase_branches(
    project: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List branches for a Lakebase Autoscaling project."""
    with map_route_errors("graph engine Lakebase branches", logger):
        return config_service.graph_engine_lakebase_branches_result(
            project, session_mgr, settings
        )


@router.get("/graph-engine/lakebase-pg-databases")
async def get_graph_engine_lakebase_pg_databases(
    branch: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Postgres databases on a Lakebase branch."""
    with map_route_errors("graph engine Lakebase PG databases", logger):
        return config_service.graph_engine_lakebase_pg_databases_result(
            branch, session_mgr, settings
        )


@router.get("/graph-engine/lakebase-pg-schemas")
async def get_graph_engine_lakebase_pg_schemas(
    database: str = "",
    branch_path: str = "",
    project: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Postgres schemas in a Lakebase database.

    ``project`` is the project selected in the form: a bare ``branch_path``
    is joined with it (else with the saved project, downstream).
    """
    from back.core.graphdb.engine_config import resolve_lakebase_branch_path

    branch_path = resolve_lakebase_branch_path(
        {"lakebase_branch": branch_path, "lakebase_project": project}
    )
    with map_route_errors("graph engine Lakebase PG schemas", logger):
        return config_service.graph_engine_lakebase_pg_schemas_result(
            database, session_mgr, settings, branch_path=branch_path
        )


@router.get("/graph-engine/lakebase-objects")
async def get_graph_engine_lakebase_objects(
    database: str = "",
    branch_path: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List all user-owned schemas, tables and views in a Lakebase database (admin only).

    ``branch_path`` (full resource path, e.g. ``projects/…/branches/…``) is
    the form's current branch selection; when supplied the connection targets
    that branch directly rather than the saved/bound config.
    """
    with map_route_errors("graph engine Lakebase objects", logger):
        return config_service.graph_engine_lakebase_objects_result(
            database, branch_path, session_mgr, settings
        )


@router.get("/graph-engine/lakebase-sync-objects")
async def get_graph_engine_lakebase_sync_objects(
    database: str = "",
    branch_path: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Unity Catalog / Lakeflow synced-table registrations for the Lakebase graph.

    Only meaningful when ``sync_mode == managed_synced``.  Probes each ``_sync``
    Postgres table against the Databricks synced-tables API in parallel and returns
    state + pipeline_id for each entry.
    """
    with map_route_errors("graph engine Lakebase sync objects", logger):
        return config_service.graph_engine_lakebase_sync_objects_result(
            database, branch_path, session_mgr, settings
        )


@router.post(
    "/graph-engine/drop-uc-object",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def post_graph_engine_drop_uc_object(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Drop a Unity Catalog table or Lakeflow synced-table registration.

    Body: ``{ "full_name": "catalog.schema.table", "is_sync": true|false }``
    """
    with map_route_errors("drop UC object", logger):
        data = await request.json()
        full_name = (data.get("full_name") or "").strip()
        is_sync = bool(data.get("is_sync", False))
        return config_service.graph_engine_drop_uc_object_result(
            full_name, is_sync, session_mgr, settings
        )


@router.post(
    "/graph-engine/lakebase-drop-object",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def post_graph_engine_lakebase_drop_object(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Drop a Postgres schema, table or view in the connected Lakebase database (admin only)."""
    data = await request.json()
    with map_route_errors("graph engine Lakebase drop object", logger):
        return config_service.graph_engine_lakebase_drop_object_result(
            kind=data.get("kind", ""),
            schema=data.get("schema", ""),
            name=data.get("name", ""),
            database=data.get("database", ""),
            branch_path=data.get("branch_path", ""),
            _session_mgr=session_mgr,
            _settings=settings,
        )


@router.get(
    "/graph-engine/lakebase-pg-roles",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def get_graph_engine_lakebase_pg_roles(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List Postgres roles on the graph Lakebase branch + overlay app-user status (admin only)."""
    with map_route_errors("graph engine Lakebase pg roles", logger):
        return config_service.graph_engine_lakebase_pg_roles_result(session_mgr, settings)


@router.post(
    "/graph-engine/lakebase-grant-superuser",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def post_graph_engine_lakebase_grant_superuser(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Grant DATABRICKS_SUPERUSER to a user on the graph Lakebase branch (admin only).

    Body: ``{ "user_email": "user@example.com" }``
    """
    with map_route_errors("graph engine Lakebase grant superuser", logger):
        data = await request.json()
        user_email = (data.get("user_email") or "").strip()
        return config_service.graph_engine_lakebase_grant_superuser_result(
            user_email, session_mgr, settings
        )


@router.post(
    "/graph-engine/lakebase-provision",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def post_graph_engine_lakebase_provision(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Provision a new Lakebase graph DB from scratch (admin only, async).

    Creates the Lakebase instance/project + Postgres database + graph schema
    and grants the app + MCP service principals. Returns a ``task_id`` the UI
    polls via ``GET /tasks/{id}``.

    Body: ``{ name, capacity, branch, database, schema, mcp_app_name,
    grant_uc_catalog }``.
    """
    data = await request.json()
    email, _dn, user_token, _ur, _udr = _settings_request_identity(request)
    with map_route_errors("provision Lakebase graph DB", logger):
        return config_service.graph_engine_lakebase_provision_result(
            data, email, user_token, session_mgr, settings
        )


@router.post("/graph-engine-config")
async def set_graph_engine_config(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Set the engine-specific JSON configuration (admin only, stored globally)."""
    data = await request.json()
    config = data.get("graph_engine_config", {})
    email, _dn, user_token, _ur, _udr = _settings_request_identity(request)
    return config_service.set_graph_engine_config_result(
        config, email, user_token, session_mgr, settings
    )


# ===========================================
# Scheduled tasks (serve refresh, cohorts, analytics, cache refresh)
#
# One generic surface for every task type: the type is a path/body
# field, and its options travel in the ``config`` object. Every type
# targets a context's PUBLISHED version.
# ===========================================


@router.get("/schedules")
async def list_schedules(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return every schedule, of every task type, plus the type catalogue."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(config_service.list_schedules_result, session_mgr, settings)


@router.post("/schedules")
async def save_schedule(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Create or update a schedule of any task type."""
    data = await request.json()
    return config_service.save_schedule_result(data, session_mgr, settings)


@router.get("/schedules/status")
async def scheduler_status():
    """Diagnostic: return the APScheduler internal state (running, jobs, next-run times)."""
    return config_service.scheduler_status_payload()


@router.get("/schedules/rules/{domain_name}")
async def list_cohort_rules_for_domain(
    domain_name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List saved cohort rules for *domain_name* (used by the schedule modal)."""
    return config_service.list_cohort_rules_for_domain_result(
        domain_name, session_mgr, settings
    )


@router.get("/schedules/{task_type}/{domain_name}/history")
async def get_schedule_history(
    task_type: str,
    domain_name: str,
    target: str = Query(default=""),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the run history for a single schedule."""
    return config_service.get_schedule_history_result(
        task_type, domain_name, session_mgr, settings, target_key=target
    )


@router.delete("/schedules/{task_type}/{domain_name}")
async def delete_schedule(
    task_type: str,
    domain_name: str,
    target: str = Query(default=""),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Remove a schedule."""
    return config_service.delete_schedule_result(
        task_type, domain_name, session_mgr, settings, target_key=target
    )


@router.post("/schedules/{task_type}/{domain_name}/run-now")
async def run_schedule_now(
    task_type: str,
    domain_name: str,
    target: str = Query(default=""),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Fire a schedule immediately (one-shot, off its own clock)."""
    return config_service.trigger_schedule_now_result(
        task_type, domain_name, session_mgr, settings, target_key=target
    )


@router.get("/runs/build")
async def get_all_build_runs(
    domain: Optional[str] = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """One page of build runs across every domain (newest-first).

    Backs the build tab of Settings → Automation → Runs. ``domain`` is
    optional: absent or empty means every domain in the registry. Admin-only
    by virtue of the ``/settings`` prefix.
    """
    return config_service.get_all_build_runs_result(
        session_mgr, settings, folder=domain or None, limit=limit, offset=offset
    )


@router.get("/runs/analytics")
async def get_all_analytics_runs(
    domain: Optional[str] = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """One page of analytics runs across every domain (newest-first).

    The analytics tab's counterpart to :func:`get_all_build_runs`; spans every
    version, since the Runs page has no version filter.
    """
    return config_service.get_all_analytics_runs_result(
        session_mgr, settings, folder=domain or None, limit=limit, offset=offset
    )


@router.get("/runs/community")
async def get_all_community_runs(
    domain: Optional[str] = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """One page of community-detection runs across every domain (newest-first).

    Backs the Community tab of Settings → Automation → Runs. Only Detect runs
    are recorded (completed or failed); spans every version.
    """
    return config_service._all_runs_result(
        "community",
        session_mgr,
        settings,
        folder=domain or None,
        limit=limit,
        offset=offset,
    )


@router.get("/runs/patterns")
async def get_all_pattern_runs(
    domain: Optional[str] = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """One page of pattern-detection runs across every domain (newest-first).

    Backs the Patterns tab of Settings → Automation → Runs. Only Detect runs
    are recorded (completed or failed); spans every version.
    """
    return config_service._all_runs_result(
        "pattern",
        session_mgr,
        settings,
        folder=domain or None,
        limit=limit,
        offset=offset,
    )


@router.get("/runs/simulation")
async def get_all_simulation_runs(
    domain: Optional[str] = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """One page of simulation runs across every domain (newest-first).

    Backs the Simulation tab of Settings → Automation → Runs (moved from
    Intelligence → Simulation → Runs). Spans every version; ``domain`` is
    optional.
    """
    return config_service._all_runs_result(
        "simulation",
        session_mgr,
        settings,
        folder=domain or None,
        limit=limit,
        offset=offset,
    )


@router.get("/build-runs/{domain_name}")
async def get_build_runs(
    domain_name: str,
    version: Optional[str] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return the build-run trace for a domain (newest-first, optional version)."""
    return config_service.get_build_runs_result(
        domain_name, session_mgr, settings, version=version, limit=limit
    )


@router.get("/build-analytics/{domain_name}")
async def get_build_analytics(
    domain_name: str,
    version: Optional[str] = Query(default=None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Return aggregate build statistics for a domain (optional version)."""
    return config_service.get_build_analytics_result(
        domain_name, session_mgr, settings, version=version
    )


# ===========================================
# Domain edit locks (admin overview)
# ===========================================


@router.get(
    "/locks",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def list_edit_locks(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List all active domain edit-locks across the registry (admin only)."""
    from back.objects.registry.collab import EditLockService

    with map_route_errors("list edit locks", logger):
        return EditLockService.list_all(session_mgr, settings)


@router.post(
    "/locks/release",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def release_edit_lock_admin(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Force-unlock a ``(folder, version)`` edit-lock (admin only)."""
    from back.objects.registry.collab import EditLockService

    data = await request.json()
    folder = (data.get("folder") or "").strip()
    version = (data.get("version") or "").strip()
    if not folder or not version:
        raise ValidationError("folder and version are required")
    with map_route_errors("force release edit lock", logger):
        return EditLockService.admin_release(
            session_mgr, settings, folder, version
        )


# ===========================================
# Diagnostics
# ===========================================


@router.get(
    "/diagnostics",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def run_diagnostics(settings: Settings = Depends(get_settings)):
    """Run grouped diagnostic checks for all application subsystems (admin only).

    Returns four check groups:

    * **Unity Catalog — Registry** — catalog/schema/volume access + DDL privileges
    * **Lakebase — Registry** — Postgres connection, registry tables, permissions
    * **Lakebase — Graph DB** — graph schema connectivity, tables, permissions
    * **Delta Triple Store** — Delta warehouse, UC objects, Accelerated Sync

    Each group contains individual ``{name, label, status, detail, duration_ms}``
    checks that mirror the shape used by ``GET /settings/diagnostics/readiness``.
    """
    from shared.fastapi.health import run_diagnostics_checks

    return await run_blocking(run_diagnostics_checks, settings)


@router.get(
    "/diagnostics/readiness",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def run_readiness(settings: Settings = Depends(get_settings)):
    """Run the flat dependency readiness probes (admin only).

    Warehouse ``SELECT 1``, registry view DDL, Databricks auth and
    Lakebase probes; their details name hosts, catalogs and schemas, so
    they are never exposed on the anonymous ``GET /health``.
    """
    from shared.fastapi.health import run_readiness_checks

    return await run_blocking(run_readiness_checks, settings)


# ===========================================
# Application Logs
# ===========================================


@router.get(
    "/logs",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def get_app_logs(
    lines: int = Query(default=200, ge=1, le=5000),
):
    """Return the last *lines* lines of the rotating application log file (admin only)."""
    from pathlib import Path as _Path

    mgr = LogManager.instance()
    log_path = mgr.log_path
    if not log_path:
        return {"log_path": None, "log_level": mgr.level, "lines": [], "total_lines": 0}

    def _read() -> list[str]:
        p = _Path(log_path)
        if not p.exists():
            return []
        return p.read_text(encoding="utf-8", errors="replace").splitlines()

    try:
        all_lines: list[str] = await run_blocking(_read)
        tail = all_lines[-lines:]
        return {
            "log_path": log_path,
            "log_level": mgr.level,
            "lines": tail,
            "total_lines": len(all_lines),
        }
    except Exception as exc:
        logger.warning("Failed to read log file %s: %s", log_path, exc)
        return {
            "log_path": log_path,
            "log_level": mgr.level,
            "lines": [f"[Error reading log file: {exc}]"],
            "total_lines": 0,
        }


@router.get(
    "/logs/download",
    dependencies=[Depends(require(ROLE_ADMIN))],
)
async def download_app_logs():
    """Download the full rotating log file as a plain-text attachment (admin only).

    Reads the file atomically into memory so Content-Length always matches the
    actual body — avoids a Content-Length mismatch on a live log that is still
    being written to.
    """
    from pathlib import Path as _Path

    mgr = LogManager.instance()
    log_path = mgr.log_path
    if not log_path:
        return PlainTextResponse("Log file not configured.", status_code=404)

    p = _Path(log_path)
    if not p.exists():
        return PlainTextResponse(f"Log file not found: {log_path}", status_code=404)

    try:
        content: bytes = await run_blocking(p.read_bytes)
    except Exception as exc:
        logger.warning("Failed to read log file for download %s: %s", log_path, exc)
        return PlainTextResponse(f"Error reading log file: {exc}", status_code=500)

    from datetime import datetime as _dt
    stamp = _dt.now().strftime("%Y%m%d_%H%M%S")
    stem = p.stem   # e.g. "ontobricks"
    filename = f"{stem}_{stamp}.log"

    return Response(
        content=content,
        media_type="text/plain; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


