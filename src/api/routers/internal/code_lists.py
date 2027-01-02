"""
Internal API -- reusable code lists (#364).

Thin HTTP layer over :class:`back.objects.semantic.CodeListService`.
"""

from fastapi import APIRouter, Depends, Request

from api.routers.internal._helpers import map_route_errors
from back.core.errors import ValidationError
from back.core.helpers import get_data_plane_client, resolve_default_base_uri, run_blocking
from back.objects.semantic import CodeListService, CodeListTableLoader
from back.objects.semantic.CodeListTableLoader import DEFAULT_MAX_VALUES
from back.objects.session import SessionManager, get_session_manager
from back.objects.session import get_domain
from back.core.logging import get_logger
from shared.config.settings import Settings, get_settings

logger = get_logger(__name__)

router = APIRouter(prefix="/ontology/code-lists", tags=["Ontology"])


@router.get("/list")
async def list_code_lists(session_mgr: SessionManager = Depends(get_session_manager)):
    """Code lists of the context, each with the attributes that use it."""
    service = CodeListService(get_domain(session_mgr))
    return {"success": True, "code_lists": service.list()}


@router.post("/save")
async def save_code_list(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Create or update a code list.

    Body: ``{ "code_list": { "uri"?, "label", "description", "concepts": [...] }, "create"?: bool }``.
    Omit ``uri`` to mint it from the global default Base URI and the label.
    """
    data = await request.json()
    domain = get_domain(session_mgr)
    service = CodeListService(domain)
    default_base = resolve_default_base_uri(domain, settings)
    with map_route_errors("Code list save failed", logger):
        entry = service.save(
            data.get("code_list") or {},
            base_uri=default_base,
            create=data.get("create"),
        )
        return {"success": True, "message": "Code list saved", "code_list": entry}


@router.post("/delete")
async def delete_code_list(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete a code list. Refused with 409 while an attribute still uses it."""
    data = await request.json()
    service = CodeListService(get_domain(session_mgr))
    with map_route_errors("Code list delete failed", logger):
        code_lists = service.delete(str(data.get("uri") or ""))
        return {"success": True, "message": "Code list deleted", "code_lists": code_lists}


@router.post("/import")
async def import_code_lists(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Merge SKOS concept schemes into the context.

    Body: ``{ "content": "<SKOS text>", "format": "turtle" | "xml" | "n3" | "nt" | "json-ld" }``.
    """
    data = await request.json()
    service = CodeListService(get_domain(session_mgr))
    with map_route_errors("Code list import failed", logger):
        report = service.import_skos(
            str(data.get("content") or ""), str(data.get("format") or "turtle")
        )
        return {"success": True, "message": "Code lists imported", "report": report}


@router.get("/export")
async def export_code_lists(
    format: str = "turtle",
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Serialise every code list of the context as SKOS."""
    service = CodeListService(get_domain(session_mgr))
    with map_route_errors("Code list export failed", logger):
        content = service.export_skos(format)
        return {"success": True, "content": content, "format": format}


@router.post("/preview-from-table")
async def preview_code_list_from_table(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Preview distinct values from a Unity Catalog table for a code list."""
    data = await request.json()
    domain = get_domain(session_mgr)
    with map_route_errors("Code list table preview failed", logger):
        client = get_data_plane_client(domain, settings)
        if not client:
            raise ValidationError("Databricks is not configured.")
        result = await run_blocking(
            CodeListTableLoader.preview,
            client,
            catalog=str(data.get("catalog") or ""),
            schema=str(data.get("schema") or ""),
            table=str(data.get("table") or ""),
            value_column=str(data.get("value_column") or ""),
            label_column=str(data.get("label_column") or ""),
            definition_column=str(data.get("definition_column") or ""),
            max_values=data.get("max_values", DEFAULT_MAX_VALUES),
            existing_concepts=data.get("existing_concepts"),
        )
        return {"success": True, **result}
