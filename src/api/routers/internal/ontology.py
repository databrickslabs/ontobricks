"""
Internal API -- Ontology JSON endpoints.

Moved from app/frontend/ontology/routes.py during the front/back split.
"""

import asyncio
import json
import re

from fastapi import APIRouter, Request, Depends, File, UploadFile

from api.routers.internal._helpers import map_route_errors
from back.core.errors import (
    GoneError,
    InfrastructureError,
    NotFoundError,
    OntoBricksError,
    ValidationError,
)
from back.objects.session import SessionManager, get_session_manager
from shared.config.settings import get_settings, Settings
from back.objects.ontology import (
    DesignAutofix,
    DesignChecks,
    Enumeration,
    Ontology,
    Rules,
)
from back.objects.ontology.generate import GenerateWorkflow
from back.objects.session import get_domain
from back.core.graphdb import get_graphdb
from back.core.reasoning.virtual_guard import relationship_names
from back.core.task_manager import get_task_manager
from back.core.helpers import (
    get_databricks_host_and_token,
    make_volume_file_service,
    require_domain_llm,
    resolve_warehouse_id,
)
import time

from agents.serialization import serialize_agent_steps
from back.core.industry import (
    get_fibo_catalog,
    get_cdisc_catalog,
    get_fhir_catalog,
    get_iof_catalog,
)
from back.core.industry.fhir import get_fhir_versions
from back.core.logging import get_logger
from back.core.w3c import SHACLService
from back.core.w3c.shacl.constants import (
    RULE_FAMILY_CATEGORIES,
    IF_THEN_ID_PREFIX,
    rule_check_id,
)
from shared.config.constants import (
    DEFAULT_BASE_URI,
    DEFAULT_GRAPH_NAME,
    SPARQL_REMOVAL_CONFIRM_THRESHOLD,
)

router = APIRouter(prefix="/ontology", tags=["Ontology"])
logger = get_logger(__name__)


# ===========================================
# Ontology CRUD API Routes
# ===========================================


@router.get("/load")
async def load_ontology(session_mgr: SessionManager = Depends(get_session_manager)):
    """Load ontology from session."""
    domain = get_domain(session_mgr)
    classes = domain.get_classes()
    properties = domain.get_properties()
    logger.debug(
        "/ontology/load: ontology name=%s, classes=%s, properties=%s",
        domain.ontology.get("name", ""),
        len(classes),
        len(properties),
    )
    if classes:
        logger.debug(
            "/ontology/load: first class=%s", classes[0].get("name", "unknown")
        )

    if Ontology.normalize_property_domain_range(
        {"classes": classes, "properties": properties}
    ):
        logger.info("/ontology/load: fixed domain/range case mismatches in properties")
        domain.ontology["properties"] = properties
        domain.save()

    ontology_name = domain.info.get("name", "").lower() or domain.ontology.get(
        "name", ""
    )
    return {
        "success": True,
        "config": {
            "name": ontology_name,
            "base_uri": domain.ontology.get("base_uri", ""),
            "description": domain.ontology.get("description", ""),
            "classes": classes,
            "properties": properties,
            # Read-only: lets the Studio term picker show and match prefix:localName.
            "prefixes": (domain.ontology.get("rdf_extras") or {}).get("prefixes", {}),
        },
    }


@router.get("/design-checks")
async def get_design_checks(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Run advisory ontology design checks on the session ontology."""
    domain = get_domain(session_mgr)
    report = DesignChecks.run(
        domain.get_classes(),
        domain.get_properties(),
        domain.groups,
        code_lists=domain.code_lists,
    )
    return {"success": True, **report}


@router.post("/design-checks/autofix/propose")
async def propose_design_autofix(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Propose a typed Auto-fix plan for one rule's findings (confirm before apply)."""
    from fastapi.responses import JSONResponse

    from agents.agent_design_fixer import run_agent as run_design_fixer

    with map_route_errors("Design Autofix propose failed", logger):
        data = await request.json()
        findings = data.get("findings") or []
        domain = get_domain(session_mgr)
        llm_endpoint = str((domain.info or {}).get("llm_endpoint") or "").strip()
        llm_available = bool(llm_endpoint)

        llm_runner = None
        if llm_available:
            host, token, endpoint, endpoint_kind = require_domain_llm(
                domain, settings
            )

            def llm_runner(finding, classes, properties, groups):
                return run_design_fixer(
                    finding,
                    classes,
                    properties,
                    groups,
                    host=host,
                    token=token,
                    endpoint=endpoint,
                    endpoint_kind=endpoint_kind,
                )

        result = DesignAutofix.propose(
            findings,
            domain.get_classes(),
            domain.get_properties(),
            domain.groups,
            llm_available=llm_available,
            llm_runner=llm_runner,
            base_uri=domain.ontology.get("base_uri") or "",
        )
        status = 200 if result.get("success") else 400
        return JSONResponse(result, status_code=status)


@router.post("/design-checks/autofix/apply")
async def apply_design_autofix(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Apply confirmed Auto-fix operations to the session ontology."""
    from fastapi.responses import JSONResponse

    with map_route_errors("Design Autofix apply failed", logger):
        data = await request.json()
        operations = data.get("operations") or []
        domain = get_domain(session_mgr)
        result = DesignAutofix.apply(domain, operations)
        status = 200 if result.get("success") else 400
        return JSONResponse(result, status_code=status)


@router.post("/design-checks/autofix/undo")
async def undo_design_autofix(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Undo the most recently applied Sanity Checks Auto-fix batch."""
    from fastapi.responses import JSONResponse

    with map_route_errors("Design Autofix undo failed", logger):
        domain = get_domain(session_mgr)
        result = DesignAutofix.undo(domain)
        status = 200 if result.get("success") else 400
        return JSONResponse(result, status_code=status)


@router.post("/save")
async def save_ontology(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Save ontology to session and clean up orphaned mappings."""
    data = await request.json()
    domain = get_domain(session_mgr)
    return Ontology(domain).save_ontology_config_from_editor(data)


@router.post("/reset")
async def reset_ontology(session_mgr: SessionManager = Depends(get_session_manager)):
    """Reset ontology, associated mappings, and design layout."""
    domain = get_domain(session_mgr)
    domain.reset_ontology()
    logger.info("Ontology, mappings, and design layout reset")
    return {"success": True, "message": "Ontology, mappings, and layout reset"}


# ===========================================
# Class (Entity) Management
# ===========================================


@router.post("/class/add")
async def add_class(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Add a class to the ontology."""
    data = await request.json()
    return Ontology(get_domain(session_mgr)).add_class(data)


@router.post("/class/update")
async def update_class(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Update a class in the ontology."""
    data = await request.json()
    return Ontology(get_domain(session_mgr)).update_class(data)


@router.post("/class/delete")
async def delete_class(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete a class from the ontology and its associated mappings."""
    data = await request.json()
    domain = get_domain(session_mgr)
    return Ontology(domain).delete_class_by_uri(data.get("uri"))


# ===========================================
# Property (Relationship) Management
# ===========================================


@router.post("/property/add")
async def add_property(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Add a property (relationship) to the ontology."""
    data = await request.json()
    return Ontology(get_domain(session_mgr)).add_property(data)


@router.post("/property/update")
async def update_property(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Update a property in the ontology."""
    data = await request.json()
    return Ontology(get_domain(session_mgr)).update_property(data)


@router.post("/property/delete")
async def delete_property(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete a property from the ontology and its associated mappings."""
    data = await request.json()
    domain = get_domain(session_mgr)
    return Ontology(domain).delete_property_by_uri(data.get("uri"))


# ===========================================
# OWL Generation & Import/Export
# ===========================================


@router.post("/generate-owl")
async def generate_owl_endpoint(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Generate OWL from ontology configuration."""
    data = await request.json()
    if not data:
        raise ValidationError("No data provided")

    with map_route_errors("OWL generation failed", logger):
        domain = get_domain(session_mgr)
        ontology_data = dict(data)
        for key in ("rdf_extras", "label_lang"):
            if key not in ontology_data and key in domain.ontology:
                ontology_data[key] = domain.ontology[key]
        constraints = data.get("constraints") or domain.constraints
        if_then_rules = data.get("if_then_rules") or domain.if_then_rules
        axioms = data.get("axioms") or domain.axioms
        expressions = data.get("expressions") or domain.expressions
        groups = data.get("groups") or domain.groups

        owl_content = Ontology.generate_owl(
            ontology_data, constraints, if_then_rules, axioms, expressions, groups
        )
        domain.generated["owl"] = owl_content
        domain.save()

        return {"success": True, "owl": owl_content, "format": "turtle"}


@router.post("/import-owl")
async def import_owl(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Import ontology from OWL/TTL content."""
    data = await request.json()
    owl_content = data.get("content", "")
    if not owl_content:
        raise ValidationError("No OWL content provided")
    with map_route_errors("OWL import failed", logger):
        return Ontology(get_domain(session_mgr)).ingest_owl(
            owl_content,
            name_fallback_to_domain=True,
            outcome="import",
        )


@router.get("/export-owl")
async def export_owl(
    format: str = "turtle",
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Export ontology to OWL (Turtle or JSON-LD)."""
    domain = get_domain(session_mgr)

    if not domain.get_classes():
        raise NotFoundError("No ontology to export")

    fmt = (format or "turtle").strip().lower()
    if fmt not in ("turtle", "json-ld"):
        raise ValidationError(
            f"Unsupported export format: {format}",
            detail="Supported formats: turtle, json-ld",
        )

    with map_route_errors("OWL export failed", logger):
        owl_content = Ontology.generate_owl(
            domain.ontology,
            domain.constraints,
            domain.if_then_rules,
            domain.axioms,
            domain.expressions,
            domain.groups,
            output_format=fmt,
        )
        return {"success": True, "owl_content": owl_content, "format": fmt}


@router.get("/get-loaded-ontology")
async def get_loaded_ontology(
    rules: bool = False,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get currently loaded ontology from session.

    Classes inheriting from a virtual entity also carry its source attributes
    (read from the source context, never stored), so Mapping and Auto-Map see them.
    With ``rules=true`` (the business rule editor) every virtual entity lists its
    own source attributes too, flagged ``virtual``: rules may read them, not write.
    """
    domain = get_domain(session_mgr)
    if domain.get_classes():
        if rules:
            from back.core.helpers import run_blocking
            from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService

            ontology = await run_blocking(VirtualEntityService.rule_ontology, domain, settings)
            return {"success": True, "ontology": ontology}
        ontology = await _with_virtual_inheritance(domain, settings)
        return {"success": True, "ontology": ontology}
    raise NotFoundError("No ontology loaded")


async def _with_virtual_inheritance(domain, settings) -> dict:
    """``domain.ontology`` with the source attributes of virtual ancestors added.

    A source version that cannot be read is skipped: its descendants keep their
    stored attributes and the page still loads.
    """
    from back.core.helpers import run_blocking
    from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService
    from back.objects.ontology import EntityImport

    pins = EntityImport.virtual_parent_pins(domain.ontology)
    if not pins:
        return domain.ontology
    sources = await run_blocking(
        VirtualEntityService.load_source_ontologies, domain, settings, pins
    )
    return EntityImport.with_virtual_inheritance(domain.ontology, sources)


@router.post("/parse-owl")
async def parse_owl_content(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Parse OWL content and store in session."""
    data = await request.json()
    owl_content = data.get("content", "")
    if not owl_content:
        raise ValidationError("No OWL content provided")
    with map_route_errors("OWL parse failed", logger):
        return Ontology(get_domain(session_mgr)).ingest_owl(
            owl_content,
            name_fallback_to_domain=True,
            outcome="parse",
        )


@router.post("/parse-rdfs")
async def parse_rdfs_content(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Parse RDFS content and store in session."""
    data = await request.json()
    rdfs_content = data.get("content", "")
    if not rdfs_content:
        raise ValidationError("No RDFS content provided")
    with map_route_errors("RDFS parse failed", logger):
        return Ontology(get_domain(session_mgr)).apply_parsed_rdfs_to_domain(
            rdfs_content
        )


@router.post("/analyze-import")
async def analyze_import(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Analyse OWL/RDFS content for conflicts against the current session ontology.

    Read-only — the session is never mutated.  Returns a
    :class:`~back.core.w3c.owl.ConflictReport` dict describing every
    incoming entity as ``new``, ``duplicate``, ``uri_conflict``, or
    ``name_conflict``.

    Body: ``{ "content": "...", "format": "owl" | "rdfs" }``
    """
    data = await request.json()
    content = data.get("content", "")
    fmt = (data.get("format") or "owl").lower()
    if not content:
        raise ValidationError("No content provided")
    logger.info("/ontology/analyze-import: format=%s content_len=%d", fmt, len(content))
    with map_route_errors("Import analysis failed", logger):
        result = Ontology(get_domain(session_mgr)).analyze_import(content, format=fmt)
        s = result.get("report", {}).get("summary", {})
        logger.info(
            "/ontology/analyze-import: done — new=%s duplicates=%s conflicts=%s",
            s.get("new"), s.get("duplicates"), s.get("conflicts"),
        )
        return result


@router.post("/merge-import")
async def merge_import(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Append parsed OWL/RDFS content to the current session ontology.

    New entities are added; duplicates are silently skipped; conflicting
    entities are handled according to the user-supplied *resolutions* map.

    Body::

        {
            "content": "...",
            "format": "owl" | "rdfs",
            "resolutions": {
                "<uri_or_name>": "skip" | "overwrite" | "rename:<new_name>"
            }
        }
    """
    data = await request.json()
    content = data.get("content", "")
    fmt = (data.get("format") or "owl").lower()
    resolutions = data.get("resolutions") or {}
    if not content:
        raise ValidationError("No content provided")
    logger.info(
        "/ontology/merge-import: format=%s content_len=%d resolutions=%d",
        fmt, len(content), len(resolutions),
    )
    with map_route_errors("Import merge failed", logger):
        result = Ontology(get_domain(session_mgr)).merge_parsed_owl_to_domain(
            content,
            resolutions,
            format=fmt,
        )
        stats = result.get("stats", {})
        logger.info(
            "/ontology/merge-import: done — classes=%s properties=%s new=%s "
            "duplicates_skipped=%s conflicts_resolved=%s",
            stats.get("classes"), stats.get("properties"), stats.get("new"),
            stats.get("duplicates_skipped"), stats.get("conflicts_resolved"),
        )
        return result


# ===========================================
# Industry Ontology Import (FIBO, CDISC, IOF)
# ===========================================

_INDUSTRY_CATALOGS = {
    "fibo": get_fibo_catalog,
    "cdisc": get_cdisc_catalog,
    "iof": get_iof_catalog,
    "fhir": get_fhir_catalog,
}


@router.get("/{kind}-catalog")
async def industry_catalog(kind: str):
    """Return a domain catalog for the given industry standard."""
    catalog_fn = _INDUSTRY_CATALOGS.get(kind)
    if not catalog_fn:
        raise ValidationError(f"Unknown industry kind: {kind}")
    return {"success": True, "catalog": catalog_fn()}


@router.get("/fhir-versions")
async def fhir_versions():
    """Return the list of supported FHIR release versions."""
    return {"success": True, "versions": get_fhir_versions()}


@router.post("/import-{kind}")
async def import_industry(
    kind: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Fetch industry domain modules, merge, parse, and store in session.

    Expects JSON body: ``{ "domains": ["FND", "BE", ...], "version": "R5" }``
    The ``version`` field is only used by the FHIR importer; other importers ignore it.
    """
    if kind not in _INDUSTRY_CATALOGS:
        raise ValidationError(f"Unknown industry kind: {kind}")
    data = await request.json()
    domain_keys = data.get("domains", [])
    version = data.get("version") or None
    domain = get_domain(session_mgr)
    return Ontology(domain).import_industry_ontology(kind, domain_keys, version=version)


# ===========================================
# Legacy Constraints (kept for backward-compat)
# ===========================================


@router.get("/constraints/list")
async def list_constraints(session_mgr: SessionManager = Depends(get_session_manager)):
    """Get list of legacy constraints from session."""
    domain = get_domain(session_mgr)
    return {"success": True, "constraints": domain.constraints}


# ===========================================
# Data Quality (SHACL Shapes)
# ===========================================


def _selectable_rule_families(domain) -> list:
    """List the non-SHACL rules a data quality run executes, as selectables.

    Each entry mirrors a shape closely enough for the run page to render and
    select it: the ``id`` is the same check id the run reports, so ticking one
    here is what the run filters on.
    """
    families = (
        (IF_THEN_ID_PREFIX, domain.if_then_rules or [], "IF-THEN Rule"),
    )
    rules = []
    for prefix, family, fallback in families:
        for index, rule in enumerate(family or []):
            if not rule.get("enabled", True):
                continue
            rules.append(
                {
                    "id": rule_check_id(prefix, rule, index),
                    "label": rule.get("name") or f"{fallback} {index + 1}",
                    "category": RULE_FAMILY_CATEGORIES[prefix],
                    "family": prefix,
                    "enabled": True,
                }
            )
    return rules


@router.get("/dataquality/list")
async def list_shapes(
    session_mgr: SessionManager = Depends(get_session_manager),
    category: str = "",
):
    """List all SHACL data-quality shapes, optionally filtered by category.

    ``rules`` carries the non-SHACL families a data quality run also executes
    (IF-THEN rules) so they can be selected one
    by one like a shape. They are kept out of ``shapes`` because the ontology
    editor manages actual shapes only. ``derived_shapes`` are the read-only
    rules implied by enumeration attributes; they are never stored.
    """
    domain = get_domain(session_mgr)
    domain.deduplicate_shacl_shapes()
    shapes = domain.shacl_shapes
    rules = _selectable_rule_families(domain)
    derived = Enumeration.derived_shapes(domain.ontology)
    if category:
        shapes = [s for s in shapes if s.get("category") == category]
        derived = [s for s in derived if s.get("category") == category]
        rules = [r for r in rules if r.get("category") == category]
    return {
        "success": True,
        "shapes": shapes,
        "derived_shapes": derived,
        "rules": rules,
    }


@router.post("/dataquality/save")
async def save_shape(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Add or update a SHACL data-quality shape."""
    with map_route_errors("Saving SHACL shape failed", logger):
        data = await request.json()
        shape_data = data.get("shape", {})
        shape_id = shape_data.get("id", "")

        error = Ontology.validate_shape(shape_data)
        if error:
            raise ValidationError(error)

        domain = get_domain(session_mgr)
        shapes = list(domain.shacl_shapes)

        is_update = bool(shape_id and any(s["id"] == shape_id for s in shapes))
        old = next((dict(s) for s in shapes if s.get("id") == shape_id), {})
        if is_update:
            shapes = SHACLService.update_shape(shapes, shape_id, shape_data)
            saved = next((s for s in shapes if s.get("id") == shape_id), shape_data)
        else:
            new_shape = SHACLService.create_shape(
                category=shape_data.get("category", "conformance"),
                target_class=shape_data.get("target_class", ""),
                target_class_uri=shape_data.get("target_class_uri", ""),
                property_path=shape_data.get("property_path", ""),
                property_uri=shape_data.get("property_uri", ""),
                shacl_type=shape_data.get("shacl_type", "sh:minCount"),
                parameters=shape_data.get("parameters", {}),
                severity=shape_data.get("severity", "sh:Violation"),
                message=shape_data.get("message", ""),
                label=shape_data.get("label", ""),
                enabled=shape_data.get("enabled", True),
                conditions=shape_data.get("conditions", []),
                condition_logic=shape_data.get("condition_logic", "and"),
            )
            shapes.append(new_shape)
            saved = new_shape

        domain.shacl_shapes = shapes
        _ref = shape_id or saved.get("label", "") or saved.get("target_class", "")
        domain.record_change(
            "shacl_updated" if is_update else "shacl_added",
            entity_type="shacl", entity_ref=_ref,
            summary=saved.get("label", "") or _ref,
            meta=domain.diff_meta(old if is_update else {}, saved),
        )
        domain.save()
        return {"success": True, "message": "Shape saved", "shapes": shapes}


@router.post("/dataquality/delete")
async def delete_shape(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete a SHACL data-quality shape by id."""
    with map_route_errors("Deleting SHACL shape failed", logger):
        data = await request.json()
        shape_id = data.get("id", "")
        if not shape_id:
            raise ValidationError("Shape id is required")

        domain = get_domain(session_mgr)
        shapes = list(domain.shacl_shapes)
        old = next((dict(s) for s in shapes if s.get("id") == shape_id), {})
        shapes = SHACLService.delete_shape(domain.shacl_shapes, shape_id)
        domain.shacl_shapes = shapes
        domain.record_change(
            "shacl_removed", entity_type="shacl",
            entity_ref=shape_id, summary=old.get("label") or shape_id,
            meta=domain.diff_meta(old, {}),
        )
        domain.save()
        return {"success": True, "message": "Shape deleted", "shapes": shapes}


@router.get("/dataquality/turtle")
async def get_shacl_turtle(session_mgr: SessionManager = Depends(get_session_manager)):
    """Generate and return the SHACL Turtle for all shapes."""
    with map_route_errors("SHACL Turtle generation failed", logger):
        domain = get_domain(session_mgr)
        turtle = Ontology.generate_shacl(
            Enumeration.effective_shapes(domain, include_inherited=False),
            domain.ontology.get("base_uri", ""),
        )
        return {"success": True, "turtle": turtle}


@router.post("/dataquality/import")
async def import_shacl(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Import SHACL shapes from Turtle content."""
    with map_route_errors("SHACL import failed", logger):
        data = await request.json()
        turtle_content = data.get("turtle", "")
        if not turtle_content:
            raise ValidationError("No Turtle content provided")

        svc = SHACLService()
        imported, report = svc.import_shapes_with_report(turtle_content)
        if not imported:
            raise ValidationError("No valid shapes found in the provided Turtle")

        domain = get_domain(session_mgr)
        imported = Enumeration.without_derived(imported, domain.ontology)
        shapes = list(domain.shacl_shapes)
        shapes.extend(imported)
        domain.shacl_shapes = shapes
        domain.save()
        dropped = report.get("conditions_dropped", 0)
        message = f"Imported {len(imported)} shapes"
        if dropped:
            message += f" — {dropped} lost their conditions and now apply to every instance"
        return {
            "success": True,
            "message": message,
            "shapes": shapes,
            "imported_count": len(imported),
            "conditions_dropped": dropped,
        }


@router.get("/dataquality/export")
async def export_shacl(session_mgr: SessionManager = Depends(get_session_manager)):
    """Download SHACL shapes as a Turtle file."""
    from fastapi.responses import Response

    domain = get_domain(session_mgr)
    turtle = Ontology.generate_shacl(
        Enumeration.effective_shapes(domain, include_inherited=False),
        domain.ontology.get("base_uri", ""),
    )
    export_name = (
        domain._data["domain"].get("info", {}).get("name", DEFAULT_GRAPH_NAME)
    )
    filename = f"{export_name}_shacl_shapes.ttl"
    return Response(
        content=turtle,
        media_type="text/turtle",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.post("/dataquality/migrate")
async def migrate_constraints(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """One-time migration: convert legacy constraints to SHACL shapes."""
    with map_route_errors("SHACL migration failed", logger):
        domain = get_domain(session_mgr)
        legacy = domain.constraints
        if not legacy:
            return {
                "success": True,
                "message": "No legacy constraints to migrate",
                "shapes": domain.shacl_shapes,
            }

        svc = SHACLService(base_uri=domain.ontology.get("base_uri", ""))
        migrated = svc.migrate_legacy_constraints(
            legacy, base_uri=domain.ontology.get("base_uri", "")
        )
        migrated_ids = {s["id"] for s in migrated}
        existing = domain.shacl_shapes or []
        manual = [s for s in existing if s.get("id", "") not in migrated_ids]
        domain.shacl_shapes = manual + migrated
        domain.save()
        return {
            "success": True,
            "message": f"Migrated {len(migrated)} constraints to SHACL shapes",
            "shapes": domain.shacl_shapes,
            "migrated_count": len(migrated),
        }


@router.post("/dataquality/cleanup")
async def cleanup_shapes(session_mgr: SessionManager = Depends(get_session_manager)):
    """Remove SHACL shapes that are stale or reference excluded mapping entries.

    A shape is considered stale when any of the following is true:

    - Its ``target_class_uri`` is set but matches no current ontology class (by URI or name).
    - Its ``property_uri`` is set, is not a W3C standard URI, and matches no current
      ontology property or data-property (by URI or name).
    - Its ``target_class_uri`` corresponds to an entity mapping entry marked ``excluded``.
    - Its ``property_uri`` corresponds to a relationship mapping entry marked ``excluded``.

    Global / structural shapes (empty ``target_class_uri``) are always kept.
    """
    with map_route_errors("SHACL cleanup failed", logger):
        domain = get_domain(session_mgr)
        classes = domain.get_classes()
        properties = domain.get_properties()

        class_uris = {c.get("uri") for c in classes if c.get("uri")}
        class_names = {c.get("name") for c in classes if c.get("name")}
        prop_uris = {p.get("uri") for p in properties if p.get("uri")}
        prop_names = {p.get("name") for p in properties if p.get("name")}

        for cls in classes:
            for dp in cls.get("dataProperties", []):
                if dp.get("uri"):
                    prop_uris.add(dp["uri"])
                if dp.get("name"):
                    prop_names.add(dp["name"])

        def _local_name(uri: str) -> str:
            if not uri:
                return ""
            idx = max(uri.rfind("#"), uri.rfind("/"))
            return uri[idx + 1:] if idx >= 0 else uri

        # Excluded mapping URIs — index by full URI *and* local name for robust matching
        excluded_class_uris: set = set()
        excluded_class_locals: set = set()
        for m in domain.get_entity_mappings():
            if m.get("excluded") and m.get("ontology_class"):
                oc = m["ontology_class"]
                excluded_class_uris.add(oc)
                excluded_class_locals.add(_local_name(oc).lower())

        excluded_prop_uris: set = set()
        excluded_prop_locals: set = set()
        for m in domain.get_relationship_mappings():
            if m.get("excluded") and m.get("property"):
                p = m["property"]
                excluded_prop_uris.add(p)
                excluded_prop_locals.add(_local_name(p).lower())

        def _is_stale(shape: dict) -> bool:
            cls_uri = shape.get("target_class_uri", "")
            cls_name = shape.get("target_class", "")
            prop_uri = shape.get("property_uri", "")
            prop_name = shape.get("property_path", "")

            # Global/structural shapes — always keep
            if not cls_uri and not cls_name:
                return False

            # Check excluded mapping entries (URI, local-name, or plain name)
            cls_key = cls_uri or cls_name
            if (
                cls_key in excluded_class_uris
                or _local_name(cls_key).lower() in excluded_class_locals
                or cls_name.lower() in excluded_class_locals
            ):
                return True

            if prop_uri or prop_name:
                prop_key = prop_uri or prop_name
                if (
                    prop_key in excluded_prop_uris
                    or _local_name(prop_key).lower() in excluded_prop_locals
                    or prop_name.lower() in excluded_prop_locals
                ):
                    return True

            # Check parameter values that reference classes (sh:class, sh:node)
            params = shape.get("parameters", {})
            for param_key in ("sh:class", "sh:node"):
                ref = params.get(param_key, "")
                if ref and (
                    ref in excluded_class_uris
                    or _local_name(ref).lower() in excluded_class_locals
                ):
                    return True

            # Class no longer in ontology
            if cls_uri not in class_uris and cls_uri not in class_names:
                if _local_name(cls_uri) not in class_names:
                    return True

            # Property no longer in ontology (skip W3C standard URIs)
            if prop_uri and "w3.org" not in prop_uri:
                if (
                    prop_uri not in prop_uris
                    and prop_uri not in prop_names
                    and _local_name(prop_uri) not in prop_names
                ):
                    return True

            return False

        existing = list(domain.shacl_shapes)
        kept = [s for s in existing if not _is_stale(s)]
        removed = len(existing) - len(kept)

        domain.shacl_shapes = kept
        domain.save()
        return {
            "success": True,
            "message": f"Removed {removed} stale rule(s)",
            "shapes": kept,
            "removed": removed,
        }


@router.get("/dataquality/suggest")
async def suggest_shapes(session_mgr: SessionManager = Depends(get_session_manager)):
    """Auto-suggest SHACL shapes from current ontology (read-only, not persisted).

    Introspects OWL classes, properties and ``domain.constraints`` to produce:

    - completeness (sh:minCount) for class-listed data properties and OWL
      minCardinality / cardinality / someValuesFrom restrictions
    - cardinality (sh:maxCount) from owl:FunctionalProperty and max/exact cardinality
    - uniqueness (sh:sparql) from owl:InverseFunctionalProperty
    - datatype (sh:datatype) and relationship (sh:class) from property ranges

    Filters out any suggestion whose id already exists in domain.shacl_shapes.
    """
    with map_route_errors("SHACL suggestion failed", logger):
        domain = get_domain(session_mgr)
        classes = domain.get_classes()
        properties = domain.get_properties()
        constraints = domain.constraints
        base_uri = domain.ontology.get("base_uri", "")
        existing_ids = {s.get("id") for s in domain.shacl_shapes}
        all_suggestions = SHACLService.suggest_from_ontology(
            classes, properties, base_uri, constraints=constraints
        )
        new_suggestions = [s for s in all_suggestions if s.get("id") not in existing_ids]
        return {
            "success": True,
            "suggestions": new_suggestions,
            "total": len(new_suggestions),
        }


@router.post("/dataquality/accept-suggestions")
async def accept_suggested_shapes(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Save selected auto-generated SHACL shapes to domain.shacl_shapes.

    Only shapes whose id is not already present are added (no overwrites).
    """
    with map_route_errors("Accepting SHACL suggestions failed", logger):
        data = await request.json()
        accepted_shapes = data.get("shapes", [])
        if not accepted_shapes:
            raise ValidationError("No shapes provided")

        domain = get_domain(session_mgr)
        existing = list(domain.shacl_shapes)
        existing_ids = {s.get("id") for s in existing}
        added = 0
        for shape in accepted_shapes:
            if shape.get("id") in existing_ids:
                continue
            existing.append(shape)
            existing_ids.add(shape.get("id"))
            added += 1

        domain.shacl_shapes = existing
        domain.save()
        return {
            "success": True,
            "message": f"Added {added} rule(s)",
            "shapes": existing,
            "added": added,
        }


# ===========================================
# IF-THEN Rules Management
# ===========================================


@router.get("/if-then/list")
async def list_if_then_rules(session_mgr: SessionManager = Depends(get_session_manager)):
    """Get list of IF-THEN rules from session."""
    domain = get_domain(session_mgr)
    return {"success": True, "rules": domain.if_then_rules}


@router.post("/if-then/save")
async def save_if_then_rule(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Save an IF-THEN rule (add or update)."""
    with map_route_errors("Saving IF-THEN rule failed", logger):
        data = await request.json()
        rule = data.get("rule", {})
        index = data.get("index", -1)

        domain = get_domain(session_mgr)
        errors = Rules.validate_if_then_rule(rule) + _virtual_rule_errors(
            "if_then_rules", rule, _virtual_class_names(domain), _relationship_names(domain)
        )
        if errors:
            raise ValidationError("; ".join(errors))

        rules = domain.if_then_rules

        is_update = 0 <= index < len(rules)
        old = dict(rules[index]) if is_update else {}
        if is_update:
            rules[index] = rule
        else:
            rules.append(rule)

        domain.if_then_rules = rules
        if is_update:
            Rules.rename_business_rule_refs(
                domain.get_classes(), old.get("name", ""), rule.get("name", "")
            )
        domain.record_change(
            "if_then_updated" if is_update else "if_then_added",
            entity_type="if_then", entity_ref=rule.get("name", ""),
            summary=rule.get("name", ""),
            meta=domain.diff_meta(old, rule),
        )
        domain.save()
        return {
            "success": True,
            "message": "IF-THEN rule saved successfully",
            "rules": rules,
        }


@router.post("/if-then/delete")
async def delete_if_then_rule(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete an IF-THEN rule by index."""
    with map_route_errors("Deleting IF-THEN rule failed", logger):
        data = await request.json()
        index = data.get("index", -1)
        domain = get_domain(session_mgr)
        rules = domain.if_then_rules

        if not (0 <= index < len(rules)):
            raise ValidationError("Invalid rule index")

        removed = dict(rules[index]) if isinstance(rules[index], dict) else {}
        removed_name = removed.get("name", "")
        rules.pop(index)
        domain.if_then_rules = rules
        if removed_name and not any(
            isinstance(r, dict) and r.get("name") == removed_name for r in rules
        ):
            Rules.drop_business_rule_refs(domain.get_classes(), removed_name)
        domain.record_change(
            "if_then_removed", entity_type="if_then",
            entity_ref=removed_name, summary=removed_name,
            meta=domain.diff_meta(removed, {}),
        )
        domain.save()
        return {"success": True, "message": "IF-THEN rule deleted", "rules": rules}


@router.post("/if-then/validate")
async def validate_if_then_rule(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Validate an IF-THEN rule: syntax and attribute use on virtual entities."""
    data = await request.json()
    rule = data.get("rule", {})
    errors = Ontology.validate_if_then_rule(rule) + _virtual_rule_errors(
        "if_then_rules", rule, _virtual_class_names(get_domain(session_mgr)),
        _relationship_names(get_domain(session_mgr)),
    )
    if errors:
        raise ValidationError("IF-THEN rule is invalid", detail="; ".join(str(e) for e in errors))
    return {"success": True, "valid": True, "message": "Rule syntax is valid"}


@router.get("/shacl-rules/text")
async def get_shacl_rules_text(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Serialize all IF/THEN rules as a combined SHACL-AF Turtle document."""
    from back.core.reasoning.shacl_rules.rule_serializer import (
        serialize_rules_to_turtle,
    )

    domain = get_domain(session_mgr)
    text = serialize_rules_to_turtle(domain.if_then_rules, domain.ontology)
    return {"success": True, "text": text}


@router.get("/shacl-rules/export")
async def export_shacl_rules(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Download the generated SHACL-AF rules as a Turtle (.ttl) file."""
    from fastapi.responses import Response
    from back.core.reasoning.shacl_rules.rule_serializer import (
        serialize_rules_to_turtle,
    )

    domain = get_domain(session_mgr)
    text = serialize_rules_to_turtle(domain.if_then_rules, domain.ontology)
    export_name = (
        domain._data["domain"].get("info", {}).get("name", DEFAULT_GRAPH_NAME)
    )
    filename = f"{export_name}_shacl_rules.ttl"
    return Response(
        content=text,
        media_type="text/turtle",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.post("/shacl-rules/preview")
async def preview_shacl_rule(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Transpile a single IF/THEN rule to its generated SHACL-AF form.

    Read-only: used by the visual editor to show the SHACL a rule compiles to
    as it is built. Transpilation is one-directional (no SHACL→rule parser).
    """
    from back.core.reasoning.shacl_rules.rule_serializer import preview_rule_shacl

    with map_route_errors("SHACL rule preview failed", logger):
        data = await request.json()
        domain = get_domain(session_mgr)
        result = preview_rule_shacl(
            data.get("name", ""),
            data.get("antecedent", ""),
            data.get("consequent", ""),
            domain.ontology,
            action=data.get("action", "assert"),
        )
        return {"success": True, **result}


# ===========================================
# Business Rules — Generic CRUD for new rule types
# (sparql_rules)
# ===========================================

_RULE_TYPES = {
    "sparql_rules": "sparql_rules",
}


@router.get("/rules/{rule_type}/list")
async def list_rules(
    rule_type: str,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """List rules of a given type from the ontology session."""
    key = _RULE_TYPES.get(rule_type)
    if not key:
        raise ValidationError(f"Unknown rule type: {rule_type}")
    domain = get_domain(session_mgr)
    rules = (domain.ontology or {}).get(key, [])
    return {"success": True, "rules": rules}


@router.get("/rules/export")
async def export_rules(session_mgr: SessionManager = Depends(get_session_manager)):
    """Download Simple and Complex rules as one versioned JSON document."""
    import json

    from fastapi.responses import Response

    from back.objects.ontology.RulesPackage import build_package

    domain = get_domain(session_mgr)
    export_name = domain._data["domain"].get("info", {}).get("name", DEFAULT_GRAPH_NAME)
    package = build_package(
        export_name,
        domain.if_then_rules,
        (domain.ontology or {}).get("sparql_rules", []),
    )
    return Response(
        content=json.dumps(package, indent=2, ensure_ascii=False),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{export_name}_rules.json"'},
    )


@router.post("/rules/import")
async def import_rules(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Upsert Simple and Complex rules from a rules file; invalid rules are reported."""
    from back.objects.ontology.RulesPackage import apply_package

    with map_route_errors("Importing rules failed", logger):
        try:
            data = await request.json()
        except ValueError as exc:
            raise ValidationError("The file is not valid JSON") from exc

        domain = get_domain(session_mgr)
        existing_sparql = list((domain.ontology or {}).get("sparql_rules", []))
        virtual_classes = _virtual_class_names(domain)
        relationships = _relationship_names(domain)
        result = apply_package(
            data,
            list(domain.if_then_rules),
            existing_sparql,
            extra_errors=lambda key, rule: _virtual_rule_errors(
                key, rule, virtual_classes, relationships
            ),
        )

        domain.if_then_rules = result.if_then_rules
        domain._data["ontology"]["sparql_rules"] = result.sparql_rules
        # Same audit actions as the single-rule save routes (if_then_added,
        # if_then_updated, sparql_rules_added, sparql_rules_updated).
        for kind, action, name in result.changes:
            entity_type = "if_then" if kind == "if_then_rules" else kind
            verb = "added" if action == "added" else "updated"
            domain.record_change(
                f"{entity_type}_{verb}",
                entity_type=entity_type,
                entity_ref=name,
                summary=name,
            )
        domain.save()
        return {
            "success": True,
            "added": result.added,
            "replaced": result.replaced,
            "rejected": result.rejected,
        }


@router.post("/rules/{rule_type}/save")
async def save_rule(
    rule_type: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Add or update a rule by index."""
    key = _RULE_TYPES.get(rule_type)
    if not key:
        raise ValidationError(f"Unknown rule type: {rule_type}")
    with map_route_errors("Saving rule failed", logger):
        data = await request.json()
        rule = data.get("rule", {})
        index = data.get("index", -1)

        if not rule.get("name"):
            raise ValidationError("Rule name is required")
        # A disabled rule may be saved as-is so a legacy rule that no longer
        # compiles can still be switched off.
        domain = get_domain(session_mgr)
        if rule.get("enabled", True):
            from back.core.reasoning import SPARQLRuleEngine

            errors = SPARQLRuleEngine.validate_rule(rule) + _virtual_rule_errors(
                key, rule, _virtual_class_names(domain), _relationship_names(domain)
            )
            if errors:
                raise ValidationError("; ".join(errors))

        rules = list((domain.ontology or {}).get(key, []))

        is_update = 0 <= index < len(rules)
        old = dict(rules[index]) if is_update else {}
        if is_update:
            rules[index] = rule
        else:
            rules.append(rule)

        domain._data["ontology"][key] = rules
        domain.record_change(
            f"{key}_updated" if is_update else f"{key}_added",
            entity_type=key, entity_ref=rule.get("name", ""),
            summary=rule.get("name", ""),
            meta=domain.diff_meta(old, rule),
        )
        domain.save()
        return {"success": True, "message": "Rule saved", "rules": rules}


@router.post("/rules/{rule_type}/delete")
async def delete_rule(
    rule_type: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Delete a rule by index."""
    key = _RULE_TYPES.get(rule_type)
    if not key:
        raise ValidationError(f"Unknown rule type: {rule_type}")
    with map_route_errors("Deleting rule failed", logger):
        data = await request.json()
        index = data.get("index", -1)

        domain = get_domain(session_mgr)
        rules = list((domain.ontology or {}).get(key, []))

        if not (0 <= index < len(rules)):
            raise ValidationError("Invalid rule index")

        removed = dict(rules[index]) if isinstance(rules[index], dict) else {}
        rules.pop(index)
        domain._data["ontology"][key] = rules
        domain.record_change(
            f"{key}_removed",
            entity_type=key, entity_ref=removed.get("name", ""),
            summary=removed.get("name", ""),
            meta=domain.diff_meta(removed, {}),
        )
        domain.save()
        return {"success": True, "message": "Rule deleted", "rules": rules}


@router.post("/rules/{rule_type}/validate")
async def validate_rule(
    rule_type: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Validate a rule using the corresponding engine validator."""
    key = _RULE_TYPES.get(rule_type)
    if not key:
        raise ValidationError(f"Unknown rule type: {rule_type}")

    data = await request.json()
    rule = data.get("rule", {})
    errors: list = []

    with map_route_errors("Rule validation failed", logger):
        if key == "sparql_rules":
            from back.core.reasoning import SPARQLRuleEngine

            errors = SPARQLRuleEngine.validate_rule(rule) + _virtual_rule_errors(
                key, rule, _virtual_class_names(get_domain(session_mgr)),
                _relationship_names(get_domain(session_mgr)),
            )

    if errors:
        raise ValidationError("; ".join(str(e) for e in errors))
    return {"success": True, "valid": True, "message": "Rule is valid"}


@router.post("/rules/sparql_rules/removal-preview")
async def sparql_removal_preview(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Count the triples a removal rule would hide, without writing anything."""
    from back.core.reasoning import ReasoningService, SPARQLRuleEngine
    from back.core.reasoning.rules.rule_kind import RULE_KIND_REMOVAL, sparql_rule_kind
    from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService

    data = await request.json()
    rule = dict(data.get("rule") or {})
    errors = SPARQLRuleEngine.validate_rule(rule)
    if not errors and sparql_rule_kind(rule.get("query")) != RULE_KIND_REMOVAL:
        errors = ["Only a DELETE rule has a removal preview"]
    if errors:
        return {
            "success": False,
            "count": 0,
            "requires_confirmation": False,
            "errors": errors,
        }

    domain = get_domain(session_mgr)
    store = get_graphdb(domain, settings, for_write=False)
    rule_ontology = VirtualEntityService.rule_ontology(domain, settings)
    count = ReasoningService(domain, store, rule_ontology=rule_ontology).count_sparql_removal(rule)
    return {
        "success": True,
        "count": count,
        "requires_confirmation": count > SPARQL_REMOVAL_CONFIRM_THRESHOLD,
        "errors": [],
    }


# ===========================================
# Business Rules — Auto-generate via Agent
# ===========================================

# Maps each rule list to its engine validator. IF-THEN is validated via Ontology.
_RULE_VALIDATORS_KEYS = ("if_then_rules", "sparql_rules")


def _ontology_name_sets(domain, settings) -> tuple:
    """Return (class_names, property_names) as lowercased local-name sets.

    Used to verify that generated rules only reference entities/relationships
    that actually exist in the ontology. Property names include both object
    properties (relationships), datatype properties (class attributes) and the
    attributes a virtual entity reads from its source context.
    """
    from back.objects.digitaltwin.node.VirtualEntityService import VirtualEntityService

    ontology = VirtualEntityService.rule_ontology(domain, settings)
    class_names: set = set()
    property_names: set = set()
    for cls in ontology.get("classes") or []:
        name = cls.get("name") or cls.get("localName")
        if name:
            class_names.add(name.lower())
        for dp in cls.get("dataProperties", []) or []:
            dp_name = dp.get("name") or dp.get("localName")
            if dp_name:
                property_names.add(dp_name.lower())
    for prop in ontology.get("properties") or []:
        name = prop.get("name") or prop.get("localName")
        if name:
            property_names.add(name.lower())
    return class_names, property_names


def _virtual_class_names(domain) -> set:
    """Lowercased names of the virtual classes of *domain*, see ``Rules.virtual_class_names``."""
    return Ontology.virtual_class_names(domain.get_classes())


def _relationship_names(domain) -> set:
    """Lowercased names of the relationships of *domain* (rules may link virtual entities)."""
    return relationship_names({"properties": domain.get_properties()})


def _virtual_rule_errors(
    key: str, rule: dict, virtual_classes: set, relationships: frozenset = frozenset()
) -> list:
    """Writes to a virtual entity in *rule* (empty = allowed).

    Reading a virtual entity's attributes is allowed; writing its type or
    attributes is not, but a relationship may link or unlink it. A
    disabled Complex rule is never evaluated, so it may be saved as-is and is
    not checked.
    """
    if key == "sparql_rules" and not rule.get("enabled", True):
        return []
    return Ontology.virtual_write_errors(key, rule, virtual_classes, relationships)


def _validate_business_rule(
    key: str,
    rule: dict,
    class_names: set = None,
    property_names: set = None,
    virtual_classes: set = None,
    relationships: frozenset = frozenset(),
) -> list:
    """Return validation errors for *rule* of the given list *key* (empty = valid).

    When ``class_names`` / ``property_names`` are supplied, the rule is also
    checked so it only references entities/relationships present in the ontology
    (derived consequent subtypes / result classes / output columns excepted).
    When ``virtual_classes`` is supplied, the rule may not write to a virtual
    entity (reading its attributes stays allowed).
    """
    if key == "if_then_rules":
        errors = Ontology.validate_if_then_rule(rule)
    elif key == "sparql_rules":
        from back.core.reasoning import SPARQLRuleEngine

        errors = SPARQLRuleEngine.validate_rule(rule)
    else:
        return [f"Unknown rule type: {key}"]

    if class_names is not None and property_names is not None:
        errors = errors + Ontology.rule_reference_errors(
            key, rule, class_names, property_names
        )
    if virtual_classes is not None:
        errors = errors + _virtual_rule_errors(key, rule, virtual_classes, relationships)
    return errors


def _norm_ws(value) -> str:
    """Canonicalise a rule string for duplicate detection.

    Collapses whitespace, normalises the IF-THEN conjunction glyph, and removes
    spacing around commas so cosmetic formatting differences don't defeat the
    duplicate check.
    """
    text = re.sub(r"\s+", " ", str(value or "")).strip().lower().replace("\u2227", "^")
    return re.sub(r"\s*,\s*", ",", text)


def _rule_signature(key: str, rule: dict) -> tuple:
    """Content identity for a rule, used to skip duplicates on accept.

    Two rules with the same logical content collide even if named
    differently, so re-accepting an already-stored suggestion is a no-op.
    """
    if key == "if_then_rules":
        return (
            "if_then",
            _norm_ws(rule.get("antecedent")),
            _norm_ws(rule.get("consequent")),
            rule.get("action") or "assert",
        )
    if key == "sparql_rules":
        return ("sparql", _norm_ws(rule.get("query")))
    return ("raw", json.dumps(rule, sort_keys=True, default=str))


@router.post("/business-rules/generate-async")
async def generate_business_rules_async(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Start business-rules generation via ``agent_business_rules_generator``.

    Proposes IF-THEN and SPARQL rules from the live ontology design and the
    domain's uploaded documents. Poll
    ``GET /tasks/{task_id}`` for ``result`` containing the candidate
    rule lists; the user reviews and accepts them via
    ``POST /ontology/business-rules/accept-suggestions``.
    """
    import threading

    data = await request.json()
    guidelines = data.get("guidelines", "")
    options = data.get("options", {})
    documents = data.get("documents", [])

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, llm_endpoint_kind = require_domain_llm(
        domain, settings
    )
    warehouse_id = resolve_warehouse_id(domain, settings)

    tm = get_task_manager()
    task = tm.create_task(
        name="Generate Business Rules",
        task_type="business_rules_generation",
        steps=[
            {"name": "init", "description": "Initializing agent"},
            {"name": "gather", "description": "Gathering ontology design & documents"},
            {"name": "generate", "description": "Proposing business rules with AI"},
            {"name": "finalize", "description": "Finalizing"},
        ],
    )

    def run_generation():
        try:
            tm.start_task(task.id, "Starting agent…")

            def on_step(msg: str):
                tm.update_progress(task.id, task.progress, msg)

            agent_result = Ontology(domain).generate_rules_with_agent(
                host=host,
                token=token,
                endpoint_name=llm_endpoint,
                options=options,
                guidelines=guidelines,
                selected_docs=documents,
                warehouse_id=warehouse_id,
                on_step=on_step,
            )

            if not agent_result.success:
                tm.fail_task(
                    task.id, agent_result.error or "Agent did not produce output"
                )
                return

            tm.advance_step(task.id, "Finalizing…")
            tm.complete_task(
                task.id,
                result={
                    "if_then_rules": agent_result.if_then_rules,
                    "sparql_rules": agent_result.sparql_rules,
                    "agent_steps": serialize_agent_steps(agent_result.steps),
                    "agent_iterations": agent_result.iterations,
                    "agent_usage": agent_result.usage,
                },
                message=(
                    f"Proposed {agent_result.total_rules()} rule(s): "
                    f"{len(agent_result.if_then_rules)} IF-THEN, "
                    f"{len(agent_result.sparql_rules)} SPARQL"
                ),
            )
        except Exception as e:
            logger.exception("Business rules async generation failed: %s", e)
            tm.fail_task(task.id, "Business rules generation failed unexpectedly")

    thread = threading.Thread(target=run_generation, daemon=True)
    thread.start()

    return {"success": True, "task_id": task.id, "message": "Agent task started"}


@router.post("/business-rules/accept-suggestions")
async def accept_business_rules_suggestions(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Validate and persist the rules the user selected from the suggestions.

    Body: ``{ if_then_rules: [...], sparql_rules: [...] }``. Each rule is
    validated with its engine validator; valid rules are appended to the
    session and saved. Invalid rules are reported back (with reasons) and
    skipped.
    """
    with map_route_errors("Accepting business rule suggestions failed", logger):
        data = await request.json()
        domain = get_domain(session_mgr)

        added: dict[str, int] = {}
        rejected: list = []
        duplicates: list = []
        dirty = False
        class_names, property_names = _ontology_name_sets(domain, settings)
        virtual_classes = _virtual_class_names(domain)
        relationships = _relationship_names(domain)

        for key in _RULE_VALIDATORS_KEYS:
            candidates = data.get(key, [])
            if not isinstance(candidates, list) or not candidates:
                continue

            if key == "if_then_rules":
                existing = domain.if_then_rules
            else:
                existing = list((domain.ontology or {}).get(key, []))

            # Identity of rules already stored, so we never persist a duplicate.
            seen = {_rule_signature(key, r) for r in existing if isinstance(r, dict)}

            count = 0
            for rule in candidates:
                if not isinstance(rule, dict):
                    continue
                errors = _validate_business_rule(
                    key, rule, class_names, property_names, virtual_classes, relationships
                )
                if errors:
                    rejected.append(
                        {
                            "type": key,
                            "name": rule.get("name", "(unnamed)"),
                            "errors": [str(e) for e in errors],
                        }
                    )
                    continue
                sig = _rule_signature(key, rule)
                if sig in seen:
                    duplicates.append(
                        {"type": key, "name": rule.get("name", "(unnamed)")}
                    )
                    continue
                rule.setdefault("enabled", True)
                existing.append(rule)
                seen.add(sig)
                count += 1

            if count:
                dirty = True
                added[key] = count
                if key == "if_then_rules":
                    domain.if_then_rules = existing
                else:
                    domain._data["ontology"][key] = existing

        if dirty:
            domain.save()

        return {
            "success": True,
            "added": added,
            "added_total": sum(added.values()),
            "rejected": rejected,
            "duplicates": duplicates,
            "duplicates_total": len(duplicates),
            "if_then_rules": domain.if_then_rules,
            "sparql_rules": (domain.ontology or {}).get("sparql_rules", []),
        }


# ===========================================
# Axioms Management
# ===========================================


@router.get("/axioms/list")
async def list_axioms(session_mgr: SessionManager = Depends(get_session_manager)):
    """Get list of axioms and expressions from session."""
    domain = get_domain(session_mgr)
    return {"success": True, "axioms": domain.axioms, "expressions": domain.expressions}


@router.post("/axioms/save")
async def save_axiom(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Save an axiom or expression (add or update).

    Accepts ``collection``: ``"expressions"`` or ``"axioms"`` (default).
    """
    with map_route_errors("Saving axiom failed", logger):
        data = await request.json()
        axiom = data.get("axiom", {})
        index = data.get("index", -1)
        collection = data.get("collection", "axioms")

        if not axiom.get("type"):
            raise ValidationError("Axiom type is required")

        domain = get_domain(session_mgr)
        if collection == "expressions":
            items = domain.expressions
        else:
            items = domain.axioms

        kind = "expression" if collection == "expressions" else "axiom"
        is_update = 0 <= index < len(items)
        old = dict(items[index]) if is_update else {}
        if is_update:
            items[index] = axiom
        else:
            items.append(axiom)

        if collection == "expressions":
            domain.expressions = items
        else:
            domain.axioms = items
        _ref = axiom.get("subject") or axiom.get("type") or kind
        domain.record_change(
            f"{kind}_updated" if is_update else f"{kind}_added",
            entity_type=kind, entity_ref=_ref, summary=_ref,
            meta=domain.diff_meta(old, axiom),
        )
        domain.save()
        return {
            "success": True,
            "message": "Axiom saved successfully",
            "axioms": domain.axioms,
            "expressions": domain.expressions,
        }


@router.post("/axioms/delete")
async def delete_axiom(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete an axiom or expression by index.

    Accepts ``collection``: ``"expressions"`` or ``"axioms"`` (default).
    """
    with map_route_errors("Deleting axiom failed", logger):
        data = await request.json()
        index = data.get("index", -1)
        collection = data.get("collection", "axioms")
        domain = get_domain(session_mgr)

        if collection == "expressions":
            items = domain.expressions
        else:
            items = domain.axioms

        if not (0 <= index < len(items)):
            raise ValidationError("Invalid axiom index")

        kind = "expression" if collection == "expressions" else "axiom"
        removed = dict(items[index]) if isinstance(items[index], dict) else {}
        items.pop(index)
        if collection == "expressions":
            domain.expressions = items
        else:
            domain.axioms = items
        _ref = removed.get("subject") or removed.get("type") or kind
        domain.record_change(
            f"{kind}_removed",
            entity_type=kind, entity_ref=_ref, summary=_ref,
            meta=domain.diff_meta(removed, {}),
        )
        domain.save()
        return {
            "success": True,
            "message": "Axiom deleted",
            "axioms": domain.axioms,
            "expressions": domain.expressions,
        }


@router.get("/axioms/get-by-class/{class_uri:path}")
async def get_axioms_by_class(
    class_uri: str, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Get all axioms and expressions for a specific class."""
    domain = get_domain(session_mgr)

    def _matches(a):
        return class_uri in (
            a.get("class1"),
            a.get("class2"),
            a.get("className"),
            a.get("subject"),
        )

    return {
        "success": True,
        "axioms": [a for a in domain.axioms if _matches(a)],
        "expressions": [a for a in domain.expressions if _matches(a)],
    }


@router.get("/axioms/get-by-type/{axiom_type}")
async def get_axioms_by_type(
    axiom_type: str, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Get all axioms or expressions of a specific type."""
    domain = get_domain(session_mgr)
    both = list(domain.axioms) + list(domain.expressions)
    return {"success": True, "axioms": [a for a in both if a.get("type") == axiom_type]}


# ===========================================
# Group Management (entity groups via owl:unionOf)
# ===========================================


@router.get("/groups/list")
async def list_groups(session_mgr: SessionManager = Depends(get_session_manager)):
    """Get list of entity groups from session."""
    domain = get_domain(session_mgr)
    return {"success": True, "groups": domain.groups}


@router.post("/groups/save")
async def save_group(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Create or update an entity group.

    Body: ``{ "group": { "name", "label", "description", "color", "icon", "members": [...] }, "index": -1 }``
    When ``index >= 0`` the group at that position is replaced; otherwise a new
    group is appended (duplicating a name is prevented).
    """
    data = await request.json()
    domain = get_domain(session_mgr)
    groups = Ontology(domain).save_group(data.get("group", {}), data.get("index", -1))
    return {"success": True, "message": "Group saved", "groups": groups}


@router.post("/groups/delete")
async def delete_group(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Delete an entity group by index or name."""
    data = await request.json()
    domain = get_domain(session_mgr)
    groups = Ontology(domain).delete_group(
        index=data.get("index", -1), name=data.get("name", "")
    )
    return {"success": True, "message": "Group deleted", "groups": groups}


@router.post("/groups/members")
async def update_group_members(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Add or remove members from a group.

    Body: ``{ "name": "G1", "add": ["D"], "remove": ["A"] }``
    """
    data = await request.json()
    domain = get_domain(session_mgr)
    groups = Ontology(domain).update_group_members(
        data.get("name", ""),
        add=data.get("add", []),
        remove=data.get("remove", []),
    )
    return {"success": True, "message": "Members updated", "groups": groups}


# ===========================================
# Dashboard Management
# ===========================================


@router.get("/dashboards/list")
async def list_dashboards(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get list of available Databricks dashboards."""
    with map_route_errors("Listing Databricks dashboards failed", logger):
        from back.core.databricks import DatabricksClient

        domain = get_domain(session_mgr)
        host, token = get_databricks_host_and_token(domain, settings)

        if not host:
            raise ValidationError("Databricks host not configured")

        from back.core.helpers import run_blocking

        client = DatabricksClient(host=host, token=token)
        dashboards = await run_blocking(client.get_dashboards)

        return {"success": True, "dashboards": dashboards}


@router.get("/dashboards/{dashboard_id}/parameters")
async def get_dashboard_parameters(
    dashboard_id: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Get dashboard parameters for mapping to ontology attributes."""
    with map_route_errors("Getting dashboard parameters failed", logger):
        from back.core.databricks import DatabricksClient

        domain = get_domain(session_mgr)
        host, token = get_databricks_host_and_token(domain, settings)

        if not host:
            raise ValidationError("Databricks host not configured")

        from back.core.helpers import run_blocking

        client = DatabricksClient(host=host, token=token)
        result = await run_blocking(client.get_dashboard_parameters, dashboard_id)

        if "error" in result and result["error"]:
            raise InfrastructureError(
                "Failed to load dashboard parameters",
                detail=str(result["error"]),
            )

        return {"success": True, **result}


# ===========================================
# Cross-Domain Bridges
# ===========================================


def _other_domain_details(domain, details):
    """Registry domain details without the current context."""
    current_name = (domain.info.get("name") or "").strip().lower()
    current_folder = (domain.domain_folder or "").strip().lower()
    return [
        p
        for p in details
        if p["name"].strip().lower() not in (current_name, current_folder)
    ]


@router.get("/bridges/domains")
async def list_bridge_domains(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List registry domains available as bridge targets (excludes the current domain)."""
    with map_route_errors("Listing bridge contexts failed", logger):
        from back.objects.registry import RegistryService
        from back.core.helpers import run_blocking

        domain = get_domain(session_mgr)
        svc = RegistryService.from_context(domain, settings)
        ok, details, msg = await run_blocking(svc.list_domain_details_cached)
        if not ok:
            raise InfrastructureError("Listing registry contexts failed", detail=msg)

        domains = _other_domain_details(domain, details)
        return {"success": True, "domains": domains, "projects": domains}


@router.get("/bridges/inherited")
async def list_inherited_bridges(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """``{class_name: bridges}`` the reference classes inherit from their source context."""
    with map_route_errors("Listing inherited bridges failed", logger):
        from back.objects.digitaltwin import NodeBridgeRegistry
        from back.core.helpers import run_blocking

        domain = get_domain(session_mgr)
        inherited = await run_blocking(
            NodeBridgeRegistry.for_classes,
            domain.get_classes() or [],
            domain.domain_folder or "",
            session_mgr=session_mgr,
            settings=settings,
        )
        return {"success": True, "classes": inherited}


@router.get("/bridges/domains/{domain_name}/classes")
async def list_bridge_domain_classes(
    domain_name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Load a target domain's ontology classes for bridge selection."""
    with map_route_errors("Loading bridge context classes failed", logger):
        from back.objects.registry import RegistryService
        from back.core.helpers import run_blocking

        domain = get_domain(session_mgr)
        svc = RegistryService.from_context(domain, settings)
        ok, data, _version, msg = await run_blocking(
            svc.load_latest_domain_data,
            domain_name,
        )
        if not ok:
            raise InfrastructureError(
                "Loading bridge context ontology failed", detail=msg
            )

        ontology = svc._extract_latest_ontology(data)
        raw_classes = ontology.get("classes", [])

        classes = [
            {
                "name": c.get("name", ""),
                "uri": c.get("uri", ""),
                "label": c.get("label", c.get("name", "")),
                "emoji": c.get("emoji", "📦"),
                "description": c.get("description", c.get("comment", "")),
            }
            for c in raw_classes
            if c.get("name")
        ]
        return {
            "success": True,
            "domain": domain_name,
            "project": domain_name,
            "base_uri": ontology.get("base_uri", ""),
            "classes": classes,
        }


# ===========================================
# Entity import (Studio "Import entity")
# ===========================================


def _refuse_current_domain(domain, domain_name: str) -> None:
    current = {
        (domain.info.get("name") or "").strip().lower(),
        (domain.domain_folder or "").strip().lower(),
    }
    if domain_name.strip().lower() in current:
        raise ValidationError("Cannot import entities from the current context")


async def _load_source_ontology(domain, settings, domain_name: str, version: str):
    """Ontology of *domain_name* at exactly *version*; refuses the current domain.

    The version is the one the user picked (and that imported entities keep):
    it is never replaced by another one.
    """
    from back.objects.registry import RegistryService
    from back.objects.registry.read_version_selection import load_pinned_ontology
    from back.core.helpers import run_blocking

    _refuse_current_domain(domain, domain_name)
    if not version:
        raise ValidationError(f'A version of context "{domain_name}" is required')
    svc = RegistryService.from_context(domain, settings)
    ok, source, msg = await run_blocking(load_pinned_ontology, svc, domain_name, version)
    if not ok:
        raise InfrastructureError("Loading source context ontology failed", detail=msg)
    return source, version


@router.get("/entity-import/sources")
async def entity_import_sources(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Standard vocabularies offered by "Reuse existing", and which are loaded (no registry needed)."""
    with map_route_errors("Listing standard vocabularies failed", logger):
        from back.objects.ontology import VocabularyCatalogService, VocabularyStore

        loaded = VocabularyStore(session_mgr).loaded()
        return {"success": True, "sources": VocabularyCatalogService.sources(loaded)}


@router.post("/entity-import/vocabularies/{vocabulary_id}/upload")
async def entity_import_vocabulary_upload(
    vocabulary_id: str,
    file: UploadFile = File(...),
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Load the official file of a standard vocabulary into this session."""
    with map_route_errors("Loading the vocabulary file failed", logger):
        from back.core.helpers import run_blocking
        from back.objects.ontology import VocabularyStore

        data = await file.read()
        source = await run_blocking(VocabularyStore(session_mgr).upload, vocabulary_id, data)
        return {"success": True, "source": source}


@router.post("/entity-import/vocabularies/{vocabulary_id}/fetch")
async def entity_import_vocabulary_fetch(
    vocabulary_id: str,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Load a standard vocabulary into this session from its official URL (SHA-256 checked)."""
    with map_route_errors("Fetching the vocabulary failed", logger):
        from back.core.helpers import run_blocking
        from back.objects.ontology import VocabularyStore

        source = await run_blocking(VocabularyStore(session_mgr).fetch, vocabulary_id)
        return {"success": True, "source": source}


@router.get("/entity-import/vocabularies/{vocabulary_id}/catalog")
async def entity_import_vocabulary_catalog(
    vocabulary_id: str,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Classes, relationships and properties of a loaded vocabulary, flagged against this ontology."""
    with map_route_errors("Loading standard vocabulary failed", logger):
        from back.core.helpers import run_blocking
        from back.objects.ontology import VocabularyCatalogService, VocabularyStore

        content = VocabularyStore(session_mgr).content(vocabulary_id)
        domain = get_domain(session_mgr)
        catalog = await run_blocking(
            VocabularyCatalogService.catalog,
            vocabulary_id,
            content,
            domain.ontology,
            domain.assignment,
        )
        return {"success": True, "vocabulary": catalog["source"]["id"], **catalog}


@router.get("/entity-import/domains/{domain_name}/versions")
async def entity_import_versions(
    domain_name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Versions of another domain an entity can be imported from, newest first."""
    with map_route_errors("Listing context versions failed", logger):
        from back.objects.registry import RegistryService
        from back.core.helpers import run_blocking

        domain = get_domain(session_mgr)
        _refuse_current_domain(domain, domain_name)
        svc = RegistryService.from_context(domain, settings)
        versions = await run_blocking(svc.list_versions_sorted, domain_name)
        return {"success": True, "domain": domain_name, "versions": versions}


@router.get("/entity-import/domains/{domain_name}/catalog")
async def entity_import_catalog(
    domain_name: str,
    version: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Entities and relationships of another domain at *version*, flagged against the current one."""
    with map_route_errors("Loading entity import catalog failed", logger):
        from back.objects.ontology import EntityImport

        domain = get_domain(session_mgr)
        source, version = await _load_source_ontology(
            domain, settings, domain_name, (version or "").strip()
        )
        catalog = EntityImport.build_catalog(source, domain.ontology, domain.assignment)
        return {"success": True, "domain": domain_name, "version": version, **catalog}


async def _find_entity_matches_async(domain, settings, name: str):
    """Find entities matching *name* (case-insensitive) across every version of every other context."""
    import asyncio
    from back.objects.ontology import EntityImport
    from back.objects.registry import RegistryService
    from back.objects.registry.read_version_selection import load_pinned_ontology
    from back.core.helpers import run_blocking

    if not (name or "").strip():
        return []
    svc = RegistryService.from_context(domain, settings)
    ok, details, msg = await run_blocking(svc.list_domain_details_cached)
    if not ok:
        raise InfrastructureError("Listing registry contexts failed", detail=msg)

    async def _load_version(domain_name: str, version: str):
        try:
            ok_src, source, src_msg = await run_blocking(
                load_pinned_ontology, svc, domain_name, version
            )
            if not ok_src:
                logger.warning(
                    "entity-import matches: skipping context %r v%s: %s",
                    domain_name, version, src_msg,
                )
                return None
            return (domain_name, version, source)
        except OntoBricksError as exc:
            logger.warning(
                "entity-import matches: skipping context %r v%s: %s",
                domain_name, version, exc.message,
            )
            return None

    async def _load_context(domain_name: str):
        try:
            versions = await run_blocking(svc.list_versions_sorted, domain_name)
            if not versions:
                return []
            loaded_versions = await asyncio.gather(
                *(_load_version(domain_name, v) for v in versions)
            )
            return [item for item in loaded_versions if item is not None]
        except OntoBricksError as exc:
            logger.warning(
                "entity-import matches: skipping context %r: %s", domain_name, exc.message
            )
            return []

    others = _other_domain_details(domain, details)
    per_context = await asyncio.gather(*(_load_context(other["name"]) for other in others))
    sources = [item for ctx_items in per_context for item in ctx_items]
    return EntityImport.find_matches(name, sources)


@router.get("/entity-import/matches")
async def entity_import_matches(
    name: str = "",
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Entities called *name* across every version of every other context (Add Entity check).

    Loads all versions of all other contexts concurrently using a single RegistryService
    (newest version first per context). A version whose ontology cannot be loaded is
    skipped, so one broken context or version does not hide the matches of the others.
    """
    with map_route_errors("Looking up entity in other contexts failed", logger):
        if not (name or "").strip():
            return {"success": True, "name": name, "matches": []}
        domain = get_domain(session_mgr)
        matches = await _find_entity_matches_async(domain, settings, name)
        return {"success": True, "name": name, "matches": matches}


@router.post("/entity-import")
async def entity_import(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Copy or link selected entities (and their relationships) from another domain version,
    or copy terms of a loaded standard vocabulary (``vocabulary`` instead of ``domain``)."""
    with map_route_errors("Entity import failed", logger):
        data = await request.json()
        vocabulary_id = (data.get("vocabulary") or "").strip()
        if vocabulary_id:
            from back.objects.ontology import VocabularyImport, VocabularyStore

            return VocabularyImport(get_domain(session_mgr)).import_terms(
                vocabulary_id,
                VocabularyStore(session_mgr).content(vocabulary_id),
                [n for n in data.get("entities") or [] if isinstance(n, str)],
                [n for n in data.get("properties") or [] if isinstance(n, str)],
                links=[n for n in data.get("links") or [] if isinstance(n, str) and n],
                renames=data.get("renames") or {},
            )
        domain_name = (data.get("domain") or "").strip()
        version = str(data.get("version") or "").strip()
        names = [n for n in data.get("entities") or [] if isinstance(n, str) and n]
        links = [n for n in data.get("links") or [] if isinstance(n, str) and n]
        if not domain_name or not (names or links):
            raise ValidationError("A source context and at least one entity are required")
        domain = get_domain(session_mgr)
        source, version = await _load_source_ontology(domain, settings, domain_name, version)
        return Ontology(domain).import_entities_from_domain(
            source,
            names,
            data.get("renames") or {},
            source_domain=domain_name,
            source_version=version,
            links=links,
        )


@router.get("/entity-import/source-entity")
async def entity_import_source_entity(
    name: str,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Read-only view of a virtual entity: its source class, at the version it is pinned to."""
    with map_route_errors("Loading the source entity failed", logger):
        from back.objects.ontology import EntityImport

        domain = get_domain(session_mgr)
        reference = next(
            (c for c in domain.get_classes() if c.get("name") == name), None
        )
        if reference is None:
            raise NotFoundError(f'Unknown entity "{name}"')
        if not reference.get("reference"):
            raise ValidationError(f'"{name}" is not a virtual entity')
        pin = EntityImport.pin_of(reference)
        if pin is None:
            raise ValidationError(f'"{name}" has no source context')
        source_domain, source_version = pin
        source, version = await _load_source_ontology(
            domain, settings, source_domain, source_version
        )
        view = EntityImport.source_view(source, reference)
        return {"success": True, "domain": source_domain, "version": version, **view}


@router.post("/entity-import/unlink")
async def entity_import_unlink(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Turn a class linked to another context back into a local class."""
    with map_route_errors("Unlinking entity failed", logger):
        data = await request.json()
        name = (data.get("entity") or "").strip()
        if not name:
            raise ValidationError("An entity name is required")
        domain = get_domain(session_mgr)
        return Ontology(domain).unlink_entity_reference(name)


@router.post("/entity-import/repin")
async def entity_import_repin(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Retarget a virtual entity to another version of its source context."""
    with map_route_errors("Changing virtual entity version failed", logger):
        from back.objects.ontology import EntityImport

        data = await request.json()
        name = (data.get("entity") or "").strip()
        target_version = str(data.get("version") or "").strip()
        if not name:
            raise ValidationError("An entity name is required")
        if not target_version:
            raise ValidationError("A target version is required")
        domain = get_domain(session_mgr)
        reference = next(
            (c for c in domain.get_classes() if c.get("name") == name), None
        )
        if reference is None:
            raise NotFoundError(f'Unknown entity "{name}"')
        if not reference.get("reference"):
            raise ValidationError(f'"{name}" is not a virtual entity')
        source_domain = ((reference.get("importedFrom") or {}).get("domain") or "").strip()
        if not source_domain:
            raise ValidationError(f'"{name}" has no source context')
        source, version = await _load_source_ontology(
            domain, settings, source_domain, target_version
        )
        return EntityImport(domain).repin_reference(name, source, version)


@router.post("/align-iris")
async def align_iris(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Re-home the context's own class, relationship and code list IRIs under its Base URI.

    Body ``{"dry_run": true}`` only reports what would move.
    """
    with map_route_errors("Aligning IRIs failed", logger):
        try:
            data = await request.json()
        except ValueError:
            data = {}
        domain = get_domain(session_mgr)
        return Ontology(domain).align_iris(dry_run=bool((data or {}).get("dry_run")))


# ===========================================
# OWL File Operations (Unity Catalog)
# ===========================================


@router.get("/list-owl-files")
async def list_owl_files(
    catalog: str = None,
    schema: str = None,
    volume: str = None,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """List OWL files from Unity Catalog Volume."""
    if not all([catalog, schema, volume]):
        raise ValidationError("Missing required parameters")

    with map_route_errors("Listing OWL files failed", logger):
        domain = get_domain(session_mgr)
        uc_service = make_volume_file_service(domain, settings)
        success, files, message = uc_service.list_files(
            catalog, schema, volume, extensions=[".ttl", ".owl", ".rdf"]
        )
        if not success:
            raise InfrastructureError("Listing OWL files failed", detail=message)
        return {"success": True, "files": files}


@router.post("/load-owl-file")
async def load_owl_file(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Load and parse an OWL file from Unity Catalog."""
    data = await request.json()
    catalog, schema, volume, filename = (
        data.get("catalog"),
        data.get("schema"),
        data.get("volume"),
        data.get("filename"),
    )

    if not all([catalog, schema, volume, filename]):
        raise ValidationError("Missing required fields")

    with map_route_errors("Loading OWL file failed", logger):
        domain = get_domain(session_mgr)
        uc_service = make_volume_file_service(domain, settings)
        file_path = f"/Volumes/{catalog}/{schema}/{volume}/{filename}"

        success, owl_content, message = uc_service.read_file(file_path)
        if not success:
            raise InfrastructureError(
                "Reading OWL file from volume failed", detail=message
            )

        return Ontology(domain).ingest_owl(
            owl_content,
            name_fallback_to_domain=False,
            outcome="load_file",
        )


@router.post("/save-to-uc")
async def save_ontology_to_uc(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Save OWL ontology to Unity Catalog volume."""
    from api.routers.internal._helpers import save_content_to_uc

    return await save_content_to_uc(
        request, session_mgr, settings, log_context="ontology"
    )


@router.post("/update-relationship-references")
async def update_relationship_references(
    request: Request, session_mgr: SessionManager = Depends(get_session_manager)
):
    """Update references when a relationship is renamed."""
    data = await request.json()
    old_name, new_name = data.get("old_name"), data.get("new_name")
    if not old_name or not new_name:
        raise ValidationError("Both old_name and new_name are required")
    updates = Ontology(get_domain(session_mgr)).rename_relationship_references(
        old_name, new_name
    )
    total = sum(updates.values())
    return {
        "success": True,
        "message": f"Updated {total} references",
        "updates": updates,
    }


# ===========================================
# Wizard — ontology generation (agent_owl_generator, async task)
# ===========================================


@router.get("/wizard/templates")
async def get_wizard_templates():
    """Return the predefined wizard quick-templates."""
    from shared.config.constants import WIZARD_TEMPLATES

    return {"success": True, "templates": WIZARD_TEMPLATES}


@router.post("/wizard/generate-async")
async def generate_ontology_async():
    """Removed: legacy one-shot ontology generation.

    This route used to drive ``agent_owl_generator``'s deprecated
    ``run_agent`` bridge in one unattended call. Per the three-stage Generate design
    (``docs/superpowers/specs/2026-09-20-three-stage-ontology-generate-design.md``),
    there is no one-shot Generate path anymore — this route always returns
    ``410 Gone`` and never runs generation. Use the staged workflow instead:

    * ``POST /ontology/wizard/generate/detect`` — Stage 1 (detect candidates)
    * ``GET /ontology/wizard/generate/draft`` — Stage 2 (read the draft)
    * ``POST /ontology/wizard/generate/draft/update`` — Stage 2 (edit/include/exclude)
    * ``POST /ontology/wizard/generate/draft/discard`` — Stage 2 (discard)
    * ``POST /ontology/wizard/generate/complete`` — Stage 3 (complete + merge)
    """
    raise GoneError(
        "This one-shot Generate route has been removed. Use the staged "
        "workflow: POST /ontology/wizard/generate/detect, "
        "GET/POST /ontology/wizard/generate/draft(/update|/discard), "
        "POST /ontology/wizard/generate/complete."
    )


# ===========================================
# Wizard — staged Generate (three-stage workflow: detect -> review -> complete)
# ===========================================


# Pause between publishing each detected label on the running task so the
# Generate overlay can render entities one by one before the task completes
# (unit tests set this to 0).
_DETECT_ENTITY_REVEAL_PAUSE_S = 0.3


@router.post("/wizard/generate/detect")
async def start_generate_detection(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Stage 1: detect candidate entities (background task).

    Discards any prior Generate draft and persists a fresh one, paused for
    review — ``included=true`` by default for every new candidate, existing
    ontology entities carried over as locked anchors. Poll
    ``GET /tasks/{task_id}`` for the ``draft`` result, or read it directly via
    ``GET /wizard/generate/draft`` once the task completes.
    """
    import threading

    data = await request.json()
    metadata = data.get("metadata", {})
    guidelines = data.get("guidelines", "")
    options = data.get("options", {})
    documents = data.get("documents", [])
    pages = data.get("pages", [])
    tables = data.get("tables", [])

    tables_count = len(metadata.get("tables", []))

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, _llm_endpoint_kind = require_domain_llm(
        domain, settings
    )
    warehouse_id = resolve_warehouse_id(domain, settings)

    tm = get_task_manager()
    task = tm.create_task(
        name=(
            f"Detect Ontology Entities ({tables_count} tables)"
            if tables_count
            else "Detect Ontology Entities (guidelines only)"
        ),
        task_type="ontology_generate_detect",
        steps=[
            {"name": "init", "description": "Initializing agent"},
            {"name": "detect", "description": "Detecting candidate entities"},
        ],
    )

    def run_detection_task():
        try:
            tm.start_task(task.id, "Detecting candidate entities…")

            def on_step(msg: str):
                tm.update_progress(task.id, task.progress, msg)

            draft = GenerateWorkflow.run_detection(
                domain,
                settings,
                host=host,
                token=token,
                endpoint_name=llm_endpoint,
                metadata=metadata,
                guidelines=guidelines,
                options=options,
                selected_tables=tables,
                selected_docs=documents,
                selected_pages=pages,
                warehouse_id=warehouse_id,
                on_step=on_step,
            )
            found: list[str] = []
            candidates = draft.candidate_entities or []
            total = len(candidates)
            for index, entity in enumerate(candidates):
                label = entity.canonical_label
                found.append(label)
                tm.merge_result(task.id, {"detected_entities": list(found)})
                progress = 40 + int(50 * ((index + 1) / total)) if total else 90
                tm.update_progress(task.id, progress, f"Found {label}")
                if _DETECT_ENTITY_REVEAL_PAUSE_S:
                    time.sleep(_DETECT_ENTITY_REVEAL_PAUSE_S)
            tm.complete_task(
                task.id,
                result={
                    "draft": draft.to_dict(),
                    "detected_entities": found,
                },
                message=f"Detected {len(draft.candidate_entities)} candidate entity(ies)",
            )
        except OntoBricksError as exc:
            tm.fail_task(task.id, exc.message)
        except Exception as e:
            logger.exception("Generate detect task failed: %s", e)
            tm.fail_task(task.id, "Entity detection failed unexpectedly")

    thread = threading.Thread(target=run_detection_task, daemon=True)
    thread.start()

    return {"success": True, "task_id": task.id, "message": "Detection task started"}


@router.get("/wizard/generate/draft")
async def get_generate_draft(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Stage 2: read the persisted Generate draft (synchronous, no LLM call).

    Returns ``{"success": True, "draft": None}`` when no draft is persisted.
    The draft payload includes a ``stale`` flag (recomputed source
    fingerprint vs. the one captured at detection time).
    """
    domain = get_domain(session_mgr)
    with map_route_errors("Loading Generate draft failed", logger):
        view = GenerateWorkflow.get_draft_view(domain, settings)
    return {"success": True, "draft": view}


@router.post("/wizard/generate/draft/update")
async def update_generate_draft(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Stage 2: apply one review mutation (synchronous, no LLM call).

    Body: ``{"revision": int, "op": "add"|"remove"|"update"|"include"|"exclude",
    "entity_id"?: str, "entity"?: dict, "updates"?: dict}``. ``revision`` must
    match the currently-persisted draft revision (optimistic concurrency) —
    a stale revision raises a 409 conflict. Existing (locked) anchors are
    never editable through this route.
    """
    data = await request.json()
    revision = data.get("revision")
    op = data.get("op")
    if revision is None or not op:
        raise ValidationError("Both 'revision' and 'op' are required")

    # Validate payload *shapes* at the route boundary — a malformed
    # revision/entity/updates/entity_id must surface as a user-facing 400,
    # never a raw TypeError/ValueError leaking through as a 500 (task 4
    # review finding #7). Unknown *fields* inside an otherwise well-shaped
    # ``updates``/``entity`` object are a separate concern already handled
    # by ``GenerateWorkflow.update_draft`` (filtered, not rejected).
    try:
        revision = int(revision)
    except (TypeError, ValueError):
        raise ValidationError(f"'revision' must be an integer, got {revision!r}")

    entity = data.get("entity")
    if entity is not None and not isinstance(entity, dict):
        raise ValidationError("'entity' must be a JSON object")
    updates = data.get("updates")
    if updates is not None and not isinstance(updates, dict):
        raise ValidationError("'updates' must be a JSON object")
    entity_id = data.get("entity_id")
    if entity_id is not None and not isinstance(entity_id, str):
        raise ValidationError("'entity_id' must be a string")

    domain = get_domain(session_mgr)
    with map_route_errors("Updating Generate draft failed", logger):
        draft = GenerateWorkflow.update_draft(
            domain,
            revision=revision,
            op=op,
            entity=entity,
            entity_id=entity_id,
            updates=updates,
        )
    return {"success": True, "draft": draft.to_dict()}


@router.post("/wizard/generate/draft/discard")
async def discard_generate_draft(
    session_mgr: SessionManager = Depends(get_session_manager),
):
    """Stage 2: discard the persisted Generate draft entirely."""
    domain = get_domain(session_mgr)
    with map_route_errors("Discarding Generate draft failed", logger):
        GenerateWorkflow.discard_draft(domain)
    return {"success": True, "message": "Draft discarded"}


@router.post("/wizard/generate/complete")
async def start_generate_completion(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Stage 3: complete (relations -> attributes -> axioms) and merge (background task).

    Re-validates the draft's source fingerprint and rejects a stale draft.
    Runs the three completion substages in strict order, persisting a
    running/done/failed checkpoint around each; a retry after a partial
    failure resumes at the first incomplete substage rather than re-running
    already-``done`` ones. On success, appends the validated new entities to
    the live ontology (append-only — existing entities/content are never
    deleted or renamed). Poll ``GET /tasks/{task_id}`` for the final
    ``draft`` + ``merge`` stats result.
    """
    import threading

    data = await request.json()
    options = data.get("options", {})

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, _llm_endpoint_kind = require_domain_llm(
        domain, settings
    )

    tm = get_task_manager()
    task = tm.create_task(
        name="Complete Ontology Generate",
        task_type="ontology_generate_complete",
        steps=[
            {"name": "relations", "description": "Inferring relations"},
            {"name": "attributes", "description": "Inferring attributes"},
            {"name": "axioms", "description": "Inferring axioms"},
            {"name": "merge", "description": "Merging into ontology"},
        ],
    )

    def run_completion_task():
        try:
            tm.start_task(task.id, "Completing ontology Generate…")

            def on_step(msg: str):
                tm.update_progress(task.id, task.progress, msg)

            outcome = GenerateWorkflow.run_completion(
                domain,
                settings,
                host=host,
                token=token,
                endpoint_name=llm_endpoint,
                options=options,
                on_step=on_step,
            )
            merge_stats = outcome["merge"]
            tm.complete_task(
                task.id,
                result=outcome,
                message=(
                    f"Merged {merge_stats['classes_added']} classes, "
                    f"{merge_stats['relations_added']} relations, "
                    f"{merge_stats['attributes_added']} attributes, "
                    f"{merge_stats['axioms_added']} axioms"
                ),
            )
        except OntoBricksError as exc:
            tm.fail_task(task.id, exc.message)
        except Exception as e:
            logger.exception("Generate completion task failed: %s", e)
            tm.fail_task(task.id, "Ontology completion failed unexpectedly")

    thread = threading.Thread(target=run_completion_task, daemon=True)
    thread.start()

    return {"success": True, "task_id": task.id, "message": "Completion task started"}


# ===========================================
# Auto-map Icons via Agent
# ===========================================


@router.post("/auto-assign-icons")
async def auto_assign_icons(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Start the auto-icon-assign agent as a background task.

    Returns a ``task_id`` immediately; poll ``GET /tasks/{task_id}`` for
    ``result.icons`` once ``status == "completed"``. Mirrors the wizard
    ontology generator pattern (``/wizard/generate-async``) so the icon
    agent is visible in the global task tracker and survives page
    navigation.
    """
    import threading

    data = await request.json()
    entity_names = data.get("entity_names", [])
    if not entity_names:
        raise ValidationError("No entity names provided")

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, _llm_endpoint_kind = require_domain_llm(
        domain, settings
    )

    tm = get_task_manager()
    task = tm.create_task(
        name=f"Assign Icons ({len(entity_names)} entities)",
        task_type="auto_assign_icons",
        steps=[
            {"name": "init", "description": "Preparing agent"},
            {"name": "agent", "description": "Asking the LLM"},
            {"name": "apply", "description": "Merging icons"},
        ],
    )
    logger.info(
        "AutoIcons: task %s created for %d entities",
        task.id,
        len(entity_names),
    )

    def run_icons():
        try:
            tm.start_task(task.id, "Starting icon agent…")

            def on_step(msg: str):
                tm.update_progress(task.id, task.progress, msg)

            tm.advance_step(task.id, "Asking the LLM…")
            agent_result = Ontology(domain).assign_icons_with_agent(
                host=host,
                token=token,
                endpoint_name=llm_endpoint,
                entity_names=entity_names,
                on_step=on_step,
            )

            if not agent_result.success:
                logger.warning(
                    "AutoIcons[%s]: agent failed — %s",
                    task.id,
                    agent_result.error,
                )
                tm.fail_task(
                    task.id,
                    agent_result.error or "Agent did not produce icons",
                )
                return

            tm.advance_step(task.id, "Merging icons…")
            final_map = Ontology.merge_icon_suggestions(
                entity_names, agent_result.icons
            )
            missing = [n for n in entity_names if n not in final_map]
            if missing:
                logger.warning(
                    "AutoIcons[%s]: no icon for %d entity(ies): %s",
                    task.id,
                    len(missing),
                    missing,
                )

            logger.info(
                "AutoIcons[%s]: completed — %d/%d icons in %d iterations",
                task.id,
                len(final_map),
                len(entity_names),
                agent_result.iterations,
            )
            tm.complete_task(
                task.id,
                result={
                    "icons": final_map,
                    "missing": missing,
                    "agent_iterations": agent_result.iterations,
                    "agent_usage": agent_result.usage,
                    "agent_steps": serialize_agent_steps(agent_result.steps),
                },
                message=(
                    f"{len(final_map)}/{len(entity_names)} icons assigned "
                    f"({agent_result.iterations} agent iterations)"
                ),
            )
        except Exception as exc:
            logger.exception("AutoIcons[%s]: unexpected failure: %s", task.id, exc)
            tm.fail_task(task.id, "Icon assignment failed unexpectedly")

    threading.Thread(target=run_icons, daemon=True).start()
    return {"success": True, "task_id": task.id, "message": "Agent task started"}


# ===========================================
# Ontology Assistant (AI Chat)
# ===========================================


def _assistant_entity_bridges(domain, settings, loop):
    """Sync callables the assistant tools use to reach Add Entity's lookup and import.

    The agent runs in a worker thread, so the async lookup is scheduled on *loop*.
    """
    def _find_matches_sync(entity_name: str):
        return asyncio.run_coroutine_threadsafe(
            _find_entity_matches_async(domain, settings, entity_name), loop
        ).result(timeout=60)

    def _import_entity_sync(action, source_domain, source_version, entity_name, new_name=""):
        return _assistant_import_entity(
            domain, settings, action, source_domain, source_version, entity_name, new_name
        )

    return _find_matches_sync, _import_entity_sync


def _assistant_import_entity(
    domain, settings, action, source_domain, source_version, entity_name, new_name=""
):
    """Link or copy *entity_name* from a pinned source version, as Add Entity does."""
    from back.objects.ontology import EntityImport
    from back.objects.registry import RegistryService
    from back.objects.registry.read_version_selection import load_pinned_ontology

    _refuse_current_domain(domain, source_domain)
    if not source_version:
        raise ValidationError(f'A version of context "{source_domain}" is required')
    svc = RegistryService.from_context(domain, settings)
    ok, source, msg = load_pinned_ontology(svc, source_domain, source_version)
    if not ok:
        raise InfrastructureError("Loading source context ontology failed", detail=msg)
    names = [entity_name] if action == "copy" else []
    links = [entity_name] if action == "link" else []
    renames = {entity_name: new_name} if (action == "copy" and new_name) else {}
    res = EntityImport(domain).import_entities(
        source,
        names,
        renames,
        source_domain=source_domain,
        source_version=source_version,
        links=links,
    )
    return {
        **res,
        "classes": list(domain.get_classes()),
        "properties": list(domain.get_properties()),
    }


def _serialize_assistant_steps(agent_result) -> list:
    """Return user-visible tool steps (excluding ``propose_options``, rendered as buttons)."""
    return [
        {"tool": s.tool_name, "args": s.content}
        for s in (getattr(agent_result, "steps", None) or [])
        if getattr(s, "step_type", "") == "tool_call"
        and getattr(s, "tool_name", "") != "propose_options"
    ]


@router.post("/assistant/chat")
async def ontology_assistant_chat(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Process a single chat turn with the ontology assistant agent.

    Expects a JSON body::

        {
            "message": "Remove the entity Customer",
            "history": [...]   // optional prior conversation messages
        }

    and responds with::

        {
            "success": true/false,
            "reply": "...",
            "ontology_changed": true/false,
            "config": { classes, properties, ... }   // returned when ontology was modified
        }
    """
    from agents.agent_ontology_assistant import run_agent as run_assistant

    data = await request.json()
    user_message = _assistant_message(data)
    domain = get_domain(session_mgr)
    llm = require_domain_llm(domain, settings)
    turn = _assistant_turn(domain, llm, user_message, data.get("history", []))
    match_finder, entity_importer = _assistant_entity_bridges(
        domain, settings, asyncio.get_running_loop()
    )

    with map_route_errors("Ontology assistant request failed", logger):
        agent_result = await asyncio.to_thread(
            run_assistant,
            **turn,
            entity_match_finder=match_finder,
            entity_importer=entity_importer,
        )

    if not agent_result.success:
        raise InfrastructureError(
            "Ontology assistant failed",
            detail=agent_result.error or None,
        )

    return _assistant_turn_payload(domain, agent_result)


def _assistant_message(data: dict) -> str:
    """Return the trimmed user message of a chat request, or refuse an empty one."""
    user_message = str(data.get("message") or "").strip()
    if not user_message:
        raise ValidationError("No message provided")
    return user_message


def _assistant_turn(domain, llm: tuple, user_message: str, history: list) -> dict:
    """Build the keyword arguments of one assistant turn from the domain and its LLM target."""
    host, token, llm_endpoint, llm_endpoint_kind = llm
    classes = list(domain.get_classes())
    properties = list(domain.get_properties())
    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI

    logger.info(
        "OntologyAssistant: user_message=%s, classes=%d, properties=%d",
        user_message[:80],
        len(classes),
        len(properties),
    )
    return {
        "host": host,
        "token": token,
        "endpoint_name": llm_endpoint,
        "endpoint_kind": llm_endpoint_kind,
        "classes": classes,
        "properties": properties,
        "base_uri": base_uri,
        "user_message": user_message,
        "conversation_history": history,
    }


def _assistant_turn_payload(domain, agent_result) -> dict:
    """Build the client payload of a finished turn and persist any ontology change."""
    response = {
        "success": True,
        "reply": agent_result.reply,
        "ontology_changed": agent_result.ontology_changed,
        "options": agent_result.options,
        "steps": _serialize_assistant_steps(agent_result),
    }

    if agent_result.ontology_changed:
        config = Ontology(domain).apply_agent_ontology_changes(
            agent_result.classes,
            agent_result.properties,
            prune_orphan_mappings=True,
        )
        response["config"] = config
        logger.info(
            "OntologyAssistant: ontology saved — classes=%d, properties=%d",
            len(config["classes"]),
            len(config["properties"]),
        )

    return response


# Seconds of silence before the stream sends an SSE comment to keep the
# connection (and any proxy in front of the app) alive during a long model call.
_ASSISTANT_KEEPALIVE_S = 15


@router.post("/assistant/chat/stream")
async def ontology_assistant_chat_stream(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Stream one ontology assistant turn as Server-Sent Events.

    Same request body and final payload as ``POST /ontology/assistant/chat``,
    plus one ``step`` event per agent step as it happens (model call started,
    model call finished with its duration, tool call, tool result)::

        data: {"type": "step", "step_type": "model_request", "content": "{...}"}
        data: {"type": "step", "step_type": "model_response", "content": "{...}", "duration_ms": 8400}
        data: {"type": "step", "step_type": "tool_call", "tool_name": "...", "content": "{...}"}
        data: {"type": "step", "step_type": "tool_result", "tool_name": "...", "content": "...", "duration_ms": 3}
        data: {"type": "done", "success": true, "reply": "...", "options": {...}, ...}
        data: {"type": "error", "message": "..."}
    """
    from fastapi.responses import StreamingResponse

    data = await request.json()
    user_message = _assistant_message(data)
    domain = get_domain(session_mgr)
    llm = require_domain_llm(domain, settings)
    turn = _assistant_turn(domain, llm, user_message, data.get("history", []))
    match_finder, entity_importer = _assistant_entity_bridges(
        domain, settings, asyncio.get_running_loop()
    )
    return StreamingResponse(
        _assistant_sse(domain, turn, match_finder, entity_importer),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


def _sse_frame(payload: dict) -> str:
    return "data: " + json.dumps(payload, default=str) + "\n\n"


def _assistant_step_payload(step) -> dict:
    return {
        "type": "step",
        "step_type": step.step_type,
        "tool_name": step.tool_name,
        "content": step.content,
        "duration_ms": step.duration_ms,
    }


async def _assistant_final_frame(domain, kind: str, payload) -> str:
    """Final SSE frame of a turn: ``done`` with the blocking payload, or ``error``."""
    if kind == "error":
        return _sse_frame({"type": "error", "message": payload})
    if not payload.success:
        return _sse_frame({
            "type": "error",
            "message": payload.error or "Ontology assistant failed",
        })
    try:
        response = await asyncio.to_thread(_assistant_turn_payload, domain, payload)
    except Exception as exc:
        logger.exception("OntologyAssistant stream: finalization failed")
        return _sse_frame({"type": "error", "message": str(exc)})
    return _sse_frame({"type": "done", **response})


async def _assistant_sse(domain, turn: dict, match_finder, entity_importer):
    """Run one assistant turn in a worker thread and yield its events as SSE frames."""
    from agents.agent_ontology_assistant import run_agent as run_assistant
    from agents.engine_base import AgentStep

    loop = asyncio.get_running_loop()
    event_queue: asyncio.Queue = asyncio.Queue()

    def _on_event(step: AgentStep) -> None:
        """Forward an AgentStep from the agent worker thread to the event loop."""
        asyncio.run_coroutine_threadsafe(event_queue.put(step), loop).result(timeout=10)

    async def _run() -> None:
        try:
            with map_route_errors("Ontology assistant stream failed", logger):
                result = await asyncio.to_thread(
                    run_assistant,
                    **turn,
                    entity_match_finder=match_finder,
                    entity_importer=entity_importer,
                    on_event=_on_event,
                )
            await event_queue.put(("done", result))
        except Exception as exc:
            await event_queue.put(("error", str(exc)))

    agent_task = asyncio.create_task(_run())
    try:
        while True:
            try:
                item = await asyncio.wait_for(event_queue.get(), timeout=_ASSISTANT_KEEPALIVE_S)
            except asyncio.TimeoutError:
                yield ": keep-alive\n\n"
                continue
            if isinstance(item, AgentStep):
                yield _sse_frame(_assistant_step_payload(item))
                continue
            yield await _assistant_final_frame(domain, *item)
            break
    finally:
        if not agent_task.done():
            agent_task.cancel()


# ===========================================
# Complex Rule Builder — conversational SPARQL assistant
# ===========================================


@router.post("/business-rules/complex-assistant/chat")
async def complex_rule_assistant_chat(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Process a single turn of the Complex rule builder (CONSTRUCT or removal).

    Expects a JSON body::

        {
            "message": "Flag high-balance customers as VIP",
            "history": [{"role": "user"|"assistant", "content": "..."}, ...],
            "current_draft": {"name": "...", "description": "...", "query": "..."}
        }

    and responds with::

        {
            "success": true,
            "reply": "...markdown...",
            "draft": {"name", "description", "query"} | null,
            "ready": true|false,
            "options": {"question", "options": [...], "multi"} | null,
            "usage": {...}
        }
    """
    from agents.agent_complex_rule_builder import run_agent as run_rule_builder

    data = await request.json()
    user_message = (data.get("message") or "").strip()
    history = data.get("history") or []
    current_draft = data.get("current_draft") or None

    if not user_message:
        raise ValidationError("No message provided")

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, llm_endpoint_kind = require_domain_llm(domain, settings)

    classes = list(domain.get_classes())
    properties = list(domain.get_properties())
    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI

    logger.info(
        "ComplexRuleBuilder: user_message=%s, classes=%d, properties=%d",
        user_message[:80],
        len(classes),
        len(properties),
    )

    with map_route_errors("Complex rule builder request failed", logger):
        agent_result = await asyncio.to_thread(
            run_rule_builder,
            host=host,
            token=token,
            endpoint_name=llm_endpoint,
            endpoint_kind=llm_endpoint_kind,
            classes=classes,
            properties=properties,
            base_uri=base_uri,
            user_message=user_message,
            current_draft=current_draft,
            conversation_history=history,
        )

    if not agent_result.success:
        raise InfrastructureError(
            "Complex rule builder failed",
            detail=agent_result.error or None,
        )

    return {
        "success": True,
        "reply": agent_result.reply,
        "draft": agent_result.draft,
        "ready": agent_result.ready,
        "options": agent_result.options,
        "usage": agent_result.usage,
    }


# ===========================================
# Ontology Assistant — ResponsesAgent API
# ===========================================


@router.post("/assistant/invoke")
async def ontology_assistant_invoke(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Invoke the Ontology Assistant via the MLflow ResponsesAgent interface.

    Accepts the OpenAI Responses-compatible schema used by the Databricks
    Agent Framework. The route injects the saved domain LLM target and fills
    authoritative Databricks credentials from the active session.

    Expects JSON body (ResponsesAgentRequest)::

        {
            "input": [
                {"role": "user", "content": "Add an entity called Vehicle"}
            ],
            "custom_inputs": {}         // optional non-credential context
        }

    Returns a ``ResponsesAgentResponse`` with ``custom_outputs`` containing
    the mutated ontology when changes were made.
    """
    from agents.agent_ontology_assistant import OntologyAssistantResponsesAgent
    from mlflow.types.responses import ResponsesAgentRequest as RAReq

    data = await request.json()

    domain = get_domain(session_mgr)
    host, token, llm_endpoint, llm_endpoint_kind = require_domain_llm(
        domain, settings
    )
    base_uri = domain.ontology.get("base_uri") or DEFAULT_BASE_URI

    custom_inputs = data.get("custom_inputs", {})
    custom_inputs.pop("host", None)
    custom_inputs.pop("token", None)
    custom_inputs["endpoint_name"] = llm_endpoint
    custom_inputs["endpoint_kind"] = llm_endpoint_kind
    custom_inputs.setdefault("base_uri", base_uri)
    custom_inputs.setdefault("classes", list(domain.get_classes()))
    custom_inputs.setdefault("properties", list(domain.get_properties()))
    data["custom_inputs"] = custom_inputs

    with map_route_errors("Ontology assistant invoke failed", logger):
        agent = OntologyAssistantResponsesAgent(host=host, token=token)
        ra_request = RAReq(**data)
        response = agent.predict(ra_request)

        co = response.custom_outputs or {}
        if co.get("ontology_changed"):
            Ontology(domain).apply_agent_ontology_changes(
                co.get("classes", []),
                co.get("properties", []),
                prune_orphan_mappings=False,
            )

        return response.model_dump()

