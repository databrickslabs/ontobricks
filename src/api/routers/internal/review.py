"""
Internal API -- Ontology review / validation workflow endpoints.

Backs the Home "My Tasks" worklist and the Domain "Validation"
workspace. Orchestrates the review workflow (submit / sign-off /
publish / reopen) on top of the version lifecycle, persisting every
decision to the ``domain_review_events`` audit log.

Authorization is resolved against the *target* domain (which may differ
from the loaded session domain — e.g. acting on a task from the Registry
worklist) via :meth:`SettingsService.resolve_domain_role`. The workflow
role rules and quorum gate are enforced in :class:`ReviewService`.
"""

from fastapi import APIRouter, Request, Depends

from shared.config.settings import get_settings, Settings
from back.core.errors import AuthorizationError, ValidationError
from back.core.helpers import run_blocking
from back.core.logging import get_logger
from back.objects.session import SessionManager, get_session_manager
from back.objects.registry.collab.ReviewService import ReviewService
from api.routers.internal._helpers import (
    resolve_roles as _roles,
    read_json_body as _body,
)

logger = get_logger(__name__)

router = APIRouter(prefix="/review", tags=["Review"])


@router.get("/my-tasks")
async def my_tasks(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Cross-domain worklist of versions with a pending action for the caller."""
    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(ReviewService.my_tasks, request, session_mgr, settings)


@router.get("/{folder}/{version}")
async def review_detail(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Review state, audit trail and allowed actions for a single version."""
    def _work():
        user_role, domain_role = _roles(request, folder, settings)
        return ReviewService.review_detail(
            request,
            session_mgr,
            settings,
            folder,
            version,
            user_role=user_role,
            user_domain_role=domain_role,
        )

    # Blocking registry / Databricks I/O: run off the event loop.
    return await run_blocking(_work)


@router.get("/{folder}/{version}/team")
async def review_team(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Domain access list (who can view / edit / build) for the domain.

    ``version`` is part of the path for URL symmetry with the other
    review endpoints; the access list is per-domain, not per-version.
    """
    del version
    return ReviewService.review_team(request, session_mgr, settings, folder)


@router.post("/{folder}/{version}/submit")
async def submit(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Submit a DRAFT version for review (DRAFT -> IN-REVIEW)."""
    comment = await _comment(request)
    user_role, domain_role = _roles(request, folder, settings)
    return ReviewService.submit(
        request,
        session_mgr,
        settings,
        folder,
        version,
        comment=comment,
        user_role=user_role,
        user_domain_role=domain_role,
    )


@router.post("/{folder}/{version}/signoff")
async def signoff(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Record a sign-off (``approve`` / ``request_changes``) on a version."""
    data = await _body(request)
    decision = (data.get("decision") or "").strip()
    comment = (data.get("comment") or "").strip()
    if not decision:
        raise ValidationError("decision is required")
    user_role, domain_role = _roles(request, folder, settings)
    return ReviewService.signoff(
        request,
        session_mgr,
        settings,
        folder,
        version,
        decision=decision,
        comment=comment,
        user_role=user_role,
        user_domain_role=domain_role,
    )


@router.post("/{folder}/{version}/publish")
async def publish(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Publish an IN-REVIEW version once the sign-off quorum is met.

    The optional ``serve_config`` (``{backend, overrides}``) selects the
    backend the graph is served from; a Lakebase / Neo4j target returns
    immediately with a ``serve_task_id`` while the Serve runs.
    """
    data = await _body(request)
    comment = (data.get("comment") or "").strip()
    serve_config = data.get("serve_config")
    if serve_config is not None and not isinstance(serve_config, dict):
        raise ValidationError("serve_config must be an object")
    user_role, domain_role = _roles(request, folder, settings)
    # Persists the target and may start the Serve: blocking registry I/O.
    return await run_blocking(
        lambda: ReviewService.publish(
            request,
            session_mgr,
            settings,
            folder,
            version,
            comment=comment,
            user_role=user_role,
            user_domain_role=domain_role,
            serve_config=serve_config,
        )
    )


@router.post("/{folder}/{version}/test-serve-target")
async def test_serve_target(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Check that a serve target and its non-secret overrides are reachable."""
    data = await _body(request)
    serve_config = data.get("serve_config")
    if not isinstance(serve_config, dict):
        raise ValidationError("serve_config is required")
    user_role, domain_role = _roles(request, folder, settings)
    if not ReviewService._is_builder(user_role, domain_role):
        raise AuthorizationError("Only an administrator or builder can test a serve target")
    return await run_blocking(
        ReviewService.test_serve_target, session_mgr, settings, serve_config
    )


@router.post("/{folder}/{version}/serve-rules")
async def update_serve_rules(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Persist the business rules to apply on the served backend after load."""
    data = await _body(request)
    business_rules = data.get("business_rules")
    if not isinstance(business_rules, dict):
        raise ValidationError("business_rules must be an object")
    user_role, domain_role = _roles(request, folder, settings)
    return await run_blocking(
        lambda: ReviewService.update_serve_rules(
            request,
            session_mgr,
            settings,
            folder,
            version,
            business_rules=business_rules,
            user_role=user_role,
            user_domain_role=domain_role,
        )
    )


@router.post("/{folder}/{version}/serve-refresh")
async def serve_refresh(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Re-serve a PUBLISHED version from its current Lakehouse graph.

    Optional ``sync_refresh`` (``auto`` / ``incremental`` / ``full``) picks how
    an incremental Lakebase synced table refreshes for this Serve only.
    """
    data = await _body(request)
    business_rules = data.get("business_rules")
    if business_rules is not None and not isinstance(business_rules, dict):
        raise ValidationError("business_rules must be an object")
    user_role, domain_role = _roles(request, folder, settings)
    return await run_blocking(
        lambda: ReviewService.refresh_serve(
            request,
            session_mgr,
            settings,
            folder,
            version,
            user_role=user_role,
            user_domain_role=domain_role,
            business_rules=business_rules,
            sync_refresh=data.get("sync_refresh"),
        )
    )


@router.get("/{folder}/{version}/serve-refresh-plan")
async def serve_refresh_plan(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """What a Refresh serve would sync: the previous MERGE counts (incremental Lakebase only)."""
    user_role, domain_role = _roles(request, folder, settings)
    # Warehouse metadata queries (DESCRIBE HISTORY, COUNT): blocking I/O.
    return await run_blocking(
        lambda: ReviewService.serve_refresh_plan(
            session_mgr,
            settings,
            folder,
            version,
            user_role=user_role,
            user_domain_role=domain_role,
        )
    )


@router.post("/{folder}/{version}/reopen")
async def reopen(
    folder: str,
    version: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Send an IN-REVIEW or PUBLISHED version back to Draft (admin only).

    ``drop_served: true`` also removes the graph from its Lakebase / Neo4j
    serve store.
    """
    data = await _body(request)
    comment = (data.get("comment") or "").strip()
    user_role, domain_role = _roles(request, folder, settings)
    return ReviewService.reopen(
        request,
        session_mgr,
        settings,
        folder,
        version,
        comment=comment,
        user_role=user_role,
        user_domain_role=domain_role,
        drop_served=bool(data.get("drop_served")),
    )


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------


async def _comment(request: Request) -> str:
    data = await _body(request)
    return (data.get("comment") or "").strip()
