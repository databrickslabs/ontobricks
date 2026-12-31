"""Internal API — Ontology › Evolve (question-driven ontology repair).

Every request names its domain folder and parent version explicitly. The
folder must match the context loaded in the session (so the session's role
checks apply to it); anything else is a 409 rather than a silent retarget.
The prefix sits outside the status gate on purpose: Evolve reads a parent
version of any status and never edits it.
"""

import json
import threading
from typing import Callable, Optional

from fastapi import APIRouter, Depends, Query, Request

from api.routers.internal._guards import require
from back.core.errors import ConflictError, ValidationError
from back.core.helpers import (
    require_domain_llm,
    resolve_evolution_enabled,
    run_blocking,
)
from back.core.helpers.DatabricksHelpers import DatabricksHelpers
from back.core.logging import get_logger
from back.objects.ontology.evolution import (
    CandidateBuilder,
    EvaluationService,
    EvolutionAssistant,
    EvolutionCleanup,
    EvolutionPipeline,
    EvolutionService,
    VersionAllocator,
    WarehouseSourceProbe,
)
from back.objects.registry import ROLE_BUILDER, RegistryService
from back.objects.session import SessionManager, get_domain, get_session_manager
from shared.config.settings import Settings, get_settings

logger = get_logger(__name__)

router = APIRouter(prefix="/evolution", tags=["Evolution"])

_builder_only = [Depends(require(ROLE_BUILDER, scope="domain"))]


def _actor(request: Request) -> str:
    return getattr(request.state, "user_email", "") or request.headers.get(
        "x-forwarded-email", ""
    )


async def _json_object(request: Request) -> dict:
    try:
        data = await request.json()
    except (json.JSONDecodeError, ValueError) as exc:
        raise ValidationError("Body must be valid JSON") from exc
    if not isinstance(data, dict):
        raise ValidationError("Body must be a JSON object")
    return data


def _parse_int(body: dict, field: str, *, default: Optional[int] = None) -> int:
    """Parse an integer body field or raise a 422 ValidationError."""
    raw = body.get(field)
    if raw is None or raw == "":
        if default is not None:
            return default
        raise ValidationError(f"{field} is required", status_code=422)
    if isinstance(raw, bool):
        raise ValidationError(f"{field} must be an integer", status_code=422)
    if isinstance(raw, int):
        value = raw
    elif isinstance(raw, str):
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ValidationError(
                f"{field} must be an integer", status_code=422
            ) from exc
    else:
        raise ValidationError(f"{field} must be an integer", status_code=422)
    if value < 0:
        raise ValidationError(
            f"{field} must be a non-negative integer", status_code=422
        )
    return value


def _require_enabled(settings: Settings) -> None:
    if not resolve_evolution_enabled(settings):
        raise ValidationError(
            "Ontology Evaluate is turned off",
            detail="An admin can turn it on in Settings → Global → Experimental features",
        )


def _service(
    session_mgr: SessionManager, settings: Settings, folder: str
) -> EvolutionService:
    """EvolutionService for *folder*, which must be the context loaded in the session."""
    _require_enabled(settings)
    domain = get_domain(session_mgr)
    loaded = str(getattr(domain, "domain_folder", "") or "")
    if not folder:
        raise ValidationError("domain is required")
    if folder != loaded:
        raise ConflictError(
            "The loaded context changed — reload the page before continuing",
            detail=f"requested {folder!r}, loaded {loaded!r}",
        )
    return EvolutionService(RegistryService.from_context(domain, settings), folder)


# Per-statement bound for source probes; each is a small aggregate query.
PROBE_STATEMENT_TIMEOUT_S = 60


def _probe(session_mgr: SessionManager, settings: Settings) -> WarehouseSourceProbe:
    """Source probe bound to the caller, created in the request.

    In a Databricks App this uses the forwarded user token (on-behalf-of) and
    fails rather than fall back to the app service principal, so coverage,
    gold lookups and the access checks before evaluate and accept are
    governed by the caller's Unity Catalog grants. The client keeps that
    token, so the evaluation worker's source-version reads run as the
    caller too; only the arm builds and arm graph reads use the app.
    """
    client = DatabricksHelpers.get_data_plane_client(get_domain(session_mgr), settings)
    if client is None:
        raise ValidationError("A SQL warehouse is required to inspect sources")
    return WarehouseSourceProbe(
        lambda sql: client.sql.execute_query(
            sql, statement_timeout_s=PROBE_STATEMENT_TIMEOUT_S
        )
    )


def _pipeline(
    session_mgr: SessionManager, settings: Settings, folder: str
) -> EvolutionPipeline:
    svc = _service(session_mgr, settings, folder)
    return EvolutionPipeline(svc, _probe(session_mgr, settings))


def _assistant(
    session_mgr: SessionManager, settings: Settings, svc: EvolutionService
) -> EvolutionAssistant:
    """Agent with the domain's LLM; Genie Pages are read as the caller."""
    domain = get_domain(session_mgr)
    llm = require_domain_llm(domain, settings)
    client = DatabricksHelpers.get_data_plane_client(domain, settings)
    if client is None or getattr(client, "knowledge_pages", None) is None:
        raise ValidationError("Databricks access is required to read Genie Pages")
    return EvolutionAssistant(svc, llm, client.knowledge_pages.get_page)


def _candidate_builder(session_mgr: SessionManager, settings: Settings):
    return CandidateBuilder(settings, get_domain(session_mgr).settings)


# Seconds between worker heartbeats; well inside INTERRUPTED_AFTER_S.
HEARTBEAT_EVERY_S = 60


def _spawn(target: Callable[[], None]) -> None:
    threading.Thread(target=target, daemon=True).start()


def _evaluation_worker(
    evaluator: EvaluationService, svc: EvolutionService, run_id: str
):
    """Worker body: heart-beat while the evaluation runs, never leave it RUNNING."""
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(HEARTBEAT_EVERY_S):
            try:
                svc.heartbeat(run_id)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Evolve heartbeat for %s failed: %s", run_id, exc)

    def work() -> None:
        _spawn(beat)
        try:
            evaluator.execute(run_id)
        finally:
            stop.set()

    return work


# Folders with a sweep thread running, so polling reads never pile sweeps up.
_SWEEPS_IN_FLIGHT: set = set()
_SWEEP_LOCK = threading.Lock()


def _schedule_sweep(
    session_mgr: SessionManager, settings: Settings, svc, runs=None
) -> bool:
    """Drop arm graphs left by interrupted, cancelled or incomplete-cleanup runs.

    Runs in a background thread: a read must never wait on warehouse DDL (nor
    fail on it). One sweep per folder at a time; returns whether one started.
    """
    folder = svc.folder
    with _SWEEP_LOCK:
        if folder in _SWEEPS_IN_FLIGHT:
            return False
        _SWEEPS_IN_FLIGHT.add(folder)
    try:
        cleaner = EvolutionCleanup(svc, _candidate_builder(session_mgr, settings))
        domain = get_domain(session_mgr)
    except Exception as exc:  # noqa: BLE001 — reads must not fail on cleanup
        logger.warning("Evolve sweep failed: %s", exc)
        with _SWEEP_LOCK:
            _SWEEPS_IN_FLIGHT.discard(folder)
        return False

    def work() -> None:
        try:
            cleaner.sweep(domain, runs=runs)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Evolve sweep failed: %s", exc)
        finally:
            with _SWEEP_LOCK:
                _SWEEPS_IN_FLIGHT.discard(folder)

    _spawn(work)
    return True


def _list_and_recover(
    session_mgr: SessionManager,
    settings: Settings,
    svc: EvolutionService,
    parent_version: Optional[str],
):
    """List runs, recovering dead workers; sweeping happens in the background."""
    marked = svc.recover_interrupted()
    runs = svc.list_runs(parent_version)
    if marked or any(EvolutionCleanup.needs_sweep(r) for r in runs):
        _schedule_sweep(session_mgr, settings, svc, runs=runs)
    return runs


def _recover_on_get(session_mgr: SessionManager, settings: Settings, svc) -> None:
    """Mark dead workers INTERRUPTED; sweep in the background when one was found."""
    if svc.recover_interrupted():
        _schedule_sweep(session_mgr, settings, svc)


@router.get("/capabilities")
async def capabilities(
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    domain = get_domain(session_mgr)
    from back.core.graphdb.GraphDBFactory import GraphDBFactory

    # Every version builds on the Lakehouse; only ontology-only ones cannot run.
    backend = GraphDBFactory._resolve_graph_backend(domain)
    return {
        "enabled": resolve_evolution_enabled(settings),
        "registry": "lakebase",
        "graph_backend": backend,
        "execution_supported": backend == "databricks",
        "operations": ["add_relationship", "set_relationship_mapping"],
        "filter_ops": ["eq"],
        "max_edges": 3,
        "assistant": bool(
            str((getattr(domain, "info", None) or {}).get("llm_endpoint") or "").strip()
        ),
    }


@router.get("/runs", dependencies=_builder_only)
async def list_runs(
    domain: str = Query(...),
    parent_version: Optional[str] = Query(None),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    svc = _service(session_mgr, settings, domain)
    runs = await run_blocking(
        lambda: _list_and_recover(session_mgr, settings, svc, parent_version)
    )
    return {"runs": runs}


@router.post("/runs", status_code=202, dependencies=_builder_only)
async def create_run(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    body = await _json_object(request)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    parent_version = str(body.get("parent_version") or "")
    if not parent_version:
        raise ValidationError("parent_version is required")
    run = await run_blocking(
        lambda: svc.create_run(
            parent_version,
            body.get("intent") or {},
            question=str(body.get("question") or ""),
            owner=_actor(request),
            idempotency_key=str(body.get("idempotency_key") or ""),
            suggestion=body.get("suggestion"),
        )
    )
    return {"run": run}


@router.post("/intent/suggest", dependencies=_builder_only)
async def suggest_intent(
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Suggest a typed intent for a question; nothing is stored.

    Body: ``domain``, ``parent_version``, ``question``. The builder edits
    the suggestion and passes it back as ``suggestion`` when creating the
    run, so the run records whether the intent was kept as suggested.
    """
    body = await _json_object(request)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    parent_version = str(body.get("parent_version") or "")
    if not parent_version:
        raise ValidationError("parent_version is required")
    assistant = _assistant(session_mgr, settings, svc)
    return {
        "suggestion": await run_blocking(
            assistant.suggest_intent, parent_version, str(body.get("question") or "")
        )
    }


@router.get("/runs/{run_id}", dependencies=_builder_only)
async def get_run(
    run_id: str,
    domain: str = Query(...),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    svc = _service(session_mgr, settings, domain)
    await run_blocking(lambda: _recover_on_get(session_mgr, settings, svc))
    return {"run": await run_blocking(svc.get_run, run_id)}


@router.patch("/runs/{run_id}/intent", dependencies=_builder_only)
async def update_intent(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    run = await run_blocking(
        svc.update_intent,
        run_id,
        revision,
        body.get("intent") or {},
    )
    return {"run": run}


@router.post("/runs/{run_id}/cancel", dependencies=_builder_only)
async def cancel_run(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    return {"run": await run_blocking(svc.cancel, run_id, revision)}


@router.delete("/runs/{run_id}", dependencies=_builder_only)
async def delete_run(
    run_id: str,
    domain: str = Query(...),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Delete a run only after every run-owned graph relation has dropped."""
    svc = _service(session_mgr, settings, domain)
    cleaner = EvolutionCleanup(svc, _candidate_builder(session_mgr, settings))
    return await run_blocking(cleaner.delete_run, get_domain(session_mgr), run_id)


@router.post("/runs/{run_id}/assess", dependencies=_builder_only)
async def assess_run(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Run the coverage check for the run's intent against its parent version."""
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    pipe = _pipeline(session_mgr, settings, str(body.get("domain") or ""))
    return {"run": await run_blocking(pipe.assess, run_id, revision)}


@router.post("/runs/{run_id}/proposal", dependencies=_builder_only)
async def propose(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Build a proposal and validate it.

    Body ``source``: ``rule`` (default) or ``agent`` (the assistant picks
    and names up to three alternatives); ``operations`` validates a
    builder's edit; ``selected`` switches to another alternative of the
    current proposal.
    """
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    selected = (
        _parse_int(body, "selected") if body.get("selected") is not None else None
    )
    folder = str(body.get("domain") or "")
    pipe = _pipeline(session_mgr, settings, folder)
    operations = body.get("operations")
    if operations is not None and not isinstance(operations, list):
        raise ValidationError("operations must be a list")
    if selected is not None:
        run = await run_blocking(pipe.select, run_id, revision, selected)
    elif body.get("source") == "agent":
        assistant = _assistant(
            session_mgr, settings, _service(session_mgr, settings, folder)
        )
        run = await run_blocking(assistant.propose, pipe, run_id, revision)
    else:
        run = await run_blocking(pipe.propose, run_id, revision, operations)
    return {"run": run}


@router.post("/runs/{run_id}/evaluate", status_code=202, dependencies=_builder_only)
async def evaluate(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Build both arms and compare them; returns at once, poll the run.

    Body: ``revision`` plus the expected answer of the run's question —
    ``expected_ids`` inline, or ``gold_table`` + ``target_question_id`` —
    and optional protected ``checks`` (``question_id``, ``intent``,
    ``expected_ids``). Access to every source is checked here, as the
    caller; the builds then run as the app on the Build warehouse.
    """
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    probe = _probe(session_mgr, settings)
    evaluator = EvaluationService(
        svc, _candidate_builder(session_mgr, settings), probe, settings=settings
    )
    run = await run_blocking(evaluator.prepare, run_id, revision, body)
    _spawn(_evaluation_worker(evaluator, svc, run_id))
    return {"run": run}


@router.get("/runs/{run_id}/results", dependencies=_builder_only)
async def results(
    run_id: str,
    domain: str = Query(...),
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    svc = _service(session_mgr, settings, domain)
    return {"results": await run_blocking(svc.list_results, run_id)}


@router.post("/runs/{run_id}/accept", dependencies=_builder_only)
async def accept(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Create the next DRAFT version from a PASS run (idempotent)."""
    body = await _json_object(request)
    revision = _parse_int(body, "revision", default=0)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    allocator = VersionAllocator(svc, svc.registry, _probe(session_mgr, settings))
    result = await run_blocking(allocator.accept, run_id, revision)
    return result


@router.post("/runs/{run_id}/cleanup", dependencies=_builder_only)
async def cleanup(
    run_id: str,
    request: Request,
    session_mgr: SessionManager = Depends(get_session_manager),
    settings: Settings = Depends(get_settings),
):
    """Drop the run-owned graph relations but keep the run as evidence.

    For accepted runs, whose record backs the new version's review link.
    Dropping is idempotent (``IF EXISTS``) and limited to ``__evo`` names.
    """
    body = await _json_object(request)
    svc = _service(session_mgr, settings, str(body.get("domain") or ""))
    cleaner = EvolutionCleanup(svc, _candidate_builder(session_mgr, settings))
    return await run_blocking(cleaner.cleanup_run, get_domain(session_mgr), run_id)
