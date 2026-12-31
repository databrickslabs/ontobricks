"""Run a Serve for a registry version and keep its operational state in sync.

A *Serve* projects a version's Lakehouse graph to its serving backend
(:class:`~back.core.graphdb.serve.ServePipeline`). This module owns the
envelope shared by *Publish & Serve* and the scheduled ``serve_refresh``:

* the registry ``serve_status`` stamps (``serving`` → ``online`` | ``failed``);
* the in-process "one Serve per version" guard;
* the background thread + TaskManager task for the interactive path.

Governance ``status`` is never touched here — a caller that flips the version
to PUBLISHED does it from ``on_success``, so a failed Serve leaves the version
IN-REVIEW with its sign-offs intact.
"""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from back.core.errors import ConflictError, OperationCancelledError
from back.core.graphdb.serve.serve_steps import serve_steps
from back.core.graphdb.serve_state import (
    SERVE_FAILED,
    SERVE_ONLINE,
    SERVE_SERVING,
)
from back.core.logging import get_logger
from back.objects.registry.schedule.TaskContext import TaskContext

logger = get_logger(__name__)

SERVE_TASK_TYPE = "serve"
_MAX_ERROR_LEN = 500


class ServeRun:
    """Stateless helpers around one Serve of ``(folder, version)``."""

    _active: Dict[Tuple[str, str], str] = {}
    _lock = threading.Lock()

    # ------------------------------------------------------------------
    # Concurrency guard
    # ------------------------------------------------------------------

    @classmethod
    def is_active(cls, folder: str, version: str) -> bool:
        with cls._lock:
            return (folder, version) in cls._active

    @classmethod
    def active_task_id(cls, folder: str, version: str) -> str:
        """TaskManager id of the running Serve of ``(folder, version)`` ("" if none)."""
        with cls._lock:
            return cls._active.get((folder, version), "")

    @classmethod
    def _claim(cls, folder: str, version: str, task_id: str = "") -> None:
        with cls._lock:
            if (folder, version) in cls._active:
                raise ConflictError(
                    f"A Serve is already running for {folder} v{version}"
                )
            cls._active[(folder, version)] = task_id

    @classmethod
    def _release(cls, folder: str, version: str) -> None:
        with cls._lock:
            cls._active.pop((folder, version), None)

    # ------------------------------------------------------------------
    # Serve state stamps
    # ------------------------------------------------------------------

    @staticmethod
    def stamp(
        svc: Any,
        folder: str,
        version: str,
        serve_status: str,
        *,
        backend: Optional[str] = None,
        last_served: Optional[str] = None,
        error: Optional[str] = None,
    ) -> None:
        """Best-effort targeted stamp of the serve state (never raises)."""
        try:
            ok, msg = svc._store.stamp_serve_state(
                folder,
                version,
                serve_status=serve_status,
                serve_backend=backend,
                last_served=last_served,
                serve_error=error,
            )
            if not ok:
                logger.warning(
                    "Could not stamp serve state %s on %s/%s: %s",
                    serve_status,
                    folder,
                    version,
                    msg,
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Serve state stamp failed for %s/%s: %s", folder, version, exc)

    @staticmethod
    def refresh_summary(backend: str, result: Optional[Dict[str, Any]]) -> str:
        """One-line Publication audit comment for a re-serve, with its rule counts."""
        rules = (result or {}).get("rules") or {}
        inferred = int(rules.get("inferred_count") or 0)
        removed = int(rules.get("removed_count") or 0)
        selected = int(rules.get("rules_selected") or 0)
        summary = f"Serve refreshed on {backend}"
        if selected:
            summary += f" ({selected} rule(s): +{inferred} inferred, -{removed} removed)"
        return summary

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    @classmethod
    def execute(
        cls,
        ctx: TaskContext,
        *,
        backend: str,
        overrides: Dict[str, Any],
        business_rules: Optional[Dict[str, List[str]]] = None,
        refresh: bool = False,
        on_success: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        """Serve ``ctx``'s version synchronously; raise on failure.

        ``refresh`` marks a re-serve of an already online version: a failure
        then keeps it ``online`` (the previous served data is still intact) and
        only records the error.
        """
        from back.core.graphdb.serve import ServePipeline

        svc = ctx.registry_service
        folder, version = ctx.domain_name, ctx.loaded_version
        tm, task_id = ctx.tm, ctx.task_id

        cls.stamp(svc, folder, version, SERVE_SERVING, backend=backend, error="")
        try:
            result = ServePipeline(
                ctx.snapshot,
                ctx.settings,
                backend=backend,
                overrides=overrides,
                business_rules=business_rules,
                progress=ctx.progress,
                cancel_check=(
                    (lambda: tm.is_cancelled(task_id)) if tm and task_id else None
                ),
            ).run()
        except Exception as exc:  # noqa: BLE001
            message = (
                "Cancelled"
                if isinstance(exc, OperationCancelledError)
                else str(exc)
            )[:_MAX_ERROR_LEN]
            cls.stamp(
                svc,
                folder,
                version,
                SERVE_ONLINE if refresh else SERVE_FAILED,
                backend=backend,
                error=message,
            )
            raise

        cls.stamp(
            svc,
            folder,
            version,
            SERVE_ONLINE,
            backend=backend,
            last_served=datetime.now(timezone.utc).isoformat(),
            error="",
        )
        if on_success is not None:
            on_success(result)
        return result

    @classmethod
    def execute_exclusive(
        cls,
        ctx: TaskContext,
        *,
        backend: str,
        overrides: Dict[str, Any],
        business_rules: Optional[Dict[str, List[str]]] = None,
        refresh: bool,
    ) -> Dict[str, Any]:
        """:meth:`execute` under the one-Serve-per-version guard (scheduler path)."""
        folder, version = ctx.domain_name, ctx.loaded_version
        cls._claim(folder, version, ctx.task_id)
        try:
            return cls.execute(
                ctx,
                backend=backend,
                overrides=overrides,
                business_rules=business_rules,
                refresh=refresh,
            )
        finally:
            cls._release(folder, version)

    @classmethod
    def start_async(
        cls,
        *,
        folder: str,
        version: str,
        settings: Any,
        registry_cfg: Dict[str, str],
        host: str,
        token: str,
        backend: str,
        overrides: Dict[str, Any],
        business_rules: Optional[Dict[str, List[str]]] = None,
        refresh: bool = False,
        on_success: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_failure: Optional[Callable[[Exception], None]] = None,
    ) -> str:
        """Start a Serve in a daemon thread; return the TaskManager task id.

        Raises:
            ConflictError: a Serve is already running for this version.
        """
        from back.core.task_manager import get_task_manager

        cls._claim(folder, version)
        try:
            tm = get_task_manager()
            task = tm.create_task(
                name=f"Serve — {folder} v{version} → {backend}",
                task_type=SERVE_TASK_TYPE,
                steps=serve_steps(backend),
            )
            tm.start_task(task.id, f"Serving {folder} v{version} to {backend}…")
            with cls._lock:
                cls._active[(folder, version)] = task.id
            ctx = TaskContext(
                task_type=SERVE_TASK_TYPE,
                domain_name=folder,
                target_key="",
                version=version,
                config={},
                settings=settings,
                registry_cfg=registry_cfg,
                host=host,
                token=token,
                tm=tm,
                task_id=task.id,
                run_ts=datetime.now(timezone.utc).isoformat(),
            )
            # Stamp before the response goes out so the UI sees ``serving`` at once.
            cls.stamp(
                ctx.registry_service, folder, version, SERVE_SERVING,
                backend=backend, error="",
            )
        except Exception:
            cls._release(folder, version)
            raise

        def _on_success_with_task(result: Dict[str, Any]) -> None:
            if on_success is None:
                return
            payload = (
                {"task_id": task.id, **result}
                if isinstance(result, dict)
                else result
            )
            on_success(payload)

        def _worker() -> None:
            try:
                result = cls.execute(
                    ctx,
                    backend=backend,
                    overrides=overrides,
                    business_rules=business_rules,
                    refresh=refresh,
                    on_success=_on_success_with_task if on_success is not None else None,
                )
                tm.complete_task(task.id, result=result, message="Serve complete")
            except Exception as exc:  # noqa: BLE001
                logger.exception("Serve failed for %s/%s: %s", folder, version, exc)
                tm.fail_task(task.id, str(exc))
                if on_failure is not None:
                    try:
                        on_failure(exc)
                    except Exception as cb_exc:  # noqa: BLE001
                        logger.warning("Serve on_failure hook failed: %s", cb_exc)
            finally:
                cls._release(folder, version)

        threading.Thread(target=_worker, daemon=True, name=f"serve-{folder}-{version}").start()
        return task.id
