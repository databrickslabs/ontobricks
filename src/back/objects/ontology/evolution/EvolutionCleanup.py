"""Safe cleanup of run-owned arm relations on delete, manual cleanup and sweep."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from back.core.errors import ConflictError, OntoBricksError
from back.core.logging import get_logger
from back.objects.ontology.evolution.CandidateBuilder import CandidateBuilder
from back.objects.ontology.evolution.EvolutionService import EvolutionService
from back.objects.ontology.evolution.RunStatus import RunStatus

logger = get_logger(__name__)


def _cleanup_error(left: List[str]) -> str:
    return f"Could not drop {len(left)} relation(s): {', '.join(left[:3])}"


def _builds_with_leftovers(manifest: Dict[str, Any]) -> List[Dict[str, Any]]:
    builds = list(manifest.get("builds") or [])
    for fqn in manifest.get("relations_left") or []:
        if fqn:
            builds.append({"data_table": fqn})
    return builds


class EvolutionCleanup:
    """Drop run-owned arm relations safely without racing active evaluations."""

    def __init__(self, service: EvolutionService, builder: CandidateBuilder):
        self._svc = service
        self._builder = builder

    @staticmethod
    def needs_sweep(run: Dict[str, Any]) -> bool:
        """True when a stopped run still has undropped arm relations to sweep.

        ``CLEANUP_FAILED`` runs and runs whose previous sweep made no progress
        (``sweep_exhausted``) are skipped on read-time sweeps so list calls do
        not hammer the warehouse or bump revisions on every poll.
        """
        status = run.get("status")
        if status in (RunStatus.RUNNING.value, RunStatus.CLEANUP_FAILED.value):
            return False
        if EvolutionService.cleanup_claim_active(run):
            return False
        manifest = run.get("manifest") or {}
        if manifest.get("sweep_exhausted"):
            return False
        if not manifest.get("builds") and not manifest.get("relations_left"):
            return False
        if manifest.get("relations_left"):
            return True
        if status in (RunStatus.INTERRUPTED.value, RunStatus.CANCELLED.value):
            return not manifest.get("relations_dropped_at")
        return False

    def drop_relations(self, domain: Any, manifest: Dict[str, Any]) -> Dict[str, Any]:
        """Drop every run-owned relation in *manifest* and return the updated manifest."""
        builds = _builds_with_leftovers(manifest)
        dropped, left = self._builder.drop_manifest(domain, builds)
        out = {
            **manifest,
            "dropped": sorted(set(manifest.get("dropped") or []) | set(dropped)),
            "relations_left": left,
            "relations_dropped_at": datetime.now(timezone.utc).isoformat(),
        }
        if not left:
            out.pop("sweep_exhausted", None)
        return out

    def delete_run(self, domain: Any, run_id: str) -> Dict[str, Any]:
        """Atomically claim *run_id*, drop its relations, and delete only if all drop."""
        run = self._svc.get_run(run_id)
        if run["status"] == RunStatus.RUNNING.value:
            raise ConflictError("Cancel the run before deleting it")
        manifest = dict(run.get("manifest") or {})
        # Claim as terminal CLEANUP_FAILED via CAS before any DROP or delete so
        # no concurrent evaluation can start while cleanup or deletion runs.
        claimed = self._svc.record_cleanup(
            run_id,
            run["revision"],
            manifest,
            status=RunStatus.CLEANUP_FAILED.value,
            stage="cleanup",
        )
        builds = _builds_with_leftovers(manifest)
        if not builds:
            return {"deleted": self._svc.delete_run(run_id), "dropped": []}
        try:
            dropped, left = self._builder.drop_manifest(domain, builds)
        except Exception as exc:  # noqa: BLE001 — record failure before re-raising
            self._svc.record_cleanup(
                run_id,
                claimed["revision"],
                manifest,
                stage="cleanup_failed",
                error_code="cleanup_failed",
                error=str(exc),
            )
            raise
        updated_manifest = {
            **manifest,
            "dropped": sorted(set(manifest.get("dropped") or []) | set(dropped)),
            "relations_left": left,
            "relations_dropped_at": datetime.now(timezone.utc).isoformat(),
        }
        if left:
            updated = self._svc.record_cleanup(
                run_id,
                claimed["revision"],
                updated_manifest,
                stage="cleanup_failed",
                error_code="cleanup_failed",
                error=_cleanup_error(left),
            )
            return {
                "deleted": False,
                "dropped": dropped,
                "relations_left": left,
                "run": updated,
            }
        return {"deleted": self._svc.delete_run(run_id), "dropped": dropped}

    def cleanup_run(self, domain: Any, run_id: str) -> Dict[str, Any]:
        """Drop run-owned relations while keeping the run record and its status intact."""
        run = self._svc.get_run(run_id)
        if run["status"] == RunStatus.RUNNING.value:
            raise ConflictError("Wait for the evaluation to finish or cancel it first")
        if EvolutionService.cleanup_claim_active(run):
            raise ConflictError("Cleanup is already in progress for this run")
        manifest = dict(run.get("manifest") or {})
        builds = _builds_with_leftovers(manifest)
        if not builds:
            return {"dropped": [], "relations_left": []}
        prev_stage = EvolutionService.resting_stage(run)
        claimed = self._svc.record_cleanup(
            run_id, run["revision"], manifest, stage="cleanup"
        )
        try:
            dropped, left = self._builder.drop_manifest(domain, builds)
        except Exception:
            self._svc.record_cleanup(
                run_id, claimed["revision"], manifest, stage=prev_stage
            )
            raise
        updated_manifest = {
            **manifest,
            "dropped": sorted(set(manifest.get("dropped") or []) | set(dropped)),
            "relations_left": left,
            "relations_dropped_at": datetime.now(timezone.utc).isoformat(),
        }
        if not left:
            updated_manifest.pop("sweep_exhausted", None)
        err_kw: Dict[str, Any] = {}
        if run["status"] == RunStatus.CLEANUP_FAILED.value:
            err_kw = (
                {"error_code": "", "error": ""}
                if not left
                else {"error_code": "cleanup_failed", "error": _cleanup_error(left)}
            )
        self._svc.record_cleanup(
            run_id, claimed["revision"], updated_manifest, stage=prev_stage, **err_kw
        )
        return {"dropped": dropped, "relations_left": left}

    def sweep(self, domain: Any, runs: Optional[List[Dict[str, Any]]] = None) -> int:
        """Drop relations left by interrupted, cancelled or incomplete-cleanup runs."""
        swept = 0
        for run in runs if runs is not None else self._svc.list_runs():
            if not self.needs_sweep(run):
                continue
            manifest = dict(run.get("manifest") or {})
            prev_stage = EvolutionService.resting_stage(run)
            prev_left = set(manifest.get("relations_left") or [])
            try:
                claimed = self._svc.record_cleanup(
                    run["id"], run["revision"], manifest, stage="cleanup"
                )
                try:
                    updated = self.drop_relations(domain, manifest)
                except Exception:
                    self._svc.record_cleanup(
                        run["id"], claimed["revision"], manifest, stage=prev_stage
                    )
                    raise
                new_left = set(updated.get("relations_left") or [])
                if new_left and (not prev_left or new_left >= prev_left):
                    updated["sweep_exhausted"] = True
                self._svc.record_cleanup(
                    run["id"], claimed["revision"], updated, stage=prev_stage
                )
                swept += 1
            except OntoBricksError as exc:
                logger.warning("Evolve sweep skipped %s: %s", run["id"], exc)
        return swept
