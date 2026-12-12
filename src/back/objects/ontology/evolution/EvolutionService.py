"""Lifecycle of Ontology Evolve runs: create, read, edit intent, cancel, recover."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from back.core.errors import ConflictError, NotFoundError, ValidationError
from back.core.logging import get_logger
from back.objects.ontology.evolution.Intent import SCHEMA_VERSION, Intent
from back.objects.ontology.evolution.RunStatus import RunStatus
from back.objects.ontology.evolution.content_hash import version_document_hash

logger = get_logger(__name__)

# Results derived from the intent; editing the intent invalidates all of them.
_DERIVED_FIELDS = ("coverage", "proposal", "candidate", "evaluation")


class EvolutionService:
    """Run state for one registry domain folder.

    *registry* is a :class:`RegistryService`. Runs always name their parent
    version explicitly and record the parent's content hash, so later stages
    can detect that the parent changed underneath them.
    """

    INTERRUPTED_AFTER_S = 300
    # A cleanup claim (``stage="cleanup"``) older than this is stale: its
    # worker died after claiming the run, so it can be claimed again.
    CLEANUP_CLAIM_STALE_AFTER_S = 600

    def __init__(self, registry: Any, folder: str):
        if not folder:
            raise ValidationError(
                "Save the context to the registry before using Evaluate"
            )
        self._registry = registry
        self._store = registry.store
        self._folder = folder

    @property
    def folder(self) -> str:
        return self._folder

    @property
    def registry(self) -> Any:
        return self._registry

    def read_parent(self, parent_version: str) -> Dict[str, Any]:
        """Return the parent version document; NotFoundError when it is missing."""
        ok, data, msg = self._registry.read_version(
            self._folder, str(parent_version), include_simulations=False
        )
        if not ok:
            raise NotFoundError(
                f"Version {parent_version} was not found", detail=msg or self._folder
            )
        return data

    def parent_hash(self, parent_version: str) -> str:
        return version_document_hash(
            self.read_parent(parent_version), str(parent_version)
        )

    def create_run(
        self,
        parent_version: str,
        intent: Dict[str, Any],
        *,
        question: str,
        owner: str,
        idempotency_key: str,
        suggestion: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Create a run, or return the one an earlier identical request created.

        *suggestion* is the assistant output the intent started from, if any;
        the manifest records whether the builder kept it as suggested.
        """
        if not idempotency_key or len(idempotency_key) > 200:
            raise ValidationError("An idempotency key (1-200 characters) is required")
        parsed = Intent.from_dict(intent)
        manifest = {
            "schema_version": SCHEMA_VERSION,
            "question": str(question or "")[:2000],
            "parent_content_hash": self.parent_hash(parent_version),
            "intent_source": intent_source(suggestion, parsed),
        }
        run = {
            "id": uuid.uuid4().hex[:12],
            "parent_version": str(parent_version),
            "status": RunStatus.CREATED.value,
            "idempotency_key": idempotency_key,
            "owner": owner,
            "manifest": manifest,
            "intent": parsed.to_dict(),
        }
        return self._store.create_evolution_run(self._folder, run)

    def get_run(self, run_id: str) -> Dict[str, Any]:
        run = self._store.load_evolution_run(self._folder, run_id)
        if run is None:
            raise NotFoundError("Evolution run not found", detail=str(run_id))
        return run

    def list_runs(self, parent_version: Optional[str] = None) -> List[Dict[str, Any]]:
        return self._store.list_evolution_runs(
            self._folder, parent_version=parent_version
        )

    def update(
        self, run_id: str, revision: int, changes: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Compare-and-swap update of a non-terminal run."""
        run = self.get_run(run_id)
        if RunStatus(run["status"]).terminal:
            raise ConflictError(f"The run is {run['status']} and can no longer change")
        if self.cleanup_claim_active(run):
            raise ConflictError("Cleanup is in progress for this run — wait and retry")
        return self._store.update_evolution_run(
            self._folder, run_id, int(revision), changes
        )

    @classmethod
    def cleanup_claim_active(cls, run: Dict[str, Any]) -> bool:
        """True while a live worker holds the run's cleanup claim.

        The claim bumps ``updated_at``; one older than
        ``CLEANUP_CLAIM_STALE_AFTER_S`` is treated as abandoned. An unreadable
        timestamp counts as live, so a claim is never stolen by mistake.
        """
        if run.get("stage") != "cleanup":
            return False
        try:
            claimed_at = datetime.fromisoformat(str(run.get("updated_at") or ""))
        except ValueError:
            return True
        if claimed_at.tzinfo is None:
            claimed_at = claimed_at.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - claimed_at).total_seconds()
        return age < cls.CLEANUP_CLAIM_STALE_AFTER_S

    @staticmethod
    def resting_stage(run: Dict[str, Any]) -> str:
        """The stage a run returns to when its cleanup claim is released."""
        stage = str(run.get("stage") or "")
        if stage != "cleanup":
            return stage
        return "cleanup_failed" if run.get("status") == "CLEANUP_FAILED" else ""

    def update_intent(
        self, run_id: str, revision: int, intent: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Replace the intent and clear everything derived from the old one."""
        run = self.get_run(run_id)
        if run["status"] == RunStatus.RUNNING.value:
            raise ConflictError(
                "Wait for the running stage to finish or cancel it first"
            )
        parsed = Intent.from_dict(intent)
        changes: Dict[str, Any] = {name: {} for name in _DERIVED_FIELDS}
        changes.update(
            intent=parsed.to_dict(), status=RunStatus.CREATED.value, stage=""
        )
        return self.update(run_id, revision, changes)

    def cancel(self, run_id: str, revision: int) -> Dict[str, Any]:
        """Stop a run. A running stage sees ``cancel_requested`` and stops itself."""
        run = self.get_run(run_id)
        if run["status"] == RunStatus.RUNNING.value:
            return self.update(run_id, revision, {"cancel_requested": True})
        return self.update(
            run_id,
            revision,
            {"cancel_requested": True, "status": RunStatus.CANCELLED.value},
        )

    def delete_run(self, run_id: str) -> bool:
        run = self.get_run(run_id)
        if run["status"] == RunStatus.RUNNING.value:
            raise ConflictError("Cancel the run before deleting it")
        return self._store.delete_evolution_run(self._folder, run_id)

    def record_cleanup(
        self,
        run_id: str,
        revision: int,
        manifest: Dict[str, Any],
        *,
        status: Optional[str] = None,
        stage: Optional[str] = None,
        error_code: Optional[str] = None,
        error: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Persist relation cleanup progress (allowed on terminal runs via CAS).

        Only updates ``status`` when explicitly provided (e.g. claiming
        ``CLEANUP_FAILED`` on delete); cleanup/sweep on ``ACCEPTED``,
        ``EVALUATED``, ``CANCELLED`` or ``INTERRUPTED`` runs preserves status.
        """
        changes: Dict[str, Any] = {"manifest": manifest}
        if status is not None:
            changes["status"] = status
        if stage is not None:
            changes["stage"] = stage
        if error_code is not None:
            changes["error_code"] = error_code
        if error is not None:
            changes["error"] = str(error)[:500]
        return self._store.update_evolution_run(
            self._folder, run_id, int(revision), changes
        )

    def heartbeat(self, run_id: str) -> None:
        """Keep a RUNNING run from being marked INTERRUPTED (no revision bump)."""
        self._store.touch_evolution_heartbeat(self._folder, run_id)

    def append_result(self, run_id: str, result: Dict[str, Any]) -> None:
        self._store.append_evolution_result(self._folder, run_id, result)

    def list_results(self, run_id: str) -> List[Dict[str, Any]]:
        self.get_run(run_id)
        return self._store.list_evolution_results(self._folder, run_id)

    def accept_version(
        self, run_id: str, revision: int, version_row: Dict[str, Any]
    ) -> Dict[str, Any]:
        return self._store.accept_evolution_run(
            self._folder, run_id, int(revision), version_row
        )

    def recover_interrupted(self) -> int:
        """Mark runs whose worker stopped heart-beating as INTERRUPTED."""
        count = self._store.mark_interrupted_evolution_runs(self.INTERRUPTED_AFTER_S)
        if count:
            logger.warning("Marked %d evolution run(s) INTERRUPTED", count)
        return count

    def ensure_parent_unchanged(self, run: Dict[str, Any]) -> None:
        """ConflictError when the parent version changed since the run started."""
        expected = (run.get("manifest") or {}).get("parent_content_hash")
        if expected != self.parent_hash(run["parent_version"]):
            raise ConflictError(
                "The parent version changed since this run started — start a new run",
                detail=run["id"],
            )


def intent_source(suggestion: Any, intent: Intent) -> Dict[str, Any]:
    """``manual``, ``agent`` or ``agent_edited``, with the pages the suggestion cited."""
    if not isinstance(suggestion, dict) or not isinstance(
        suggestion.get("intent"), dict
    ):
        return {"kind": "manual"}
    try:
        suggested = Intent.from_dict(suggestion["intent"]).to_dict()
    except ValidationError:
        return {"kind": "manual"}
    citations = [
        {k: str(c.get(k) or "")[:400] for k in ("page", "title", "quote")}
        for c in (suggestion.get("citations") or [])[:10]
        if isinstance(c, dict)
    ]
    agent = suggestion.get("agent") if isinstance(suggestion.get("agent"), dict) else {}
    pages = ((agent.get("context_pages") or {}).get("pages") or [])[:15]
    return {
        "kind": "agent" if suggested == intent.to_dict() else "agent_edited",
        "suggested_intent": suggested,
        "citations": citations,
        "model": str(agent.get("model") or "")[:200],
        "context_pages": [
            {
                k: str(p.get(k) or "")[:200]
                for k in ("name", "title", "update_time", "body_sha256")
            }
            for p in pages
            if isinstance(p, dict)
        ],
    }
