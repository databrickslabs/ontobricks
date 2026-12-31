"""DDL, lazy creation and row mapping for the Ontology Evolve tables.

Base of :class:`EvolutionAccept` and :class:`EvolutionRuns`. The same DDL
lives in ``schema.sql`` and ``lakebase-perms.sh`` Step 2b; a unit test
fails when the three drift.
"""

from __future__ import annotations

from typing import Any, Dict, List

from back.core.errors import InfrastructureError
from back.core.logging import get_logger

logger = get_logger("back.objects.registry.store.lakebase.store")

logger = get_logger("back.objects.registry.store.lakebase.store")

EVOLUTION_JSON_FIELDS = (
    "manifest",
    "intent",
    "coverage",
    "proposal",
    "candidate",
    "evaluation",
)
EVOLUTION_TEXT_FIELDS = (
    "status",
    "stage",
    "task_id",
    "accepted_version",
    "error_code",
    "error",
)
_RUN_COLUMNS = (
    "id, parent_version, status, stage, revision, idempotency_key, owner, "
    "task_id, cancel_requested, manifest, intent, coverage, proposal, "
    "candidate, evaluation, accepted_version, error_code, error, "
    "heartbeat_at, created_at, updated_at"
)


def _require_psycopg():
    """Defer to the store module so tests can monkeypatch that name."""
    from back.objects.registry.store.lakebase.store import _require_psycopg as _rp

    return _rp()


def _iso(value: Any) -> str:
    return value.isoformat() if hasattr(value, "isoformat") else str(value or "")


class EvolutionSchema:
    """Create the two evolution tables on first use and map their rows."""

    def _ensure_evolution_tables(self) -> bool:
        """Lazily create the two evolution tables if missing. Idempotent."""
        if getattr(self, "_evolution_tables_ready", False):
            return True
        try:
            sch = self._q(self._schema)
            with self._connect() as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM information_schema.tables "
                    "WHERE table_schema = %s "
                    "AND table_name IN ('evolution_runs', 'evolution_results')",
                    (self._schema,),
                )
                row = cur.fetchone()
                if row and int(row[0]) == 2:
                    self._evolution_tables_ready = True
                    return True
                for statement in self.evolution_ddl(sch):
                    cur.execute(statement)
            self._evolution_tables_ready = True
            return True
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "could not create evolution tables — run `make bootstrap-lakebase` "
                "as the schema owner to apply the migration: %s",
                exc,
            )
            return False

    @staticmethod
    def evolution_ddl(sch: str) -> List[str]:
        """``CREATE … IF NOT EXISTS`` statements for both evolution tables."""
        return EvolutionSchema._runs_ddl(sch) + EvolutionSchema._results_ddl(sch)

    @staticmethod
    def _runs_ddl(sch: str) -> List[str]:
        return [
            f"""
            CREATE TABLE IF NOT EXISTS {sch}.evolution_runs (
                domain_id        uuid NOT NULL
                                 REFERENCES {sch}.domains(id) ON DELETE CASCADE,
                id               text NOT NULL,
                parent_version   text NOT NULL,
                status           text NOT NULL DEFAULT 'CREATED',
                stage            text NOT NULL DEFAULT '',
                revision         integer NOT NULL DEFAULT 1,
                idempotency_key  text NOT NULL,
                owner            text NOT NULL DEFAULT '',
                task_id          text NOT NULL DEFAULT '',
                cancel_requested boolean NOT NULL DEFAULT false,
                manifest         jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                intent           jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                coverage         jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                proposal         jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                candidate        jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                evaluation       jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                accepted_version text NOT NULL DEFAULT '',
                error_code       text NOT NULL DEFAULT '',
                error            text NOT NULL DEFAULT '',
                heartbeat_at     timestamptz,
                created_at       timestamptz NOT NULL DEFAULT now(),
                updated_at       timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (domain_id, id),
                UNIQUE (domain_id, idempotency_key)
            )
            """,
            f"""
            CREATE INDEX IF NOT EXISTS idx_evolution_runs_domain_parent
                ON {sch}.evolution_runs(domain_id, parent_version, created_at DESC)
            """,
        ]

    @staticmethod
    def _results_ddl(sch: str) -> List[str]:
        return [
            f"""
            CREATE TABLE IF NOT EXISTS {sch}.evolution_results (
                id           bigserial PRIMARY KEY,
                domain_id    uuid NOT NULL
                             REFERENCES {sch}.domains(id) ON DELETE CASCADE,
                run_id       text NOT NULL,
                question_id  text NOT NULL,
                arm          text NOT NULL,
                status       text NOT NULL,
                observed     jsonb NOT NULL DEFAULT '{{}}'::jsonb,
                created_at   timestamptz NOT NULL DEFAULT now()
            )
            """,
            f"""
            CREATE INDEX IF NOT EXISTS idx_evolution_results_run
                ON {sch}.evolution_results(domain_id, run_id, created_at)
            """,
        ]

    def _require_evolution_tables(self) -> None:
        if not self._ensure_evolution_tables():
            raise InfrastructureError(
                "Evolution tables are unavailable in the Lakebase registry",
                detail="Run `make bootstrap-lakebase` as the schema owner.",
            )

    @staticmethod
    def _evolution_row(r: Dict[str, Any]) -> Dict[str, Any]:
        entry = {
            "id": r["id"],
            "parent_version": r["parent_version"],
            "status": r["status"],
            "stage": r["stage"] or "",
            "revision": int(r["revision"]),
            "idempotency_key": r["idempotency_key"],
            "owner": r["owner"] or "",
            "task_id": r["task_id"] or "",
            "cancel_requested": bool(r["cancel_requested"]),
            "accepted_version": r["accepted_version"] or "",
            "error_code": r["error_code"] or "",
            "error": r["error"] or "",
            "heartbeat_at": _iso(r["heartbeat_at"]) if r["heartbeat_at"] else "",
            "created_at": _iso(r["created_at"]),
            "updated_at": _iso(r["updated_at"]),
        }
        for name in EVOLUTION_JSON_FIELDS:
            entry[name] = dict(r[name] or {})
        return entry
