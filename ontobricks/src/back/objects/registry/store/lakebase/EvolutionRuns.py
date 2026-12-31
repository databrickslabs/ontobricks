"""Ontology Evolve runs on the Lakebase registry.

Two tables: ``evolution_runs`` holds one mutable row per run (intent,
coverage, proposal, candidate content, evaluation), guarded by an integer
``revision`` for compare-and-swap updates; ``evolution_results`` is an
append-only log of per-question, per-arm outcomes.

Unlike run *history* tables these writes are part of the feature's state,
so every failure raises instead of being logged and dropped.

Only portable PostgreSQL is used (``ON CONFLICT DO NOTHING RETURNING``,
``UPDATE … WHERE revision = %s RETURNING``) so the same code runs on every
Lakebase major version.

Extracted from :class:`LakebaseRegistryStore` (mixin, same as ``Simulations``).
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from back.core.errors import ConflictError, NotFoundError

from .EvolutionAccept import EvolutionAccept
from .EvolutionSchema import (
    _RUN_COLUMNS,
    EVOLUTION_JSON_FIELDS,
    EVOLUTION_TEXT_FIELDS,
    _iso,
    _require_psycopg,
)


class EvolutionRuns(EvolutionAccept):
    """Evolve run aggregate rows plus the per-question result log.

    Table creation and row mapping live in ``EvolutionSchema``; accepting a
    run and the review gate in ``EvolutionAccept``.
    """

    def create_evolution_run(self, folder: str, run: Dict[str, Any]) -> Dict[str, Any]:
        """Insert a run, or return the existing one with the same idempotency key.

        Returns the stored row plus ``created`` (``False`` when an earlier
        request with the same key already created it).
        """
        self._require_evolution_tables()
        _psycopg, dict_row = _require_psycopg()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                f"""
                INSERT INTO {sch}.evolution_runs
                    (domain_id, id, parent_version, status, stage,
                     idempotency_key, owner, manifest, intent)
                SELECT d.id, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb
                FROM {sch}.domains d
                WHERE d.registry_id = %s AND d.folder = %s
                ON CONFLICT (domain_id, idempotency_key) DO NOTHING
                RETURNING {_RUN_COLUMNS}
                """,
                (
                    str(run["id"]),
                    str(run["parent_version"]),
                    str(run.get("status") or "CREATED"),
                    str(run.get("stage") or ""),
                    str(run["idempotency_key"]),
                    str(run.get("owner") or ""),
                    json.dumps(run.get("manifest") or {}),
                    json.dumps(run.get("intent") or {}),
                    self._registry(),
                    folder,
                ),
            )
            row = cur.fetchone()
            if row:
                return {**self._evolution_row(row), "created": True}
            row = self._run_by_key(cur, folder, str(run["idempotency_key"]))
        if not row:
            raise NotFoundError(
                "Context is not registered — save it to the registry first",
                detail=folder,
            )
        return {**self._evolution_row(row), "created": False}

    def _run_by_key(self, cur, folder: str, idempotency_key: str):
        sch = self._q(self._schema)
        cur.execute(
            f"""
            SELECT r.{_RUN_COLUMNS.replace(', ', ', r.')}
            FROM {sch}.evolution_runs r
            JOIN {sch}.domains d ON d.id = r.domain_id
            WHERE d.registry_id = %s AND d.folder = %s
              AND r.idempotency_key = %s
            """,
            (self._registry(), folder, idempotency_key),
        )
        return cur.fetchone()

    def load_evolution_run(self, folder: str, run_id: str) -> Optional[Dict[str, Any]]:
        self._require_evolution_tables()
        _psycopg, dict_row = _require_psycopg()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                f"""
                SELECT r.{_RUN_COLUMNS.replace(', ', ', r.')}
                FROM {sch}.evolution_runs r
                JOIN {sch}.domains d ON d.id = r.domain_id
                WHERE d.registry_id = %s AND d.folder = %s AND r.id = %s
                """,
                (self._registry(), folder, str(run_id)),
            )
            row = cur.fetchone()
        return self._evolution_row(row) if row else None

    def list_evolution_runs(
        self, folder: str, parent_version: Optional[str] = None, limit: int = 50
    ) -> List[Dict[str, Any]]:
        self._require_evolution_tables()
        _psycopg, dict_row = _require_psycopg()
        sch = self._q(self._schema)
        version_clause = "AND r.parent_version = %s" if parent_version else ""
        params: List[Any] = [self._registry(), folder]
        if parent_version:
            params.append(str(parent_version))
        params.append(int(limit))
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                f"""
                SELECT r.{_RUN_COLUMNS.replace(', ', ', r.')}
                FROM {sch}.evolution_runs r
                JOIN {sch}.domains d ON d.id = r.domain_id
                WHERE d.registry_id = %s AND d.folder = %s {version_clause}
                ORDER BY r.created_at DESC
                LIMIT %s
                """,
                tuple(params),
            )
            rows = cur.fetchall()
        return [self._evolution_row(r) for r in rows]

    def update_evolution_run(
        self,
        folder: str,
        run_id: str,
        expected_revision: int,
        changes: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Compare-and-swap update; raises ConflictError on a stale revision.

        ``changes`` may contain the JSON fields, the text fields,
        ``cancel_requested`` and ``touch_heartbeat``. Unknown keys raise.
        """
        sets, params = self._evolution_sets(changes)
        self._require_evolution_tables()
        _psycopg, dict_row = _require_psycopg()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                f"""
                UPDATE {sch}.evolution_runs r
                SET {", ".join(sets)}
                FROM {sch}.domains d
                WHERE d.id = r.domain_id
                  AND d.registry_id = %s AND d.folder = %s
                  AND r.id = %s AND r.revision = %s
                RETURNING r.{_RUN_COLUMNS.replace(', ', ', r.')}
                """,
                (
                    *params,
                    self._registry(),
                    folder,
                    str(run_id),
                    int(expected_revision),
                ),
            )
            row = cur.fetchone()
        if row:
            return self._evolution_row(row)
        current = self.load_evolution_run(folder, run_id)
        if current is None:
            raise NotFoundError("Evolution run not found", detail=str(run_id))
        raise ConflictError(
            "The run changed since it was read — reload and retry",
            detail=f"expected revision {expected_revision}, current {current['revision']}",
        )

    @staticmethod
    def _evolution_sets(changes: Dict[str, Any]):
        """``SET`` clauses and parameters for *changes*; unknown keys raise."""
        allowed = set(EVOLUTION_JSON_FIELDS) | set(EVOLUTION_TEXT_FIELDS)
        allowed |= {"cancel_requested", "touch_heartbeat"}
        unknown = set(changes) - allowed
        if unknown:
            raise ValueError(f"Unknown evolution run fields: {sorted(unknown)}")
        sets: List[str] = []
        params: List[Any] = []
        for name in EVOLUTION_JSON_FIELDS:
            if name in changes:
                sets.append(f"{name} = %s::jsonb")
                params.append(json.dumps(changes[name] or {}))
        for name in EVOLUTION_TEXT_FIELDS:
            if name in changes:
                sets.append(f"{name} = %s")
                params.append(str(changes[name] or ""))
        if "cancel_requested" in changes:
            sets.append("cancel_requested = %s")
            params.append(bool(changes["cancel_requested"]))
        if changes.get("touch_heartbeat"):
            sets.append("heartbeat_at = now()")
        return sets + ["revision = r.revision + 1", "updated_at = now()"], params

    def delete_evolution_run(self, folder: str, run_id: str) -> bool:
        self._require_evolution_tables()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                DELETE FROM {sch}.evolution_results x
                USING {sch}.domains d
                WHERE d.id = x.domain_id AND d.registry_id = %s
                  AND d.folder = %s AND x.run_id = %s
                """,
                (self._registry(), folder, str(run_id)),
            )
            cur.execute(
                f"""
                DELETE FROM {sch}.evolution_runs r
                USING {sch}.domains d
                WHERE d.id = r.domain_id AND d.registry_id = %s
                  AND d.folder = %s AND r.id = %s
                """,
                (self._registry(), folder, str(run_id)),
            )
            return cur.rowcount > 0

    def append_evolution_result(
        self, folder: str, run_id: str, result: Dict[str, Any]
    ) -> None:
        self._require_evolution_tables()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {sch}.evolution_results
                    (domain_id, run_id, question_id, arm, status, observed)
                SELECT d.id, %s, %s, %s, %s, %s::jsonb
                FROM {sch}.domains d
                WHERE d.registry_id = %s AND d.folder = %s
                """,
                (
                    str(run_id),
                    str(result["question_id"]),
                    str(result["arm"]),
                    str(result["status"]),
                    json.dumps(result.get("observed") or {}),
                    self._registry(),
                    folder,
                ),
            )
            if cur.rowcount == 0:
                raise NotFoundError(
                    "Context is not registered — save it to the registry first",
                    detail=folder,
                )

    def list_evolution_results(self, folder: str, run_id: str) -> List[Dict[str, Any]]:
        self._require_evolution_tables()
        _psycopg, dict_row = _require_psycopg()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                f"""
                SELECT x.question_id, x.arm, x.status, x.observed, x.created_at
                FROM {sch}.evolution_results x
                JOIN {sch}.domains d ON d.id = x.domain_id
                WHERE d.registry_id = %s AND d.folder = %s AND x.run_id = %s
                ORDER BY x.created_at, x.id
                """,
                (self._registry(), folder, str(run_id)),
            )
            rows = cur.fetchall()
        return [
            {
                "question_id": r["question_id"],
                "arm": r["arm"],
                "status": r["status"],
                "observed": dict(r["observed"] or {}),
                "created_at": _iso(r["created_at"]),
            }
            for r in rows
        ]

    def mark_interrupted_evolution_runs(self, stale_after_s: int) -> int:
        """Mark RUNNING runs with a stale heartbeat INTERRUPTED. Returns the count."""
        self._require_evolution_tables()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {sch}.evolution_runs r
                SET status = 'INTERRUPTED', revision = r.revision + 1,
                    updated_at = now(), error_code = 'worker_lost'
                FROM {sch}.domains d
                WHERE d.id = r.domain_id AND d.registry_id = %s
                  AND r.status = 'RUNNING'
                  AND (r.heartbeat_at IS NULL
                       OR r.heartbeat_at < now() - make_interval(secs => %s))
                """,
                (self._registry(), int(stale_after_s)),
            )
            return int(cur.rowcount or 0)

    def touch_evolution_heartbeat(self, folder: str, run_id: str) -> None:
        """Refresh a RUNNING run's heartbeat without bumping its revision."""
        self._require_evolution_tables()
        sch = self._q(self._schema)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {sch}.evolution_runs r SET heartbeat_at = now()
                FROM {sch}.domains d
                WHERE d.id = r.domain_id AND d.registry_id = %s
                  AND d.folder = %s AND r.id = %s AND r.status = 'RUNNING'
                """,
                (self._registry(), folder, str(run_id)),
            )
