"""Append-only, idempotent event intake and clustering for closed-loop evolution."""

from __future__ import annotations

import copy
import json
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

from back.core.errors import ConflictError, ValidationError
from back.core.helpers import SAFE_SQL_IDENT
from back.objects.ontology.evolution.closedloop.LoopEvent import LoopEvent

_PG_MAX_IDENT_BYTES = 63


class EvolutionLoop:
    """Append-only, idempotent event intake and clustering for closed-loop evolution."""

    def __init__(self, table_name: str = "") -> None:
        clean = (table_name or "").strip()
        if clean:
            if not SAFE_SQL_IDENT.match(clean):
                raise ValidationError(f"Invalid SQL identifier for table_name: {table_name!r}")
            parts = clean.split(".")
            if any(not p for p in parts):
                raise ValidationError(f"Invalid SQL identifier for table_name: {table_name!r}")
            for p in parts:
                if len(p.encode("utf-8")) > _PG_MAX_IDENT_BYTES:
                    raise ValidationError(
                        f"table_name exceeds {_PG_MAX_IDENT_BYTES}-byte PostgreSQL limit: {table_name!r}"
                    )
            self._quoted_table = ".".join(f'"{p}"' for p in parts)
        else:
            self._quoted_table = ""
        self.table_name = clean
        self._events: Dict[str, LoopEvent] = {}
        self._order: List[str] = []

    def ensure_table(self, cur: Any) -> None:
        if not self._quoted_table:
            return
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {self._quoted_table} ("
            "  event_id TEXT PRIMARY KEY,"
            "  kind TEXT NOT NULL,"
            "  domain TEXT NOT NULL,"
            "  actor TEXT NOT NULL,"
            "  authority TEXT NOT NULL,"
            "  snapshot_hash TEXT NOT NULL,"
            "  source_generation TEXT NOT NULL,"
            "  capability TEXT NOT NULL,"
            "  failure_signature TEXT NOT NULL,"
            "  disposition TEXT NOT NULL DEFAULT '',"
            "  policy_owner_confirmed BOOLEAN NOT NULL DEFAULT FALSE,"
            "  policy_scope TEXT NOT NULL DEFAULT '',"
            "  trace_ref TEXT NOT NULL DEFAULT '',"
            "  payload_json TEXT NOT NULL,"
            "  event_digest TEXT NOT NULL,"
            "  recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()"
            ")"
        )

    def _check_existing_db_digest(self, cur: Any, event_id: str, digest: str) -> bool:
        cur.execute(
            f"SELECT event_digest FROM {self._quoted_table} WHERE event_id = %s",
            (event_id,),
        )
        existing_row = cur.fetchone()
        if existing_row is None:
            return False
        stored_digest = (
            existing_row["event_digest"]
            if isinstance(existing_row, dict)
            else existing_row[0]
        )
        if stored_digest != digest:
            raise ConflictError(
                f"event_id {event_id!r} already recorded with different payload"
            )
        return True

    def record(self, event: LoopEvent, cur: Any = None) -> Dict[str, Any]:
        """Idempotently record one normalized signal; DB is authoritative when *cur* is passed."""
        event.validate()
        now_iso = datetime.now(timezone.utc).isoformat()
        stamped = LoopEvent(
            **{
                **asdict(event),
                "occurred_at": event.occurred_at or now_iso,
                "recorded_at": event.recorded_at or now_iso,
            }
        )
        digest = stamped.digest()

        if cur is not None and self._quoted_table:
            if self._check_existing_db_digest(cur, stamped.event_id, digest):
                return {"recorded": False, "duplicate": True, "event_id": stamped.event_id}

            cur.execute(
                f"INSERT INTO {self._quoted_table} ("
                "  event_id, kind, domain, actor, authority, snapshot_hash,"
                "  source_generation, capability, failure_signature, disposition,"
                "  policy_owner_confirmed, policy_scope, trace_ref, payload_json, event_digest"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (event_id) DO NOTHING",
                (
                    stamped.event_id, stamped.kind, stamped.domain, stamped.actor,
                    stamped.authority, stamped.snapshot_hash, stamped.source_generation,
                    stamped.capability, stamped.failure_signature, stamped.disposition,
                    stamped.policy_owner_confirmed, stamped.policy_scope,
                    stamped.trace_ref, json.dumps(asdict(stamped), default=str),
                    digest,
                ),
            )
            if cur.rowcount == 0:
                self._check_existing_db_digest(cur, stamped.event_id, digest)
                return {"recorded": False, "duplicate": True, "event_id": stamped.event_id}
            return {"recorded": True, "duplicate": False, "event_id": stamped.event_id}

        if stamped.event_id in self._events:
            if self._events[stamped.event_id].digest() != digest:
                raise ConflictError(
                    f"event_id {stamped.event_id!r} already recorded with different payload"
                )
            return {"recorded": False, "duplicate": True, "event_id": stamped.event_id}

        self._events[stamped.event_id] = stamped
        self._order.append(stamped.event_id)
        return {"recorded": True, "duplicate": False, "event_id": stamped.event_id}

    def all_events(self, cur: Any = None) -> List[LoopEvent]:
        """Return events from committed storage when *cur* is given, else in-memory buffer."""
        if cur is not None and self._quoted_table:
            cur.execute(
                f"SELECT payload_json FROM {self._quoted_table} ORDER BY recorded_at ASC, event_id ASC"
            )
            out: List[LoopEvent] = []
            for row in cur.fetchall():
                raw = row["payload_json"] if isinstance(row, dict) else row[0]
                out.append(LoopEvent(**json.loads(raw)))
            return out
        return [copy.deepcopy(self._events[eid]) for eid in self._order]

    def clusters(self, cur: Any = None) -> Dict[Tuple[str, str, str, str, str], List[LoopEvent]]:
        grouped: Dict[Tuple[str, str, str, str, str], List[LoopEvent]] = {}
        for ev in self.all_events(cur=cur):
            grouped.setdefault(ev.cluster_key(), []).append(ev)
        return grouped

    def action_rejections(
        self, *, capability: str = "", confirmed_only: bool = True, cur: Any = None
    ) -> List[LoopEvent]:
        out: List[LoopEvent] = []
        for ev in self.all_events(cur=cur):
            if ev.kind != "ActionOutcome" or ev.disposition != "policy_rejection":
                continue
            if capability and ev.capability != capability:
                continue
            if confirmed_only and ev.policy_owner_confirmed is not True:
                continue
            out.append(ev)
        return out
