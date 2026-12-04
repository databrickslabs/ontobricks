"""Source relation of the Lakeflow synced table, per ``sync_table_mode``.

* ``snapshot`` — the synced table reads the R2RML view and every build copies
  all triples into Lakebase.
* ``triggered`` — each build MERGEs the view into a Delta table with Change
  Data Feed (``<view>_cdf``); the synced table reads that table. Each build
  then refreshes either incrementally (only the inserted and deleted rows) or
  fully, per the build's *refresh* choice:

  * ``incremental`` / ``full`` — as asked.
  * ``auto`` (default) — full when the MERGE changed at least
    :data:`MAX_INCREMENTAL_CHANGE_RATIO` of the rows, incremental otherwise.
    Measured on Lakebase Autoscaling (10M triples, 4-16 CU): an incremental
    refresh costs ~30 s plus ~16 s per million changed rows; a full refresh
    ~150 s whatever changed, so incremental wins until about half the rows
    change.

A synced table cannot change its source or schedule in place, so a
registration made for the other mode is deleted and created again.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

from back.core.databricks.uc import quote_uc_fqn
from back.core.errors import ValidationError
from back.core.graphdb.engine_config import (
    SYNC_REFRESH_AUTO as REFRESH_AUTO,
    SYNC_REFRESH_FULL as REFRESH_FULL,
    SYNC_REFRESH_INCREMENTAL as REFRESH_INCREMENTAL,
    normalize_sync_refresh,
)
from back.core.graphdb.lakebase._companion_ddl import LAKEFLOW_SYNC_PRIMARY_KEY
from back.core.graphdb.lakebase.Base import (
    SYNC_TABLE_TRIGGERED,
    normalize_sync_table_mode,
)
from back.core.logging import get_logger

logger = get_logger(__name__)

MAX_INCREMENTAL_CHANGE_RATIO = 0.5

_CDF_SUFFIX = "_cdf"
_COLUMNS = ("subject", "predicate", "object", "object_hash")
_FINGERPRINT_PROPERTY = "ontobricks.mapping_fingerprint"
_DELETE_WAIT_S = 120
_DELETE_POLL_S = 2


def _quoted(fqn: str) -> str:
    """Backtick-quote ``catalog.schema.table`` for SQL (catalog names may hold ``-``)."""
    parts = fqn.replace("`", "").split(".")
    if len(parts) != 3:
        raise ValidationError(f"Expected catalog.schema.table, got {fqn!r}")
    return quote_uc_fqn(*parts)


@dataclass(frozen=True)
class _Changes:
    """Rows one MERGE inserted and deleted, and the table size after it."""

    inserted: int
    deleted: int
    rows: int

    @property
    def rows_before(self) -> int:
        return self.rows - self.inserted + self.deleted

    @property
    def ratio(self) -> float:
        """Changed rows over the larger of the table before and after the MERGE."""
        return (self.inserted + self.deleted) / max(self.rows_before, self.rows, 1)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "inserted": self.inserted,
            "deleted": self.deleted,
            "rows": self.rows,
            "ratio": round(self.ratio, 6),
        }


class LakeflowSyncSource:
    """Prepares the Lakeflow source for one graph and registers its synced table."""

    def __init__(
        self,
        client: Any,
        view_fqn: str,
        sync_table_mode: str,
        *,
        refresh: str = REFRESH_AUTO,
        fingerprint: str = "",
    ) -> None:
        self._client = client
        self.view_fqn = view_fqn.replace("`", "")
        self.mode = normalize_sync_table_mode(sync_table_mode)
        self.refresh = self.normalize_refresh(refresh)
        self.fingerprint = fingerprint
        self.cdf_fqn = f"{self.view_fqn}{_CDF_SUFFIX}"
        self._view_sql = _quoted(self.view_fqn)
        self._cdf_sql = _quoted(self.cdf_fqn)
        self.changes: Optional[_Changes] = None

    @staticmethod
    def normalize_refresh(value: Any) -> str:
        return normalize_sync_refresh(value)

    @staticmethod
    def fingerprint_of(r2rml_content: str, base_uri: str) -> str:
        """Fingerprint of the inputs that decide which triples a build produces."""
        payload = json.dumps([r2rml_content or "", base_uri or ""])
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @property
    def incremental(self) -> bool:
        return self.mode == SYNC_TABLE_TRIGGERED

    @property
    def full_refresh(self) -> bool:
        """Whether this build's Lakeflow refresh recopies every row."""
        if not self.incremental or self.refresh == REFRESH_FULL:
            return True
        if self.changes is not None and self.changes.rows_before == 0:
            return True  # a new change-feed table: the first copy is a full load
        if self.refresh == REFRESH_INCREMENTAL or self.changes is None:
            return False
        return self.changes.ratio >= MAX_INCREMENTAL_CHANGE_RATIO

    @property
    def refresh_label(self) -> str:
        """Short progress text: the refresh kind and, when known, what changed."""
        kind = "full refresh" if self.full_refresh else "incremental"
        if self.refresh == REFRESH_AUTO and self.incremental:
            kind = f"auto: {kind}"
        if self.changes is None:
            return kind
        c = self.changes
        return f"{kind}, +{c.inserted:,} / -{c.deleted:,} rows ({c.ratio:.2%})"

    @property
    def source_fqn(self) -> str:
        return self.cdf_fqn if self.incremental else self.view_fqn

    def create_table_sql(self) -> str:
        columns = ", ".join(f"{c} STRING" for c in _COLUMNS)
        return (
            f"CREATE TABLE IF NOT EXISTS {self._cdf_sql} ({columns}) USING DELTA "
            "CLUSTER BY (predicate, subject) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )

    def merge_sql(self) -> str:
        """Insert new triples and delete vanished ones; unchanged rows are untouched.

        The key is the synced-table primary key. ``object`` is a function of
        ``object_hash``, so a matched row never needs an UPDATE.
        """
        selected = ", ".join(f"CAST({c} AS STRING) AS {c}" for c in _COLUMNS)
        on = " AND ".join(f"t.{c} <=> s.{c}" for c in LAKEFLOW_SYNC_PRIMARY_KEY)
        values = ", ".join(f"s.{c}" for c in _COLUMNS)
        return (
            f"MERGE INTO {self._cdf_sql} AS t "
            f"USING (SELECT DISTINCT {selected} FROM {self._view_sql}) AS s "
            f"ON {on} "
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(_COLUMNS)}) VALUES ({values}) "
            "WHEN NOT MATCHED BY SOURCE THEN DELETE"
        )

    def prepare(self) -> str:
        """Bring the source relation up to date and return its FQN."""
        if not self.incremental:
            self._drop_cdf_table()
            return self.view_fqn
        logger.info("Merging %s into change-feed table %s", self.view_fqn, self.cdf_fqn)
        self._run(self.create_table_sql())
        self._run(self.merge_sql())
        try:
            self.changes = self._last_merge_changes()
        except Exception as exc:  # noqa: BLE001 - counts only steer the refresh kind
            logger.warning("Could not read MERGE counts of %s: %s", self.cdf_fqn, exc)
        if self.fingerprint:
            self._run(
                f"ALTER TABLE {self._cdf_sql} SET TBLPROPERTIES "
                f"('{_FINGERPRINT_PROPERTY}' = '{self.fingerprint}')"
            )
        logger.info("Change-feed table %s: %s", self.cdf_fqn, self.refresh_label)
        return self.cdf_fqn

    def register(self, mgr: Any, synced_uc: str) -> Any:
        """Prepare the source, then ensure *synced_uc* syncs it with this mode.

        Returns the synced-table object from :meth:`SyncedTableManager.ensure`;
        its ``name`` may be a ghost-reservation fallback of *synced_uc*.
        """
        source = self.prepare()
        logger.info(
            "Registering synced table %s (source=%s schedule=%s)",
            synced_uc,
            source,
            self.mode,
        )
        synced = self._ensure(mgr, synced_uc, source)
        if not self._registered_for_other_mode(synced, source):
            return synced
        name = getattr(synced, "name", None) or synced_uc
        logger.warning(
            "Synced table %s was registered for another source or schedule; "
            "recreating it to sync %s (%s)",
            name,
            source,
            self.mode,
        )
        mgr.delete(name, purge_data=True)
        self._wait_until_deleted(mgr, name)
        return self._ensure(mgr, synced_uc, source)

    @staticmethod
    def _wait_until_deleted(mgr: Any, name: str) -> None:
        """Wait for a deleted registration to disappear before creating it again.

        ``ensure`` would otherwise find the registration that is still being
        deleted and reuse it. The delete also drops the Postgres table, so the
        new registration keeps the same name.
        """
        deadline = time.monotonic() + _DELETE_WAIT_S
        while mgr.get(name) is not None:
            if time.monotonic() >= deadline:
                logger.warning("Synced table %s still visible after delete", name)
                return
            time.sleep(_DELETE_POLL_S)

    def last_build_summary(self) -> Dict[str, Any]:
        """What the previous build left in ``<view>_cdf``, for the build dialog.

        ``first_load`` is True when there is no change-feed table yet.
        ``mapping_changed`` is None when the fingerprint of either side is
        unknown.
        """
        try:
            props = self._query(f"SHOW TBLPROPERTIES {self._cdf_sql}")
        except Exception as exc:  # noqa: BLE001 - absent table reads as first load
            logger.debug("No change-feed table %s yet: %s", self.cdf_fqn, exc)
            return {"first_load": True, "mapping_changed": None, "last": None}
        stored = {str(r.get("key")): r.get("value") for r in props}.get(
            _FINGERPRINT_PROPERTY
        )
        changed = None
        if stored and self.fingerprint:
            changed = stored != self.fingerprint
        last = self._last_merge_changes()
        return {
            "first_load": False,
            "mapping_changed": changed,
            "last": last.as_dict() if last else None,
        }

    def _last_merge_changes(self) -> Optional[_Changes]:
        """Inserted/deleted counts of the latest MERGE, from the Delta history."""
        history = self._query(f"DESCRIBE HISTORY {self._cdf_sql} LIMIT 20")
        merge = next((h for h in history if h.get("operation") == "MERGE"), None)
        if merge is None:
            return None
        metrics = self._as_mapping(merge.get("operationMetrics"))
        rows = self._query(f"SELECT COUNT(*) AS n FROM {self._cdf_sql}")
        return _Changes(
            inserted=int(metrics.get("numTargetRowsInserted") or 0),
            deleted=int(metrics.get("numTargetRowsDeleted") or 0),
            rows=int((rows[0] if rows else {}).get("n") or 0),
        )

    @staticmethod
    def _as_mapping(value: Any) -> Dict[str, Any]:
        """``operationMetrics`` arrives as a dict, a JSON string or key/value pairs."""
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            return json.loads(value or "{}")
        return dict(value or [])

    def _ensure(self, mgr: Any, synced_uc: str, source: str) -> Any:
        return mgr.ensure(
            synced_uc,
            source_table_full_name=source,
            primary_key_columns=list(LAKEFLOW_SYNC_PRIMARY_KEY),
            sync_mode=self.mode,
        )

    def _registered_for_other_mode(self, synced: Any, source: str) -> bool:
        """True when the registration names another source or schedule.

        Only string fields are compared: a field the API did not return counts
        as matching, so a sparse response never forces a recreate.
        """
        spec = getattr(synced, "spec", None)
        current_source = getattr(spec, "source_table_full_name", None)
        policy = getattr(spec, "scheduling_policy", None)
        policy = getattr(policy, "value", policy)
        if isinstance(current_source, str) and current_source:
            if current_source.lower() != source.lower():
                return True
        return (
            isinstance(policy, str)
            and bool(policy)
            and policy.upper() != self.mode.upper()
        )

    def _run(self, sql: str) -> Any:
        # Lazy: ``delta.materialize`` imports the graphdb package, which imports this one.
        from back.core.graphdb.delta.materialize import run_sql

        return run_sql(self._client, sql)

    def _query(self, sql: str) -> list:
        return list(self._client.execute_query(sql) or [])

    def _drop_cdf_table(self) -> None:
        """Drop a change-feed table left behind by a domain that used ``triggered``."""
        try:
            self._run(f"DROP TABLE IF EXISTS {self._cdf_sql}")
        except Exception as exc:  # noqa: BLE001 - the table usually does not exist
            logger.debug("DROP TABLE %s failed (may not exist): %s", self.cdf_fqn, exc)
