"""Refresh kind of one incremental (``triggered``) Lakeflow sync of a ``…_served`` pivot.

Each Serve MERGEs the mapped triples into the pivot, so its Change Data Feed
holds only the inserted and deleted rows. The Serve then refreshes Lakebase
either incrementally (applies the change feed) or fully (recopies the table),
per its *refresh* choice:

* ``incremental`` / ``full`` — as asked.
* ``auto`` (default) — full when the MERGE changed at least
  :data:`MAX_INCREMENTAL_CHANGE_RATIO` of the rows, incremental otherwise.
  Measured on Lakebase Autoscaling (10M triples, 4-16 CU): an incremental
  refresh costs ~30 s plus ~16 s per million changed rows; a full refresh
  ~150 s whatever changed, so incremental wins until about half the rows
  change.

A pivot the MERGE filled from empty is always a full load.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from back.core.databricks.uc import quote_uc_fqn
from back.core.errors import ValidationError
from back.core.graphdb.engine_config import (
    SYNC_REFRESH_AUTO,
    SYNC_REFRESH_FULL,
    SYNC_REFRESH_INCREMENTAL,
    normalize_sync_refresh,
)
from back.core.logging import get_logger

logger = get_logger(__name__)

MAX_INCREMENTAL_CHANGE_RATIO = 0.5

# Table-maintenance commits that do not change the rows. The warehouse may add
# one (an automatic OPTIMIZE) right after the MERGE, so history is scanned past
# them; any other operation (a Snapshot-mode CTAS, a manual write) ends the scan.
_MAINTENANCE_OPS = frozenset(
    {
        "OPTIMIZE",
        "VACUUM START",
        "VACUUM END",
        "ANALYZE",
        "SET TBLPROPERTIES",
        "UNSET TBLPROPERTIES",
    }
)
_HISTORY_DEPTH = 20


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

    def as_dict(self) -> dict[str, Any]:
        return {
            "inserted": self.inserted,
            "deleted": self.deleted,
            "rows": self.rows,
            "ratio": round(self.ratio, 6),
        }


class SyncRefresh:
    """Decides whether a triggered sync of *served_fqn* recopies every row."""

    def __init__(self, client: Any, served_fqn: str, choice: Any = None) -> None:
        self._client = client
        self.served_fqn = served_fqn.replace("`", "")
        parts = self.served_fqn.split(".")
        if len(parts) != 3:
            raise ValidationError(f"Expected catalog.schema.table, got {served_fqn!r}")
        self._served_sql = quote_uc_fqn(*parts)
        self.choice = normalize_sync_refresh(choice)
        self.changes: _Changes | None = None

    @property
    def full_refresh(self) -> bool:
        """Whether this Serve's Lakeflow refresh recopies every row."""
        if self.choice == SYNC_REFRESH_FULL:
            return True
        if self.changes is not None and self.changes.rows_before == 0:
            return True
        if self.choice == SYNC_REFRESH_INCREMENTAL or self.changes is None:
            return False
        return self.changes.ratio >= MAX_INCREMENTAL_CHANGE_RATIO

    @property
    def label(self) -> str:
        """Short progress text: the refresh kind and, when known, what changed."""
        kind = "full refresh" if self.full_refresh else "incremental"
        if self.choice == SYNC_REFRESH_AUTO:
            kind = f"auto: {kind}"
        if self.changes is None:
            return kind
        c = self.changes
        return f"{kind}, +{c.inserted:,} / -{c.deleted:,} rows ({c.ratio:.2%})"

    def load_changes(self) -> None:
        """Read the counts of the MERGE that just refreshed the pivot.

        A failure only leaves :attr:`changes` unset (``auto`` then refreshes
        incrementally): the counts steer the refresh kind, nothing else.
        """
        try:
            self.changes = self._last_merge_changes()
        except Exception as exc:  # noqa: BLE001 - see docstring
            logger.warning(
                "Could not read the MERGE counts of %s: %s", self.served_fqn, exc
            )

    def as_stats(self) -> dict[str, Any]:
        """What the Serve result records about this refresh."""
        return {
            "choice": self.choice,
            "full_refresh": self.full_refresh,
            "changes": self.changes.as_dict() if self.changes else None,
        }

    def last_serve_summary(self) -> dict[str, Any]:
        """What the previous Serve left in the pivot, for the Refresh serve dialog.

        ``first_load`` is True when the pivot was never MERGEd (missing, or
        last written by a Snapshot-mode CTAS): the next Serve copies all rows.
        """
        try:
            last = self._last_merge_changes()
        except Exception as exc:  # noqa: BLE001 - an absent pivot reads as a first load
            logger.debug("No MERGE history for %s yet: %s", self.served_fqn, exc)
            last = None
        return {
            "first_load": last is None,
            "last": last.as_dict() if last else None,
            "max_incremental_ratio": MAX_INCREMENTAL_CHANGE_RATIO,
        }

    def _last_merge_changes(self) -> _Changes | None:
        """Inserted/deleted counts of the latest data write when it was a MERGE."""
        history = self._query(
            f"DESCRIBE HISTORY {self._served_sql} LIMIT {_HISTORY_DEPTH}"
        )
        merge = next(
            (
                h
                for h in history
                if str(h.get("operation") or "").upper() not in _MAINTENANCE_OPS
            ),
            None,
        )
        if merge is None or merge.get("operation") != "MERGE":
            return None
        metrics = self._as_mapping(merge.get("operationMetrics"))
        rows = self._query(f"SELECT COUNT(*) AS n FROM {self._served_sql}")
        return _Changes(
            inserted=int(metrics.get("numTargetRowsInserted") or 0),
            deleted=int(metrics.get("numTargetRowsDeleted") or 0),
            rows=int((rows[0] if rows else {}).get("n") or 0),
        )

    @staticmethod
    def _as_mapping(value: Any) -> dict[str, Any]:
        """``operationMetrics`` arrives as a dict, a JSON string or key/value pairs."""
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            return json.loads(value or "{}")
        return dict(value or [])

    def _query(self, sql: str) -> list:
        return list(self._client.execute_query(sql) or [])
