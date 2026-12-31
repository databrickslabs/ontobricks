"""Read-only serving operations of the Lakebase flat store.

Mixed into :class:`FlatStore`. A published version is *served* from one
Postgres table holding the Delta ``…_served`` pivot (``origin`` =
``asserted`` | ``derived``), fronted by the two reader views the stores already
query (effective graph and asserted graph). There is no overrides table and no
union view: edits happen on the Lakehouse, the Serve pipeline re-projects.

Two projection modes, matching ``sync_mode``:

* ``managed_synced`` — Lakeflow populates ``…_sync`` from the Delta pivot;
  :meth:`ensure_served_views` waits for the table and creates the views.
* ``app_managed`` — :meth:`serve_app_managed` streams rows into a staging
  table, indexes it, and swaps it in with a rename inside one transaction, so
  a refresh of an already-served version never leaves readers without a graph.
"""

from __future__ import annotations

import os
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

from back.core.graphdb.lakebase import _companion_ddl
from back.core.helpers import validate_table_name
from back.core.logging import get_logger

logger = get_logger(__name__)

_SERVE_COPY_BATCH = 5000


class ServeOps:
    """Table / view lifecycle for serving a Delta ``…_served`` pivot."""

    def _serve_synced_ref(self, synced_bare: str) -> str:
        """Synced table reference, schema-qualified when outside the graph schema."""
        pg_schema = (self._sync_uc_schema or self._schema).strip()
        if pg_schema != self._schema:
            return f'"{pg_schema}".{synced_bare}'
        return synced_bare

    @staticmethod
    def _serve_table_visible(cur: Any, schema: str, table: str) -> bool:
        cur.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = %s AND table_name = %s LIMIT 1",
            (schema, table),
        )
        return cur.fetchone() is not None

    def ensure_served_views(
        self,
        name: str,
        *,
        synced_phy_override: str = "",
        wait_s: int = 0,
        poll_interval_s: float = 5.0,
    ) -> None:
        """Create the reader views once the Lakeflow ``…_sync`` table is visible.

        Lakeflow can report ONLINE a little before the Postgres table is
        visible, so this polls up to *wait_s* seconds (default
        ``ONTOBRICKS_SYNC_VIEW_WAIT_S``, 300) before failing with a clear error.
        *synced_phy_override* carries the real table name when
        ``SyncedTableManager.ensure`` fell back to a suffixed ghost-state name.
        """
        validate_table_name(name)
        if wait_s == 0:
            wait_s = int(os.environ.get("ONTOBRICKS_SYNC_VIEW_WAIT_S", "") or 300)
        if poll_interval_s == 5.0:
            poll_interval_s = float(
                os.environ.get("ONTOBRICKS_SYNC_VIEW_POLL_S", "") or 5.0
            )
        synced_bare = synced_phy_override or _companion_ddl.synced_phy(name)
        pg_schema = (self._sync_uc_schema or self._schema).strip()
        deadline = time.time() + max(1, int(wait_s))
        while True:
            with self._cursor() as cur:
                if self._serve_table_visible(cur, pg_schema, synced_bare):
                    break
            remaining = deadline - time.time()
            if remaining <= 0:
                raise RuntimeError(
                    f"Served table {synced_bare!r} not found in Postgres schema "
                    f"{pg_schema!r} after {wait_s}s. The Lakeflow pipeline reported "
                    "ONLINE but Lakebase has not materialised the table yet; raise "
                    "ONTOBRICKS_SYNC_VIEW_WAIT_S if this workspace needs longer."
                )
            time.sleep(min(poll_interval_s, remaining))

        synced = self._serve_synced_ref(synced_bare)
        with self._cursor() as cur:
            try:
                _companion_ddl.ensure_graph_indexes(cur, synced)
            except Exception as exc:  # noqa: BLE001 — best-effort, reads still work
                logger.warning("Could not ensure indexes on %s: %s", synced, exc)
            _companion_ddl.ensure_served_views(
                cur,
                self._readable_table_id(name),
                synced,
                _companion_ddl.asserted_phy(name),
            )

    def serve_app_managed(
        self,
        name: str,
        rows: Iterable[Dict[str, Any]],
        *,
        batch_size: int = _SERVE_COPY_BATCH,
        on_progress: Optional[Callable[[int, int], None]] = None,
    ) -> int:
        """Load *rows* into a staging table and atomically swap it in.

        Each row carries ``subject``, ``predicate``, ``object`` and ``origin``.
        Returns the number of rows loaded. On any failure the staging table is
        dropped and the currently served table (if any) is left untouched.
        """
        validate_table_name(name)
        synced = _companion_ddl.synced_phy(name)
        stage = _companion_ddl.stage_phy(synced)
        total = 0
        try:
            with self._cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {stage}")
                _companion_ddl.ensure_pgcrypto(cur)
                cur.execute(
                    f"CREATE TABLE {stage} ({_companion_ddl._SERVED_TABLE_COLUMNS})"
                )
            batch: List[Dict[str, Any]] = []
            for row in rows:
                batch.append(row)
                if len(batch) >= batch_size:
                    total += self._copy_served_batch(stage, batch)
                    batch = []
                    if on_progress:
                        on_progress(total, total)
            if batch:
                total += self._copy_served_batch(stage, batch)
                if on_progress:
                    on_progress(total, total)
            with self._cursor() as cur:
                _companion_ddl.ensure_graph_indexes(cur, stage)
            self._swap_in_staged(name, synced, stage)
        except Exception:
            with self._cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {stage}")
            raise
        logger.info(
            "Served %d triples into %s.%s (app_managed swap)",
            total,
            self._schema,
            synced,
        )
        return total

    def _copy_served_batch(self, stage: str, batch: List[Dict[str, Any]]) -> int:
        """COPY *batch* straight into the staging table (its own transaction)."""
        try:
            with self._txn_cursor() as (_, cur):
                with cur.copy(
                    f"COPY {stage} (subject, predicate, object, origin) FROM STDIN"
                ) as cp:
                    for t in batch:
                        cp.write_row(
                            (
                                t.get("subject", "") or "",
                                t.get("predicate", "") or "",
                                t.get("object", "") or "",
                                t.get("origin", "") or "asserted",
                            )
                        )
        except Exception as exc:
            from back.core.graphdb.lakebase.FlatStore import (
                _reraise_lakebase_index_limit,
            )

            _reraise_lakebase_index_limit(exc, batch)
        return len(batch)

    def _swap_in_staged(self, name: str, synced: str, stage: str) -> None:
        """Replace the served table with *stage* and re-point the views, atomically."""
        view = self._readable_table_id(name)
        asserted_view = _companion_ddl.asserted_phy(name)
        with self._txn_cursor() as (_, cur):
            _companion_ddl.drop_view(cur, asserted_view)
            _companion_ddl.drop_view(cur, view)
            cur.execute(f"DROP TABLE IF EXISTS {synced} CASCADE")
            cur.execute(f"ALTER TABLE {stage} RENAME TO {synced}")
            _companion_ddl.rename_graph_indexes(cur, stage, synced)
            _companion_ddl.ensure_served_views(cur, view, synced, asserted_view)

    def clear_served_overrides(self, name: str) -> None:
        """Drop any previous ``__overrides`` table before applying serve rules.

        A Serve (or Refresh serve) always starts from the freshly synced mapped
        triples; dropping stale override rows prevents old rule inferences from
        reappearing when the union view is recreated.
        """
        validate_table_name(name)
        companion = _companion_ddl.companion_phy(name)
        with self._cursor() as cur:
            _companion_ddl.drop_companion(cur, companion)
        ready = getattr(self, "_override_ready", None)
        if isinstance(ready, set):
            ready.discard(name)
