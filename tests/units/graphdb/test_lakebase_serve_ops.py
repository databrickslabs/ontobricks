"""Lakebase read-only serving: DDL helpers and the ``ServeOps`` store mixin.

The SQL cannot run against Postgres here, so the DDL is checked for the
properties readers depend on and the store for the statements it issues.
"""

from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest

pytest.importorskip("psycopg")

from back.core.graphdb.lakebase import _companion_ddl
from back.core.graphdb.lakebase.FlatStore import FlatStore

pytestmark = pytest.mark.unit


@pytest.fixture
def store():
    auth = MagicMock()
    auth.database = "appdb"
    return FlatStore(auth, schema="ontobricks_graph")


def _cursor_cm(cur):
    @contextmanager
    def cm():
        yield cur

    return cm


def _txn_cm(cur):
    @contextmanager
    def cm():
        yield MagicMock(), cur

    return cm


def _cur(visible=True):
    cur = MagicMock()
    cur.fetchone.return_value = {"x": 1} if visible else None
    copy_ctx = MagicMock()
    copy_ctx.__enter__.return_value = MagicMock()
    copy_ctx.__exit__.return_value = False
    cur.copy.return_value = copy_ctx
    return cur


def _sql(cur):
    return [str(c.args[0]) for c in cur.execute.call_args_list]


class TestDdlHelpers:
    def test_stage_name_is_bounded_and_distinct(self):
        stage = _companion_ddl.stage_phy("g_v1_sync")
        assert stage == "g_v1_sync__stage"
        assert len(_companion_ddl.stage_phy("g" * 100 + "_sync")) <= 63
        assert _companion_ddl.stage_phy("g" * 100) != "g" * 100

    def test_effective_view_has_the_uniform_five_columns(self):
        sql = _companion_ddl.served_view_sql("g_v1", "g_v1_sync", asserted=False)
        assert sql.startswith("CREATE OR REPLACE VIEW g_v1 AS")
        assert "NULL::TEXT AS datatype" in sql and "NULL::TEXT AS lang" in sql
        assert "FROM g_v1_sync s" in sql
        assert "WHERE" not in sql
        assert "overrides" not in sql

    def test_asserted_view_filters_on_origin(self):
        sql = _companion_ddl.served_view_sql("g_v1_asserted", "g_v1_sync", asserted=True)
        assert "WHERE s.origin = 'asserted'" in sql

    def test_ensure_served_views_creates_both(self):
        cur = MagicMock()
        _companion_ddl.ensure_served_views(cur, "g_v1", "g_v1_sync", "g_v1_asserted")
        sql = _sql(cur)
        assert any("CREATE OR REPLACE VIEW g_v1 AS" in q for q in sql)
        assert any("CREATE OR REPLACE VIEW g_v1_asserted AS" in q for q in sql)

    def test_served_table_keys_on_the_object_hash_and_carries_origin(self):
        cols = _companion_ddl._SERVED_TABLE_COLUMNS
        assert "PRIMARY KEY (subject, predicate, object_hash)" in cols
        assert "origin TEXT NOT NULL" in cols

    def test_rename_graph_indexes_takes_over_the_released_names(self):
        cur = MagicMock()
        _companion_ddl.rename_graph_indexes(cur, "g_v1_sync__stage", "g_v1_sync")
        sql = _sql(cur)
        assert len(sql) == 3
        assert all("ALTER INDEX IF EXISTS" in q and "RENAME TO" in q for q in sql)
        assert all("g_g_v1_sync_" in q.split("RENAME TO")[1] for q in sql)


class TestManagedViews:
    def test_creates_views_once_the_synced_table_is_visible(self, store):
        cur = _cur(visible=True)
        store._cursor = _cursor_cm(cur)

        store.ensure_served_views("G_V1", wait_s=5)

        sql = _sql(cur)
        assert any("CREATE INDEX IF NOT EXISTS" in q for q in sql)
        assert any("CREATE OR REPLACE VIEW g_v1 AS" in q for q in sql)
        assert any("CREATE OR REPLACE VIEW g_v1_asserted AS" in q for q in sql)
        assert not any("overrides" in q for q in sql)

    def test_uses_the_ghost_fallback_table_name(self, store):
        cur = _cur(visible=True)
        store._cursor = _cursor_cm(cur)

        store.ensure_served_views("G_V1", synced_phy_override="g_v1_sync_b", wait_s=5)

        assert any("FROM g_v1_sync_b s" in q for q in _sql(cur))

    def test_fails_clearly_when_the_table_never_appears(self, store):
        cur = _cur(visible=False)
        store._cursor = _cursor_cm(cur)

        with pytest.raises(RuntimeError, match="not found in Postgres schema"):
            store.ensure_served_views("G_V1", wait_s=1, poll_interval_s=0.01)

    def test_qualifies_a_synced_table_outside_the_graph_schema(self):
        auth = MagicMock()
        auth.database = "appdb"
        s = FlatStore(auth, schema="graph", sync_uc_schema="registry")
        cur = _cur(visible=True)
        s._cursor = _cursor_cm(cur)

        s.ensure_served_views("G_V1", wait_s=5)

        assert any('FROM "registry".g_v1_sync s' in q for q in _sql(cur))


class TestAppManagedSwap:
    def _rows(self, n):
        return [
            {
                "subject": f"http://ex/s{i}",
                "predicate": "http://ex/p",
                "object": "o",
                "origin": "derived" if i % 2 else "asserted",
            }
            for i in range(n)
        ]

    def test_stages_loads_indexes_then_swaps_atomically(self, store):
        cur, txn = _cur(), _cur()
        store._cursor = _cursor_cm(cur)
        store._txn_cursor = _txn_cm(txn)
        progress = []

        n = store.serve_app_managed(
            "G_V1", self._rows(5), batch_size=2, on_progress=lambda a, b: progress.append(a)
        )

        assert n == 5 and progress == [2, 4, 5]
        pre = _sql(cur)
        assert "DROP TABLE IF EXISTS g_v1_sync__stage" in pre[0]
        assert any("CREATE TABLE g_v1_sync__stage" in q for q in pre)
        assert any("CREATE INDEX IF NOT EXISTS" in q for q in pre)
        copies = [c.args[0] for c in txn.copy.call_args_list]
        assert len(copies) == 3
        assert all("(subject, predicate, object, origin)" in c for c in copies)
        swap = _sql(txn)
        i_drop = next(i for i, q in enumerate(swap) if "DROP TABLE IF EXISTS g_v1_sync CASCADE" in q)
        i_rename = next(i for i, q in enumerate(swap) if "RENAME TO g_v1_sync" in q and "ALTER TABLE" in q)
        i_view = next(i for i, q in enumerate(swap) if "CREATE OR REPLACE VIEW g_v1 AS" in q)
        assert i_drop < i_rename < i_view

    def test_writes_origin_per_row(self, store):
        cur, txn = _cur(), _cur()
        store._cursor = _cursor_cm(cur)
        store._txn_cursor = _txn_cm(txn)

        store.serve_app_managed("G_V1", self._rows(2), batch_size=10)

        writer = txn.copy.return_value.__enter__.return_value
        origins = [c.args[0][3] for c in writer.write_row.call_args_list]
        assert origins == ["asserted", "derived"]

    def test_failure_drops_the_staging_table_and_keeps_the_live_one(self, store):
        cur, txn = _cur(), _cur()
        store._cursor = _cursor_cm(cur)
        txn.copy.side_effect = RuntimeError("boom")
        store._txn_cursor = _txn_cm(txn)

        with pytest.raises(RuntimeError, match="boom"):
            store.serve_app_managed("G_V1", self._rows(2))

        assert "DROP TABLE IF EXISTS g_v1_sync__stage" in _sql(cur)[-1]
        # The live table is only ever dropped inside the swap, which never ran.
        assert not any("DROP TABLE IF EXISTS g_v1_sync CASCADE" in q for q in _sql(txn))
