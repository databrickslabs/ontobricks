"""Unit tests for :class:`LakeflowSyncSource` (snapshot vs incremental sync)."""

from __future__ import annotations

from types import SimpleNamespace
import importlib
import json
from typing import Any, Dict, List
from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.lakebase import LakeflowSyncSource, SyncedTableManager

VIEW = "cat.graph.triplestore_dom_v1"
CDF = f"{VIEW}_cdf"
CDF_SQL = "`cat`.`graph`.`triplestore_dom_v1_cdf`"
SYNCED = "cat.graph.dom_v1_sync"


class _Client:
    """Records every SQL statement; answers queries from ``{prefix: rows}``."""

    def __init__(self, fail_on: str = "", answers: Dict[str, Any] = None) -> None:
        self.sql: List[str] = []
        self._fail_on = fail_on
        self._answers = answers or {}

    def execute_statement(self, sql: str) -> Any:
        self.sql.append(sql)
        if self._fail_on and sql.startswith(self._fail_on):
            raise RuntimeError(f"{self._fail_on} failed")
        return []

    def execute_query(self, sql: str) -> Any:
        self.sql.append(sql)
        for prefix, rows in self._answers.items():
            if sql.startswith(prefix):
                if isinstance(rows, Exception):
                    raise rows
                return rows
        raise RuntimeError(f"unexpected query {sql}")


def _merged(inserted: int, deleted: int, rows: int, metrics_as: Any = dict) -> Dict:
    """Warehouse answers after a MERGE that inserted/deleted rows."""
    metrics = {
        "numTargetRowsInserted": str(inserted),
        "numTargetRowsDeleted": str(deleted),
    }
    if metrics_as is str:
        metrics = json.dumps(metrics)
    elif metrics_as is list:
        metrics = list(metrics.items())
    return {
        "DESCRIBE HISTORY": [
            {"operation": "OPTIMIZE", "operationMetrics": {}},
            {"operation": "MERGE", "operationMetrics": metrics},
        ],
        "SELECT COUNT(*)": [{"n": rows}],
    }


def _registration(source: str = "", policy: Any = None, name: str = SYNCED) -> Any:
    spec = {}
    if source:
        spec["source_table_full_name"] = source
    if policy is not None:
        spec["scheduling_policy"] = policy
    return SimpleNamespace(name=name, spec=SimpleNamespace(**spec))


def _manager(*registrations: Any) -> MagicMock:
    mgr = MagicMock()
    mgr.ensure.side_effect = list(registrations)
    mgr.get.return_value = None
    return mgr


@pytest.mark.unit
class TestSnapshot:
    def test_source_is_the_view_and_refresh_is_full(self):
        src = LakeflowSyncSource(_Client(), VIEW, "snapshot")
        assert (src.source_fqn, src.full_refresh) == (VIEW, True)

    def test_prepare_drops_a_leftover_change_feed_table(self):
        client = _Client()
        assert LakeflowSyncSource(client, VIEW, "snapshot").prepare() == VIEW
        assert client.sql == [f"DROP TABLE IF EXISTS {CDF_SQL}"]

    def test_failed_drop_does_not_stop_the_build(self):
        client = _Client(fail_on="DROP")
        assert LakeflowSyncSource(client, VIEW, None).prepare() == VIEW


@pytest.mark.unit
class TestIncremental:
    def test_source_is_the_change_feed_table_and_refresh_is_incremental(self):
        src = LakeflowSyncSource(_Client(), VIEW, "triggered")
        assert (src.source_fqn, src.full_refresh) == (CDF, False)

    def test_prepare_creates_the_table_then_merges_the_view(self):
        client = _Client()
        assert LakeflowSyncSource(client, VIEW, "triggered").prepare() == CDF
        create, merge = client.sql[:2]
        assert create.startswith(f"CREATE TABLE IF NOT EXISTS {CDF_SQL} ")
        assert "'delta.enableChangeDataFeed' = 'true'" in create
        assert merge.startswith(f"MERGE INTO {CDF_SQL} AS t USING (SELECT DISTINCT ")
        assert "FROM `cat`.`graph`.`triplestore_dom_v1`) AS s" in merge

    def test_merge_keys_on_the_synced_table_primary_key(self):
        merge = LakeflowSyncSource(_Client(), VIEW, "triggered").merge_sql()
        assert (
            "ON t.subject <=> s.subject AND t.predicate <=> s.predicate "
            "AND t.object_hash <=> s.object_hash "
        ) in merge

    def test_merge_inserts_new_triples_and_deletes_vanished_ones(self):
        merge = LakeflowSyncSource(_Client(), VIEW, "triggered").merge_sql()
        assert (
            "WHEN NOT MATCHED THEN INSERT (subject, predicate, object, object_hash)"
            in merge
        )
        assert merge.endswith("WHEN NOT MATCHED BY SOURCE THEN DELETE")
        assert "WHEN MATCHED" not in merge

    def test_merge_failure_is_raised(self):
        src = LakeflowSyncSource(_Client(fail_on="MERGE"), VIEW, "triggered")
        with pytest.raises(RuntimeError, match="MERGE failed"):
            src.prepare()

    def test_continuous_runs_as_incremental(self):
        assert LakeflowSyncSource(_Client(), VIEW, "continuous").incremental

    def test_hyphenated_catalog_is_quoted(self):
        src = LakeflowSyncSource(_Client(), "my-cat.graph.t", "triggered")
        assert src.create_table_sql().startswith(
            "CREATE TABLE IF NOT EXISTS `my-cat`.`graph`.`t_cdf` "
        )
        assert src.source_fqn == "my-cat.graph.t_cdf"

    @pytest.mark.parametrize("name", ["graph.t", "cat.graph.x; DROP TABLE y"])
    def test_invalid_view_name_is_rejected(self, name):
        with pytest.raises(ValidationError):
            LakeflowSyncSource(_Client(), name, "triggered")


@pytest.mark.unit
class TestRegister:
    def test_registers_the_change_feed_table_with_the_triggered_schedule(self):
        mgr = _manager(_registration(CDF, "TRIGGERED"))
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        kwargs = mgr.ensure.call_args.kwargs
        assert (kwargs["source_table_full_name"], kwargs["sync_mode"]) == (
            CDF,
            "triggered",
        )
        assert kwargs["primary_key_columns"] == ["subject", "predicate", "object_hash"]
        mgr.delete.assert_not_called()

    def test_switching_to_incremental_recreates_a_view_registration(self):
        fresh = _registration(CDF, "TRIGGERED")
        mgr = _manager(_registration(VIEW, "SNAPSHOT"), fresh)
        result = LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        mgr.delete.assert_called_once_with(SYNCED, purge_data=True)
        assert result is fresh
        assert mgr.ensure.call_count == 2

    def test_switching_back_to_snapshot_recreates_the_registration(self):
        mgr = _manager(_registration(CDF, "TRIGGERED"), _registration(VIEW, "SNAPSHOT"))
        LakeflowSyncSource(_Client(), VIEW, "snapshot").register(mgr, SYNCED)
        mgr.delete.assert_called_once_with(SYNCED, purge_data=True)

    def test_schedule_mismatch_alone_recreates_the_registration(self):
        policy = SimpleNamespace(value="SNAPSHOT")
        mgr = _manager(_registration(CDF, policy), _registration(CDF, "TRIGGERED"))
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        mgr.delete.assert_called_once()

    def test_sparse_registration_is_reused(self):
        mgr = _manager(SimpleNamespace(name=SYNCED))
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        mgr.delete.assert_not_called()

    def test_fallback_registration_name_is_the_one_deleted(self):
        stale = _registration(VIEW, "SNAPSHOT", name=f"{SYNCED}_b")
        mgr = _manager(stale, _registration(CDF, "TRIGGERED", name=f"{SYNCED}_b"))
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        mgr.delete.assert_called_once_with(f"{SYNCED}_b", purge_data=True)

    def test_source_is_prepared_before_registration(self):
        client = _Client()
        mgr = MagicMock()

        def _ensure(*_a: Any, **_k: Any) -> Any:
            assert any(s.startswith("MERGE") for s in client.sql)
            return _registration(CDF, "TRIGGERED")

        mgr.ensure.side_effect = _ensure
        LakeflowSyncSource(client, VIEW, "triggered").register(mgr, SYNCED)


@pytest.mark.unit
class TestTriggerAndWait:
    def test_full_refresh_flag_reaches_the_pipeline_update(self, monkeypatch):
        mgr = SyncedTableManager()
        seen = {}

        def _trigger(name: str, full_refresh: bool = True) -> str:
            seen["full_refresh"] = full_refresh
            return "u-1"

        monkeypatch.setattr(mgr, "trigger_refresh", _trigger)
        monkeypatch.setattr(mgr, "wait_for_completion", lambda *a, **k: "ONLINE")
        assert mgr.trigger_and_wait(SYNCED, full_refresh=False) == "ONLINE"
        assert seen["full_refresh"] is False


def _incremental(
    refresh: str, inserted: int, deleted: int, rows: int
) -> LakeflowSyncSource:
    src = LakeflowSyncSource(
        _Client(answers=_merged(inserted, deleted, rows)),
        VIEW,
        "triggered",
        refresh=refresh,
    )
    src.prepare()
    return src


@pytest.mark.unit
class TestRefreshChoice:
    def test_auto_stays_incremental_below_half_of_the_rows(self):
        src = _incremental("auto", inserted=100, deleted=100, rows=1000)
        assert src.changes.ratio == pytest.approx(0.2)
        assert src.full_refresh is False

    def test_auto_goes_full_when_half_of_the_rows_changed(self):
        assert _incremental("auto", inserted=300, deleted=300, rows=1000).full_refresh

    def test_explicit_incremental_is_kept_for_a_large_change(self):
        assert not _incremental("incremental", 900, 900, 1000).full_refresh

    def test_explicit_full_is_kept_for_a_small_change(self):
        assert _incremental("full", inserted=1, deleted=0, rows=1000).full_refresh

    def test_a_new_change_feed_table_always_loads_fully(self):
        assert _incremental(
            "incremental", inserted=1000, deleted=0, rows=1000
        ).full_refresh

    def test_snapshot_schedule_ignores_the_choice(self):
        src = LakeflowSyncSource(_Client(), VIEW, "snapshot", refresh="incremental")
        assert src.full_refresh

    def test_unknown_counts_keep_auto_incremental(self):
        client = _Client(answers={"DESCRIBE HISTORY": RuntimeError("no history")})
        src = LakeflowSyncSource(client, VIEW, "triggered")
        assert src.prepare() == CDF
        assert (src.changes, src.full_refresh) == (None, False)

    @pytest.mark.parametrize("metrics_as", [dict, str, list])
    def test_merge_metrics_are_read_in_every_shape(self, metrics_as):
        client = _Client(answers=_merged(12, 3, 2000, metrics_as=metrics_as))
        src = LakeflowSyncSource(client, VIEW, "triggered")
        src.prepare()
        assert (src.changes.inserted, src.changes.deleted, src.changes.rows) == (
            12,
            3,
            2000,
        )

    def test_label_shows_the_kind_and_the_counts(self):
        src = _incremental("auto", inserted=12345, deleted=3210, rows=1_000_000)
        assert src.refresh_label == "auto: incremental, +12,345 / -3,210 rows (1.56%)"

    def test_invalid_choice_is_rejected(self):
        with pytest.raises(ValidationError, match="sync_refresh"):
            LakeflowSyncSource(_Client(), VIEW, "triggered", refresh="sometimes")

    def test_missing_choice_means_auto(self):
        assert LakeflowSyncSource.normalize_refresh(None) == "auto"


@pytest.mark.unit
class TestFingerprint:
    def test_same_inputs_give_the_same_fingerprint(self):
        a = LakeflowSyncSource.fingerprint_of("<r2rml>", "http://b/")
        assert a == LakeflowSyncSource.fingerprint_of("<r2rml>", "http://b/")
        assert a != LakeflowSyncSource.fingerprint_of("<r2rml>", "http://c/")

    def test_prepare_stores_the_fingerprint_on_the_change_feed_table(self):
        client = _Client(answers=_merged(1, 1, 10))
        LakeflowSyncSource(client, VIEW, "triggered", fingerprint="abc").prepare()
        assert client.sql[-1] == (
            f"ALTER TABLE {CDF_SQL} SET TBLPROPERTIES "
            "('ontobricks.mapping_fingerprint' = 'abc')"
        )

    def test_no_fingerprint_writes_no_property(self):
        client = _Client(answers=_merged(1, 1, 10))
        LakeflowSyncSource(client, VIEW, "triggered").prepare()
        assert not any(s.startswith("ALTER TABLE") for s in client.sql)


def _summary(stored: str = "", current: str = "", **answers: Any) -> Dict:
    props = [{"key": "delta.enableChangeDataFeed", "value": "true"}]
    if stored:
        props.append({"key": "ontobricks.mapping_fingerprint", "value": stored})
    client = _Client(
        answers={"SHOW TBLPROPERTIES": props, **_merged(5, 5, 100), **answers}
    )
    return LakeflowSyncSource(
        client, VIEW, "triggered", fingerprint=current
    ).last_build_summary()


@pytest.mark.unit
class TestLastBuildSummary:
    def test_missing_table_is_a_first_load(self):
        summary = _summary(
            **{"SHOW TBLPROPERTIES": RuntimeError("TABLE_OR_VIEW_NOT_FOUND")}
        )
        assert summary == {"first_load": True, "mapping_changed": None, "last": None}

    def test_unchanged_mapping_and_last_counts(self):
        summary = _summary(stored="abc", current="abc")
        assert summary["mapping_changed"] is False
        assert summary["last"] == {
            "inserted": 5,
            "deleted": 5,
            "rows": 100,
            "ratio": 0.1,
        }

    def test_changed_mapping(self):
        assert _summary(stored="abc", current="xyz")["mapping_changed"] is True

    @pytest.mark.parametrize("stored, current", [("", "xyz"), ("abc", "")])
    def test_unknown_fingerprint_is_none(self, stored, current):
        assert _summary(stored=stored, current=current)["mapping_changed"] is None


def _fake_time(monkeypatch, *, monotonic=None) -> List[float]:
    """Swap the module's ``time`` for a fake; returns the recorded sleeps."""
    module = importlib.import_module("back.core.graphdb.lakebase.LakeflowSyncSource")
    sleeps: List[float] = []
    clock = monotonic or (lambda: 0.0)
    monkeypatch.setattr(
        module, "time", SimpleNamespace(sleep=sleeps.append, monotonic=clock)
    )
    return sleeps


@pytest.mark.unit
class TestRecreateWaitsForTheDelete:
    def test_recreate_waits_until_the_old_registration_is_gone(self, monkeypatch):
        sleeps = _fake_time(monkeypatch)
        old = _registration(VIEW, "SNAPSHOT")
        mgr = _manager(old, _registration(CDF, "TRIGGERED"))
        mgr.get.side_effect = [old, old, None]
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        assert len(sleeps) == 2
        assert mgr.ensure.call_count == 2

    def test_a_delete_that_never_finishes_stops_waiting(self, monkeypatch):
        clock = iter(range(0, 10_000, 30))
        _fake_time(monkeypatch, monotonic=lambda: next(clock))
        old = _registration(VIEW, "SNAPSHOT")
        mgr = _manager(old, _registration(CDF, "TRIGGERED"))
        mgr.get.return_value = old
        LakeflowSyncSource(_Client(), VIEW, "triggered").register(mgr, SYNCED)
        assert mgr.ensure.call_count == 2
