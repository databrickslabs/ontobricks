"""Incremental (``triggered``) Lakebase Serve: MERGEd pivot, refresh choice, re-registration."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.lakebase._sync_registration import registration_is_stale
from back.core.graphdb.lakebase.SyncRefresh import SyncRefresh
from back.core.graphdb.serve import ServeContext, ServePipeline
from back.core.graphdb.serve.LakebaseServeTarget import LakebaseServeTarget
from back.core.graphdb.serve.Neo4jServeTarget import Neo4jServeTarget

pytestmark = pytest.mark.unit

SERVED = "cat.sch.dom_v1_served"
PK = ["subject", "predicate", "object_hash"]


class _Client:
    """Answers ``DESCRIBE HISTORY`` with *history* and ``COUNT(*)`` with *rows*."""

    def __init__(self, history=None, rows=0, fail=False):
        self.history = history if history is not None else []
        self.rows = rows
        self.fail = fail
        self.queries = []

    def execute_query(self, sql):
        self.queries.append(sql)
        if self.fail:
            raise RuntimeError("warehouse waking up")
        if sql.startswith("DESCRIBE HISTORY"):
            return self.history
        return [{"n": self.rows}]


def _merge(inserted, deleted, as_json=False):
    metrics = {
        "numTargetRowsInserted": str(inserted),
        "numTargetRowsDeleted": str(deleted),
    }
    return [
        {
            "operation": "MERGE",
            "operationMetrics": json.dumps(metrics) if as_json else metrics,
        }
    ]


def _refresh(choice, inserted, deleted, rows):
    r = SyncRefresh(_Client(_merge(inserted, deleted), rows), SERVED, choice)
    r.load_changes()
    return r


class TestSyncRefreshDecision:
    def test_auto_is_incremental_below_half_of_the_rows(self):
        assert _refresh("auto", 10, 5, 1000).full_refresh is False

    def test_auto_is_full_when_half_of_the_rows_changed(self):
        assert _refresh("auto", 400, 400, 1000).full_refresh is True

    def test_full_choice_always_recopies(self):
        assert _refresh("full", 1, 0, 1000).full_refresh is True

    def test_incremental_choice_ignores_the_change_ratio(self):
        assert _refresh("incremental", 900, 900, 1000).full_refresh is False

    def test_a_pivot_filled_from_empty_is_a_full_load(self):
        assert _refresh("incremental", 1000, 0, 1000).full_refresh is True

    def test_unreadable_counts_fall_back_to_incremental_for_auto(self):
        r = SyncRefresh(_Client(fail=True), SERVED, "auto")
        r.load_changes()
        assert (r.changes, r.full_refresh) == (None, False)

    def test_metrics_given_as_json_text_are_read(self):
        r = SyncRefresh(_Client(_merge(3, 2, as_json=True), 100), SERVED)
        r.load_changes()
        assert (r.changes.inserted, r.changes.deleted) == (3, 2)

    def test_label_names_the_choice_and_the_counts(self):
        assert (
            _refresh("auto", 10, 5, 1000).label
            == "auto: incremental, +10 / -5 rows (1.50%)"
        )

    def test_unknown_choice_is_rejected(self):
        with pytest.raises(ValidationError):
            SyncRefresh(_Client(), SERVED, "sometimes")

    def test_non_three_part_name_is_rejected(self):
        with pytest.raises(ValidationError):
            SyncRefresh(_Client(), "sch.tab")


class TestLastServeSummary:
    def test_previous_merge_counts_are_reported(self):
        summary = SyncRefresh(_Client(_merge(10, 5), 1000), SERVED).last_serve_summary()
        assert summary["first_load"] is False
        assert summary["last"]["inserted"] == 10

    def test_a_pivot_last_written_by_a_ctas_is_a_first_load(self):
        history = [{"operation": "CREATE OR REPLACE TABLE AS SELECT"}]
        summary = SyncRefresh(_Client(history, 10), SERVED).last_serve_summary()
        assert (summary["first_load"], summary["last"]) == (True, None)

    def test_an_automatic_optimize_after_the_merge_is_skipped(self):
        history = [{"operation": "OPTIMIZE", "operationMetrics": {}}] + _merge(10, 5)
        summary = SyncRefresh(_Client(history, 1000), SERVED).last_serve_summary()
        assert summary["last"]["inserted"] == 10

    def test_a_ctas_after_the_last_merge_ends_the_scan(self):
        history = [{"operation": "CREATE OR REPLACE TABLE AS SELECT"}] + _merge(10, 5)
        summary = SyncRefresh(_Client(history, 1000), SERVED).last_serve_summary()
        assert summary["first_load"] is True

    def test_a_missing_pivot_is_a_first_load(self):
        summary = SyncRefresh(_Client(fail=True), SERVED).last_serve_summary()
        assert summary["first_load"] is True


class TestRegistrationScheduleCheck:
    def _synced(self, policy):
        return SimpleNamespace(
            spec=SimpleNamespace(
                source_table_full_name=SERVED,
                primary_key_columns=PK,
                scheduling_policy=SimpleNamespace(value=policy),
            )
        )

    def test_registration_for_the_other_schedule_is_stale(self):
        assert registration_is_stale(self._synced("SNAPSHOT"), SERVED, PK, "triggered")

    def test_registration_for_the_same_schedule_is_reused(self):
        assert not registration_is_stale(
            self._synced("TRIGGERED"), SERVED, PK, "triggered"
        )

    def test_unknown_schedule_is_never_stale(self):
        synced = SimpleNamespace(
            spec=SimpleNamespace(source_table_full_name=SERVED, primary_key_columns=PK)
        )
        assert not registration_is_stale(synced, SERVED, PK, "triggered")


def _store(table_mode):
    store = MagicMock()
    store.is_synced = True
    store.sync_mode = "managed_synced"
    store.sync_table_mode = table_mode
    store.sync_timeout_s = 60
    store.supports_adjacency = False
    store.synced_uc_name.return_value = "cat.sch.dom_v1_sync"
    store.synced_manager.return_value.ensure.return_value = SimpleNamespace(
        name="cat.sch.dom_v1_sync"
    )
    return store


def _ctx(store, client, overrides=None):
    return ServeContext(
        domain=SimpleNamespace(info={"name": "Dom"}, current_version="1", delta={}),
        settings=None,
        backend="lakebase",
        overrides=overrides or {},
        graph_name="Dom_V1",
        served_fqn=SERVED,
        client=client,
        store=store,
    )


def _serve(store, client, overrides=None):
    ctx = _ctx(store, client, overrides)
    with patch(
        "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
        return_value=MagicMock(),
    ):
        LakebaseServeTarget().serve(ctx)
    return ctx, store.synced_manager.return_value


class TestLakebaseManagedRefresh:
    def test_triggered_sync_applies_a_small_change_incrementally(self):
        ctx, mgr = _serve(_store("triggered"), _Client(_merge(10, 5), 1000))
        assert mgr.trigger_and_wait.call_args.kwargs["full_refresh"] is False
        assert ctx.stats["sync_refresh"]["changes"]["inserted"] == 10

    def test_full_choice_of_the_serve_recopies(self):
        _, mgr = _serve(
            _store("triggered"), _Client(_merge(1, 0), 1000), {"sync_refresh": "full"}
        )
        assert mgr.trigger_and_wait.call_args.kwargs["full_refresh"] is True

    def test_snapshot_sync_always_recopies_without_reading_counts(self):
        client = _Client(_merge(1, 0), 1000)
        ctx, mgr = _serve(_store("snapshot"), client)
        assert mgr.trigger_and_wait.call_args.kwargs["full_refresh"] is True
        assert "sync_refresh" not in ctx.stats
        assert not any(q.startswith("DESCRIBE HISTORY") for q in client.queries)

    def test_registration_carries_the_schedule(self):
        _, mgr = _serve(_store("triggered"), _Client(_merge(1, 0), 10))
        assert mgr.ensure.call_args.kwargs["sync_mode"] == "triggered"


class TestMergesPivot:
    def test_only_a_triggered_managed_sync_merges(self):
        assert LakebaseServeTarget.merges_pivot(_store("triggered")) is True
        assert LakebaseServeTarget.merges_pivot(_store("snapshot")) is False

    def test_app_managed_lakebase_rebuilds_the_pivot(self):
        store = _store("triggered")
        store.is_synced = False
        assert LakebaseServeTarget.merges_pivot(store) is False

    def test_neo4j_rebuilds_the_pivot(self):
        assert Neo4jServeTarget.merges_pivot(MagicMock()) is False


class TestPipelineIncremental:
    def _builder(self):
        b = MagicMock()
        b.has_client.return_value = True
        b._get_client.return_value = _Client(_merge(1, 0), 10)
        b.materialize_served.return_value = SERVED
        b.served_table_fqn.return_value = SERVED
        return b

    def _domain(self):
        return SimpleNamespace(
            info={"name": "Dom", "graph_backend": "databricks"},
            current_version="1",
            delta={},
            databricks={},
        )

    def test_triggered_store_makes_the_pivot_merge(self):
        builder = self._builder()
        with (
            patch(
                "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
                return_value=builder,
            ),
            patch.object(LakebaseServeTarget, "serve", return_value={}),
        ):
            ServePipeline(
                self._domain(), None, backend="lakebase", store=_store("triggered")
            ).run()
        builder.materialize_served.assert_called_once_with(merge=True)

    def test_refresh_plan_reads_the_previous_serve_without_writing(self):
        builder = self._builder()
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
            return_value=builder,
        ):
            plan = ServePipeline(
                self._domain(), None, backend="lakebase", store=_store("triggered")
            ).refresh_plan()
        assert plan["incremental"] is True and plan["first_load"] is False
        builder.materialize_served.assert_not_called()

    def test_refresh_plan_does_not_apply_to_a_snapshot_sync(self):
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
            return_value=self._builder(),
        ):
            plan = ServePipeline(
                self._domain(), None, backend="lakebase", store=_store("snapshot")
            ).refresh_plan()
        assert plan == {"incremental": False}

    def test_refresh_plan_does_not_apply_to_neo4j(self):
        assert ServePipeline(self._domain(), None, backend="neo4j").refresh_plan() == {
            "incremental": False
        }
