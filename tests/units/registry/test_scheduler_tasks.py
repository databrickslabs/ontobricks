"""The scheduler's task-type registry and its single execution harness.

The scheduler no longer knows what any job does: it looks a
:class:`TaskTypeSpec` up by ``task_type`` and runs it. These tests cover
the three seams that keeps honest — per-type config validation, the
executors for the two types that delegate to a DigitalTwin service, and
the harness envelope that turns whatever happened into a persisted
status plus a history row.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import InfrastructureError, ValidationError
from back.core.task_manager.TaskStatus import TaskStatus
from back.objects.digitaltwin import DigitalTwin
from back.objects.registry.schedule import (
    TASK_TYPES,
    RunOutcome,
    get_task_type,
    task_type_catalog,
)

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------
# The registry itself
# ---------------------------------------------------------------------


class TestRegistry:
    def test_the_six_shipped_types_are_registered(self):
        assert set(TASK_TYPES) == {
            "build",
            "cohort",
            "analytics",
            "reasoning",
            "cache_refresh",
            "serve_refresh",
        }

    def test_an_unknown_type_names_the_ones_that_exist(self):
        with pytest.raises(ValidationError) as exc:
            get_task_type("teleport")
        assert "teleport" in str(exc.value)
        assert "analytics" in str(exc.value)

    def test_only_cohort_needs_a_target(self):
        needing = {k for k, spec in TASK_TYPES.items() if spec.needs_target}
        assert needing == {"cohort"}

    def test_the_delegating_types_declare_a_count_key(self):
        """The harness reads the run's headline number out of the finished
        task, so a delegating type must say which key holds it."""
        for spec in TASK_TYPES.values():
            if spec.delegates_task_lifecycle:
                assert spec.count_key, f"{spec.key} has no count_key"

    def test_the_catalog_is_json_serialisable_for_the_settings_ui(self):
        import json

        catalog = task_type_catalog()
        assert {c["key"] for c in catalog} == set(TASK_TYPES)
        json.dumps(catalog)


# ---------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------


class TestCohortConfig:
    def test_defaults_to_both_outputs(self):
        assert get_task_type("cohort").normalize_config({}) == {
            "output_graph": True,
            "output_uc": True,
        }

    def test_no_output_target_is_rejected(self):
        with pytest.raises(ValidationError):
            get_task_type("cohort").normalize_config(
                {"output_graph": False, "output_uc": False}
            )


class TestAnalyticsConfig:
    def test_takes_no_options(self):
        assert get_task_type("analytics").normalize_config({"top_n": 500}) == {}


class TestCacheRefreshConfig:
    def test_it_takes_no_options(self):
        assert get_task_type("cache_refresh").normalize_config({"unused": True}) == {}


class TestReasoningConfig:
    def _cfg(self, **over):
        base = {
            "phases": {"if_then": True},
            "materialize_graph": True,
            "materialize_delta": False,
            "materialize_table": "",
        }
        base.update(over)
        return base

    def test_every_phase_is_filled_in(self):
        out = get_task_type("reasoning").normalize_config(self._cfg())
        assert set(out["phases"]) == {
            "tbox",
            "if_then",
            "graph",
            "sparql_rules",
        }
        assert out["phases"]["if_then"] is True
        assert out["phases"]["sparql_rules"] is False

    def test_no_phase_enabled_is_rejected(self):
        with pytest.raises(ValidationError) as exc:
            get_task_type("reasoning").normalize_config(
                self._cfg(phases={name: False for name in ("tbox", "if_then", "graph")})
            )
        assert "phase" in str(exc.value)

    def test_no_materialise_target_is_rejected(self):
        """A scheduled run has no UI to review results in, so inferring
        without writing anywhere would silently discard the work."""
        with pytest.raises(ValidationError) as exc:
            get_task_type("reasoning").normalize_config(
                self._cfg(materialize_graph=False, materialize_delta=False)
            )
        assert "discard" in str(exc.value)

    def test_a_delta_target_must_be_fully_qualified(self):
        with pytest.raises(ValidationError):
            get_task_type("reasoning").normalize_config(
                self._cfg(materialize_delta=True, materialize_table="just_a_table")
            )

    def test_a_stale_delta_table_is_dropped_when_the_target_is_off(self):
        out = get_task_type("reasoning").normalize_config(
            self._cfg(materialize_delta=False, materialize_table="c.s.t")
        )
        assert out["materialize_table"] == ""


# ---------------------------------------------------------------------
# The two delegating executors
# ---------------------------------------------------------------------


def _ctx(**over):
    base = dict(
        task_type="analytics",
        domain_name="Acme",
        target_key="",
        config={},
        settings=SimpleNamespace(analytics_top_n=25),
        graph_name="Acme_V1",
        domain=object(),
        snapshot=object(),
        tm=MagicMock(),
        task_id="task-1",
        progress=lambda pct, msg: None,
        advance=lambda msg: None,
    )
    base.update(over)
    return SimpleNamespace(**base)


class TestAnalyticsExecutor:
    def test_it_delegates_to_run_metrics_task(self):
        from back.objects.registry.schedule import analytics

        ctx = _ctx()
        with patch(
            "back.core.graph_analysis.analytics_job_status", return_value=(True, "")
        ), patch.object(DigitalTwin, "run_metrics_task") as run_metrics:
            analytics.run(ctx)

        run_metrics.assert_called_once()
        args, kwargs = run_metrics.call_args
        assert args[1] == "task-1"
        assert args[4] == "Acme_V1"
        assert kwargs["top_n"] == 25

    def test_a_blocked_domain_never_submits_the_job(self):
        from back.objects.registry.schedule import analytics

        with patch(
            "back.core.graph_analysis.analytics_job_status",
            return_value=(False, "Run Knowledge Graph → Prepare to expose it"),
        ), patch.object(DigitalTwin, "run_metrics_task") as run_metrics:
            with pytest.raises(ValidationError) as exc:
                analytics.run(_ctx())

        run_metrics.assert_not_called()
        assert "Prepare" in str(exc.value)


class TestReasoningExecutor:
    def test_the_config_becomes_inference_options(self):
        from back.objects.registry.schedule import reasoning

        ctx = _ctx(
            task_type="reasoning",
            config={
                "phases": {"tbox": True, "if_then": True},
                "materialize_graph": True,
                "materialize_delta": True,
                "materialize_table": "cat.sch.inferred",
            },
        )
        with patch.object(DigitalTwin, "run_inference_task") as run_inference:
            reasoning.run(ctx)

        options = run_inference.call_args[0][4]
        assert options["tbox"] is True
        assert options["graph"] is False
        assert options["append_graph"] is True
        assert options["materialize"] is True
        assert options["materialize_table"] == "cat.sch.inferred"
        assert run_inference.call_args[1]["build_kind"] == "scheduled"

    def test_an_invalid_config_stops_before_the_delegate(self):
        from back.objects.registry.schedule import reasoning

        ctx = _ctx(
            task_type="reasoning",
            config={"phases": {"if_then": True}, "materialize_graph": False},
        )
        with patch.object(DigitalTwin, "run_inference_task") as run_inference:
            with pytest.raises(ValidationError):
                reasoning.run(ctx)
        run_inference.assert_not_called()


class TestBuildExecutor:
    """A Lakehouse domain must never reach the generic graph-store write,
    which targets a bare ``<Domain>_V<n>`` table (UC ``<catalog>.default``)."""

    @staticmethod
    def _lakehouse_ctx(task):
        domain = SimpleNamespace(
            ensure_generated_content=lambda: None,
            get_r2rml=lambda: "@prefix rr: <http://www.w3.org/ns/r2rml#> .",
            assignment={"entities": []},
            ontology={"base_uri": "https://example.com/acme#"},
        )
        tm = MagicMock()
        tm.get_task.return_value = task
        store = MagicMock()
        return _ctx(
            task_type="build",
            domain=domain,
            loaded_version="1",
            run_ts="2026-11-19T00:00:00Z",
            host="h",
            token="t",
            scratch={},
            registry_service=MagicMock(),
            graph_store=store,
            tm=tm,
        ), store

    def _run(self, ctx):
        from back.objects.registry.schedule import build

        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory._resolve_triple_store_backend",
            return_value="databricks",
        ), patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder"
        ) as get_builder, patch(
            "back.core.helpers.get_triplestore_sql_credentials",
            return_value=("h", "t", "wh-1"),
        ), patch(
            "back.core.helpers.effective_view_table", return_value="cat.sch.ts_acme_V1"
        ), patch(
            "back.core.helpers.effective_databricks_table",
            return_value="cat.sch.acme_v1_data",
        ), patch.object(build, "_persist_domain_metadata") as persist:
            try:
                outcome = build.run(ctx)
            except Exception as exc:  # noqa: BLE001
                outcome = exc
        return outcome, get_builder, persist

    def test_lakehouse_domain_uses_the_delta_builder_with_qualified_tables(self):
        task = SimpleNamespace(
            status=TaskStatus.COMPLETED,
            result={"triple_count": 42},
            message="Built 42 triples",
            error=None,
        )
        ctx, store = self._lakehouse_ctx(task)
        outcome, get_builder, persist = self._run(ctx)

        assert get_builder.call_args.kwargs["engine"] == "delta"
        kwargs = get_builder.return_value.run_triplestore_build.call_args.kwargs
        assert kwargs["data_table"] == "cat.sch.acme_v1_data"
        assert kwargs["view_table"] == "cat.sch.ts_acme_V1"
        assert kwargs["build_kind"] == "scheduled"
        store.reset_for_rebuild.assert_not_called()
        assert outcome.status == "success" and outcome.count == 42
        assert ctx.scratch["build_recorded"] is True
        persist.assert_called_once()

    def test_failed_lakehouse_build_raises_its_error_and_skips_metadata(self):
        task = SimpleNamespace(
            status=TaskStatus.FAILED, result=None, message="", error="VIEW failed"
        )
        ctx, _ = self._lakehouse_ctx(task)
        outcome, _, persist = self._run(ctx)

        assert isinstance(outcome, InfrastructureError)
        assert "VIEW failed" in str(outcome)
        persist.assert_not_called()


class TestCacheRefreshExecutor:
    def test_lakebase_rebuilds_the_selected_graph(self):
        from back.objects.registry.schedule import cache_refresh

        store = MagicMock(supports_adjacency=True)
        ctx = _ctx(
            task_type="cache_refresh",
            domain=object(),
            snapshot=object(),
            graph_name="Acme_V1",
            settings=SimpleNamespace(),
        )
        with patch.object(
            cache_refresh.GraphDBFactory,
            "resolve_read_backend",
            return_value="lakebase",
        ), patch.object(cache_refresh, "get_graphdb", return_value=store) as get_store:
            outcome = cache_refresh.run(ctx)

        get_store.assert_called_once_with(ctx.snapshot, ctx.settings, for_write=False)
        store.rebuild_adjacency.assert_called_once_with("Acme_V1")
        assert outcome.status == "success"
        assert outcome.count == 0

    def test_databricks_uses_a_write_capable_store(self):
        from back.objects.registry.schedule import cache_refresh

        store = MagicMock(supports_adjacency=True)
        ctx = _ctx(
            task_type="cache_refresh",
            domain=object(),
            snapshot=object(),
            graph_name="Acme_V1",
            settings=SimpleNamespace(),
        )
        with patch.object(
            cache_refresh.GraphDBFactory,
            "resolve_read_backend",
            return_value="databricks",
        ), patch.object(cache_refresh, "get_graphdb", return_value=store) as get_store:
            cache_refresh.run(ctx)

        get_store.assert_called_once_with(ctx.snapshot, ctx.settings, for_write=True)

    @pytest.mark.parametrize("backend", ["neo4j", "none", "unexpected"])
    def test_unsupported_backends_fail_before_rebuild(self, backend):
        from back.objects.registry.schedule import cache_refresh

        ctx = _ctx(task_type="cache_refresh", domain=object())
        with patch.object(
            cache_refresh.GraphDBFactory,
            "resolve_read_backend",
            return_value=backend,
        ), patch.object(cache_refresh, "get_graphdb") as get_store:
            with pytest.raises(ValidationError):
                cache_refresh.run(ctx)

        get_store.assert_not_called()

    def test_a_missing_store_fails(self):
        from back.objects.registry.schedule import cache_refresh

        ctx = _ctx(
            task_type="cache_refresh",
            domain=object(),
            snapshot=object(),
            settings=SimpleNamespace(),
        )
        with patch.object(
            cache_refresh.GraphDBFactory,
            "resolve_read_backend",
            return_value="lakebase",
        ), patch.object(cache_refresh, "get_graphdb", return_value=None):
            with pytest.raises(InfrastructureError):
                cache_refresh.run(ctx)

    def test_a_store_without_adjacency_support_never_rebuilds(self):
        from back.objects.registry.schedule import cache_refresh

        store = MagicMock(supports_adjacency=False)
        ctx = _ctx(
            task_type="cache_refresh",
            domain=object(),
            snapshot=object(),
            settings=SimpleNamespace(),
        )
        with patch.object(
            cache_refresh.GraphDBFactory,
            "resolve_read_backend",
            return_value="lakebase",
        ), patch.object(cache_refresh, "get_graphdb", return_value=store):
            with pytest.raises(ValidationError):
                cache_refresh.run(ctx)

        store.rebuild_adjacency.assert_not_called()


# ---------------------------------------------------------------------
# Harness status derivation
# ---------------------------------------------------------------------


class TestOutcomeFromTask:
    """Delegating types complete their own TaskManager task, so the
    harness reads the finished task rather than completing it twice."""

    def _tm(self, status, *, result=None, message="", error=""):
        task = SimpleNamespace(
            status=status, result=result, message=message, error=error
        )
        tm = MagicMock()
        tm.get_task.return_value = task
        return tm

    def test_a_completed_task_yields_its_count_and_detail(self):
        from back.objects.registry.schedule.BuildScheduler import _outcome_from_task

        tm = self._tm(
            TaskStatus.COMPLETED,
            result={"node_count": 314, "duration_ms": 900, "unrelated": 1},
            message="Analytics complete",
        )
        outcome = _outcome_from_task(tm, "task-1", get_task_type("analytics"))

        assert outcome.status == "success"
        assert outcome.count == 314
        assert outcome.detail == {"node_count": 314, "duration_ms": 900}

    def test_a_failed_task_surfaces_its_error(self):
        from back.objects.registry.schedule.BuildScheduler import _outcome_from_task

        tm = self._tm(TaskStatus.FAILED, error="warehouse unreachable")
        outcome = _outcome_from_task(tm, "task-1", get_task_type("reasoning"))

        assert outcome.status == "error"
        assert outcome.message == "warehouse unreachable"

    def test_a_vanished_task_is_an_error_not_a_crash(self):
        from back.objects.registry.schedule.BuildScheduler import _outcome_from_task

        tm = MagicMock()
        tm.get_task.return_value = None
        outcome = _outcome_from_task(tm, "task-1", get_task_type("analytics"))

        assert outcome.status == "error"
        assert outcome.message


# ---------------------------------------------------------------------
# The harness envelope
# ---------------------------------------------------------------------


class _Harness:
    """Drives ``_run_scheduled_task`` with every collaborator stubbed."""

    def __init__(self, monkeypatch, spec_run, *, delegates=False, on_finish=None):
        import importlib

        sched_mod = importlib.import_module(
            "back.objects.registry.schedule.BuildScheduler"
        )
        from back.objects.registry.schedule import TaskTypeSpec

        self.module = sched_mod
        self.status_calls = []
        self.tm = MagicMock()
        self.tm.create_task.return_value = SimpleNamespace(id="task-9")

        spec = TaskTypeSpec(
            key="probe",
            label="Probe",
            task_tag="scheduled_probe",
            steps=[{"name": "a", "description": "a"}],
            normalize_config=lambda cfg: dict(cfg or {}),
            run=spec_run,
            delegates_task_lifecycle=delegates,
            on_finish=on_finish,
            count_key="node_count",
        )
        monkeypatch.setattr(sched_mod, "get_task_type", lambda key: spec)
        monkeypatch.setattr(
            sched_mod, "_update_schedule_status", self._record_status
        )
        monkeypatch.setattr(
            sched_mod.get_scheduler(),
            "_resolve_creds",
            lambda settings: ("https://host", "tok", {"catalog": "c", "schema": "s"}),
        )
        monkeypatch.setattr(
            "back.core.task_manager.get_task_manager", lambda: self.tm
        )

    def _record_status(self, host, token, reg, key, outcome, duration_s=0.0, run_ts=""):
        self.status_calls.append((key, outcome, duration_s))

    def fire(self, config=None):
        self.module._run_scheduled_task(
            "probe",
            "Acme",
            "",
            settings=SimpleNamespace(),
            registry_cfg={"catalog": "c", "schema": "s"},
            version="latest",
            config=config or {},
        )
        return self.status_calls[-1] if self.status_calls else None


apscheduler = pytest.importorskip("apscheduler")


class TestHarness:
    def test_a_success_is_persisted_and_the_task_completed(self, monkeypatch):
        h = _Harness(
            monkeypatch,
            lambda ctx: RunOutcome(status="success", message="did it", count=12),
        )
        key, outcome, duration = h.fire()

        assert key == "probe::Acme::"
        assert (outcome.status, outcome.message, outcome.count) == (
            "success",
            "did it",
            12,
        )
        assert duration >= 0
        h.tm.complete_task.assert_called_once()
        h.tm.fail_task.assert_not_called()

    def test_an_exception_becomes_an_error_row_rather_than_escaping(
        self, monkeypatch
    ):
        def _boom(ctx):
            raise RuntimeError("no warehouse")

        h = _Harness(monkeypatch, _boom)
        _key, outcome, _duration = h.fire()

        assert outcome.status == "error"
        assert outcome.message == "no warehouse"
        h.tm.fail_task.assert_called_once_with("task-9", "no warehouse")

    def test_a_delegating_type_is_not_completed_twice(self, monkeypatch):
        h = _Harness(monkeypatch, lambda ctx: None, delegates=True)
        h.tm.get_task.return_value = SimpleNamespace(
            status=TaskStatus.COMPLETED,
            result={"node_count": 5},
            message="done",
            error="",
        )
        _key, outcome, _duration = h.fire()

        assert outcome.count == 5
        h.tm.complete_task.assert_not_called()
        h.tm.fail_task.assert_not_called()

    def test_a_delegating_type_that_never_started_is_still_failed(self, monkeypatch):
        """A failure raised *before* the delegate ran leaves the task
        running; the harness has to close it."""

        def _boom(ctx):
            raise RuntimeError("preflight said no")

        h = _Harness(monkeypatch, _boom, delegates=True)
        h.fire()

        h.tm.fail_task.assert_called_once_with("task-9", "preflight said no")

    def test_the_on_finish_hook_sees_the_outcome(self, monkeypatch):
        seen = []
        h = _Harness(
            monkeypatch,
            lambda ctx: RunOutcome(status="success", count=3),
            on_finish=lambda ctx, outcome, duration: seen.append(outcome),
        )
        h.fire()

        assert len(seen) == 1
        assert seen[0].count == 3

    def test_a_broken_on_finish_hook_does_not_break_the_run(self, monkeypatch):
        def _boom_hook(ctx, outcome, duration):
            raise RuntimeError("trace write failed")

        h = _Harness(
            monkeypatch,
            lambda ctx: RunOutcome(status="success"),
            on_finish=_boom_hook,
        )
        _key, outcome, _duration = h.fire()

        assert outcome.status == "success"


class TestLakehouseBuildHandoff:
    """The Delta builder closes the TaskManager task itself; the harness
    must keep its result rather than completing or failing it again."""

    def _fire(self, monkeypatch, *, fail: bool):
        from back.core.task_manager import get_task_manager
        from back.objects.registry.schedule import build

        tm = get_task_manager()
        monkeypatch.setattr(tm, "complete_task", MagicMock(wraps=tm.complete_task))
        monkeypatch.setattr(tm, "fail_task", MagicMock(wraps=tm.fail_task))
        seen = {}

        def _builder_run(**kw):
            if fail:
                kw["tm"].fail_task(kw["task_id"], "VIEW failed")
            else:
                kw["tm"].complete_task(
                    kw["task_id"], result={"triple_count": 42}, message="Built 42 triples"
                )
            seen["task_id"] = kw["task_id"]
            seen["completed_at"] = kw["tm"].get_task(kw["task_id"]).completed_at

        def _run(ctx):
            ctx._domain = TestBuildExecutor._lakehouse_ctx(None)[0].domain
            ctx._loaded_version = "1"
            ctx._snapshot = MagicMock()
            ctx._svc = MagicMock()
            return build._run_lakehouse_build(ctx)

        h = _Harness(monkeypatch, _run)
        h.tm = tm
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder"
        ) as get_builder, patch(
            "back.core.helpers.get_triplestore_sql_credentials",
            return_value=("h", "t", "wh-1"),
        ), patch(
            "back.core.helpers.effective_view_table", return_value="cat.sch.ts_acme_V1"
        ), patch(
            "back.core.helpers.effective_databricks_table",
            return_value="cat.sch.acme_v1_data",
        ), patch.object(build, "_persist_domain_metadata"):
            get_builder.return_value.run_triplestore_build.side_effect = _builder_run
            _key, outcome, _duration = h.fire()
        return tm, tm.get_task(seen["task_id"]), seen, outcome

    def test_success_keeps_the_builder_result(self, monkeypatch):
        tm, task, seen, outcome = self._fire(monkeypatch, fail=False)

        assert (outcome.status, outcome.count) == ("success", 42)
        assert task.status == TaskStatus.COMPLETED
        assert task.result == {"triple_count": 42}
        assert task.completed_at == seen["completed_at"]
        tm.complete_task.assert_called_once()
        tm.fail_task.assert_not_called()

    def test_failure_keeps_the_builder_error(self, monkeypatch):
        tm, task, seen, outcome = self._fire(monkeypatch, fail=True)

        assert outcome.status == "error" and "VIEW failed" in outcome.message
        assert task.status == TaskStatus.FAILED
        assert task.error == "VIEW failed"
        assert task.completed_at == seen["completed_at"]
        tm.fail_task.assert_called_once()
        tm.complete_task.assert_not_called()
