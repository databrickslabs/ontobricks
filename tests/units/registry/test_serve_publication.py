"""Publish & Serve: target persistence, async Serve, refresh, ServeRun states."""

import importlib
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import ConflictError, ValidationError
from back.objects.registry.PermissionService import ROLE_ADMIN, ROLE_NONE
from back.core.graphdb.serve import ServePipeline
from back.objects.registry.ServeRun import ServeRun
from back.objects.registry.collab.ReviewService import (
    ACTION_COMMENTED,
    ACTION_PUBLISHED,
    ReviewService,
)

from tests.units.registry.test_review_service import _make_svc, _request

_rs = importlib.import_module("back.objects.registry.collab.ReviewService")
_sp = importlib.import_module("back.objects.registry.collab.ServePublication")


def _publish(svc, **kwargs):
    domain = MagicMock()
    domain.domain_folder = "other"
    domain.current_version = "9"
    domain.info = {}
    with (
        patch.multiple(
            _rs, get_domain=MagicMock(return_value=domain), invalidate_registry_cache=MagicMock()
        ),
        patch.multiple(
            _sp, get_domain=MagicMock(return_value=domain), invalidate_registry_cache=MagicMock()
        ),
        patch.object(_rs.RegistryService, "from_context", return_value=svc),
    ):
        return ReviewService.publish(
            _request(), MagicMock(), MagicMock(), "acme", "2",
            comment="go", user_role=ROLE_ADMIN, user_domain_role=ROLE_NONE, **kwargs,
        )


@pytest.fixture
def svc_pair():
    svc, info, events = _make_svc(status="IN-REVIEW", quorum=1)
    svc._store.write_version.return_value = (True, "")
    svc._store.stamp_serve_state.return_value = (True, "")
    svc.cfg.as_dict.return_value = {"catalog": "c", "schema": "s"}
    svc.get_version_status.return_value = "DRAFT"
    return svc, info, events


def _published(svc, *versions):
    """Make *versions* read as PUBLISHED (everything else DRAFT)."""
    svc.get_version_status.side_effect = lambda _f, v: (
        "PUBLISHED" if v in versions else "DRAFT"
    )


class TestExclusivePublish:
    """A context has at most one PUBLISHED version."""

    def test_publish_is_refused_while_the_published_version_is_being_served(self, svc_pair):
        svc, info, _ = svc_pair
        _published(svc, "1")
        with patch.object(ServeRun, "is_active", side_effect=lambda f, v: v == "1"):
            with pytest.raises(ConflictError, match="published version 1"):
                _publish(svc, serve_config={"backend": "lakehouse"})
        svc._store.write_version.assert_not_called()
        assert info["status"] == "IN-REVIEW"

    def test_audit_lists_the_superseded_versions(self, svc_pair):
        svc, _, events = svc_pair
        _published(svc, "1")
        with patch.object(ServeRun, "is_active", return_value=False):
            out = _publish(svc, serve_config={"backend": "lakehouse"})
        assert out["status"] == "PUBLISHED"
        assert events[-1]["action"] == ACTION_PUBLISHED
        assert events[-1]["meta"]["superseded"] == ["1"]

    def test_audit_has_no_superseded_key_for_a_first_publish(self, svc_pair):
        svc, _, events = svc_pair
        _publish(svc, serve_config={"backend": "lakehouse"})
        assert "superseded" not in events[-1]["meta"]

    def test_loaded_superseded_version_is_synced_back_to_draft(self, svc_pair):
        svc, _, _ = svc_pair
        _published(svc, "1")
        with patch.object(ServeRun, "is_active", return_value=False), patch.object(
            _rs.ReviewService, "_sync_session_status"
        ) as sync:
            _publish(svc, serve_config={"backend": "lakehouse"})
        assert any(c.args[1:] == ("acme", "1", "DRAFT") for c in sync.call_args_list)


class TestPublishTarget:
    def test_lakehouse_target_publishes_in_place_and_persists(self, svc_pair):
        svc, info, events = svc_pair
        out = _publish(svc, serve_config={"backend": "lakehouse"})
        assert out["status"] == "PUBLISHED"
        saved = svc._store.write_version.call_args.args[2]["info"]
        assert saved["serve_config"]["backend"] == "lakehouse"
        stamp = svc._store.stamp_serve_state.call_args.kwargs
        assert stamp["serve_status"] == "online" and stamp["serve_backend"] == "lakehouse"
        assert events[-1]["action"] == ACTION_PUBLISHED
        assert events[-1]["meta"]["serve_backend"] == "lakehouse"

    def test_lakehouse_table_materialization_runs_an_async_serve(self, svc_pair):
        svc, info, _ = svc_pair
        cfg = {"backend": "lakehouse", "overrides": {"materialization": "table"}}
        with patch.object(ServeRun, "start_async", return_value="task-2") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            out = _publish(svc, serve_config=cfg)
        assert out["serve_task_id"] == "task-2"
        assert info["status"] == "IN-REVIEW"
        assert start.call_args.kwargs["overrides"] == {"materialization": "table"}

    def test_lakehouse_with_search_cache_runs_an_async_serve(self, svc_pair):
        svc, info, _ = svc_pair
        info["graph_cache_enabled"] = True
        with patch.object(ServeRun, "start_async", return_value="task-3"), patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            out = _publish(svc, serve_config={"backend": "lakehouse"})
        assert out["serve_task_id"] == "task-3"
        assert info["status"] == "IN-REVIEW"

    def test_ontology_only_publishes_without_stamping(self, svc_pair):
        svc, info, _ = svc_pair
        info["graph_backend"] = "none"
        assert _publish(svc)["status"] == "PUBLISHED"
        svc._store.stamp_serve_state.assert_not_called()

    def test_lakebase_target_starts_an_async_serve_and_keeps_in_review(self, svc_pair):
        svc, info, events = svc_pair
        cfg = {"backend": "lakebase", "overrides": {"schema": "ovr"}}
        with patch.object(ServeRun, "start_async", return_value="task-1") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            out = _publish(svc, serve_config=cfg)
        assert out["serve_task_id"] == "task-1"
        assert info["status"] == "IN-REVIEW"
        kwargs = start.call_args.kwargs
        assert kwargs["backend"] == "lakebase"
        assert kwargs["overrides"] == {"schema": "ovr"}
        assert kwargs["refresh"] is False
        assert not any(e["action"] == ACTION_PUBLISHED for e in events)

    def test_serve_success_flips_to_published(self, svc_pair):
        svc, info, events = svc_pair
        with patch.object(ServeRun, "start_async", return_value="t") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            _publish(svc, serve_config={"backend": "lakebase"})
        domain = MagicMock(domain_folder="other", current_version="9", info={})
        with patch.multiple(_rs, get_domain=MagicMock(return_value=domain),
                            invalidate_registry_cache=MagicMock()):
            start.call_args.kwargs["on_success"]({"triple_count": 7})
        assert info["status"] == "PUBLISHED"
        assert events[-1]["meta"]["serve"] == {"triple_count": 7}
        svc._store.stamp_serve_state.assert_not_called()  # ServeRun stamps online

    def test_serve_failure_records_an_event_and_keeps_signoffs(self, svc_pair):
        svc, info, events = svc_pair
        with patch.object(ServeRun, "start_async", return_value="t") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            _publish(svc, serve_config={"backend": "lakebase"})
        start.call_args.kwargs["on_failure"](RuntimeError("boom"))
        assert info["status"] == "IN-REVIEW"
        assert events[-1]["action"] == ACTION_COMMENTED
        assert "boom" in events[-1]["comment"]

    def test_serve_failure_keeps_the_publish_comment_in_the_audit_trail(self, svc_pair):
        svc, _, events = svc_pair
        with patch.object(ServeRun, "start_async", return_value="t") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            _publish(svc, serve_config={"backend": "lakebase"})
        start.call_args.kwargs["on_failure"](RuntimeError("boom"))
        comments = [e["comment"] for e in events if e["action"] == ACTION_COMMENTED]
        assert comments[-2] == "go"  # what the publisher typed, verbatim
        assert "boom" in comments[-1]

    def test_serve_failure_without_a_publish_comment_records_only_the_failure(self, svc_pair):
        svc, _, events = svc_pair
        with patch.object(ServeRun, "start_async", return_value="t") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            domain = MagicMock(domain_folder="other", current_version="9", info={})
            with patch.multiple(
                _rs, get_domain=MagicMock(return_value=domain), invalidate_registry_cache=MagicMock()
            ), patch.multiple(
                _sp, get_domain=MagicMock(return_value=domain), invalidate_registry_cache=MagicMock()
            ), patch.object(_rs.RegistryService, "from_context", return_value=svc):
                ReviewService.publish(
                    _request(), MagicMock(), MagicMock(), "acme", "2",
                    comment="", user_role=ROLE_ADMIN, user_domain_role=ROLE_NONE,
                    serve_config={"backend": "lakebase"},
                )
        before = len(events)
        start.call_args.kwargs["on_failure"](RuntimeError("boom"))
        assert [e["action"] for e in events[before:]] == [ACTION_COMMENTED]

    def test_secret_override_is_rejected_before_anything_is_written(self, svc_pair):
        svc, info, _ = svc_pair
        with pytest.raises(ValidationError):
            _publish(
                svc,
                serve_config={"backend": "neo4j", "overrides": {"password": "x"}},
            )
        svc._store.write_version.assert_not_called()
        assert info["status"] == "IN-REVIEW"

    def test_neo4j_requires_a_connection(self, svc_pair):
        svc, _, _ = svc_pair
        with pytest.raises(ValidationError):
            _publish(svc, serve_config={"backend": "neo4j"})

    def test_concurrent_serve_conflicts(self, svc_pair):
        svc, _, _ = svc_pair
        with patch.object(
            ServeRun, "start_async", side_effect=ConflictError("already")
        ), patch("back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")):
            with pytest.raises(ConflictError):
                _publish(svc, serve_config={"backend": "lakebase"})


class TestRefreshAndDetail:
    def _refresh(self, svc, **kw):
        domain = MagicMock(domain_folder="other", current_version="9", info={})
        with (
            patch.multiple(_rs, get_domain=MagicMock(return_value=domain),
                           invalidate_registry_cache=MagicMock()),
            patch.multiple(_sp, get_domain=MagicMock(return_value=domain)),
            patch.object(_rs.RegistryService, "from_context", return_value=svc),
            patch("back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")),
            patch.object(ServeRun, "start_async", return_value="t2") as start,
        ):
            out = ReviewService.refresh_serve(
                _request(), MagicMock(), MagicMock(), "acme", "2",
                user_role=ROLE_ADMIN, user_domain_role=ROLE_NONE, **kw,
            )
        return out, start

    def test_refresh_requires_published(self):
        svc, _, _ = _make_svc(status="IN-REVIEW")
        with pytest.raises(ConflictError):
            self._refresh(svc)

    def test_refresh_starts_a_refresh_serve(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info["serve_config"] = {"backend": "neo4j", "overrides": {"connection": "prod"}}
        svc.cfg.as_dict.return_value = {}
        out, start = self._refresh(svc)
        assert out["serve_task_id"] == "t2"
        kwargs = start.call_args.kwargs
        assert kwargs["refresh"] is True and kwargs["backend"] == "neo4j"
        assert kwargs["overrides"] == {"connection": "prod"}

    def test_refresh_passes_the_serve_refresh_choice(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info["serve_config"] = {"backend": "lakebase", "overrides": {}}
        svc.cfg.as_dict.return_value = {}
        _, start = self._refresh(svc, sync_refresh="Incremental")
        assert start.call_args.kwargs["overrides"] == {"sync_refresh": "incremental"}

    def test_refresh_rejects_an_unknown_refresh_choice(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info["serve_config"] = {"backend": "lakebase", "overrides": {}}
        with pytest.raises(ValidationError):
            self._refresh(svc, sync_refresh="sometimes")

    def test_refresh_refused_for_ontology_only(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info["graph_backend"] = "none"
        with pytest.raises(ValidationError):
            self._refresh(svc)

    def test_detail_exposes_build_mode_target_and_serve_state(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info.update(serve_status="failed", serve_error="x", serve_backend="lakebase",
                    build_mode="view", serve_config={"backend": "lakebase", "overrides": {}})
        domain = MagicMock(domain_folder="other", current_version="9", info={})
        with patch.multiple(_rs, get_domain=MagicMock(return_value=domain)), patch.object(
            _rs.RegistryService, "from_context", return_value=svc
        ):
            detail = ReviewService.review_detail(
                _request(), MagicMock(), MagicMock(), "acme", "2",
                user_role=ROLE_ADMIN, user_domain_role=ROLE_NONE,
            )
        assert detail["build_mode"] == "view"
        assert detail["serve_config"]["backend"] == "lakebase"
        assert detail["serve"]["status"] == "failed"
        assert detail["serve"]["error"] == "x"
        assert detail["actions"]["can_serve_refresh"] is True


class TestTestTarget:
    def test_lakehouse_is_always_ok(self):
        out = ReviewService.test_serve_target(MagicMock(), MagicMock(), {"backend": "lakehouse"})
        assert out["ok"] is True

    def test_unreachable_target_reports_instead_of_raising(self):
        with patch.object(_sp.ServePublication, "_probe_neo4j", side_effect=RuntimeError("down")):
            out = ReviewService.test_serve_target(
                MagicMock(), MagicMock(),
                {"backend": "neo4j", "overrides": {"connection": "prod"}},
            )
        assert out["ok"] is False and "down" in out["error"]

    def test_invalid_config_raises(self):
        with pytest.raises(ValidationError):
            ReviewService.test_serve_target(MagicMock(), MagicMock(), {"backend": "oracle"})


def _ctx(tm=None):
    svc = MagicMock()
    svc._store.stamp_serve_state.return_value = (True, "")
    return SimpleNamespace(
        registry_service=svc, domain_name="acme", loaded_version="2",
        tm=tm, task_id="tk", snapshot=object(), settings=object(),
        progress=lambda *_: None,
    )


class TestServeRunExecute:
    def _states(self, ctx):
        return [c.kwargs["serve_status"] for c in ctx.registry_service._store.stamp_serve_state.call_args_list]

    def test_success_stamps_serving_then_online_and_calls_hook(self):
        ctx = _ctx()
        hook = MagicMock()
        with patch("back.core.graphdb.serve.ServePipeline") as pipe:
            pipe.return_value.run.return_value = {"triple_count": 3}
            out = ServeRun.execute(ctx, backend="lakebase", overrides={}, on_success=hook)
        assert out == {"triple_count": 3}
        assert self._states(ctx) == ["serving", "online"]
        hook.assert_called_once_with({"triple_count": 3})
        last = ctx.registry_service._store.stamp_serve_state.call_args.kwargs
        assert last["last_served"] and last["serve_error"] == ""

    def test_failure_stamps_failed_and_reraises(self):
        ctx = _ctx()
        with patch("back.core.graphdb.serve.ServePipeline") as pipe:
            pipe.return_value.run.side_effect = RuntimeError("neo4j down")
            with pytest.raises(RuntimeError):
                ServeRun.execute(ctx, backend="neo4j", overrides={})
        assert self._states(ctx) == ["serving", "failed"]
        assert "neo4j down" in ctx.registry_service._store.stamp_serve_state.call_args.kwargs["serve_error"]

    def test_failed_refresh_keeps_the_version_online(self):
        ctx = _ctx()
        with patch("back.core.graphdb.serve.ServePipeline") as pipe:
            pipe.return_value.run.side_effect = RuntimeError("blip")
            with pytest.raises(RuntimeError):
                ServeRun.execute(ctx, backend="lakebase", overrides={}, refresh=True)
        assert self._states(ctx) == ["serving", "online"]
        assert ctx.registry_service._store.stamp_serve_state.call_args.kwargs["serve_error"] == "blip"

    def test_cancellation_is_recorded_as_cancelled(self):
        from back.core.errors import OperationCancelledError

        ctx = _ctx()
        with patch("back.core.graphdb.serve.ServePipeline") as pipe:
            pipe.return_value.run.side_effect = OperationCancelledError("x")
            with pytest.raises(OperationCancelledError):
                ServeRun.execute(ctx, backend="lakebase", overrides={})
        assert ctx.registry_service._store.stamp_serve_state.call_args.kwargs["serve_error"] == "Cancelled"

    def test_a_stamp_failure_never_breaks_the_serve(self):
        ctx = _ctx()
        ctx.registry_service._store.stamp_serve_state.side_effect = RuntimeError("db")
        with patch("back.core.graphdb.serve.ServePipeline") as pipe:
            pipe.return_value.run.return_value = {}
            assert ServeRun.execute(ctx, backend="lakebase", overrides={}) == {}


class TestServeRunGuard:
    def test_second_claim_conflicts_until_released(self):
        ServeRun._claim("g", "1")
        try:
            assert ServeRun.is_active("g", "1")
            with pytest.raises(ConflictError):
                ServeRun._claim("g", "1")
        finally:
            ServeRun._release("g", "1")
        assert not ServeRun.is_active("g", "1")

    def test_active_task_id_exposes_the_running_serve_task(self):
        assert ServeRun.active_task_id("g", "1") == ""
        ServeRun._claim("g", "1", "task-9")
        try:
            assert ServeRun.active_task_id("g", "1") == "task-9"
        finally:
            ServeRun._release("g", "1")
        assert ServeRun.active_task_id("g", "1") == ""

    def test_execute_exclusive_releases_on_failure(self):
        ctx = _ctx()
        with patch.object(ServeRun, "execute", side_effect=RuntimeError("x")):
            with pytest.raises(RuntimeError):
                ServeRun.execute_exclusive(ctx, backend="lakebase", overrides={}, refresh=True)
        assert not ServeRun.is_active("acme", "2")

    def test_start_async_releases_the_claim_when_setup_fails(self):
        with patch("back.core.task_manager.get_task_manager", side_effect=RuntimeError("tm")):
            with pytest.raises(RuntimeError):
                ServeRun.start_async(
                    folder="acme", version="2", settings=None, registry_cfg={},
                    host="h", token="t", backend="lakebase", overrides={},
                )
        assert not ServeRun.is_active("acme", "2")


class TestServeRefreshSchedule:
    def _ctx(self, status, backend="lakebase", build_mode="table"):
        domain = SimpleNamespace(info={
            "status": status, "build_mode": build_mode,
            "serve_config": {"backend": backend, "overrides": {}},
        })
        return SimpleNamespace(
            domain=domain,
            domain_name="Acme",
            loaded_version="1",
            registry_service=MagicMock(),
            progress=lambda *_: None,
        )

    def test_requires_a_published_version(self):
        from back.objects.registry.schedule import serve_refresh

        with pytest.raises(ValidationError):
            serve_refresh.run(self._ctx("DRAFT"))

    def test_refuses_ontology_only(self):
        from back.objects.registry.schedule import serve_refresh

        with pytest.raises(ValidationError):
            serve_refresh.run(self._ctx("PUBLISHED", build_mode="none"))

    def test_runs_a_refresh_serve(self):
        from back.objects.registry.schedule import serve_refresh

        ctx = self._ctx("PUBLISHED")
        with patch.object(
            ServeRun, "execute_exclusive", return_value={"triple_count": 9}
        ) as run:
            out = serve_refresh.run(ctx)
        assert out.status == "success" and out.count == 9
        assert run.call_args.kwargs["refresh"] is True
        assert run.call_args.kwargs["backend"] == "lakebase"
        assert ctx.registry_service.record_review_event.call_args.args[2] == "scheduler"

class TestReopen:
    def _reopen(self, svc, **kwargs):
        domain = MagicMock(domain_folder="other", current_version="9", info={})
        with (
            patch.multiple(_rs, get_domain=MagicMock(return_value=domain),
                           invalidate_registry_cache=MagicMock()),
            patch.multiple(_sp, get_domain=MagicMock(return_value=domain)),
            patch.object(_rs.RegistryService, "from_context", return_value=svc),
        ):
            return ReviewService.reopen(
                _request(), MagicMock(), MagicMock(), "acme", "2",
                comment="", user_role=ROLE_ADMIN, user_domain_role=ROLE_NONE, **kwargs,
            )

    def test_reopen_resets_the_serve_state(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        svc._store.stamp_serve_state.return_value = (True, "")
        info["serve_status"] = "online"
        assert self._reopen(svc)["status"] == "DRAFT"
        assert svc._store.stamp_serve_state.call_args.kwargs["serve_status"] == "not_served"

    def test_reopen_is_blocked_while_a_serve_runs(self):
        svc, _, _ = _make_svc(status="PUBLISHED")
        ServeRun._claim("acme", "2")
        try:
            with pytest.raises(ConflictError):
                self._reopen(svc)
        finally:
            ServeRun._release("acme", "2")

    def test_drop_served_removes_the_graph_from_the_serve_store(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        svc._store.stamp_serve_state.return_value = (True, "")
        info["serve_config"] = {"backend": "lakebase", "overrides": {}}
        store = MagicMock()
        with (
            patch("back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")),
            patch("back.objects.registry.schedule.TaskContext.load_domain_headless",
                  return_value=(MagicMock(), "2")),
            patch("back.objects.digitaltwin.models.DomainSnapshot", return_value=MagicMock()),
            patch("back.core.helpers.effective_graph_name", return_value="G_V2"),
            patch("back.core.graphdb.GraphDBFactory.GraphDBFactory.get_serve_store",
                  return_value=store),
        ):
            self._reopen(svc, drop_served=True)
        store.drop_table.assert_called_once_with("G_V2")

    def test_drop_served_failure_does_not_block_the_reopen(self):
        svc, info, _ = _make_svc(status="PUBLISHED")
        svc._store.stamp_serve_state.return_value = (True, "")
        info["serve_config"] = {"backend": "neo4j", "overrides": {"connection": "p"}}
        with patch("back.core.helpers.get_databricks_host_and_token", side_effect=RuntimeError("x")):
            assert self._reopen(svc, drop_served=True)["status"] == "DRAFT"


class TestServeBusinessRulesPublication:
    def test_lakehouse_virtual_with_selected_rules_runs_async_serve(self, svc_pair):
        svc, info, _ = svc_pair
        cfg = {
            "backend": "lakehouse",
            "overrides": {},
            "business_rules": {"if_then": ["RuleA"], "sparql": []},
        }
        with patch.object(ServeRun, "start_async", return_value="task-rules") as start, patch(
            "back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")
        ):
            out = _publish(svc, serve_config=cfg)
        assert out["serve_task_id"] == "task-rules"
        assert info["status"] == "IN-REVIEW"
        assert start.call_args.kwargs["business_rules"] == {
            "if_then": ["RuleA"],
            "sparql": [],
            "tbox": False,
            "graph": False,
        }

    def test_detail_fields_expose_available_rules_and_editable_flag(self):
        data = {
            "ontology": {
                "if_then_rules": [{"name": "R1", "description": "desc", "enabled": True}],
                "sparql_rules": [{"name": "S1", "description": "sdesc", "enabled": False}],
            }
        }
        fields = _sp.ServePublication.detail_fields(
            {"graph_backend": "lakebase"}, "PUBLISHED", "acme", "2", True, data=data
        )
        assert fields["available_business_rules"]["if_then"] == [
            {"name": "R1", "description": "desc", "enabled": True}
        ]
        assert fields["available_business_rules"]["sparql"] == [
            {"name": "S1", "description": "sdesc", "enabled": False}
        ]
        assert "owlrl_available" in fields["available_business_rules"]
        assert fields["available_business_rules"]["object_properties_count"] == 0
        assert fields["can_edit_serve_rules"] is False

        draft_fields = _sp.ServePublication.detail_fields(
            {"graph_backend": "lakebase"}, "DRAFT", "acme", "2", True, data=data
        )
        assert draft_fields["can_edit_serve_rules"] is True

    def test_detail_fields_overlays_unsaved_draft_rules_and_legacy_swrl_key(self):
        legacy_data = {"ontology": {"swrl_rules": [{"name": "LegacyRule", "description": ""}]}}
        legacy_fields = _sp.ServePublication.detail_fields(
            {"graph_backend": "lakebase"}, "PUBLISHED", "acme", "2", True, data=legacy_data
        )
        assert legacy_fields["available_business_rules"]["if_then"] == [
            {"name": "LegacyRule", "description": "", "enabled": True}
        ]

        session_domain = SimpleNamespace(
            domain_folder="acme",
            current_version="2",
            if_then_rules=[{"name": "LocalR1", "description": "d1"}],
            sparql_rules=[{"name": "LocalS1", "description": "d2"}],
        )
        with patch.object(_sp, "get_domain", return_value=session_domain):
            draft_fields = _sp.ServePublication.detail_fields(
                {"graph_backend": "lakebase"}, "DRAFT", "acme", "2", True,
                data={"ontology": {}}, session_mgr=MagicMock(),
            )
        assert draft_fields["available_business_rules"]["if_then"] == [
            {"name": "LocalR1", "description": "d1", "enabled": True}
        ]
        assert draft_fields["available_business_rules"]["sparql"] == [
            {"name": "LocalS1", "description": "d2", "enabled": True}
        ]

    def test_detail_fields_reads_versioned_registry_document_in_review(self):
        versioned_doc = {
            "info": {"name": "finance"},
            "versions": {
                "2": {
                    "ontology": {
                        "if_then_rules": [{"name": "Simple1", "description": "d1", "enabled": True}],
                        "sparql_rules": [{"name": "Complex1", "description": "d2", "enabled": True}],
                    }
                }
            },
        }
        fields = _sp.ServePublication.detail_fields(
            {"graph_backend": "lakebase"}, "IN-REVIEW", "finance", "2", True, data=versioned_doc
        )
        assert fields["available_business_rules"]["if_then"] == [
            {"name": "Simple1", "description": "d1", "enabled": True}
        ]
        assert fields["available_business_rules"]["sparql"] == [
            {"name": "Complex1", "description": "d2", "enabled": True}
        ]

    def test_update_serve_rules_persists_to_registry_and_session(self):
        svc = MagicMock()
        svc._store.write_version.return_value = (True, "ok")
        data = {"info": {"build_mode": "view", "serve_config": {"backend": "lakebase", "overrides": {}}}}
        session_domain = MagicMock()
        session_domain.domain_folder = "contactcenter"
        session_domain.current_version = 4  # int vs str version match
        session_domain.info = {"build_mode": "view", "serve_config": {"backend": "lakebase", "overrides": {}}}

        with (
            patch.object(ServeRun, "is_active", return_value=False),
            patch.object(_sp, "get_domain", return_value=session_domain),
        ):
            cleaned = _sp.ServePublication.update_serve_rules(
                svc,
                MagicMock(),
                "contactcenter",
                "4",
                data,
                {"tbox": True, "graph": True, "if_then": ["R1"], "sparql": ["S1"]},
            )

        expected = {"if_then": ["R1"], "sparql": ["S1"], "tbox": True, "graph": True}
        assert cleaned == expected
        # Persisted in registry document
        svc._store.write_version.assert_called_once()
        written_data = svc._store.write_version.call_args.args[2]
        assert written_data["info"]["serve_config"]["business_rules"] == expected
        # Synced into active session and saved
        assert session_domain.info["serve_config"]["business_rules"] == expected
        session_domain.save.assert_called_once()


class TestServeRefreshPlan:
    def _plan(self, svc, domain, **kw):
        with (
            patch.multiple(_rs, get_domain=MagicMock(return_value=domain)),
            patch.multiple(_sp, get_domain=MagicMock(return_value=domain)),
            patch.object(_rs.RegistryService, "from_context", return_value=svc),
            patch("back.core.helpers.get_databricks_host_and_token", return_value=("h", "t")),
            patch("back.objects.digitaltwin.models.DomainSnapshot", MagicMock()),
            patch.object(
                ServePipeline, "refresh_plan",
                return_value={"incremental": True, "first_load": True},
            ) as plan,
        ):
            out = ReviewService.serve_refresh_plan(
                MagicMock(), MagicMock(), "acme", "2",
                user_role=kw.get("role", ROLE_ADMIN), user_domain_role=ROLE_NONE,
            )
        return out, plan

    def _svc(self, backend):
        svc, info, _ = _make_svc(status="PUBLISHED")
        info["serve_config"] = {"backend": backend, "overrides": {}}
        return svc

    def test_loaded_lakebase_version_reads_the_plan(self):
        domain = MagicMock(domain_folder="acme", current_version="2", info={})
        out, plan = self._plan(self._svc("lakebase"), domain)
        assert out["incremental"] is True
        plan.assert_called_once()

    def test_other_loaded_version_has_no_refresh_choice(self):
        domain = MagicMock(domain_folder="acme", current_version="3", info={})
        out, plan = self._plan(self._svc("lakebase"), domain)
        assert out["incremental"] is False
        plan.assert_not_called()

    def test_neo4j_target_has_no_refresh_choice(self):
        domain = MagicMock(domain_folder="acme", current_version="2", info={})
        out, plan = self._plan(self._svc("neo4j"), domain)
        assert out["incremental"] is False
        plan.assert_not_called()
