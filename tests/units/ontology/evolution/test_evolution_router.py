"""Evolve router guards: feature flag, explicit folder, middleware classification."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from api.routers.internal import evolution as router_module
from back.core.errors import ConflictError, ValidationError

pytestmark = pytest.mark.unit


def _settings(enabled=True):
    """Settings stub; the toggle itself is stubbed by the autouse fixture below."""
    return SimpleNamespace(evolution_enabled=enabled)


@pytest.fixture(autouse=True)
def _toggle(monkeypatch):
    """The Settings → Global toggle, driven by the stub's ``evolution_enabled``."""
    monkeypatch.setattr(
        router_module,
        "resolve_evolution_enabled",
        lambda settings: bool(getattr(settings, "evolution_enabled", False)),
    )


@pytest.fixture
def loaded(monkeypatch):
    domain = SimpleNamespace(
        domain_folder="EvoSupplyChain", info={"graph_backend": "databricks"}
    )
    monkeypatch.setattr(router_module, "get_domain", lambda _mgr: domain)
    monkeypatch.setattr(
        router_module.RegistryService,
        "from_context",
        staticmethod(lambda d, s: SimpleNamespace(store=object())),
    )
    return domain


def test_disabled_feature_is_refused(loaded):
    with pytest.raises(ValidationError):
        router_module._service(object(), _settings(False), "EvoSupplyChain")


def test_folder_must_match_loaded_context(loaded):
    with pytest.raises(ConflictError):
        router_module._service(object(), _settings(), "OtherDomain")


def test_folder_is_required(loaded):
    with pytest.raises(ValidationError):
        router_module._service(object(), _settings(), "")


def test_matching_folder_builds_a_service(loaded):
    svc = router_module._service(object(), _settings(), "EvoSupplyChain")
    assert svc.folder == "EvoSupplyChain"


async def test_capabilities_report_backend_support(loaded):
    out = await router_module.capabilities(session_mgr=object(), settings=_settings())
    assert out["execution_supported"] is True
    assert out["operations"] == ["add_relationship", "set_relationship_mapping"]
    loaded.info["graph_backend"] = "neo4j"
    out = await router_module.capabilities(session_mgr=object(), settings=_settings())
    assert out["execution_supported"] is False


async def test_capabilities_report_the_settings_toggle(loaded):
    off = await router_module.capabilities(
        session_mgr=object(), settings=_settings(False)
    )
    on = await router_module.capabilities(session_mgr=object(), settings=_settings())
    assert off["enabled"] is False
    assert on["enabled"] is True


class TestMiddlewareClassification:
    def test_evolution_is_domain_scoped(self):
        from shared.fastapi.main import _DOMAIN_SCOPED_PREFIXES

        assert "/evolution/" in _DOMAIN_SCOPED_PREFIXES

    @pytest.mark.parametrize("method", ["POST", "PATCH", "DELETE"])
    def test_evolution_writes_are_not_status_gated(self, method):
        # Evolve runs against PUBLISHED parents and never edits them.
        from shared.fastapi.main import _is_status_gated_edit

        assert not _is_status_gated_edit("/evolution/runs", method)

    def test_mutating_routes_require_builder(self):
        guarded = {
            (route.path, tuple(sorted(route.methods)))
            for route in router_module.router.routes
            if route.dependencies
        }
        assert ("/evolution/runs", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}/intent", ("PATCH",)) in guarded
        assert ("/evolution/runs/{run_id}/cancel", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}", ("DELETE",)) in guarded
        assert ("/evolution/runs/{run_id}/assess", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}/proposal", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}/evaluate", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}/accept", ("POST",)) in guarded
        assert ("/evolution/runs/{run_id}/cleanup", ("POST",)) in guarded


class _Request:
    def __init__(self, body):
        self._body = body
        self.state = SimpleNamespace(user_email="a@x")
        self.headers = {}

    async def json(self):
        return self._body


@pytest.fixture
def wired(monkeypatch):
    """Router handlers on the in-memory world; workers collected, not started."""
    from tests.fixtures.evolution.memory_graph import memory_query_factory
    from tests.fixtures.evolution.memory_probe import MemorySourceProbe
    from tests.units.ontology.evolution.test_evaluation import (
        ACME,
        FakeGraphBuilder,
        _proposed,
        _world,
    )

    svc, _evaluator, probe, registry, log = _world()
    session_domain = SimpleNamespace(
        domain_folder="EvoSupplyChain",
        settings={"registry": {"catalog": "cat", "schema": "reg"}},
        delta={"catalog": "cat", "schema": "reg"},
    )
    spawned = []
    monkeypatch.setattr(router_module, "_service", lambda m, s, f: svc)
    monkeypatch.setattr(router_module, "_probe", lambda m, s: MemorySourceProbe())
    monkeypatch.setattr(router_module, "get_domain", lambda m: session_domain)
    monkeypatch.setattr(
        router_module,
        "_candidate_builder",
        lambda m, s: router_module.CandidateBuilder(
            None,
            {"registry": {"catalog": "cat", "schema": "reg"}},
            builder_factory=lambda d: FakeGraphBuilder(d, log),
        ),
    )
    real = router_module.EvaluationService
    monkeypatch.setattr(
        router_module,
        "EvaluationService",
        lambda *a, **k: real(*a, query_factory=memory_query_factory()),
    )
    monkeypatch.setattr(router_module, "_spawn", spawned.append)
    run = _proposed(svc, probe, ACME)
    return SimpleNamespace(
        svc=svc, run=run, spawned=spawned, registry=registry, log=log
    )


@pytest.fixture(autouse=True)
def _no_sweep_in_flight():
    router_module._SWEEPS_IN_FLIGHT.clear()
    yield
    router_module._SWEEPS_IN_FLIGHT.clear()


@pytest.fixture(autouse=True)
def _credentials(monkeypatch):
    from back.core.helpers.DatabricksHelpers import DatabricksHelpers

    monkeypatch.setattr(
        DatabricksHelpers,
        "get_triplestore_sql_credentials",
        staticmethod(lambda d, s: ("https://h", "", "wh")),
    )


async def test_evaluate_accept_results_and_delete(wired):
    body = {
        "domain": "EvoSupplyChain",
        "revision": wired.run["revision"],
        "expected_ids": ["O1", "O3", "O5"],
    }
    out = await router_module.evaluate(
        wired.run["id"], _Request(body), session_mgr=object(), settings=_settings()
    )
    assert out["run"]["status"] == "RUNNING"
    (work,) = wired.spawned
    work()
    assert len(wired.spawned) == 2  # the heartbeat ticker was started
    run = wired.svc.get_run(wired.run["id"])
    assert run["evaluation"]["decision"] == "PASS"

    res = await router_module.results(
        run["id"], domain="EvoSupplyChain", session_mgr=object(), settings=_settings()
    )
    assert len(res["results"]) == 2

    accepted = await router_module.accept(
        run["id"],
        _Request({"domain": "EvoSupplyChain", "revision": run["revision"]}),
        session_mgr=object(),
        settings=_settings(),
    )
    assert accepted["version"] == "2" and accepted["created"]

    cleaned = await router_module.cleanup(
        run["id"],
        _Request({"domain": "EvoSupplyChain"}),
        session_mgr=object(),
        settings=_settings(),
    )
    assert len(cleaned["dropped"]) == 12
    assert wired.svc.get_run(run["id"])["status"] == "ACCEPTED"

    other = wired.svc.create_run(
        "1", run["intent"], question="q", owner="o", idempotency_key="other"
    )
    other = wired.svc.update(
        other["id"], other["revision"], {"manifest": run["manifest"]}
    )
    gone = await router_module.delete_run(
        other["id"], domain="EvoSupplyChain", session_mgr=object(), settings=_settings()
    )
    assert gone["deleted"] is True and len(gone["dropped"]) == 12


def test_worker_heartbeat_ticks_until_the_work_ends(monkeypatch):
    beats = []
    svc = SimpleNamespace(heartbeat=lambda run_id: beats.append(run_id))
    evaluator = SimpleNamespace(execute=lambda run_id: None)
    started = []
    monkeypatch.setattr(router_module, "_spawn", started.append)
    monkeypatch.setattr(router_module, "HEARTBEAT_EVERY_S", 0)
    work = router_module._evaluation_worker(evaluator, svc, "r1")
    work()
    (beat,) = started
    beat()  # the stop event is already set once the work finished
    assert beats == []


def test_probe_runs_as_the_caller(monkeypatch):
    """The probe client comes from the on-behalf-of helper, never the app client."""
    from back.core.helpers.DatabricksHelpers import DatabricksHelpers

    seen = {}

    class Client:
        class sql:
            @staticmethod
            def execute_query(sql, statement_timeout_s=None):
                return [{"column_name": "a", "data_type": "string"}]

    def data_plane(domain, settings):
        seen["called"] = True
        return Client()

    monkeypatch.setattr(
        DatabricksHelpers, "get_data_plane_client", staticmethod(data_plane)
    )
    monkeypatch.setattr(router_module, "get_domain", lambda m: object())
    probe = router_module._probe(object(), _settings())
    assert seen["called"] is True
    assert probe.columns("c.s.t") == {"a": "string"}


class TestAssistantRoutes:
    def test_suggest_route_requires_builder(self):
        guarded = {
            (route.path, tuple(sorted(route.methods)))
            for route in router_module.router.routes
            if route.dependencies
        }
        assert ("/evolution/intent/suggest", ("POST",)) in guarded

    def test_assistant_reads_pages_as_the_caller(self, monkeypatch, loaded):
        from back.core.helpers.DatabricksHelpers import DatabricksHelpers

        pages = SimpleNamespace(get_page=lambda name: {"body": ""})
        seen = []
        monkeypatch.setattr(
            router_module, "require_domain_llm", lambda d, s: ("h", "t", "e", "")
        )
        monkeypatch.setattr(
            DatabricksHelpers,
            "get_data_plane_client",
            staticmethod(
                lambda d, s: seen.append(d) or SimpleNamespace(knowledge_pages=pages)
            ),
        )
        assistant = router_module._assistant(object(), _settings(), object())
        assert seen == [loaded] and assistant._fetch_page == pages.get_page
        monkeypatch.setattr(
            DatabricksHelpers, "get_data_plane_client", staticmethod(lambda d, s: None)
        )
        with pytest.raises(ValidationError):
            router_module._assistant(object(), _settings(), object())

    async def test_suggest_and_agent_proposal_dispatch(self, wired, monkeypatch):
        calls = []
        fake = SimpleNamespace(
            suggest_intent=lambda v, q: calls.append(("intent", v, q))
            or {"intent": {}},
            propose=lambda pipe, rid, rev: calls.append(("propose", rid, rev))
            or {"id": rid},
        )
        monkeypatch.setattr(router_module, "_assistant", lambda m, s, svc: fake)
        out = await router_module.suggest_intent(
            _Request(
                {"domain": "EvoSupplyChain", "parent_version": "1", "question": "q"}
            ),
            session_mgr=object(),
            settings=_settings(),
        )
        assert out == {"suggestion": {"intent": {}}}
        with pytest.raises(ValidationError):
            await router_module.suggest_intent(
                _Request({"domain": "EvoSupplyChain", "question": "q"}),
                session_mgr=object(),
                settings=_settings(),
            )
        out = await router_module.propose(
            wired.run["id"],
            _Request({"domain": "EvoSupplyChain", "revision": 3, "source": "agent"}),
            session_mgr=object(),
            settings=_settings(),
        )
        assert calls[-1] == ("propose", wired.run["id"], 3)

    async def test_select_switches_alternative(self, wired):
        run = wired.svc.get_run(wired.run["id"])
        out = await router_module.propose(
            run["id"],
            _Request(
                {"domain": "EvoSupplyChain", "revision": run["revision"], "selected": 0}
            ),
            session_mgr=object(),
            settings=_settings(),
        )
        assert out["run"]["proposal"]["selected"] == 0

    async def test_create_run_keeps_the_suggestion_source(self, wired):
        run = wired.svc.get_run(wired.run["id"])
        out = await router_module.create_run(
            _Request(
                {
                    "domain": "EvoSupplyChain",
                    "parent_version": "1",
                    "intent": run["intent"],
                    "idempotency_key": "with-suggestion",
                    "suggestion": {"intent": run["intent"]},
                }
            ),
            session_mgr=object(),
            settings=_settings(),
        )
        assert out["run"]["manifest"]["intent_source"]["kind"] == "agent"

    async def test_capabilities_report_the_assistant(self, loaded):
        out = await router_module.capabilities(
            session_mgr=object(), settings=_settings()
        )
        assert out["assistant"] is False
        loaded.info["llm_endpoint"] = "databricks-claude-sonnet-5-5"
        out = await router_module.capabilities(
            session_mgr=object(), settings=_settings()
        )
        assert out["assistant"] is True


async def test_reads_sweep_arm_graphs_a_dead_worker_left(wired):
    from back.objects.ontology.evolution import CandidateBuilder

    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    run = wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "RUNNING", "manifest": {**run["manifest"], "builds": planned}},
    )
    wired.svc.INTERRUPTED_AFTER_S = -1
    assert CandidateBuilder.owned_relations(planned)
    out = await router_module.get_run(
        run["id"], domain="EvoSupplyChain", session_mgr=object(), settings=_settings()
    )
    assert out["run"]["status"] == "INTERRUPTED"
    # The read returned without dropping anything; the sweep runs in the background.
    assert not [e for e in wired.log if e[0] == "drop"]
    assert len(wired.spawned) == 1
    wired.spawned.pop()()
    assert ("drop", planned[0]["data_table"], "table") in wired.log
    swept = wired.svc.get_run(run["id"])
    assert swept["manifest"]["dropped"] == [planned[0]["data_table"]]


async def test_a_failing_sweep_does_not_fail_the_read(wired, monkeypatch):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "INTERRUPTED", "manifest": {**run["manifest"], "builds": planned}},
    )

    def boom(*_a, **_k):
        raise RuntimeError("warehouse stopped")

    monkeypatch.setattr(router_module, "_candidate_builder", boom)
    out = await router_module.list_runs(
        domain="EvoSupplyChain",
        parent_version=None,
        session_mgr=object(),
        settings=_settings(),
    )
    assert out["runs"]


async def test_list_runs_skips_sweep_when_nothing_is_interrupted(wired, monkeypatch):
    builder_calls = []
    monkeypatch.setattr(
        router_module, "_candidate_builder", lambda *a: builder_calls.append(1)
    )
    list_calls = []
    orig_list = wired.svc.list_runs

    def spy_list(*a, **k):
        list_calls.append(1)
        return orig_list(*a, **k)

    monkeypatch.setattr(wired.svc, "list_runs", spy_list)
    out = await router_module.list_runs(
        domain="EvoSupplyChain",
        parent_version=None,
        session_mgr=object(),
        settings=_settings(),
    )
    assert out["runs"]
    assert builder_calls == []
    assert len(list_calls) == 1


async def test_delete_run_keeps_record_as_cleanup_failed_when_drop_fails(
    wired, monkeypatch
):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    run = wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "EVALUATED", "manifest": {**run["manifest"], "builds": planned}},
    )

    class _FailingDropBuilder:
        def data_table_fqn(self):
            return "cat.reg.triplestore_x_V1_data"

        def drop_relation(self, fqn, *, kind="table", strict=False):
            raise RuntimeError("warehouse unreachable")

    monkeypatch.setattr(
        router_module,
        "_candidate_builder",
        lambda m, s: router_module.CandidateBuilder(
            None,
            {"registry": {"catalog": "cat", "schema": "reg"}},
            builder_factory=lambda d: _FailingDropBuilder(),
        ),
    )
    out = await router_module.delete_run(
        run["id"], domain="EvoSupplyChain", session_mgr=object(), settings=_settings()
    )
    assert out["deleted"] is False
    assert out["relations_left"] == [planned[0]["data_table"]]
    kept = wired.svc.get_run(run["id"])
    assert kept["status"] == "CLEANUP_FAILED"
    assert kept["error_code"] == "cleanup_failed"
    assert kept["manifest"]["relations_left"] == [planned[0]["data_table"]]


async def test_delete_run_refuses_running_before_dropping(wired):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "RUNNING", "manifest": {**run["manifest"], "builds": planned}},
    )
    with pytest.raises(ConflictError):
        await router_module.delete_run(
            run["id"],
            domain="EvoSupplyChain",
            session_mgr=object(),
            settings=_settings(),
        )
    assert wired.log == []


@pytest.mark.parametrize("bad_revision", ["abc", True, 1.5, -1, [], {}])
async def test_invalid_revision_returns_422_across_endpoints(wired, bad_revision):
    run_id = wired.run["id"]
    base = {"domain": "EvoSupplyChain", "revision": bad_revision}
    calls = [
        router_module.update_intent(
            run_id, _Request({**base, "intent": {}}), object(), _settings()
        ),
        router_module.cancel_run(run_id, _Request(base), object(), _settings()),
        router_module.assess_run(run_id, _Request(base), object(), _settings()),
        router_module.propose(run_id, _Request(base), object(), _settings()),
        router_module.evaluate(run_id, _Request(base), object(), _settings()),
        router_module.accept(run_id, _Request(base), object(), _settings()),
    ]
    for coro in calls:
        with pytest.raises(ValidationError) as exc_info:
            await coro
        assert exc_info.value.status_code == 422


async def test_invalid_selected_returns_422(wired):
    with pytest.raises(ValidationError) as exc_info:
        await router_module.propose(
            wired.run["id"],
            _Request(
                {
                    "domain": "EvoSupplyChain",
                    "revision": wired.run["revision"],
                    "selected": "bad",
                }
            ),
            object(),
            _settings(),
        )
    assert exc_info.value.status_code == 422


def test_viewer_cannot_read_runs_or_results():
    from back.core.errors import AuthorizationError
    from back.objects.registry import ROLE_VIEWER

    guarded = {
        (route.path, tuple(sorted(route.methods))): route.dependencies
        for route in router_module.router.routes
    }
    for key in (
        ("/evolution/runs", ("GET",)),
        ("/evolution/runs/{run_id}", ("GET",)),
        ("/evolution/runs/{run_id}/results", ("GET",)),
    ):
        deps = guarded[key]
        assert deps, f"{key} must require builder role"
        req = SimpleNamespace(
            state=SimpleNamespace(user_domain_role=ROLE_VIEWER, user_role="")
        )
        with pytest.raises(AuthorizationError):
            deps[0].dependency(req)


async def test_malformed_json_raises_validation_error():
    import json

    class _BadJsonRequest:
        async def json(self):
            raise json.JSONDecodeError("bad", "{", 1)

    with pytest.raises(ValidationError, match="valid JSON"):
        await router_module._json_object(_BadJsonRequest())


async def test_polling_reads_start_one_sweep_per_folder(wired):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "INTERRUPTED", "manifest": {**run["manifest"], "builds": planned}},
    )
    for _ in range(3):  # the UI polls while the sweep is still running
        await router_module.list_runs(
            domain="EvoSupplyChain",
            parent_version=None,
            session_mgr=object(),
            settings=_settings(),
        )
    assert len(wired.spawned) == 1
    wired.spawned.pop()()  # the sweep ends and releases the folder
    assert router_module._SWEEPS_IN_FLIGHT == set()


async def test_a_failing_background_sweep_releases_the_folder(wired, monkeypatch):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "INTERRUPTED", "manifest": {**run["manifest"], "builds": planned}},
    )
    await router_module.list_runs(
        domain="EvoSupplyChain",
        parent_version=None,
        session_mgr=object(),
        settings=_settings(),
    )

    def boom(*_a, **_k):
        raise RuntimeError("warehouse stopped")

    monkeypatch.setattr(router_module.EvolutionCleanup, "sweep", boom)
    wired.spawned.pop()()
    assert router_module._SWEEPS_IN_FLIGHT == set()


async def test_filtered_list_sweeps_the_filtered_runs(wired):
    run = wired.svc.get_run(wired.run["id"])
    planned = [
        {"arm": "parent", "data_table": "cat.reg.triplestore_x__evo1234abcdp_v1_data"}
    ]
    wired.svc.update(
        run["id"],
        run["revision"],
        {"status": "INTERRUPTED", "manifest": {**run["manifest"], "builds": planned}},
    )
    out = await router_module.list_runs(
        domain="EvoSupplyChain",
        parent_version="1",
        session_mgr=object(),
        settings=_settings(),
    )
    assert not [e for e in wired.log if e[0] == "drop"]
    wired.spawned.pop()()
    assert ("drop", planned[0]["data_table"], "table") in wired.log
    assert wired.svc.get_run(run["id"])["manifest"]["dropped"] == [
        planned[0]["data_table"]
    ]
