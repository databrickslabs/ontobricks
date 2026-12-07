"""API contracts for source-safe materialized inference purging."""

from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.unit

MODULE = "api.routers.internal.dtwin"


@pytest.fixture
def api_client():
    from shared.fastapi.main import app

    return TestClient(app, raise_server_exceptions=False)


def test_purge_starts_a_background_task(api_client):
    started = []

    class _Thread:
        def __init__(self, target, daemon):
            self.target = target

        def start(self):
            started.append(self.target)

    with (
        patch(f"{MODULE}.get_domain", return_value=MagicMock()),
        patch(f"{MODULE}.DomainSnapshot", return_value="snap"),
        patch("threading.Thread", _Thread),
        patch(f"{MODULE}.DigitalTwin.run_purge_overrides_task") as run,
    ):
        response = api_client.delete("/dtwin/reasoning/inferred")
        assert response.status_code == 200
        body = response.json()
        assert body["success"] is True and body["task_id"]
        run.assert_not_called()
        started[0]()

    assert run.call_args.args[1] == body["task_id"]
    assert run.call_args.args[3] == "snap"


class TestPurgeOverridesTask:
    @staticmethod
    def _run(store):
        from back.objects.digitaltwin.TwinBackgroundTasks import TwinBackgroundTasks

        tm = MagicMock()
        with (
            patch("back.core.graphdb.get_graphdb", return_value=store) as get_graphdb,
            patch("back.core.helpers.effective_graph_name", return_value="sales_V3"),
        ):
            TwinBackgroundTasks.run_purge_overrides_task(tm, "t1", None, MagicMock())
        return tm, get_graphdb

    def test_purges_on_the_write_store_and_reports_the_count(self):
        """The read store may sit on a Lakehouse/RT warehouse, which rejects DML."""
        store = MagicMock()
        store.purge_materialized_triples.return_value = 23
        tm, get_graphdb = self._run(store)

        assert get_graphdb.call_args.kwargs["for_write"] is True
        store.purge_materialized_triples.assert_called_once_with("sales_V3")
        assert tm.complete_task.call_args.kwargs["result"] == {
            "graph_name": "sales_V3",
            "purged_count": 23,
        }
        tm.fail_task.assert_not_called()

    def test_unsafe_backend_fails_the_task(self):
        store = MagicMock()
        store.purge_materialized_triples.side_effect = NotImplementedError("unsafe")
        tm, _ = self._run(store)

        assert "cannot safely purge overrides" in tm.fail_task.call_args.args[1]
        tm.complete_task.assert_not_called()

    def test_warehouse_error_fails_the_task(self):
        store = MagicMock()
        store.purge_materialized_triples.side_effect = RuntimeError("DELETE rejected")
        tm, _ = self._run(store)

        assert "DELETE rejected" in tm.fail_task.call_args.args[1]

    def test_missing_backend_fails_the_task(self):
        tm, _ = self._run(None)

        assert "not configured" in tm.fail_task.call_args.args[1]


def test_materialized_inference_status_returns_live_count(api_client):
    store = MagicMock()
    store.supports_materialized_inference_purge = True
    store.get_inferred_triple_count.return_value = 31

    with (
        patch(f"{MODULE}.get_domain", return_value=MagicMock()),
        patch(f"{MODULE}.get_graphdb", return_value=store),
        patch(f"{MODULE}.effective_graph_name", return_value="sales_V3"),
    ):
        response = api_client.get("/dtwin/reasoning/inferred")

    assert response.status_code == 200
    assert response.json() == {
        "success": True,
        "graph_name": "sales_V3",
        "materialized_inference_count": 31,
        "purge_supported": True,
        "reasoning": {
            "last_run": None,
            "inferred_count": 31,
            "inferred_triples": [],
        },
    }
    store.get_inferred_triple_count.assert_called_once_with("sales_V3")


def test_materialized_inference_status_returns_na_for_unsafe_backend(api_client):
    store = MagicMock()
    store.supports_materialized_inference_purge = False

    with (
        patch(f"{MODULE}.get_domain", return_value=MagicMock()),
        patch(f"{MODULE}.get_graphdb", return_value=store),
        patch(f"{MODULE}.effective_graph_name", return_value="sales_V3"),
    ):
        response = api_client.get("/dtwin/reasoning/inferred")

    assert response.status_code == 200
    assert response.json()["materialized_inference_count"] is None
    assert response.json()["purge_supported"] is False
    store.get_inferred_triple_count.assert_not_called()
