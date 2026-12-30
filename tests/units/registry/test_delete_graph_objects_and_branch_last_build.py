"""#394: graph cleanup on delete, and versions that were never built.

Matching runs against the real Delta naming helpers. Only the Unity Catalog
listing and the DROP call are faked.
"""

from __future__ import annotations

import importlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.objects.digitaltwin.cache.TwinStoreCache import TwinStoreCache
from back.objects.domain.Domain import Domain
from back.objects.domain.settings.graphengine.GraphEngineSettings import (
    GraphEngineSettings,
)
from back.objects.domain.settings.RegistryDomainSettings import RegistryDomainSettings
from back.objects.registry import RegistryService
from back.objects.session.DomainSession import DomainSession

pytestmark = pytest.mark.unit

_ss = importlib.import_module("back.objects.domain.settings.SettingsService")

ACME_V1 = {"triplestore_acme_V1", "triplestore_acme_V1_data", "graph_metrics_acme_1"}
ACME_V2 = {
    "triplestore_acme_V2",
    "triplestore_acme_V2_graph",
    "graph_metrics_acme_2",
    "graph_metrics_acme_2_summary",
}
# Similar names that belong to other contexts and must never be selected.
OTHERS = {
    "triplestore_acme_corp_V2",
    "triplestore_acme_2_V1",
    "triplestore_acme_v2_V1",
    "triplestore_other_V2",
    "graph_metrics_acme_corp_2",
    "graph_metrics_acme_2_1",
    "graph_metrics_other_2",
    "customers",
}
ACME_V20 = {"triplestore_acme_V20", "graph_metrics_acme_20"}


@pytest.fixture
def catalog(monkeypatch):
    names = sorted(ACME_V1 | ACME_V2 | ACME_V20 | OTHERS)
    tables = [
        {"name": n, "full_name": f"cat.sch.{n}", "table_type": "MANAGED"}
        for n in names
    ]
    monkeypatch.setattr(
        "back.core.graphdb.delta.objects.fetch_uc_schema_tables",
        lambda _catalog, _schema: tables,
    )
    monkeypatch.setattr(
        _ss.SettingsService,
        "_resolve_context",
        staticmethod(
            lambda *_a: (None, "", "", {"catalog": "cat", "schema": "sch"})
        ),
    )
    return SimpleNamespace(analytics_job_output_schema="")


def _listed(settings, name, version=""):
    result = RegistryDomainSettings.list_domain_graph_objects_result(
        name, MagicMock(), settings, version=version
    )
    return {o["name"] for o in result["objects"]}


def test_version_listing_selects_exactly_that_version(catalog):
    assert _listed(catalog, "acme", "2") == ACME_V2


def test_context_listing_selects_all_its_versions_and_no_other_context(catalog):
    assert _listed(catalog, "acme") == ACME_V1 | ACME_V2 | ACME_V20


def test_unknown_context_selects_nothing(catalog):
    assert _listed(catalog, "missing") == set()
    assert _listed(catalog, "missing", "2") == set()


def _delete_context(settings, **kwargs):
    svc = MagicMock()
    svc.cfg.is_configured = True
    svc.delete_domain.return_value = []
    with (
        patch.object(_ss, "get_domain", return_value=MagicMock()),
        patch.object(_ss.RegistryService, "from_context", return_value=svc),
        patch.object(RegistryDomainSettings, "_delete_github_mirror"),
    ):
        return RegistryDomainSettings.delete_registry_domain_result(
            "acme", MagicMock(), settings, **kwargs
        )


def test_delete_context_keeps_graph_objects_by_default(catalog):
    with patch.object(GraphEngineSettings, "graph_engine_drop_uc_object_result") as drop:
        result = _delete_context(catalog)
    assert result["success"] is True
    drop.assert_not_called()


def test_delete_context_drops_only_its_objects_and_reports_failures(catalog):
    attempted = []

    def _drop(full_name, *_args):
        attempted.append(full_name.rsplit(".", 1)[-1])
        if full_name.endswith("triplestore_acme_V2"):
            raise RuntimeError("permission denied")

    with patch.object(
        GraphEngineSettings, "graph_engine_drop_uc_object_result", side_effect=_drop
    ):
        result = _delete_context(catalog, delete_graph_objects=True)

    assert set(attempted) == ACME_V1 | ACME_V2 | ACME_V20
    assert len(result["graph_objects_errors"]) == 1
    assert "triplestore_acme_V2" in result["graph_objects_errors"][0]
    assert "failed to drop 1" in result["message"]


def _session():
    manager = MagicMock()
    manager.get.return_value = None
    session = DomainSession(manager)
    session.info["name"] = "Acme"
    session.domain_folder = "acme"
    session.current_version = "1"
    session.last_build = "2026-11-10T10:00:00Z"
    session.triplestore["stats"] = {"status": {"has_data": True}}
    session.triplestore["build_last_update"] = "2026-11-10"
    return session


def test_branching_clears_build_state_in_session_and_registry():
    session = _session()
    svc = MagicMock()
    svc.cfg = SimpleNamespace(catalog="c", schema="s", volume="v")
    svc.write_version.return_value = (True, "")
    svc.copy_version_documents.return_value = (0, [])
    domain = Domain.__new__(Domain)
    domain._s = session
    with (
        patch.object(
            DomainSession, "registry", {"catalog": "c", "schema": "s", "volume": "v"}
        ),
        patch.object(DomainSession, "is_active_version", True),
    ):
        result = domain.create_new_domain_version(svc)

    assert result["new_version"] == "2"
    assert json.loads(svc.write_version.call_args.args[2])["info"]["last_build"] == ""
    # The next save exports the session, so it must be clean as well.
    assert session.last_build == ""
    assert session.export_for_save()["info"]["last_build"] == ""
    assert "stats" not in session.triplestore
    assert "build_last_update" not in session.triplestore


@pytest.mark.parametrize(
    "session_build, registry_reply, expected",
    [
        ("", (True, {"info": {"last_build": ""}}, ""), True),
        ("", (True, {"info": {"last_build": "2026-12-01"}}, ""), False),
        ("", (False, {}, "unavailable"), False),
        ("2026-12-01", (True, {"info": {}}, ""), False),
    ],
)
def test_never_built_is_confirmed_by_the_registry(
    session_build, registry_reply, expected
):
    domain = SimpleNamespace(
        domain_folder="acme", current_version="2", last_build=session_build
    )
    svc = MagicMock()
    svc.read_version.return_value = registry_reply
    with patch.object(RegistryService, "from_context", return_value=svc):
        assert TwinStoreCache(domain).is_confirmed_never_built(None) is expected


@pytest.mark.parametrize("never_built, has_data", [(True, False), (False, True)])
async def test_leftover_rows_do_not_make_an_unbuilt_version_look_built(
    never_built, has_data
):
    store = MagicMock()
    store.table_exists.return_value = True
    store.get_status.return_value = {"count": 42, "has_data": True}
    domain = SimpleNamespace(triplestore={}, info={"name": "Acme"})

    async def _inline(fn, *args):
        return fn(*args)

    with (
        patch("back.core.helpers.run_blocking", _inline),
        patch("back.core.helpers.effective_view_table", return_value="c.s.v"),
        patch("back.core.helpers.effective_graph_query_table", return_value="c.s.g"),
        patch("back.core.graphdb.get_graphdb", return_value=store),
        patch.object(
            TwinStoreCache, "is_confirmed_never_built", return_value=never_built
        ),
    ):
        status = await TwinStoreCache(domain).fetch_graph_triplestore_status(None)

    assert status["has_data"] is has_data
    assert status["count"] == (42 if has_data else 0)


def test_scheduled_build_of_published_version_does_not_mark_draft_as_built():
    domain = SimpleNamespace(
        domain_folder="acme", info={"status": "DRAFT"}, last_build="", save=MagicMock()
    )
    with patch("back.objects.registry.get_scheduler") as scheduler:
        TwinStoreCache(domain).sync_last_build_from_schedule(None)
    scheduler.assert_not_called()
    assert domain.last_build == ""
