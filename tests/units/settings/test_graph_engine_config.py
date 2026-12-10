"""Tests for Graph DB Engine configuration.

Covers: GlobalConfigService get/set graph_engine + graph_engine_config,
SettingsService orchestration, and GraphDBFactory engine resolution.
"""

import importlib
import time
from types import SimpleNamespace

import pytest
from unittest.mock import patch, MagicMock

from back.core.errors import ValidationError
from back.objects.session.GlobalConfigService import GlobalConfigService
from back.objects.registry import RegistryCfg, RegistryService
from back.objects.domain.settings.SettingsService import SettingsService

_svc_module = importlib.import_module("back.objects.domain.settings.SettingsService")
_svc_mod = importlib.import_module("back.objects.session.GlobalConfigService")
_db_auth_mod = importlib.import_module("back.core.databricks.DatabricksAuth")
_uc_pkg = importlib.import_module("back.core.databricks.uc")


REGISTRY_CFG = {"catalog": "cat", "schema": "sch", "volume": "vol"}


def _mock_context():
    return MagicMock(), MagicMock()


# ---------------------------------------------------------------
#  GlobalConfigService – graph_engine selection removed
#
#  The graph backend *selection* (formerly the global ``graph_engine`` /
#  ``triple_store_backend`` keys + get/set helpers) moved to a mandatory
#  per-domain choice — see tests/units/graphdb/delta/
#  test_triple_store_backend_config.py. Only the engine *connection* config
#  (``graph_engine_config``) remains workspace-global and is covered below.
# ---------------------------------------------------------------


class TestGraphEngineSelectionRemovedFromGlobal:

    def test_empty_defaults_have_no_selection_keys(self):
        empty = GlobalConfigService._empty()
        assert "graph_engine" not in empty
        assert "triple_store_backend" not in empty

    def test_no_global_selection_helpers(self):
        svc = GlobalConfigService()
        assert not hasattr(svc, "get_graph_engine")
        assert not hasattr(svc, "set_graph_engine")
        assert not hasattr(svc, "get_triple_store_backend")
        assert not hasattr(svc, "set_triple_store_backend")

    def test_set_graph_engine_config_rejects_bad_schema(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config(
            "h", "t", REGISTRY_CFG, {"schema": "bad-schema!", "database": ""}
        )
        assert not ok
        assert "schema" in msg.lower() or "invalid" in msg.lower()


# ---------------------------------------------------------------
#  GlobalConfigService – stale-while-revalidate (regression)
#
#  Regression for the 2026-05-04 cohort-preview timeout: when the
#  registry backend (Lakebase) momentarily fails on a cache-miss
#  read, the service used to fall back to ``_empty()`` and overwrite
#  the previously-cached config. Every downstream caller then re-hit
#  the slow backend, compounding the outage. The service now keeps
#  the last successful read and serves it on failure.
# ---------------------------------------------------------------


class TestGlobalConfigStaleWhileRevalidate:
    """Backend failures must not blow away the previously-cached config."""

    def _good_cfg(self) -> dict:
        return {
            "warehouse_id": "wh-prod",
            "graph_engine": "lakebase",
            "default_base_uri": "https://example.com",
        }

    def test_serves_stale_cache_on_backend_failure(self):
        svc = GlobalConfigService()
        good = self._good_cfg()

        store_ok = MagicMock()
        store_ok.load_global_config.return_value = good
        store_ok.backend = "lakebase"
        store_fail = MagicMock()
        store_fail.load_global_config.side_effect = RuntimeError("SSL timeout")
        store_fail.backend = "lakebase"

        with patch.object(svc, "_store_for", return_value=store_ok):
            first = svc.load("h", "t", REGISTRY_CFG, force=True)
        assert first == good

        with patch.object(svc, "_store_for", return_value=store_fail):
            stale = svc.load("h", "t", REGISTRY_CFG, force=True)
        assert stale == good
        assert stale is svc._cache

    def test_falls_back_to_empty_when_no_prior_cache(self):
        svc = GlobalConfigService()
        store_fail = MagicMock()
        store_fail.load_global_config.side_effect = RuntimeError("SSL timeout")
        store_fail.backend = "lakebase"

        with patch.object(svc, "_store_for", return_value=store_fail):
            data = svc.load("h", "t", REGISTRY_CFG, force=True)

        assert data == GlobalConfigService._empty()


class TestGlobalConfigFailedLoad:
    """A failed read must not be cached, served, or saved as if it were the config.

    Regression: a Lakebase cold start made one read fail; the empty template
    was then served as the config for the full cache TTL (graph schema and
    branding gone, Graph Chat read the wrong schema), and a save in that
    window would have written the template over the stored config.
    """

    GOOD = {"warehouse_id": "wh", "graph_engine_config": {"lakebase": {"schema": "g"}}}

    @staticmethod
    def _clock(now):
        """Patch ``time`` in the service module's namespace only."""
        return patch.object(_svc_mod, "time", SimpleNamespace(time=lambda: now))

    def _load(self, svc, store, now):
        with patch.object(svc, "_store_for", return_value=store), self._clock(now):
            return svc.load("h", "t", REGISTRY_CFG)

    def _ok_store(self):
        store = MagicMock(backend="lakebase")
        store.load_global_config.return_value = dict(self.GOOD)
        store.save_global_config.return_value = (True, "")
        return store

    @staticmethod
    def _failing_store():
        store = MagicMock(backend="lakebase")
        store.load_global_config.side_effect = RuntimeError("connection refused")
        store.save_global_config.return_value = (True, "")  # a write would succeed
        return store

    def test_failed_read_without_prior_config_serves_the_template(self):
        svc = GlobalConfigService()
        with patch.object(svc, "_store_for", return_value=self._failing_store()):
            assert svc.load("h", "t", REGISTRY_CFG) == GlobalConfigService._empty()

    def test_failed_read_is_not_retried_inside_the_retry_window(self):
        svc = GlobalConfigService()
        fail = self._failing_store()
        self._load(svc, fail, 1000.0)
        self._load(svc, fail, 1005.0)
        assert fail.load_global_config.call_count == 1

    def test_failed_read_is_retried_after_the_retry_window(self):
        svc = GlobalConfigService()
        self._load(svc, self._failing_store(), 1000.0)
        later = 1000.0 + _svc_mod._FAILED_LOAD_RETRY_S + 1
        assert self._load(svc, self._ok_store(), later) == self.GOOD

    def test_failed_read_serves_the_last_good_config_whatever_its_age(self):
        svc = GlobalConfigService()
        self._load(svc, self._ok_store(), 1000.0)
        hours_later = 1000.0 + 6 * 3600
        assert self._load(svc, self._failing_store(), hours_later) == self.GOOD

    def test_graph_engine_config_survives_a_failed_read(self):
        svc = GlobalConfigService()
        self._load(svc, self._ok_store(), 1000.0)
        later = 1000.0 + _svc_mod._CACHE_TTL + 1
        fail = self._failing_store()
        with patch.object(svc, "_store_for", return_value=fail), self._clock(later):
            cfg = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)
        assert cfg["lakebase"]["schema"] == "g"

    def test_invalidate_keeps_the_last_good_config_as_fallback(self):
        svc = GlobalConfigService()
        with patch.object(svc, "_store_for", return_value=self._ok_store()):
            svc.load("h", "t", REGISTRY_CFG)
        svc.invalidate()
        with patch.object(svc, "_store_for", return_value=self._failing_store()):
            assert svc.load("h", "t", REGISTRY_CFG) == self.GOOD

    def test_save_is_refused_when_its_own_read_fails_despite_a_fresh_cache(self):
        svc = GlobalConfigService()
        with patch.object(svc, "_store_for", return_value=self._ok_store()):
            svc.load("h", "t", REGISTRY_CFG)  # fresh, successful cache
        fail = self._failing_store()
        with patch.object(svc, "_store_for", return_value=fail):
            ok, _ = svc._save("h", "t", REGISTRY_CFG, {"warehouse_id": "new"})
        assert ok is False
        fail.save_global_config.assert_not_called()

    def test_save_is_refused_when_the_current_config_cannot_be_read(self):
        svc = GlobalConfigService()
        fail = self._failing_store()
        with patch.object(svc, "_store_for", return_value=fail):
            ok, _ = svc._save("h", "t", REGISTRY_CFG, {"warehouse_id": "new"})
        assert ok is False
        fail.save_global_config.assert_not_called()

    def test_save_decides_from_its_own_read_not_from_another_requests_failure(self):
        svc = GlobalConfigService()
        svc._failed_ts = time.time()  # another request's read just failed
        store = self._ok_store()
        with patch.object(svc, "_store_for", return_value=store):
            ok, _ = svc._save("h", "t", REGISTRY_CFG, {"default_emoji": "x"})
        assert ok is True
        saved = store.save_global_config.call_args[0][0]
        assert saved["graph_engine_config"] == self.GOOD["graph_engine_config"]

    def test_first_save_on_an_empty_registry_is_allowed(self):
        svc = GlobalConfigService()
        store = MagicMock(backend="lakebase")
        store.load_global_config.return_value = {}
        store.save_global_config.return_value = (True, "")
        with patch.object(svc, "_store_for", return_value=store):
            ok, _ = svc._save("h", "t", REGISTRY_CFG, {"warehouse_id": "new"})
        assert ok is True

    def test_scoped_branding_update_is_refused_when_the_read_fails(self):
        svc = GlobalConfigService()
        with patch.object(svc, "_store_for", return_value=self._ok_store()):
            svc.load("h", "t", REGISTRY_CFG)
        fail = self._failing_store()
        with patch.object(svc, "_store_for", return_value=fail):
            ok, _ = svc.set_ui_branding("h", "t", REGISTRY_CFG, {"app_title": "Acme"})
        assert ok is False
        fail.save_global_config.assert_not_called()

    def test_scoped_warehouse_update_merges_into_the_store_not_the_cache(self):
        svc = GlobalConfigService()
        svc._cache = {"graph_engine_config": {"lakebase": {"schema": "stale"}}}
        svc._cache_ts = time.time()
        store = self._ok_store()
        with patch.object(svc, "_store_for", return_value=store):
            ok, _ = svc.set_delta_warehouse_id("h", "t", REGISTRY_CFG, "wh-delta")
        assert ok is True
        saved = store.save_global_config.call_args[0][0]["graph_engine_config"]
        assert saved["lakebase"]["schema"] == "g"


class TestGlobalConfigColdStartRetry:
    """A process that never read the store retries briefly before falling back."""

    GOOD = {"warehouse_id": "wh", "graph_engine_config": {"lakebase": {"schema": "g"}}}

    @pytest.fixture
    def sleeps(self, monkeypatch):
        """Restore the retry pauses and record them instead of sleeping."""
        monkeypatch.setattr(_svc_mod, "_COLD_START_RETRY_DELAYS_S", (1.0, 2.0))
        slept = []
        clock = SimpleNamespace(time=time.time, sleep=slept.append)
        monkeypatch.setattr(_svc_mod, "time", clock)
        return slept

    def _store(self, *outcomes):
        """Store whose reads raise or return *outcomes* in order."""
        store = MagicMock(backend="lakebase")
        store.load_global_config.side_effect = list(outcomes)
        store.save_global_config.return_value = (True, "")
        return store

    def test_cold_start_recovers_on_the_second_attempt(self, sleeps):
        svc = GlobalConfigService()
        store = self._store(RuntimeError("compute waking"), dict(self.GOOD))
        with patch.object(svc, "_store_for", return_value=store):
            assert svc.load("h", "t", REGISTRY_CFG) == self.GOOD
        assert sleeps == [1.0]
        assert svc._failed_ts == 0.0

    def test_exhausted_cold_start_serves_the_template_and_marks_the_failure(
        self, sleeps
    ):
        svc = GlobalConfigService()
        boom = RuntimeError("compute waking")
        store = self._store(boom, boom, boom)
        with patch.object(svc, "_store_for", return_value=store):
            assert svc.load("h", "t", REGISTRY_CFG) == GlobalConfigService._empty()
        assert sleeps == [1.0, 2.0]
        assert svc._failed_ts > 0
        assert svc._cache is None

    def test_cold_retry_happens_once_per_process_until_a_success(self, sleeps):
        svc = GlobalConfigService()
        boom = RuntimeError("store down")
        store = self._store(boom, boom, boom, boom)
        with patch.object(svc, "_store_for", return_value=store):
            svc.load("h", "t", REGISTRY_CFG)
            assert svc.load("h", "t", REGISTRY_CFG, force=True) == (
                GlobalConfigService._empty()
            )
        assert sleeps == [1.0, 2.0]
        assert store.load_global_config.call_count == 4

    def test_warm_process_does_not_retry_or_sleep(self, sleeps):
        svc = GlobalConfigService()
        store = self._store(dict(self.GOOD), RuntimeError("connection refused"))
        with patch.object(svc, "_store_for", return_value=store):
            svc.load("h", "t", REGISTRY_CFG)
            assert svc.load("h", "t", REGISTRY_CFG, force=True) == self.GOOD
        assert sleeps == []
        assert store.load_global_config.call_count == 2

    def test_cold_save_waits_for_the_store_instead_of_being_refused(self, sleeps):
        svc = GlobalConfigService()
        store = self._store(RuntimeError("compute waking"), dict(self.GOOD))
        with patch.object(svc, "_store_for", return_value=store):
            ok, _ = svc._save("h", "t", REGISTRY_CFG, {"default_emoji": "x"})
        assert ok is True
        saved = store.save_global_config.call_args[0][0]
        assert saved["graph_engine_config"] == self.GOOD["graph_engine_config"]


class TestGlobalConfigSettersApplyOnlyWhenStored:
    """A refused save must not leave a process-wide value that was never stored."""

    _limits = importlib.import_module("back.core.query_limits")

    @pytest.fixture(autouse=True)
    def _reset_overrides(self):
        yield
        self._limits.set_graph_query_timeout_override(None)
        self._limits.set_graph_chat_result_cap_override(None)

    @staticmethod
    def _store(read_ok=True):
        store = MagicMock(backend="lakebase")
        if read_ok:
            store.load_global_config.return_value = {"warehouse_id": "wh"}
        else:
            store.load_global_config.side_effect = RuntimeError("connection refused")
        store.save_global_config.return_value = (True, "")
        return store

    def _set(self, setter, value, read_ok=True):
        svc = GlobalConfigService()
        store = self._store(read_ok)
        with patch.object(svc, "_store_for", return_value=store):
            ok, _ = getattr(svc, setter)("h", "t", REGISTRY_CFG, value)
        return ok, store

    def test_refused_timeout_save_leaves_the_override_unchanged(self):
        before = self._limits.get_graph_query_timeout_s()
        ok, _ = self._set("set_graph_query_timeout_s", 120, read_ok=False)
        assert ok is False
        assert self._limits.get_graph_query_timeout_s() == before

    def test_stored_timeout_is_clamped_and_applied(self):
        ok, store = self._set("set_graph_query_timeout_s", 100_000)
        assert ok is True
        saved = store.save_global_config.call_args[0][0]["graph_query_timeout_s"]
        assert saved == self._limits.clamp_graph_query_timeout_s(100_000)
        assert self._limits.get_graph_query_timeout_s() == saved

    def test_refused_result_cap_save_leaves_the_override_unchanged(self):
        before = self._limits.get_graph_chat_result_cap()
        ok, _ = self._set("set_graph_chat_result_cap", 500, read_ok=False)
        assert ok is False
        assert self._limits.get_graph_chat_result_cap() == before

    def test_stored_result_cap_is_clamped_and_applied(self):
        ok, store = self._set("set_graph_chat_result_cap", 1)
        assert ok is True
        saved = store.save_global_config.call_args[0][0]["graph_chat_result_cap"]
        assert saved == self._limits.clamp_graph_chat_result_cap(1)
        assert self._limits.get_graph_chat_result_cap() == saved

    def test_refused_cache_ttl_save_leaves_the_registry_ttl_unchanged(self):
        from back.objects.registry.registry_cache import get_registry_cache_ttl

        before = get_registry_cache_ttl()
        ok, _ = self._set("set_registry_cache_ttl", before + 123, read_ok=False)
        assert ok is False
        assert get_registry_cache_ttl() == before


# ---------------------------------------------------------------
#  GlobalConfigService – graph_engine_config
# ---------------------------------------------------------------


class TestGlobalConfigGraphEngineConfig:

    def test_empty_defaults_contain_graph_engine_config(self):
        empty = GlobalConfigService._empty()
        assert "graph_engine_config" in empty
        assert empty["graph_engine_config"] == {}

    def test_get_graph_engine_config_returns_nested(self):
        svc = GlobalConfigService()
        data = GlobalConfigService._empty()
        data["graph_engine_config"] = {
            "uri": "bolt://neo4j.local",
            "database": "analytics",
            "schema": "ontobricks_graph",
        }
        with patch.object(svc, "load", return_value=data):
            cfg = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)
        assert cfg["lakebase"]["database"] == "analytics"
        assert cfg["lakebase"]["schema"] == "ontobricks_graph"
        assert cfg["neo4j"]["uri"] == "bolt://neo4j.local"

    def test_get_graph_engine_config_returns_empty_when_missing(self):
        svc = GlobalConfigService()
        data = GlobalConfigService._empty()
        del data["graph_engine_config"]
        with patch.object(svc, "load", return_value=data):
            cfg = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)
        assert cfg == {"lakebase": {}, "neo4j": {}, "lakehouse": {}}

    def test_get_graph_engine_config_returns_empty_when_not_a_dict(self):
        svc = GlobalConfigService()
        data = GlobalConfigService._empty()
        data["graph_engine_config"] = "not-a-dict"
        with patch.object(svc, "load", return_value=data):
            cfg = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)
        assert cfg == {"lakebase": {}, "neo4j": {}, "lakehouse": {}}

    def test_set_graph_engine_config_valid(self):
        svc = GlobalConfigService()
        config = {"uri": "bolt://localhost", "username": "neo4j"}
        with patch.object(svc, "_save", return_value=(True, "ok")) as mock_save:
            ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, config)
        assert ok
        saved = mock_save.call_args[0][3]["graph_engine_config"]
        assert saved == {
            "lakebase": {},
            "neo4j": {"uri": "bolt://localhost", "username": "neo4j"},
            "lakehouse": {},
        }

    def test_set_graph_engine_config_empty_dict_valid(self):
        svc = GlobalConfigService()
        with patch.object(svc, "_save", return_value=(True, "ok")) as mock_save:
            ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, {})
        assert ok
        mock_save.assert_called_once_with(
            "h",
            "t",
            REGISTRY_CFG,
            {
                "graph_engine_config": {
                    "lakebase": {},
                    "neo4j": {},
                    "lakehouse": {},
                }
            },
        )

    def test_set_graph_engine_config_lakebase_database_and_schema(self):
        svc = GlobalConfigService()
        cfg = {"database": "analytics", "schema": "ontobricks_graph"}
        with patch.object(svc, "_save", return_value=(True, "ok")) as mock_save:
            ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, cfg)
        assert ok
        saved = mock_save.call_args[0][3]["graph_engine_config"]
        assert saved["lakebase"] == {
            "database": "analytics",
            "schema": "ontobricks_graph",
        }
        assert saved["neo4j"] == {}
        assert saved["lakehouse"] == {}

    def test_set_graph_engine_config_stores_lakehouse_warehouse_only(self):
        svc = GlobalConfigService()
        cfg = {"lakehouse": {"warehouse_id": "wh-42"}}
        with patch.object(svc, "_save", return_value=(True, "ok")) as mock_save:
            ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, cfg)
        assert ok
        updates = mock_save.call_args[0][3]
        assert "delta_warehouse_id" not in updates
        assert updates["graph_engine_config"]["lakehouse"]["warehouse_id"] == "wh-42"

    def test_set_graph_engine_config_rejects_non_dict(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, "bad")
        assert not ok
        assert "JSON object" in msg

    def test_set_graph_engine_config_rejects_list(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, [1, 2])
        assert not ok
        assert "JSON object" in msg

    def test_set_graph_engine_config_accepts_managed_synced_keys(self):
        svc = GlobalConfigService()
        cfg = {
            "schema": "ontobricks_graph",
            "sync_mode": "managed_synced",
            "sync_table_mode": "snapshot",
            "sync_timeout_s": 900,
            "sync_uc_catalog": "main",
        }
        with patch.object(svc, "_save", return_value=(True, "ok")) as mock_save:
            ok, _ = svc.set_graph_engine_config("h", "t", REGISTRY_CFG, cfg)
        assert ok
        saved = mock_save.call_args[0][3]["graph_engine_config"]
        assert saved["lakebase"]["sync_mode"] == "managed_synced"
        assert saved["lakebase"]["sync_uc_catalog"] == "main"
        assert saved["neo4j"] == {}
        assert saved["lakehouse"] == {}

    def test_set_graph_engine_config_rejects_bad_sync_mode(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config(
            "h", "t", REGISTRY_CFG, {"sync_mode": "weird"}
        )
        assert not ok
        assert "sync_mode" in msg

    def test_set_graph_engine_config_rejects_bad_sync_table_mode(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config(
            "h", "t", REGISTRY_CFG, {"sync_table_mode": "yearly"}
        )
        assert not ok
        assert "sync_table_mode" in msg

    def test_set_graph_engine_config_rejects_negative_timeout(self):
        svc = GlobalConfigService()
        ok, msg = svc.set_graph_engine_config(
            "h", "t", REGISTRY_CFG, {"sync_timeout_s": -10}
        )
        assert not ok
        assert "sync_timeout_s" in msg


# ---------------------------------------------------------------
#  Bulk loading sync_mode — registry round-trip (regression)
#
#  Settings → Lakebase → Bulk loading persists App-managed /
#  Managed sync under graph_engine_config.lakebase.sync_mode in the
#  Lakebase registry global_config JSONB. Existing tests mock _save and
#  only assert the write payload; this class exercises set → store → get.
# ---------------------------------------------------------------


class _FakeGlobalConfigStore:
    """Minimal store mirroring Lakebase ``global_config`` JSONB merge."""

    backend = "lakebase"

    def __init__(self) -> None:
        self._global: dict = {}

    def load_global_config(self) -> dict:
        return dict(self._global)

    def save_global_config(self, updates: dict) -> tuple:
        data = self.load_global_config()
        data.update(updates or {})
        self._global = data
        return True, "ok"


class TestBulkLoadingSyncModeRegistryRoundTrip:
    """App-managed ↔ Managed sync must survive set → store → get."""

    def _svc_with_store(self):
        svc = GlobalConfigService()
        store = _FakeGlobalConfigStore()
        return svc, store

    def test_sync_mode_round_trips_app_managed_and_managed_synced(self):
        svc, store = self._svc_with_store()
        with patch.object(svc, "_store_for", return_value=store):
            # 1) Persist Managed sync (+ options)
            ok, _ = svc.set_graph_engine_config(
                "h",
                "t",
                REGISTRY_CFG,
                {
                    "lakebase": {
                        "schema": "ontobricks_graph",
                        "database": "analytics",
                        "sync_mode": "managed_synced",
                        "sync_table_mode": "snapshot",
                        "sync_timeout_s": 900,
                        "sync_uc_catalog": "main",
                    }
                },
            )
            assert ok
            lb = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)["lakebase"]
            assert lb["sync_mode"] == "managed_synced"
            assert lb["sync_table_mode"] == "snapshot"
            assert lb["sync_timeout_s"] == 900
            assert lb["sync_uc_catalog"] == "main"
            assert lb["schema"] == "ontobricks_graph"

            # 2) Flip to App-managed (UI clears managed-only keys)
            ok, _ = svc.set_graph_engine_config(
                "h",
                "t",
                REGISTRY_CFG,
                {
                    "lakebase": {
                        "schema": "ontobricks_graph",
                        "database": "analytics",
                        "sync_mode": "app_managed",
                    }
                },
            )
            assert ok
            lb = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)["lakebase"]
            assert lb["sync_mode"] == "app_managed"
            assert "sync_uc_catalog" not in lb
            assert "sync_table_mode" not in lb

            # 3) Flip back to Managed sync
            ok, _ = svc.set_graph_engine_config(
                "h",
                "t",
                REGISTRY_CFG,
                {
                    "lakebase": {
                        "schema": "ontobricks_graph",
                        "database": "analytics",
                        "sync_mode": "managed_synced",
                        "sync_table_mode": "triggered",
                        "sync_timeout_s": 600,
                        "sync_uc_catalog": "main",
                    }
                },
            )
            assert ok
            lb = svc.get_graph_engine_config("h", "t", REGISTRY_CFG)["lakebase"]
            assert lb["sync_mode"] == "managed_synced"
            assert lb["sync_table_mode"] == "snapshot"
            assert lb["sync_timeout_s"] == 600
            assert lb["sync_uc_catalog"] == "main"


# ---------------------------------------------------------------
#  SettingsService – graph engine config orchestration
# ---------------------------------------------------------------


class TestSettingsServiceGraphEngineConfig:

    def test_get_graph_engine_config_result(self):
        session_mgr, settings = _mock_context()
        expected_cfg = {
            "lakebase": {},
            "neo4j": {"uri": "bolt://remote.db"},
            "lakehouse": {},
        }

        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.get_graph_engine_config.return_value = expected_cfg
            result = SettingsService.get_graph_engine_config_result(
                session_mgr, settings
            )

        assert result["success"]
        assert result["graph_engine_config"] == expected_cfg

    def test_get_graph_engine_config_result_empty(self):
        session_mgr, settings = _mock_context()

        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.get_graph_engine_config.return_value = {}
            result = SettingsService.get_graph_engine_config_result(
                session_mgr, settings
            )

        assert result["success"]
        assert result["graph_engine_config"] == {
            "lakebase": {},
            "neo4j": {},
            "lakehouse": {},
        }

    def test_set_graph_engine_config_result_success(self):
        session_mgr, settings = _mock_context()
        cfg = {
            "neo4j": {
                "connections": [
                    {
                        "name": "Local",
                        "uri": "bolt://localhost",
                        "username": "neo4j",
                        "secret_scope": "scope",
                        "secret_key": "key",
                        "database": "neo4j",
                        "auth_method": "databricks_secret",
                        "encrypted": True,
                    }
                ]
            }
        }
        nested = {
            "lakebase": {},
            "neo4j": {
                "connections": [
                    {
                        "name": "Local",
                        "uri": "bolt://localhost",
                        "username": "neo4j",
                        "secret_scope": "scope",
                        "secret_key": "key",
                        "database": "neo4j",
                        "auth_method": "databricks_secret",
                        "encrypted": True,
                    }
                ]
            },
            "lakehouse": {},
        }

        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(SettingsService, "require_admin_error"),
            patch.object(SettingsService, "_mirror_graph_engine_to_domain_registry"),
            patch.object(
                SettingsService,
                "_domains_referencing_neo4j_connections",
                return_value={},
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.set_graph_engine_config.return_value = (True, "ok")
            gcs.get_graph_engine_config.return_value = nested
            result = SettingsService.set_graph_engine_config_result(
                cfg, "", "", session_mgr, settings
            )

        assert result["success"]
        assert result["graph_engine_config"] == nested
        saved = gcs.set_graph_engine_config.call_args[0][3]
        assert saved["neo4j"]["connections"][0]["name"] == "Local"
        assert saved["neo4j"]["connections"][0]["uri"] == "bolt://localhost"

    def test_set_graph_engine_config_result_validation_error(self):
        session_mgr, settings = _mock_context()

        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(SettingsService, "require_admin_error"),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.set_graph_engine_config.return_value = (
                False,
                "graph_engine_config must be a JSON object",
            )
            with pytest.raises(ValidationError, match="JSON object"):
                SettingsService.set_graph_engine_config_result(
                    "not-a-dict", "", "", session_mgr, settings
                )


class TestSettingsServiceRegistryPayloadGraphEngine:

    def test_build_registry_get_payload_includes_graph_engine_config(self):
        session_mgr, settings = _mock_context()
        rcfg = MagicMock()
        rcfg.is_configured = True
        rcfg.as_dict.return_value = {
            "catalog": "c",
            "schema": "s",
            "volume": "v",
            "backend": "volume",
            "lakebase_schema": "ontobricks_registry",
            "lakebase_database": "",
        }

        rs = MagicMock()
        rs.is_initialized.return_value = True

        with (
            patch.object(RegistryCfg, "from_session", return_value=rcfg),
            patch.object(RegistryService, "from_context", return_value=rs),
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(SettingsService, "is_registry_locked", return_value=False),
            patch.object(SettingsService, "_lakebase_runtime_info", return_value={}),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.get_graph_engine_config.return_value = {"schema": "ontobricks_graph"}
            payload = SettingsService.build_registry_get_payload(session_mgr, settings)

        assert payload["success"]
        # Backend selection moved per-domain — no graph_engine field here.
        assert "graph_engine" not in payload
        assert payload["graph_engine_config"] == {"schema": "ontobricks_graph"}

    def test_build_registry_get_payload_defaults_config_when_not_configured(self):
        session_mgr, settings = _mock_context()
        rcfg = MagicMock()
        rcfg.is_configured = False
        rcfg.as_dict.return_value = {
            "catalog": "",
            "schema": "",
            "volume": "",
            "lakebase_schema": "ontobricks_registry",
            "lakebase_database": "",
        }

        with (
            patch.object(RegistryCfg, "from_session", return_value=rcfg),
            patch.object(SettingsService, "is_registry_locked", return_value=False),
            patch.object(SettingsService, "_lakebase_runtime_info", return_value={}),
        ):
            payload = SettingsService.build_registry_get_payload(session_mgr, settings)

        assert "graph_engine" not in payload
        assert payload["graph_engine_config"] == {}


class TestGraphEngineLakebaseHealth:
    def test_no_binding(self):
        session_mgr, settings = _mock_context()
        auth = MagicMock()
        auth.is_available = False
        with patch("back.core.databricks.get_lakebase_auth", return_value=auth):
            with pytest.raises(ValidationError, match="Lakebase not available"):
                SettingsService.graph_engine_lakebase_health_result(session_mgr, settings)

    def test_probe_success_schema_exists(self):
        session_mgr, settings = _mock_context()
        auth = MagicMock()
        auth.is_available = True
        auth.database = "bounddb"
        auth.kwargs.return_value = {
            "host": "h",
            "port": 5432,
            "dbname": "bounddb",
            "user": "u",
            "password": "tok",
            "sslmode": "require",
            "connect_timeout": 10,
            "application_name": "x",
            "keepalives": 1,
            "keepalives_idle": 10,
            "keepalives_interval": 5,
            "keepalives_count": 3,
        }

        mock_cur = MagicMock()
        mock_cur.fetchone.side_effect = [(True,), (5,)]
        cur_cm = MagicMock()
        cur_cm.__enter__.return_value = mock_cur
        cur_cm.__exit__.return_value = False

        mock_conn = MagicMock()
        mock_conn.cursor.return_value = cur_cm

        conn_cm = MagicMock()
        conn_cm.__enter__.return_value = mock_conn
        conn_cm.__exit__.return_value = False

        psycopg_mod = MagicMock()
        psycopg_mod.connect = MagicMock(return_value=conn_cm)

        with (
            patch("back.core.databricks.get_lakebase_auth", return_value=auth),
            patch.dict("os.environ", {"PGHOST": "lh", "PGUSER": "u", "PGPORT": "5432"}, clear=False),
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
            patch(
                "back.core.graphdb.lakebase.pool._require_psycopg",
                return_value=(psycopg_mod, MagicMock()),
            ),
        ):
            gcs.get_graph_engine_config.return_value = {
                "database": "",
                "schema": "ontobricks_graph",
            }
            out = SettingsService.graph_engine_lakebase_health_result(session_mgr, settings)

        assert out["success"] is True
        assert out["schema_exists"] is True
        assert out["tables_in_schema"] == 5
        assert out["graph_schema"] == "ontobricks_graph"
        psycopg_mod.connect.assert_called_once()
        call_kw = psycopg_mod.connect.call_args[1]
        assert call_kw["dbname"] == "bounddb"

    def test_probe_failure_returns_graceful_result(self):
        # A failed connection / missing database must NOT raise (502); it
        # returns success=False with a message so the UI shows a warning.
        session_mgr, settings = _mock_context()
        auth = MagicMock()
        auth.is_available = True
        auth.database = "bounddb"
        auth.kwargs.return_value = {"host": "h", "port": 5432, "dbname": "bounddb"}

        psycopg_mod = MagicMock()
        psycopg_mod.connect = MagicMock(
            side_effect=Exception('database "graph4" does not exist')
        )

        with (
            patch("back.core.databricks.get_lakebase_auth", return_value=auth),
            patch.dict("os.environ", {"PGHOST": "lh", "PGUSER": "u", "PGPORT": "5432"}, clear=False),
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
            patch(
                "back.core.graphdb.lakebase.pool._require_psycopg",
                return_value=(psycopg_mod, MagicMock()),
            ),
        ):
            gcs.get_graph_engine_config.return_value = {
                "database": "graph4",
                "schema": "ontobricks_graph",
            }
            out = SettingsService.graph_engine_lakebase_health_result(session_mgr, settings)

        assert out["success"] is False
        assert out["reason"] == "probe_failed"
        assert "graph4" in out["message"]
        assert out["schema_exists"] is False

    def test_bad_schema_config(self):
        session_mgr, settings = _mock_context()
        auth = MagicMock()
        auth.is_available = True
        with (
            patch("back.core.databricks.get_lakebase_auth", return_value=auth),
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.get_graph_engine_config.return_value = {"schema": "99bad"}
            with pytest.raises(ValidationError):
                SettingsService.graph_engine_lakebase_health_result(session_mgr, settings)


class TestGraphEngineUcCatalogs:
    def test_missing_warehouse_message(self):
        session_mgr, settings = _mock_context()
        # Pin all warehouse-id sources to empty so the "configure warehouse" message fires.
        settings.sql_warehouse_id = None
        domain_mock = MagicMock()
        domain_mock.databricks = None  # disables the session fallback
        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(domain_mock, "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
        ):
            gcs.load = MagicMock()
            gcs.get_warehouse_id.return_value = ""
            with pytest.raises(ValidationError, match="warehouse"):
                SettingsService.graph_engine_uc_catalogs_result(session_mgr, settings)

    def test_returns_sorted_catalogs(self):
        session_mgr, settings = _mock_context()
        mock_uc = MagicMock()
        mock_uc.get_catalogs.return_value = ["zeta", "main", "alpha"]
        with (
            patch.object(
                SettingsService,
                "_resolve_context",
                return_value=(MagicMock(), "h", "t", REGISTRY_CFG),
            ),
            patch.object(_svc_module, "global_config_service") as gcs,
            patch.object(_db_auth_mod, "DatabricksAuth", MagicMock()),
            patch.object(_uc_pkg, "UnityCatalog", return_value=mock_uc),
        ):
            gcs.load = MagicMock()
            gcs.get_warehouse_id.return_value = "wh-1"
            out = SettingsService.graph_engine_uc_catalogs_result(session_mgr, settings)
        assert out["success"] is True
        assert out["catalogs"] == ["alpha", "main", "zeta"]
        mock_uc.get_catalogs.assert_called_once()
