"""Unit tests for the readiness probes in ``shared.fastapi.health``.

The probes are exercised in isolation with mocks so they run in any
environment, including CI machines with no Databricks credentials.
``test_routes.py::TestHealthRoutes`` already covers the FastAPI route
end-to-end against the real (degraded) test environment.
"""

import importlib
import os
import shutil
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.databricks.DatabricksAuth import DatabricksAuth
from shared.fastapi import health

# These imports work around __init__.py re-exports that shadow module paths.
_LBA_MOD = importlib.import_module("back.core.databricks.lakebase")


# ---------------------------------------------------------------------------
# _safely_run
# ---------------------------------------------------------------------------


class TestSafelyRun:
    def test_returns_status_and_detail(self):
        result = health._safely_run("x", "X", lambda: ("ok", "fine"))
        assert result["status"] == "ok"
        assert result["detail"] == "fine"
        assert result["name"] == "x"
        assert result["label"] == "X"
        assert isinstance(result["duration_ms"], int)
        assert result["duration_ms"] >= 0

    def test_catches_exceptions(self):
        def boom():
            raise RuntimeError("kaboom")

        result = health._safely_run("x", "X", boom)
        assert result["status"] == "error"
        assert "kaboom" in result["detail"]


# ---------------------------------------------------------------------------
# Filesystem probes
# ---------------------------------------------------------------------------


class TestCheckDirectoryWritable:
    def test_ok_when_writable_and_space(self, tmp_path):
        status, detail = health._check_directory_writable(
            str(tmp_path), low_warn_gb=0.0, low_err_gb=0.0
        )
        assert status == "ok"
        assert "Writable" in detail

    def test_creates_missing_directory(self, tmp_path):
        target = tmp_path / "nested" / "deep"
        status, _ = health._check_directory_writable(
            str(target), low_warn_gb=0.0, low_err_gb=0.0
        )
        assert status == "ok"
        assert target.exists()

    def test_warning_below_threshold(self, tmp_path):
        # Force the disk-usage path to look low without actually filling
        # the test runner's filesystem.
        with patch.object(
            health.shutil,
            "disk_usage",
            return_value=SimpleNamespace(total=10 ** 9, used=10 ** 9 - 10 ** 8, free=10 ** 8),
        ):
            status, detail = health._check_directory_writable(
                str(tmp_path), low_warn_gb=1.0, low_err_gb=0.05
            )
        assert status == "warning"
        assert "Low disk space" in detail

    def test_error_below_critical(self, tmp_path):
        with patch.object(
            health.shutil,
            "disk_usage",
            return_value=SimpleNamespace(total=10 ** 9, used=10 ** 9 - 10 ** 6, free=10 ** 6),
        ):
            status, detail = health._check_directory_writable(
                str(tmp_path), low_warn_gb=1.0, low_err_gb=0.5
            )
        assert status == "error"
        assert "Critically" in detail


# ---------------------------------------------------------------------------
# Databricks auth + warehouse
# ---------------------------------------------------------------------------


class TestCheckDatabricksAuth:
    def test_app_mode_missing_creds_is_error(self, monkeypatch):
        monkeypatch.setenv("DATABRICKS_APP_PORT", "8000")
        monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
        monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)
        monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
        status, detail = health._check_databricks_auth()
        assert status == "error"
        assert "DATABRICKS_CLIENT_ID" in detail

    def test_local_mode_missing_token_is_error(self, monkeypatch):
        monkeypatch.delenv("DATABRICKS_APP_PORT", raising=False)
        monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
        status, detail = health._check_databricks_auth()
        assert status == "error"
        assert "Databricks CLI" in detail

    def test_local_mode_with_cli_profile(self, monkeypatch):
        monkeypatch.delenv("DATABRICKS_APP_PORT", raising=False)
        monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
        monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "default")
        fake_cfg = MagicMock()
        fake_cfg.host = "https://cli.databricks.com"
        fake_cfg.authenticate.return_value = {
            "Authorization": "Bearer cli-health-token"
        }
        with patch.object(
            DatabricksAuth, "_resolve_cli_config", return_value=fake_cfg
        ):
            status, detail = health._check_databricks_auth()
        assert status == "ok"
        assert "Databricks CLI profile" in detail
        assert "default" in detail

    def test_local_mode_cli_authenticate_failure(self, monkeypatch):
        monkeypatch.delenv("DATABRICKS_APP_PORT", raising=False)
        monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
        fake_cfg = MagicMock()
        fake_cfg.host = "https://cli.databricks.com"
        fake_cfg.authenticate.side_effect = RuntimeError("expired session")
        with patch.object(
            DatabricksAuth, "_resolve_cli_config", return_value=fake_cfg
        ):
            status, detail = health._check_databricks_auth()
        assert status == "error"
        assert "CLI profile authentication failed" in detail

    def test_local_mode_with_pat(self, monkeypatch):
        monkeypatch.delenv("DATABRICKS_APP_PORT", raising=False)
        monkeypatch.setenv("DATABRICKS_TOKEN", "pat-xyz")
        status, detail = health._check_databricks_auth()
        assert status == "ok"
        assert "Personal Access Token" in detail


class TestCheckWarehouse:
    def test_no_client_is_warning(self):
        with patch.object(health, "_build_health_client", return_value=None):
            status, detail = health._check_warehouse()
        assert status == "warning"
        assert "credentials" in detail

    def test_no_warehouse_id_is_warning(self):
        client = MagicMock(warehouse_id="")
        with patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_warehouse()
        assert status == "warning"
        assert "WAREHOUSE_ID" in detail

    def test_test_connection_ok(self):
        client = MagicMock(warehouse_id="abc123")
        client.test_connection.return_value = (True, "Connection successful")
        with patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_warehouse()
        assert status == "ok"
        assert "successful" in detail.lower()

    def test_test_connection_error(self):
        client = MagicMock(warehouse_id="abc123")
        client.test_connection.return_value = (False, "Cannot connect")
        with patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_warehouse()
        assert status == "error"


# ---------------------------------------------------------------------------
# Registry probes
# ---------------------------------------------------------------------------


def _fake_cfg(catalog="main", schema="bronze", volume="reg"):
    return SimpleNamespace(
        catalog=catalog,
        schema=schema,
        volume=volume,
        lakebase_schema="ontobricks_registry",
        lakebase_database="",
    )


class TestCheckRegistryCfg:
    def test_resolved(self):
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()):
            status, detail = health._check_registry_cfg(MagicMock())
        assert status == "ok"
        assert "main" in detail and "bronze" in detail

    def test_missing_is_warning(self):
        with patch.object(
            health,
            "_resolve_registry_cfg",
            return_value=_fake_cfg(catalog="", schema="", volume=""),
        ):
            status, detail = health._check_registry_cfg(MagicMock())
        assert status == "warning"


class TestUcPrivilegeDenialInDetail:
    """UC listing errors carry the raw cause in ``detail``, not the message."""

    def test_schema_denial_gets_the_grant_hint(self):
        from back.core.errors import InfrastructureError

        client = MagicMock()
        client.list_tables_and_views.side_effect = InfrastructureError(
            "Could not list tables in main.bronze",
            detail="PERMISSION_DENIED: User does not have USE SCHEMA",
        )
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_uc_schema_privileges(MagicMock())
        assert status == "error"
        assert "Grant: USE SCHEMA" in detail

    def test_catalog_denial_gets_the_grant_hint(self):
        from back.core.errors import InfrastructureError

        client = MagicMock()
        client.get_schemas.side_effect = InfrastructureError(
            "Could not list schemas", detail="CATALOG_NOT_FOUND: main"
        )
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_uc_catalog_privileges(MagicMock())
        assert status == "error"
        assert "GRANT USE CATALOG" in detail


class TestCheckRegistryUcSchemaDdl:
    def test_skipped_when_no_warehouse(self):
        client = MagicMock(warehouse_id="")
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, _ = health._check_registry_uc_schema_ddl()
        assert status == "warning"

    def test_create_drop_ok(self):
        client = MagicMock(warehouse_id="wh")
        client.execute_statement.return_value = True
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_registry_uc_schema_ddl()
        assert status == "ok"
        # Two calls: CREATE OR REPLACE VIEW + DROP VIEW
        assert client.execute_statement.call_count == 2
        first_sql = client.execute_statement.call_args_list[0][0][0]
        assert "CREATE OR REPLACE VIEW" in first_sql
        assert "`main`.`bronze`" in first_sql

    def test_create_failure_is_error(self):
        client = MagicMock(warehouse_id="wh")
        client.execute_statement.side_effect = Exception(
            "PERMISSION_DENIED: lacks CREATE on schema"
        )
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_registry_uc_schema_ddl()
        assert status == "error"
        assert "PERMISSION_DENIED" in detail

    def test_drop_failure_is_warning(self):
        client = MagicMock(warehouse_id="wh")
        client.execute_statement.side_effect = [True, Exception("lock contention")]
        with patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch.object(health, "_build_health_client", return_value=client):
            status, detail = health._check_registry_uc_schema_ddl()
        assert status == "warning"
        assert "DROP failed" in detail


# ---------------------------------------------------------------------------
# Lakebase
# ---------------------------------------------------------------------------


class TestCheckLakebase:
    def test_skipped_when_pg_not_bound(self):
        auth = MagicMock(is_available=False)
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth):
            status, detail = health._check_lakebase(MagicMock())
        assert status == "warning"
        assert "not bound" in detail
        assert "LAKEBASE_PROJECT" in detail

    def test_initialized_returns_ok(self):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="ontobricks_registry")
        store.init_status.return_value = {"initialized": True, "reason": "ok"}
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth), \
             patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch(
                 "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                 return_value=store,
             ):
            status, detail = health._check_lakebase(MagicMock())
        assert status == "ok"

    def test_no_usage_is_error(self):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="s")
        store.init_status.return_value = {
            "initialized": False,
            "reason": "no_usage",
            "error": "Role lacks USAGE on schema",
        }
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth), \
             patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch(
                 "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                 return_value=store,
             ):
            status, detail = health._check_lakebase(MagicMock())
        assert status == "error"
        assert "USAGE" in detail

    def test_no_registries_table_is_warning(self):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="s")
        store.init_status.return_value = {
            "initialized": False,
            "reason": "no_registries_table",
            "error": "schema has no registries table",
        }
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth), \
             patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch(
                 "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                 return_value=store,
             ):
            status, _ = health._check_lakebase(MagicMock())
        assert status == "warning"

    def _probe(self, reason, error, **extra):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="ontobricks_registry")
        store.init_status.return_value = {
            "initialized": False,
            "reason": reason,
            "error": error,
            **extra,
        }
        with (
            patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth),
            patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()),
            patch(
                "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                return_value=store,
            ),
        ):
            return health._check_lakebase(MagicMock())

    def test_missing_registry_schema_on_a_fresh_install_is_a_warning(self):
        status, detail = self._probe(
            "connect_failed",
            'Lakebase probe failed: schema "ontobricks_registry" does not exist',
            schema_missing=True,
        )
        assert status == "warning" and "Set up the registry" in detail

    def test_schema_absent_from_the_bound_database_is_a_warning(self):
        status, detail = self._probe(
            "no_usage",
            "Schema 'ontobricks_registry' does not exist in database 'db'",
            schema_missing=True,
        )
        assert status == "warning" and "Set up the registry" in detail

    def test_missing_usage_on_an_existing_schema_stays_an_error(self):
        status, _ = self._probe(
            "no_usage", "Role lacks USAGE on schema", schema_missing=False
        )
        assert status == "error"

    def test_error_text_alone_does_not_downgrade(self):
        # The decision rests on the probe's flag, not on the Postgres message.
        status, _ = self._probe(
            "connect_failed", 'schema "ontobricks_registry" does not exist'
        )
        assert status == "error"

    def test_other_connection_failures_stay_errors(self):
        status, _ = self._probe(
            "connect_failed", "Lakebase probe failed: connection refused"
        )
        assert status == "error"


class TestCheckLakebasePermissions:
    def test_skipped_when_pg_not_bound(self):
        auth = MagicMock(is_available=False)
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth):
            status, detail = health._check_lakebase_permissions(MagicMock())
        assert status == "warning"
        assert "skipped" in detail.lower()

    def test_no_usage_is_error(self):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="s")
        store.init_status.return_value = {
            "initialized": False,
            "reason": "no_usage",
            "error": "Role lacks USAGE on schema",
        }
        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth), \
             patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch(
                 "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                 return_value=store,
             ):
            status, detail = health._check_lakebase_permissions(MagicMock())
        assert status == "error"
        assert "USAGE" in detail

    def test_ok_when_privileges_present(self):
        auth = MagicMock(is_available=True)
        store = MagicMock(schema="ontobricks_registry")
        store.init_status.return_value = {
            "initialized": True,
            "reason": "ok",
            "error": None,
        }

        # Simulate the three fetches performed by _check_lakebase_permissions:
        # schema perms, table perms aggregate, sequence perms aggregate.
        cursor = MagicMock()
        cursor.fetchone.side_effect = [
            ("db", "role", True, True),
            (True, True, True, True, 6),
            (True, True, True, 2),
        ]

        class _CursorCtx:
            def __enter__(self):
                return cursor

            def __exit__(self, exc_type, exc, tb):
                return False

        conn = MagicMock()
        conn.cursor.return_value = _CursorCtx()

        class _ConnCtx:
            def __enter__(self):
                return conn

            def __exit__(self, exc_type, exc, tb):
                return False

        store._connect.return_value = _ConnCtx()

        with patch.object(_LBA_MOD, "get_lakebase_auth", return_value=auth), \
             patch.object(health, "_resolve_registry_cfg", return_value=_fake_cfg()), \
             patch(
                 "back.objects.registry.store.lakebase.store.LakebaseRegistryStore",
                 return_value=store,
             ):
            status, detail = health._check_lakebase_permissions(MagicMock())
        assert status == "ok"
        assert "permissions ok" in detail.lower()


# ---------------------------------------------------------------------------
# Aggregator + route shape
# ---------------------------------------------------------------------------


class TestRunReadinessChecks:
    @pytest.fixture(autouse=True)
    def _offline(self):
        """Without this, local .env credentials make the probes hit Databricks."""
        stubs = {
            name: patch.object(health, name, return_value=("ok", "stub"))
            for name in dir(health)
            if name.startswith("_check_") and name not in ("_check_tmp",)
        }
        stubs["_build_health_client"] = patch.object(
            health, "_build_health_client", return_value=None
        )
        for stub in stubs.values():
            stub.start()
        yield
        for stub in stubs.values():
            stub.stop()

    def test_shape(self):
        result = health.run_readiness_checks()
        assert {"status", "version", "service", "framework", "summary", "checks"} <= result.keys()
        assert result["service"] == "OntoBricks"
        assert result["framework"] == "FastAPI"
        assert result["status"] in ("ok", "warning", "error")
        names = {c["name"] for c in result["checks"]}
        assert {
            "filesystem.tmp",
            "registry.cfg",
            "registry.uc_schema_ddl",
            "lakebase",
            "lakebase.permissions",
            "databricks.cloudfetch",
        } <= names

    def test_overall_status_is_worst(self):
        with patch.object(health, "_check_tmp", return_value=("error", "boom")):
            result = health.run_readiness_checks()
        assert result["status"] == "error"
        assert result["summary"]["errors"] >= 1


# ---------------------------------------------------------------------------
# Public liveness (GET /health) vs admin readiness
# ---------------------------------------------------------------------------

_REMOTE_PROBES = (
    "_check_databricks_auth",
    "_build_health_client",
    "_check_warehouse",
    "_check_cloud_fetch",
    "_resolve_registry_cfg",
    "_check_registry_cfg",
    "_check_registry_uc_schema_ddl",
    "_check_lakebase",
    "_check_lakebase_permissions",
    "_check_graphdb_lakebase",
    "_check_lakebase_accelerated_sync",
)


@pytest.fixture
def remote_probe_spies():
    """Replace every network/DDL probe with a spy so calls are observable."""
    spies = {name: MagicMock(return_value=("ok", "")) for name in _REMOTE_PROBES}
    with patch.multiple(health, **spies):
        yield spies


def _health_app():
    from fastapi import FastAPI

    app = FastAPI()
    app.include_router(health.router)
    return app


class TestPublicHealthRoute:
    def test_makes_no_remote_or_ddl_calls(self, remote_probe_spies):
        from fastapi.testclient import TestClient

        resp = TestClient(_health_app()).get("/health")
        assert resp.status_code == 200
        for name, spy in remote_probe_spies.items():
            assert not spy.called, f"/health must not run {name}"

    def test_payload_is_minimal(self, remote_probe_spies):
        from fastapi.testclient import TestClient

        data = TestClient(_health_app()).get("/health").json()
        assert set(data) == {"status", "version", "service", "timestamp"}
        assert data["status"] in ("ok", "warning", "error")
        assert data["version"] == health.APP_VERSION

    def test_leaks_no_internal_detail(self, remote_probe_spies, monkeypatch, tmp_path):
        from fastapi.testclient import TestClient

        from shared.config.settings import get_settings

        session_dir = tmp_path / "secret_session_dir"
        app = _health_app()
        app.dependency_overrides[get_settings] = lambda: SimpleNamespace(
            session_dir=str(session_dir)
        )
        with patch.object(
            health, "_check_tmp", side_effect=RuntimeError("main.bronze.reg boom")
        ):
            resp = TestClient(app).get("/health")
        body = resp.text
        assert resp.status_code == 200
        assert resp.json()["status"] == "error"
        for leaked in ("secret_session_dir", "/tmp", "main.bronze", "boom", "detail"):
            assert leaked not in body

    def test_local_failure_rolls_up_to_status(self, remote_probe_spies):
        with patch.object(health, "_check_tmp", return_value=("warning", "low")):
            result = health.run_liveness_checks()
        assert result["status"] == "warning"


class TestAdminReadinessRoute:
    """``GET /settings/diagnostics/readiness`` runs the heavy probes, admin-only."""

    @staticmethod
    def _client(role: str):
        from fastapi import FastAPI, Request
        from fastapi.testclient import TestClient

        from api.routers.internal.settings import router as settings_router
        from back.core.errors import register_exception_handlers

        app = FastAPI()
        register_exception_handlers(app)

        @app.middleware("http")
        async def _set_role(request: Request, call_next):
            request.state.user_role = role
            return await call_next(request)

        app.include_router(settings_router)
        return TestClient(app)

    def test_admin_gets_full_readiness_checks(self, remote_probe_spies):
        resp = self._client("admin").get("/settings/diagnostics/readiness")
        assert resp.status_code == 200
        data = resp.json()
        assert {"status", "summary", "checks"} <= data.keys()
        assert remote_probe_spies["_check_registry_uc_schema_ddl"].called
        assert remote_probe_spies["_check_warehouse"].called

    @pytest.mark.parametrize("role", ["app_user", "none"])
    def test_non_admin_is_forbidden(self, role, remote_probe_spies):
        resp = self._client(role).get("/settings/diagnostics/readiness")
        assert resp.status_code == 403
        for spy in remote_probe_spies.values():
            assert not spy.called

    def test_grouped_diagnostics_stays_admin_only(self):
        with patch.object(health, "run_diagnostics_checks", return_value={"groups": []}) as spy:
            assert self._client("app_user").get("/settings/diagnostics").status_code == 403
            assert not spy.called
            assert self._client("admin").get("/settings/diagnostics").status_code == 200
            assert spy.called


# ---------------------------------------------------------------------------
# Graph DB probes — bare ``lakebase_branch``
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    "probe",
    ["_check_graphdb_lakebase", "_check_graphdb_tables", "_check_graphdb_permissions"],
)
def test_graphdb_probes_join_a_bare_branch_with_the_project(probe):
    """A bare branch saved next to the project must target that project's branch."""
    engine_cfg = {
        "lakebase": {
            "lakebase_project": "projects/onto",
            "lakebase_branch": "production",
            "database": "databricks_postgres",
            "schema": "graph",
        }
    }
    store = MagicMock()
    store.load_global_config.return_value = {"graph_engine_config": engine_cfg}
    unbound = SimpleNamespace(is_available=False)
    with patch.object(health, "_resolve_registry_cfg", return_value={}), patch(
        "back.objects.registry.store.RegistryFactory.from_cfg", return_value=store
    ), patch.object(_LBA_MOD, "BranchLakebaseAuth", return_value=unbound) as auth:
        getattr(health, probe)(SimpleNamespace())
    auth.assert_called_once_with("projects/onto/branches/production", "databricks_postgres")
