"""Unit tests for the synced-table REST clients behind :class:`SyncedTableManager`.

Lakebase Autoscaling projects expose synced tables under
``/api/2.0/postgres/synced_tables``; the legacy ``/api/2.0/database``
endpoints only know database *instances*. The routed client creates through
the Postgres API and keeps reading/deleting tables registered either way.
"""

from __future__ import annotations

from typing import Any

import pytest
import requests
from databricks.sdk.errors import (
    DatabricksError,
    NotFound,
    NotImplemented as SDKNotImplemented,
    PermissionDenied,
    ResourceDoesNotExist,
)

from back.core.errors import ValidationError
from back.core.graphdb.lakebase.SyncedTableManager import (
    SyncedTableManager,
    _CompatWorkspaceClient,
)

FQN = "cat.graph_schema.domain_v1_sync"

_PG_TABLE = {
    "name": f"synced_tables/{FQN}",
    "synced_table_id": FQN,
    "spec": {"branch": "projects/onto/branches/production"},
    "status": {
        "pipeline_id": "pipe-1",
        "detailed_state": "SYNCED_TABLE_PROVISIONING_PIPELINE_RESOURCES",
        "message": "pending setup",
    },
}


class _FakeApiClient:
    """Records calls and answers from a ``{(method, path): response}`` table."""

    def __init__(self, routes: dict[tuple[str, str], Any]) -> None:
        self.routes = routes
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    def do(self, method: str, path: str, **kwargs: Any) -> Any:
        self.calls.append((method, path, kwargs))
        answer = self.routes.get((method, path))
        if isinstance(answer, Exception):
            raise answer
        if answer is None:
            raise ValueError(f"404 Not Found: {path}")
        return answer


def _database(routes: dict[tuple[str, str], Any]) -> tuple[Any, _FakeApiClient]:
    api = _FakeApiClient(routes)
    client = _CompatWorkspaceClient(type("WC", (), {"api_client": api})())
    return client.database, api


def _legacy_payload() -> dict[str, Any]:
    return SyncedTableManager(
        project_name="onto", branch_name="production", logical_db="databricks_postgres"
    )._build_synced_table_dict(
        name=FQN,
        source_table_full_name="cat.src.triplestore_v1",
        primary_key_columns=["subject", "predicate", "object_hash"],
        sync_mode="snapshot",
        create_database_objects_if_missing=True,
    )


@pytest.mark.unit
class TestCreate:
    def test_creates_through_postgres_api_with_branch_path(self):
        db, api = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): {
                    "done": True,
                    "response": _PG_TABLE,
                },
            }
        )
        db.create_synced_database_table(synced_table=_legacy_payload())
        method, path, kwargs = api.calls[0]
        assert (method, path) == ("POST", "/api/2.0/postgres/synced_tables")
        assert kwargs["query"] == {"synced_table_id": FQN}
        assert kwargs["body"]["spec"] == {
            "source_table_full_name": "cat.src.triplestore_v1",
            "primary_key_columns": ["subject", "predicate", "object_hash"],
            "scheduling_policy": "SNAPSHOT",
            "create_database_objects_if_missing": True,
            "branch": "projects/onto/branches/production",
            "postgres_database": "databricks_postgres",
        }

    def test_create_returns_status_in_legacy_shape(self):
        db, _ = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): {
                    "done": True,
                    "response": _PG_TABLE,
                },
            }
        )
        synced = db.create_synced_database_table(synced_table=_legacy_payload())
        assert SyncedTableManager._extract_pipeline_id(synced) == "pipe-1"
        assert (
            SyncedTableManager._extract_state(synced)
            == "PROVISIONING_PIPELINE_RESOURCES"
        )
        assert synced.name == FQN

    @pytest.mark.parametrize(
        "error",
        [
            ResourceDoesNotExist(
                "Project 'onto' does not exist", error_code="RESOURCE_DOES_NOT_EXIST"
            ),
            NotFound(
                "Branch projects/onto/branches/production not found",
                error_code="NOT_FOUND",
            ),
            # Raw ``requests`` fallback of ``_do``: 404 on the route, no error code.
            ValueError("404 Not Found: /api/2.0/postgres/synced_tables"),
        ],
    )
    def test_falls_back_to_database_api_when_postgres_project_is_unknown(self, error):
        db, api = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): error,
                ("POST", "/api/2.0/database/synced_tables"): {"name": FQN},
            }
        )
        db.create_synced_database_table(synced_table=_legacy_payload())
        assert [c[1] for c in api.calls] == [
            "/api/2.0/postgres/synced_tables",
            "/api/2.0/database/synced_tables",
        ]

    @pytest.mark.parametrize(
        "error",
        [
            NotFound(
                "Table 'cat.src.triplestore_v1' does not exist",
                error_code="TABLE_DOES_NOT_EXIST",
            ),
            NotFound(
                "Catalog 'cat' does not exist", error_code="CATALOG_DOES_NOT_EXIST"
            ),
            ResourceDoesNotExist(
                "Pipeline 'pipe-9' does not exist", error_code="RESOURCE_DOES_NOT_EXIST"
            ),
        ],
    )
    def test_other_missing_resources_are_not_retried_on_database_api(self, error):
        db, api = _database({("POST", "/api/2.0/postgres/synced_tables"): error})
        with pytest.raises(NotFound):
            db.create_synced_database_table(synced_table=_legacy_payload())
        assert len(api.calls) == 1

    def test_message_with_the_bare_project_word_does_not_trigger_the_fallback(self):
        # "onto" appears as a plain word, not as the ``projects/onto`` path.
        db, api = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): NotFound(
                    "onto table not found", error_code="NOT_FOUND"
                )
            }
        )
        with pytest.raises(NotFound):
            db.create_synced_database_table(synced_table=_legacy_payload())
        assert len(api.calls) == 1

    def test_postgres_error_is_reported_when_the_database_api_fails_too(self):
        pg_error = ResourceDoesNotExist(
            "Project 'onto' does not exist", error_code="RESOURCE_DOES_NOT_EXIST"
        )
        db, _ = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): pg_error,
                ("POST", "/api/2.0/database/synced_tables"): RuntimeError(
                    "Database instance is not found"
                ),
            }
        )
        with pytest.raises(ResourceDoesNotExist) as exc:
            db.create_synced_database_table(synced_table=_legacy_payload())
        assert exc.value is pg_error
        assert "Database instance is not found" in str(exc.value.__cause__)

    def test_instance_without_branch_uses_database_api_directly(self):
        db, api = _database(
            {("POST", "/api/2.0/database/synced_tables"): {"name": FQN}}
        )
        payload = SyncedTableManager(
            project_name="legacy-instance", logical_db="databricks_postgres"
        )._build_synced_table_dict(
            name=FQN,
            source_table_full_name="cat.src.triplestore_v1",
            primary_key_columns=["subject", "predicate", "object_hash"],
            sync_mode="snapshot",
            create_database_objects_if_missing=True,
        )
        db.create_synced_database_table(synced_table=payload)
        assert [c[1] for c in api.calls] == ["/api/2.0/database/synced_tables"]

    def test_already_exists_from_postgres_api_is_not_retried_on_database_api(self):
        db, api = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): ValueError(
                    "Synced table already exists"
                ),
            }
        )
        with pytest.raises(ValueError, match="already exists"):
            db.create_synced_database_table(synced_table=_legacy_payload())
        assert len(api.calls) == 1


@pytest.mark.unit
class TestGetAndDelete:
    def test_get_reads_postgres_api_first(self):
        db, api = _database(
            {("GET", f"/api/2.0/postgres/synced_tables/{FQN}"): _PG_TABLE}
        )
        synced = db.get_synced_database_table(name=FQN)
        assert SyncedTableManager._extract_pipeline_id(synced) == "pipe-1"
        assert len(api.calls) == 1

    def test_get_finds_table_registered_through_database_api(self):
        legacy = {
            "name": FQN,
            "data_synchronization_status": {"pipeline_id": "old-pipe"},
        }
        db, _ = _database({("GET", f"/api/2.0/database/synced_tables/{FQN}"): legacy})
        synced = db.get_synced_database_table(name=FQN)
        assert SyncedTableManager._extract_pipeline_id(synced) == "old-pipe"

    def test_get_not_found_on_both_apis_raises_not_found(self):
        db, _ = _database({})
        with pytest.raises(ValueError, match="not found"):
            db.get_synced_database_table(name=FQN)

    def test_delete_skips_the_database_api_after_a_postgres_delete(self):
        db, api = _database(
            {
                ("DELETE", f"/api/2.0/postgres/synced_tables/{FQN}"): {"done": True},
                ("DELETE", f"/api/2.0/database/synced_tables/{FQN}"): {},
            }
        )
        db.delete_synced_database_table(name=FQN)
        assert [c[1] for c in api.calls] == [f"/api/2.0/postgres/synced_tables/{FQN}"]

    def test_postgres_delete_sends_no_purge_option(self):
        db, api = _database(
            {("DELETE", f"/api/2.0/postgres/synced_tables/{FQN}"): {"done": True}}
        )
        db.delete_synced_database_table(name=FQN)
        assert "query" not in api.calls[0][2]

    def test_purge_false_on_a_postgres_table_raises_and_deletes_nothing(self):
        db, api = _database(
            {
                ("GET", f"/api/2.0/postgres/synced_tables/{FQN}"): _PG_TABLE,
                ("DELETE", f"/api/2.0/postgres/synced_tables/{FQN}"): {"done": True},
            }
        )
        with pytest.raises(ValidationError, match="purge_data=False"):
            db.delete_synced_database_table(name=FQN, purge_data=False)
        assert [c[0] for c in api.calls] == ["GET"]

    def test_delete_of_a_legacy_table_falls_back_and_keeps_purge_data(self):
        db, api = _database(
            {
                ("GET", f"/api/2.0/postgres/synced_tables/{FQN}"): NotFound(
                    "synced table not found", error_code="NOT_FOUND"
                ),
                ("DELETE", f"/api/2.0/database/synced_tables/{FQN}"): {},
            }
        )
        db.delete_synced_database_table(name=FQN, purge_data=False)
        method, path, kwargs = api.calls[-1]
        assert path == f"/api/2.0/database/synced_tables/{FQN}"
        assert kwargs["query"] == {"purge_data": "false"}

    def test_delete_permission_error_is_not_masked(self):
        db, api = _database(
            {
                ("DELETE", f"/api/2.0/postgres/synced_tables/{FQN}"): PermissionDenied(
                    "caller cannot delete", error_code="PERMISSION_DENIED"
                ),
            }
        )
        with pytest.raises(PermissionDenied):
            db.delete_synced_database_table(name=FQN)
        assert len(api.calls) == 1


def _provisioned_database(
    routes: dict[tuple[str, str], Any],
) -> tuple[Any, _FakeApiClient]:
    api = _FakeApiClient(routes)
    client = _CompatWorkspaceClient(
        type("WC", (), {"api_client": api})(), postgres_api=False
    )
    return client.database, api


_LEGACY_TABLE = {
    "name": FQN,
    "data_synchronization_status": {"detailed_state": "ONLINE"},
}


@pytest.mark.unit
class TestProvisionedInstance:
    """A Lakebase Provisioned instance never touches the Postgres API."""

    @staticmethod
    def _routes_postgres(monkeypatch, **binding) -> bool:
        import databricks.sdk

        monkeypatch.setattr(
            databricks.sdk, "WorkspaceClient", lambda: type("WC", (), {})()
        )
        return SyncedTableManager(**binding)._w().database._postgres_api

    def test_manager_bound_to_an_instance_skips_the_postgres_api(self, monkeypatch):
        assert self._routes_postgres(monkeypatch, project_name="my-instance") is False

    def test_manager_bound_to_a_branch_uses_the_postgres_api(self, monkeypatch):
        assert (
            self._routes_postgres(
                monkeypatch, project_name="onto", branch_name="production"
            )
            is True
        )

    def test_unbound_manager_uses_the_postgres_api(self, monkeypatch):
        assert self._routes_postgres(monkeypatch) is True

    def test_get_goes_to_the_database_api_only(self):
        db, api = _provisioned_database(
            {
                ("GET", f"/api/2.0/database/synced_tables/{FQN}"): _LEGACY_TABLE,
            }
        )
        db.get_synced_database_table(name=FQN)
        assert [path for _, path, _ in api.calls] == [
            f"/api/2.0/database/synced_tables/{FQN}"
        ]

    def test_create_goes_to_the_database_api_only(self):
        db, api = _provisioned_database(
            {
                ("POST", "/api/2.0/database/synced_tables"): _LEGACY_TABLE,
            }
        )
        payload = SyncedTableManager(
            project_name="my-instance", logical_db="db"
        )._build_synced_table_dict(
            name=FQN,
            source_table_full_name="cat.src.triplestore_v1",
            primary_key_columns=["subject"],
            sync_mode="snapshot",
            create_database_objects_if_missing=True,
        )
        db.create_synced_database_table(synced_table=payload)
        assert [path for _, path, _ in api.calls] == ["/api/2.0/database/synced_tables"]

    def test_delete_goes_to_the_database_api_only(self):
        db, api = _provisioned_database(
            {
                ("DELETE", f"/api/2.0/database/synced_tables/{FQN}"): {},
            }
        )
        db.delete_synced_database_table(name=FQN)
        assert [path for _, path, _ in api.calls] == [
            f"/api/2.0/database/synced_tables/{FQN}"
        ]


def _http_error(status: int, error_code: str = "") -> requests.HTTPError:
    """An ``HTTPError`` as raised by the raw ``requests`` path of ``_do``."""
    response = requests.Response()
    response.status_code = status
    response._content = (
        f'{{"error_code": "{error_code}", "message": "x"}}'.encode()
        if error_code
        else b""
    )
    return requests.HTTPError(f"{status} error", response=response)


@pytest.mark.unit
class TestPostgresAPIUnavailable:
    """An unbound manager falls back when the Postgres API is not enabled.

    The decision uses the structured error (SDK ``error_code`` / HTTP status,
    or the raw ``requests`` response), never substrings of the message.
    """

    @pytest.mark.parametrize(
        "error",
        [
            DatabricksError(
                "Lakebase Autoscaling is not enabled for this workspace",
                error_code="FEATURE_DISABLED",
            ),
            NotFound(
                "No API found for 'GET /postgres/synced_tables'",
                error_code="ENDPOINT_NOT_FOUND",
            ),
            SDKNotImplemented("not implemented"),
            _http_error(501),
            _http_error(400, "FEATURE_DISABLED"),
        ],
    )
    def test_get_falls_back_to_the_database_api(self, error):
        db, api = _database(
            {
                ("GET", f"/api/2.0/postgres/synced_tables/{FQN}"): error,
                ("GET", f"/api/2.0/database/synced_tables/{FQN}"): _LEGACY_TABLE,
            }
        )
        db.get_synced_database_table(name=FQN)
        assert api.calls[-1][1] == f"/api/2.0/database/synced_tables/{FQN}"

    @pytest.mark.parametrize(
        "error",
        [
            DatabricksError(
                "PERMISSION_DENIED: caller cannot read the synced table",
                error_code="PERMISSION_DENIED",
            ),
            # The old substring markers matched "501" and "not enabled" anywhere.
            PermissionDenied(
                "denied (request id 5015-not enabled-for-you)",
                error_code="PERMISSION_DENIED",
            ),
            RuntimeError("FEATURE_DISABLED: an unstructured error is not classified"),
            _http_error(403, "PERMISSION_DENIED"),
        ],
    )
    def test_other_errors_are_not_masked(self, error):
        db, api = _database({("GET", f"/api/2.0/postgres/synced_tables/{FQN}"): error})
        with pytest.raises(type(error)):
            db.get_synced_database_table(name=FQN)
        assert len(api.calls) == 1

    def test_create_falls_back_when_the_postgres_api_is_disabled(self):
        db, api = _database(
            {
                ("POST", "/api/2.0/postgres/synced_tables"): DatabricksError(
                    "not enabled", error_code="FEATURE_DISABLED"
                ),
                ("POST", "/api/2.0/database/synced_tables"): {"name": FQN},
            }
        )
        db.create_synced_database_table(synced_table=_legacy_payload())
        assert api.calls[-1][1] == "/api/2.0/database/synced_tables"
