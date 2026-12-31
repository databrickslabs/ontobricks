"""Setup preflight: what the admin's own token and privileges allow, before setup runs.

Every check runs as the signed-in admin and changes nothing. Each failing check
names the identity involved and the fix, so an installer can debug permission
problems from the UI.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.service.sql import StatementState

from back.objects.registry import RegistrySetupService

pytestmark = pytest.mark.unit

_SP = "11111111-2222-3333-4444-555555555555"
_ME = "admin@example.com"


def _resp(state=StatementState.SUCCEEDED, message="", rows=None):
    error = SimpleNamespace(message=message, error_code=None) if message else None
    result = SimpleNamespace(data_array=rows or [])
    return SimpleNamespace(
        statement_id="st",
        status=SimpleNamespace(state=state, error=error),
        result=result,
    )


def _client(*, sql=None):
    """``sql`` maps a statement prefix to a response; anything else succeeds."""
    w = MagicMock()
    routes = sql or {}

    def execute(statement, **kwargs):
        for prefix, resp in routes.items():
            if statement.startswith(prefix):
                return resp
        return _resp()

    w.statement_execution.execute_statement.side_effect = execute
    return w


def _checks(w, catalog="main", schema="ontobricks"):
    svc = RegistrySetupService(
        w, warehouse_id="wh", app_name="app", sp_client_id=_SP, user_email=_ME
    )
    return {c["name"]: c for c in svc.preflight(catalog, schema)}


def test_all_clear_on_a_fresh_install():
    w = _client(
        sql={
            "DESCRIBE SCHEMA": _resp(
                StatementState.FAILED, "[SCHEMA_NOT_FOUND] not found"
            )
        }
    )
    checks = _checks(w)
    assert {c["status"] for c in checks.values()} == {"ok"}


def test_preflight_changes_nothing():
    w = _client()
    _checks(w)
    statements = [
        c.kwargs["statement"]
        for c in w.statement_execution.execute_statement.call_args_list
    ]
    assert not any(s.startswith(("CREATE", "GRANT")) for s in statements)


def test_preflight_never_calls_the_apps_api_as_the_user():
    """The manifest has no `apps` user scope, so the user's token can't reach it."""
    w = _client()
    _checks(w)
    assert w.apps.method_calls == []


def test_warehouse_failure_skips_the_sql_checks():
    checks = _checks(
        _client(
            sql={
                "SELECT 1": _resp(
                    StatementState.FAILED, "PERMISSION_DENIED: no CAN_USE"
                )
            }
        )
    )
    assert checks["you.warehouse"]["status"] == "error"
    assert checks["you.catalog"]["status"] == "skipped"


def test_catalog_without_access_names_the_grant_to_ask_for():
    w = _client(
        sql={
            "DESCRIBE CATALOG": _resp(
                StatementState.FAILED, "[INSUFFICIENT_PERMISSIONS] no USE CATALOG"
            )
        }
    )
    check = _checks(w)["you.catalog"]
    assert check["status"] == "error"
    assert (
        f"GRANT USE CATALOG, CREATE SCHEMA, MANAGE ON CATALOG `main` TO `{_ME}`"
        in check["fix"]
    )


def test_existing_schema_owned_by_someone_else_is_a_warning():
    rows = [["Namespace Name", "ontobricks"], ["Owner", "someone@example.com"]]
    check = _checks(_client(sql={"DESCRIBE SCHEMA": _resp(rows=rows)}))["you.schema"]
    assert check["status"] == "warning" and "someone@example.com" in check["detail"]


def test_existing_schema_owned_by_you_is_ok():
    rows = [["Owner", _ME]]
    assert (
        _checks(_client(sql={"DESCRIBE SCHEMA": _resp(rows=rows)}))["you.schema"][
            "status"
        ]
        == "ok"
    )


def test_invalid_name_is_reported_not_raised():
    check = _checks(_client(), catalog="bad`name")["you.catalog"]
    assert check["status"] == "error" and "name" in check["detail"].lower()


def test_schema_check_is_skipped_when_the_catalog_is_unusable():
    w = _client(
        sql={
            "DESCRIBE CATALOG": _resp(
                StatementState.FAILED, "[NO_SUCH_CATALOG_EXCEPTION] not found"
            )
        }
    )
    assert _checks(w)["you.schema"]["status"] == "skipped"


def test_no_bound_warehouse_says_to_bind_one():
    svc = RegistrySetupService(
        _client(), warehouse_id="", app_name="app", sp_client_id=_SP, user_email=_ME
    )
    check = {c["name"]: c for c in svc.preflight("main", "ontobricks")}["you.warehouse"]
    assert check["status"] == "error" and "sql-warehouse" in check["fix"]
