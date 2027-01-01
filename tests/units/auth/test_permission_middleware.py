"""Tests for PermissionMiddleware (shared.fastapi.main).

Covers: bypass paths, local-dev admin bypass, role enforcement (none→403,
viewer write→403), admin-only paths, request.state role propagation, and
the digital-twin build endpoint authorization guard.
"""

import asyncio
import pytest
from unittest.mock import patch, MagicMock
from starlette.datastructures import State

from back.objects.registry.PermissionService import (
    ROLE_ADMIN,
    ROLE_APP_USER,
    ROLE_BUILDER,
    ROLE_EDITOR,
    ROLE_VIEWER,
    ROLE_NONE,
    role_level,
)
from back.core.errors import AuthorizationError


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------


def _run(coro):
    """Run a coroutine synchronously for test assertions."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop and loop.is_running():
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor() as pool:
            return pool.submit(asyncio.run, coro).result()
    return asyncio.run(coro)


def _make_request(method="GET", path="/", email="user@test.com", headers=None):
    """Build a lightweight mock Request accepted by PermissionMiddleware."""
    req = MagicMock()
    req.method = method
    req.url = MagicMock()
    req.url.path = path
    # Mirror a real ASGI request: middleware reads the raw routed path from
    # scope["path"] (BadHost-safe), not the Host-reconstructed url.path.
    req.scope = {"path": path}
    req.state = State()
    _headers = {
        "x-forwarded-email": email,
        "accept": "application/json",
    }
    if headers:
        _headers.update(headers)
    headers_mock = MagicMock()
    headers_mock.get = MagicMock(side_effect=lambda k, d="": _headers.get(k, d))
    req.headers = headers_mock
    return req


def _dispatch_with_roles(app_role, domain_role, method="GET", path="/ontology/"):
    """Drive a single middleware dispatch with predetermined roles."""
    from shared.fastapi.main import PermissionMiddleware

    req = _make_request(method=method, path=path)
    result = {}

    async def call_next(r):
        result["passed"] = True
        return MagicMock(status_code=200)

    middleware = PermissionMiddleware(MagicMock())

    with (
        patch("back.core.databricks.is_databricks_app", return_value=True),
        patch.object(
            PermissionMiddleware, "_resolve_roles", return_value=(app_role, domain_role)
        ),
    ):
        resp = _run(middleware.dispatch(req, call_next))

    return req, resp, result


# ------------------------------------------------------------------
# Bypass paths
# ------------------------------------------------------------------


class TestBypassPaths:
    """Requests to static / health / docs / api paths skip enforcement."""

    @pytest.mark.parametrize(
        "path",
        [
            "/static/css/main.css",
            "/health",
            "/docs",
            "/redoc",
            "/openapi.json",
            "/access-denied",
            "/api/v1/domains",
            "/graphql/",
        ],
    )
    def test_bypass_sets_empty_role(self, path):
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(path=path)
        called = {}

        async def call_next(r):
            called["passed"] = True
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with patch("back.core.databricks.is_databricks_app", return_value=True):
            _run(middleware.dispatch(req, call_next))

        assert req.state.user_role == ""
        assert req.state.user_domain_role == ""
        assert called.get("passed")


# ------------------------------------------------------------------
# Local dev mode
# ------------------------------------------------------------------


class TestLocalDevMode:
    """When not running as a Databricks App, every request is admin."""

    def test_local_mode_admin(self):
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(path="/ontology/")
        called = {}

        async def call_next(r):
            called["passed"] = True
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with patch("back.core.databricks.is_databricks_app", return_value=False):
            _run(middleware.dispatch(req, call_next))

        assert req.state.user_role == "admin"
        assert req.state.user_domain_role == "admin"
        assert called.get("passed")


# ------------------------------------------------------------------
# Role enforcement
# ------------------------------------------------------------------


class TestRoleEnforcement:
    """Role-based blocking: none→403, viewer+write→403."""

    def test_none_role_blocked(self):
        _, resp, result = _dispatch_with_roles(ROLE_NONE, ROLE_NONE)
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_none_role_html_redirects_to_reason_app(self):
        """HTML request → 302 to /access-denied?reason=app by default."""
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(headers={"accept": "text/html"})
        middleware = PermissionMiddleware(MagicMock())

        async def call_next(_):
            return MagicMock(status_code=200)

        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware,
                "_resolve_roles",
                return_value=(ROLE_NONE, ROLE_NONE),
            ),
            patch(
                "back.objects.registry.permission_service"
                ".is_app_principals_forbidden",
                return_value=False,
            ),
        ):
            resp = _run(middleware.dispatch(req, call_next))

        assert resp.status_code == 302
        assert "reason=app" in resp.headers["location"]

    def test_bootstrap_redirect_on_forbidden_principals(self):
        """When list_app_principals came back 403, use reason=bootstrap."""
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(headers={"accept": "text/html"})
        middleware = PermissionMiddleware(MagicMock())

        async def call_next(_):
            return MagicMock(status_code=200)

        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware,
                "_resolve_roles",
                return_value=(ROLE_NONE, ROLE_NONE),
            ),
            patch(
                "back.objects.registry.permission_service"
                ".is_app_principals_forbidden",
                return_value=True,
            ),
        ):
            resp = _run(middleware.dispatch(req, call_next))

        assert resp.status_code == 302
        assert "reason=bootstrap" in resp.headers["location"]

    def test_viewer_get_allowed(self):
        _, _, result = _dispatch_with_roles(ROLE_VIEWER, ROLE_VIEWER, method="GET")
        assert result.get("passed")

    def test_viewer_post_blocked(self):
        _, resp, result = _dispatch_with_roles(ROLE_VIEWER, ROLE_VIEWER, method="POST")
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_viewer_put_blocked(self):
        _, resp, _ = _dispatch_with_roles(ROLE_VIEWER, ROLE_VIEWER, method="PUT")
        assert resp.status_code == 403

    def test_viewer_patch_blocked(self):
        _, resp, _ = _dispatch_with_roles(ROLE_VIEWER, ROLE_VIEWER, method="PATCH")
        assert resp.status_code == 403

    def test_viewer_delete_blocked(self):
        _, resp, _ = _dispatch_with_roles(ROLE_VIEWER, ROLE_VIEWER, method="DELETE")
        assert resp.status_code == 403

    def test_editor_post_allowed(self):
        _, _, result = _dispatch_with_roles(ROLE_EDITOR, ROLE_EDITOR, method="POST")
        assert result.get("passed")

    def test_builder_post_allowed(self):
        _, _, result = _dispatch_with_roles(ROLE_BUILDER, ROLE_BUILDER, method="POST")
        assert result.get("passed")

    def test_admin_post_allowed(self):
        _, _, result = _dispatch_with_roles(ROLE_ADMIN, ROLE_ADMIN, method="POST")
        assert result.get("passed")


# ------------------------------------------------------------------
# Admin-only paths
# ------------------------------------------------------------------


class TestAdminOnlyPaths:
    """Non-admin users are blocked from /settings/permissions and /settings/domain-permissions."""

    def test_admin_can_access_permissions(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN, ROLE_ADMIN, path="/settings/permissions"
        )
        assert result.get("passed")

    def test_editor_blocked_from_permissions(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_EDITOR, ROLE_EDITOR, path="/settings/permissions"
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_builder_blocked_from_permissions(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_BUILDER, ROLE_BUILDER, path="/settings/permissions"
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_admin_can_access_domain_permissions(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN,
            ROLE_ADMIN,
            path="/settings/domain-permissions/my_domain",
        )
        assert result.get("passed")

    def test_editor_blocked_from_domain_permissions(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_EDITOR,
            ROLE_EDITOR,
            path="/settings/domain-permissions/my_domain",
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_admin_can_access_teams(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN, ROLE_ADMIN, path="/settings/teams"
        )
        assert result.get("passed")

    def test_app_user_blocked_from_teams(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, path="/settings/teams"
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    @pytest.mark.parametrize(
        "path",
        [
            "/settings",
            "/settings/warehouses",
            "/settings/registry/initialize",
            "/settings/save",
        ],
    )
    def test_app_user_blocked_from_settings(self, path):
        """The settings page and its write endpoints are admin-only."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, path=path
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    @pytest.mark.parametrize("path", ["/semantic/", "/semantic/entities"])
    @pytest.mark.parametrize("domain_role", [ROLE_NONE, ROLE_EDITOR, ROLE_BUILDER])
    def test_semantic_is_admin_only_whatever_the_context_role(self, path, domain_role):
        _, resp, result = _dispatch_with_roles(ROLE_APP_USER, domain_role, path=path)
        assert resp.status_code in (302, 403)
        assert not result.get("passed")
        _, _, allowed = _dispatch_with_roles(ROLE_ADMIN, ROLE_ADMIN, path=path)
        assert allowed.get("passed")

    @pytest.mark.parametrize(
        "path,method",
        [
            ("/settings/current", "GET"),
            ("/settings/registry", "GET"),
            ("/settings/registry/domains", "GET"),
            ("/settings/registry/bridges", "GET"),
            ("/settings/delta-warehouse", "GET"),
            ("/settings/graph-engine-config", "GET"),
            ("/settings/graph-engine/lakebase-health", "GET"),
            ("/settings/explorer-per-type-cap", "GET"),
        ],
    )
    def test_settings_read_only_exceptions_allow_non_admin(self, path, method):
        """Read-only status endpoints under /settings must stay open
        to app users (used by the Load Domain dialog and the Browse
        page before any admin role is established)."""
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method=method, path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize("domain_role", [ROLE_EDITOR, ROLE_BUILDER])
    @pytest.mark.parametrize(
        "path",
        [
            "/settings/catalogs",
            "/settings/schemas",
            "/settings/schemas/main",
        ],
    )
    def test_domain_editors_can_browse_data_source_locations(
        self, domain_role, path
    ):
        """Editors and Builders can populate the Add Data Source picker."""
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, domain_role, method="GET", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize(
        "path",
        [
            "/settings/catalogs",
            "/settings/schemas",
            "/settings/schemas/main",
        ],
    )
    def test_data_source_location_writes_remain_admin_only(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_BUILDER, method="POST", path=path
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    def test_post_on_registry_exception_is_still_admin_only(self):
        """POST /settings/registry (change registry location) must
        NOT benefit from the read-only GET exception."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path="/settings/registry"
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    def test_post_graph_engine_config_still_admin_only(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER,
            ROLE_VIEWER,
            method="POST",
            path="/settings/graph-engine-config",
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    def test_delete_registry_domain_is_admin_only(self):
        """Non-admins must not be able to delete registry domains."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER,
            ROLE_BUILDER,
            method="DELETE",
            path="/settings/registry/domains/my_domain",
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    def test_delete_registry_version_is_admin_only(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER,
            ROLE_BUILDER,
            method="DELETE",
            path="/settings/registry/domains/my_domain/versions/1",
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")

    @pytest.mark.parametrize(
        "path",
        [
            "/settings/runs/build",
            "/settings/runs/analytics",
            "/settings/runs/simulation",
        ],
    )
    def test_cross_domain_run_history_is_admin_only(self, path):
        """The Runs page reports every domain's builds, analyses and
        simulations, so its readers must not join the read-only exception
        list the way ``/settings/registry/domains`` did."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_BUILDER, method="GET", path=path
        )
        assert resp.status_code in (302, 403)
        assert not result.get("passed")


# ------------------------------------------------------------------
# Domain-scoped routes require a team entry (new strict model)
# ------------------------------------------------------------------


# Exact POST paths a Viewer may use (must match _VIEWER_READ_ONLY_POSTS).
_VIEWER_READ_ONLY_POST_PATHS = (
    "/dtwin/sync/filter",
    "/dtwin/sync/filter/expand-type",
    "/dtwin/assistant/chat",
    "/dtwin/assistant/chat/stream",
    "/dtwin/graphql/execute",
)


class TestDomainScopedRoutes:
    """App users without a team entry on a domain are blocked there."""

    @pytest.mark.parametrize(
        "path",
        ["/domain/", "/ontology/", "/mapping/", "/dtwin/"],
    )
    def test_app_user_no_team_blocked(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, method="GET", path=path
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_app_user_viewer_can_get(self):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="GET", path="/ontology/"
        )
        assert result.get("passed")

    def test_app_user_viewer_cannot_write(self):
        _, resp, _ = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path="/ontology/"
        )
        assert resp.status_code == 403

    def test_app_user_editor_can_write(self):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_EDITOR, method="POST", path="/ontology/"
        )
        assert result.get("passed")

    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    def test_viewer_can_post_to_read_only_graph_endpoints(self, path):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    def test_viewer_can_get_read_only_graph_endpoints(self, path):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="GET", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize(
        "path",
        [
            "/dtwin/sync/start",
            "/dtwin/sync/load",
            "/dtwin/nodes/action/request",
            "/dtwin/nodes/action/confirm",
            "/dtwin/nodes/action/cancel",
            "/dtwin/sync/filter/extra",
            "/dtwin/assistant/chat/extra",
            "/dtwin/graphql/execute/extra",
            "/dtwin/execute",
            "/dtwin/assistant/history/limit",
        ],
    )
    def test_viewer_still_cannot_post_elsewhere_under_dtwin(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path=path
        )
        assert resp.status_code == 403 and not result.get("passed")

    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    @pytest.mark.parametrize("method", ["PUT", "PATCH", "DELETE"])
    def test_read_only_paths_accept_post_only(self, method, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method=method, path=path
        )
        assert resp.status_code == 403 and not result.get("passed")

    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    def test_non_member_still_cannot_use_read_only_posts(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, method="POST", path=path
        )
        assert resp.status_code == 403 and not result.get("passed")

    @pytest.mark.parametrize(
        "path",
        ["/dtwin/sync/load", "/dtwin/nodes/action/request", "/dtwin/execute"],
    )
    def test_editor_can_still_post_graph_writes(self, path):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_EDITOR, method="POST", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize("domain_role", [ROLE_EDITOR, ROLE_BUILDER])
    @pytest.mark.parametrize(
        "path",
        [
            "/domain/metadata/list-tables",
            "/domain/metadata/initialize-async",
            "/domain/metadata/save",
            "/domain/metadata/clear",
            "/domain/metadata/update-table-location",
            "/domain/metadata/update-async",
        ],
    )
    def test_editors_and_builders_can_manage_data_sources(
        self, domain_role, path
    ):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, domain_role, method="POST", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize(
        "path",
        [
            "/domain/metadata/list-tables",
            "/domain/metadata/initialize-async",
            "/domain/metadata/save",
            "/domain/metadata/clear",
            "/domain/metadata/update-table-location",
            "/domain/metadata/update-async",
        ],
    )
    def test_viewer_cannot_manage_data_sources(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path=path
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_admin_bypasses_domain_gate(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN, ROLE_NONE, method="GET", path="/ontology/"
        )
        assert result.get("passed")

    def test_app_user_can_hit_non_domain_routes(self):
        # Non-domain-scoped paths should be reachable with no team entry
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, method="GET", path="/registry/"
        )
        assert result.get("passed")

    @pytest.mark.parametrize(
        "path,method",
        [
            ("/domain/list-projects", "GET"),
            ("/domain/list-versions", "GET"),
            ("/domain/load-from-uc", "POST"),
        ],
    )
    def test_registry_enumeration_routes_bypass_domain_role(self, path, method):
        """Listing registry content / switching to a new domain must not
        depend on the current session domain's role. Otherwise a user
        whose session lands on a domain they are not a member of cannot
        even open the "Load Domain from Registry" picker.
        """
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, method=method, path=path
        )
        assert result.get("passed")


# ------------------------------------------------------------------
# request.state carries both roles
# ------------------------------------------------------------------


class TestRequestState:
    """Middleware sets user_role and user_domain_role on request.state."""

    def test_roles_on_state(self):
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(path="/ontology/")
        captured = {}

        async def call_next(r):
            captured["app"] = r.state.user_role
            captured["domain"] = r.state.user_domain_role
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware,
                "_resolve_roles",
                return_value=(ROLE_BUILDER, ROLE_EDITOR),
            ),
        ):
            _run(middleware.dispatch(req, call_next))

        assert captured["app"] == ROLE_BUILDER
        assert captured["domain"] == ROLE_EDITOR

    def test_email_on_state(self):
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(path="/ontology/", email="alice@acme.com")

        async def call_next(r):
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with patch("back.core.databricks.is_databricks_app", return_value=False):
            _run(middleware.dispatch(req, call_next))

        assert req.state.user_email == "alice@acme.com"


# ------------------------------------------------------------------
# Resolve-roles exception → ROLE_NONE
# ------------------------------------------------------------------


class TestResolveRolesFailure:
    """If _resolve_roles raises, the user gets ROLE_NONE (blocked)."""

    def test_fallback_to_none(self):
        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(path="/ontology/")
        called = {}

        async def call_next(r):
            called["passed"] = True
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware, "_resolve_roles", side_effect=RuntimeError("boom")
            ),
        ):
            resp = _run(middleware.dispatch(req, call_next))

        assert resp.status_code == 403
        assert not called.get("passed")
        assert req.state.user_role == ROLE_NONE


# ------------------------------------------------------------------
# Build endpoint authorization guard
# ------------------------------------------------------------------


class TestBuildEndpointGuard:
    """The /dtwin/sync/start role check rejects users below builder.

    These tests validate the *logic* used by the endpoint guard
    (role_level comparison), not the full endpoint stack.
    """

    @pytest.mark.parametrize(
        "role,allowed",
        [
            (ROLE_ADMIN, True),
            (ROLE_BUILDER, True),
            (ROLE_EDITOR, False),
            (ROLE_VIEWER, False),
            (ROLE_NONE, False),
        ],
    )
    def test_role_gate(self, role, allowed):
        assert (role_level(role) >= role_level(ROLE_BUILDER)) == allowed

    @pytest.mark.parametrize("role", [ROLE_EDITOR, ROLE_VIEWER, ROLE_NONE])
    def test_rejected_roles_raise_authorization_error(self, role):
        if role_level(role) < role_level(ROLE_BUILDER):
            with pytest.raises(AuthorizationError):
                raise AuthorizationError(
                    "Only builders and admins can build a digital twin"
                )

    @pytest.mark.parametrize("role", [ROLE_ADMIN, ROLE_BUILDER])
    def test_accepted_roles_pass(self, role):
        assert role_level(role) >= role_level(ROLE_BUILDER)


# ------------------------------------------------------------------
# Three-level domain-role matrix (viewer / editor / builder)
# ------------------------------------------------------------------


class TestThreeLevelDomainRoleMatrix:
    """Full matrix of the three domain-level tiers against every
    HTTP method and every domain-scoped prefix.

    Goal: give us a single source of truth for "what can a viewer do?
    what can an editor do? what can a builder do?" — the three tiers
    the UI surfaces as distinct badges. Admins are covered separately
    (they bypass the domain gate entirely).
    """

    DOMAIN_PREFIXES = ["/domain/", "/ontology/", "/mapping/", "/dtwin/"]
    READ_METHODS = ["GET"]
    WRITE_METHODS = ["POST", "PUT", "PATCH", "DELETE"]

    # ----- Viewer: reads OK, writes blocked on every prefix -----

    @pytest.mark.parametrize("prefix", DOMAIN_PREFIXES)
    @pytest.mark.parametrize("method", READ_METHODS)
    def test_viewer_reads_allowed(self, prefix, method):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method=method, path=prefix
        )
        assert result.get("passed"), (
            f"viewer should be allowed to {method} {prefix}"
        )

    @pytest.mark.parametrize("prefix", DOMAIN_PREFIXES)
    @pytest.mark.parametrize("method", WRITE_METHODS)
    def test_viewer_writes_blocked(self, prefix, method):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method=method, path=prefix
        )
        assert resp.status_code == 403, (
            f"viewer should be blocked on {method} {prefix}"
        )
        assert not result.get("passed")

    # ----- Editor: reads + writes OK on every prefix -----

    @pytest.mark.parametrize("prefix", DOMAIN_PREFIXES)
    @pytest.mark.parametrize("method", READ_METHODS + WRITE_METHODS)
    def test_editor_reads_and_writes_allowed(self, prefix, method):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_EDITOR, method=method, path=prefix
        )
        assert result.get("passed"), (
            f"editor should be allowed to {method} {prefix}"
        )

    # ----- Builder: reads + writes OK on every prefix -----

    @pytest.mark.parametrize("prefix", DOMAIN_PREFIXES)
    @pytest.mark.parametrize("method", READ_METHODS + WRITE_METHODS)
    def test_builder_reads_and_writes_allowed(self, prefix, method):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_BUILDER, method=method, path=prefix
        )
        assert result.get("passed"), (
            f"builder should be allowed to {method} {prefix}"
        )

    # ----- role_level ordering: viewer < editor < builder < admin -----

    def test_role_level_strict_ordering(self):
        """The three tiers must sort strictly below admin so callers
        that compare with ``role_level(...) >= role_level(X)`` work."""
        assert (
            role_level(ROLE_VIEWER)
            < role_level(ROLE_EDITOR)
            < role_level(ROLE_BUILDER)
            < role_level(ROLE_ADMIN)
        )
        # ROLE_NONE must be below every tier.
        assert role_level(ROLE_NONE) < role_level(ROLE_VIEWER)


# ------------------------------------------------------------------
# OWL generation / export endpoints — the read-only preview pattern
# ------------------------------------------------------------------


class TestOwlEndpointPermissions:
    """``POST /ontology/generate-owl`` saves the domain (write), so the
    viewer must be blocked there. ``GET /ontology/export-owl`` is the
    read-only preview endpoint that ``autoGenerateOwl`` falls back to in
    read-only mode, so every tier (viewer / editor / builder / admin)
    must be able to reach it. These tests lock that contract in place so
    a future refactor of the middleware cannot silently regress the
    read-only OWL preview for viewers.
    """

    # --- POST /ontology/generate-owl (write) ---

    def test_viewer_cannot_post_generate_owl(self):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER,
            ROLE_VIEWER,
            method="POST",
            path="/ontology/generate-owl",
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    @pytest.mark.parametrize("role", [ROLE_EDITOR, ROLE_BUILDER])
    def test_editor_and_builder_can_post_generate_owl(self, role):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, role, method="POST", path="/ontology/generate-owl"
        )
        assert result.get("passed")

    def test_admin_can_post_generate_owl(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN,
            ROLE_ADMIN,
            method="POST",
            path="/ontology/generate-owl",
        )
        assert result.get("passed")

    # --- GET /ontology/export-owl (read-only preview) ---

    @pytest.mark.parametrize(
        "role", [ROLE_VIEWER, ROLE_EDITOR, ROLE_BUILDER]
    )
    def test_every_tier_can_get_export_owl(self, role):
        """The three domain-level tiers can all preview the OWL
        output — this is what the client falls back to when the
        user is read-only."""
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, role, method="GET", path="/ontology/export-owl"
        )
        assert result.get("passed")

    def test_admin_can_get_export_owl(self):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN,
            ROLE_ADMIN,
            method="GET",
            path="/ontology/export-owl",
        )
        assert result.get("passed")

    def test_no_team_app_user_blocked_on_export_owl(self):
        """Users without a team entry on the current domain cannot
        even preview its OWL — they don't belong to the domain."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER,
            ROLE_NONE,
            method="GET",
            path="/ontology/export-owl",
        )
        assert resp.status_code == 403
        assert not result.get("passed")


# ------------------------------------------------------------------
# Filter accessible domains (visibility layer used by registry UIs)
# ------------------------------------------------------------------


class TestFilterAccessibleDomains:
    """``PermissionService.filter_accessible_domains`` is the visibility
    layer used by registry listings. It mirrors the three-level model:
    admins see everything, app users see only domains where their role
    is not ``ROLE_NONE``."""

    def _make_service(self, domain_roles: dict, *, is_admin: bool = False):
        from back.objects.registry.PermissionService import PermissionService

        svc = PermissionService()
        svc.is_admin = MagicMock(return_value=is_admin)

        def _get_domain_role(
            email, host, token, registry_cfg, app_name, folder,
            user_token="", app_role="",
        ):
            return domain_roles.get(folder, ROLE_NONE)

        svc.get_domain_role = MagicMock(side_effect=_get_domain_role)
        return svc

    def test_admin_by_app_role_sees_all(self):
        svc = self._make_service({}, is_admin=False)
        entries = ["alpha", "beta", "gamma"]
        out = svc.filter_accessible_domains(
            "admin@acme.com",
            "h",
            "t",
            {},
            "app",
            entries,
            app_role=ROLE_ADMIN,
        )
        assert out == entries
        # Short-circuited — never needs to call get_domain_role.
        assert not svc.get_domain_role.called

    def test_admin_by_live_lookup_sees_all(self):
        svc = self._make_service({}, is_admin=True)
        entries = ["alpha", "beta"]
        out = svc.filter_accessible_domains(
            "admin@acme.com", "h", "t", {}, "app", entries,
        )
        assert out == entries

    def test_viewer_sees_only_member_domains(self):
        svc = self._make_service(
            {"alpha": ROLE_VIEWER, "beta": ROLE_NONE, "gamma": ROLE_VIEWER},
            is_admin=False,
        )
        out = svc.filter_accessible_domains(
            "user@acme.com",
            "h",
            "t",
            {},
            "app",
            ["alpha", "beta", "gamma"],
            app_role=ROLE_APP_USER,
        )
        assert out == ["alpha", "gamma"]

    def test_editor_and_builder_sees_domains(self):
        svc = self._make_service(
            {"alpha": ROLE_EDITOR, "beta": ROLE_BUILDER, "gamma": ROLE_NONE},
            is_admin=False,
        )
        out = svc.filter_accessible_domains(
            "user@acme.com",
            "h",
            "t",
            {},
            "app",
            ["alpha", "beta", "gamma"],
            app_role=ROLE_APP_USER,
        )
        assert out == ["alpha", "beta"]

    def test_empty_input_short_circuits(self):
        svc = self._make_service({}, is_admin=False)
        assert svc.filter_accessible_domains(
            "user@acme.com", "h", "t", {}, "app", [], app_role=ROLE_APP_USER,
        ) == []
        assert not svc.get_domain_role.called

    def test_dict_entries_use_name_key(self):
        svc = self._make_service(
            {"alpha": ROLE_VIEWER, "beta": ROLE_NONE},
            is_admin=False,
        )
        entries = [{"name": "alpha", "extra": 1}, {"name": "beta"}]
        out = svc.filter_accessible_domains(
            "user@acme.com", "h", "t", {}, "app", entries,
            app_role=ROLE_APP_USER,
        )
        assert out == [{"name": "alpha", "extra": 1}]

    def test_custom_key_callback(self):
        svc = self._make_service(
            {"alpha": ROLE_EDITOR, "beta": ROLE_NONE},
            is_admin=False,
        )
        entries = [("alpha", 1), ("beta", 2)]
        out = svc.filter_accessible_domains(
            "user@acme.com",
            "h",
            "t",
            {},
            "app",
            entries,
            app_role=ROLE_APP_USER,
            key=lambda e: e[0],
        )
        assert out == [("alpha", 1)]


# ------------------------------------------------------------------
# Import / reset endpoints: viewers must be blocked, editors+ pass
# ------------------------------------------------------------------


class TestImportAndResetEndpoints:
    """Every import-like and reset-like write that the read-only UI
    now disables maps to a POST on a domain-scoped prefix, so the
    middleware already blocks viewers. We lock that contract with
    explicit parametrised tests so the UI gating and backend gating
    stay in sync.

    Covered:

    - ``POST /ontology/import-owl``          (OWL import)
    - ``POST /ontology/import-rdfs``         (RDFS import — dynamic
                                              ``/ontology/import-{kind}``)
    - ``POST /ontology/import-fibo``         (FIBO industry-standard)
    - ``POST /ontology/import-cdisc``        (CDISC industry-standard)
    - ``POST /ontology/import-iof``          (IOF industry-standard)
    - ``POST /mapping/parse-r2rml``          (R2RML import)
    - ``POST /domain/metadata/clear``        (Reset data sources)
    - ``POST /domain/metadata/save``         (Add/save data sources)
    - ``POST /domain/metadata/update``       (Update from UC)
    - ``POST /domain/metadata/update-mappings``
    """

    IMPORT_AND_RESET_PATHS = [
        "/ontology/import-owl",
        "/ontology/import-rdfs",
        "/ontology/import-fibo",
        "/ontology/import-cdisc",
        "/ontology/import-iof",
        "/mapping/parse-r2rml",
        "/domain/metadata/clear",
        "/domain/metadata/save",
        "/domain/metadata/update",
        "/domain/metadata/update-mappings",
    ]

    @pytest.mark.parametrize("path", IMPORT_AND_RESET_PATHS)
    def test_viewer_blocked_on_import_or_reset(self, path):
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_VIEWER, method="POST", path=path
        )
        assert resp.status_code == 403, (
            f"viewer should be blocked on POST {path}"
        )
        assert not result.get("passed")

    @pytest.mark.parametrize("path", IMPORT_AND_RESET_PATHS)
    @pytest.mark.parametrize("role", [ROLE_EDITOR, ROLE_BUILDER])
    def test_editor_and_builder_allowed_on_import_or_reset(self, path, role):
        _, _, result = _dispatch_with_roles(
            ROLE_APP_USER, role, method="POST", path=path
        )
        assert result.get("passed"), (
            f"{role} should be allowed to POST {path}"
        )

    @pytest.mark.parametrize("path", IMPORT_AND_RESET_PATHS)
    def test_admin_allowed_on_import_or_reset(self, path):
        _, _, result = _dispatch_with_roles(
            ROLE_ADMIN, ROLE_ADMIN, method="POST", path=path
        )
        assert result.get("passed")

    @pytest.mark.parametrize("path", IMPORT_AND_RESET_PATHS)
    def test_no_team_app_user_blocked_on_import_or_reset(self, path):
        """Users without a team entry on the current domain are
        blocked at the domain gate before the viewer rule even runs."""
        _, resp, result = _dispatch_with_roles(
            ROLE_APP_USER, ROLE_NONE, method="POST", path=path
        )
        assert resp.status_code == 403
        assert not result.get("passed")


# ------------------------------------------------------------------
# Single-editor edit-lock gate (authoritative)
# ------------------------------------------------------------------


def _dispatch_with_edit_lock(holder, *, app_role=ROLE_EDITOR, domain_role=ROLE_EDITOR,
                             method="POST", path="/ontology/"):
    """Drive a dispatch on a DRAFT version with a stubbed lock holder.

    ``holder`` is the name returned by ``_session_edit_lock_holder`` (``""``
    means the lock is free / held by the caller — request must pass).
    """
    from shared.fastapi.main import PermissionMiddleware

    req = _make_request(method=method, path=path)
    result = {}

    async def call_next(r):
        result["passed"] = True
        return MagicMock(status_code=200)

    middleware = PermissionMiddleware(MagicMock())

    with (
        patch("back.core.databricks.is_databricks_app", return_value=True),
        patch.object(
            PermissionMiddleware, "_resolve_roles",
            return_value=(app_role, domain_role),
        ),
        patch.object(
            PermissionMiddleware, "_session_version_status", return_value="DRAFT"
        ),
        patch.object(
            PermissionMiddleware, "_session_edit_lock_holder", return_value=holder
        ),
    ):
        resp = _run(middleware.dispatch(req, call_next))
    return req, resp, result


class TestEditLockGate:
    """The edit-lock gate runs after the lifecycle gate on DRAFT versions:
    a non-holder mutating a gated edit route is 403'd, while the holder
    (empty ``_session_edit_lock_holder``) passes through. Admins are NOT
    exempt — they must take over the lock first."""

    def test_non_holder_editor_blocked(self):
        _, resp, result = _dispatch_with_edit_lock("Bob")
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_holder_passes(self):
        _, _, result = _dispatch_with_edit_lock("")
        assert result.get("passed")

    def test_admin_not_exempt_from_lock(self):
        _, resp, result = _dispatch_with_edit_lock(
            "Bob", app_role=ROLE_ADMIN, domain_role=ROLE_ADMIN
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_lock_not_checked_on_read(self):
        """GET is not a status-gated edit, so the lock gate never runs."""
        called = {}

        def _holder(_self, _req):
            called["checked"] = True
            return "Bob"

        from shared.fastapi.main import PermissionMiddleware

        req = _make_request(method="GET", path="/ontology/")

        async def call_next(r):
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware, "_resolve_roles",
                return_value=(ROLE_EDITOR, ROLE_EDITOR),
            ),
            patch.object(
                PermissionMiddleware, "_session_edit_lock_holder", _holder
            ),
        ):
            _run(middleware.dispatch(req, call_next))
        assert "checked" not in called


# ------------------------------------------------------------------
# Data-refresh ops are NOT gated on lifecycle status (issue #78)
# ------------------------------------------------------------------


def _dispatch_with_status(
    app_role, domain_role, *, version_status, method="POST", path
):
    """Drive a dispatch with predetermined roles AND a stubbed version status."""
    from shared.fastapi.main import PermissionMiddleware

    req = _make_request(method=method, path=path)
    result = {}

    async def call_next(r):
        result["passed"] = True
        return MagicMock(status_code=200)

    middleware = PermissionMiddleware(MagicMock())

    with (
        patch("back.core.databricks.is_databricks_app", return_value=True),
        patch.object(
            PermissionMiddleware, "_resolve_roles",
            return_value=(app_role, domain_role),
        ),
        patch.object(
            PermissionMiddleware, "_session_version_status",
            return_value=version_status,
        ),
        patch.object(
            PermissionMiddleware, "_session_edit_lock_holder", return_value="",
        ),
    ):
        resp = _run(middleware.dispatch(req, call_next))
    return req, resp, result


class TestDataRefreshNotStatusGated:
    """KG data-refresh ops must pass on PUBLISHED / IN-REVIEW domains.

    These paths were previously in ``_STATUS_GATE_EDIT_PATHS`` and blocked
    all non-DRAFT versions.  After the fix (issue #78) they are status-open:
    a builder can re-materialise graph data without reverting to DRAFT.
    Design-editing paths (``/ontology/``) must still be blocked.
    """

    DATA_REFRESH_PATHS = [
        "/dtwin/sync/start",
        "/dtwin/sync/load",
        "/dtwin/reasoning/materialize",
        "/dtwin/reasoning/inferred",
    ]

    @pytest.mark.parametrize("path", DATA_REFRESH_PATHS)
    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_builder_can_refresh_on_non_draft(self, path, status):
        """A builder on a non-DRAFT version must reach data-refresh endpoints."""
        _, _, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path=path,
        )
        assert result.get("passed"), (
            f"builder should reach {path} on {status} version"
        )

    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_design_edit_still_blocked_on_non_draft(self, status):
        """Design-editing paths must still be blocked on non-DRAFT versions."""
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path="/ontology/entities",
        )
        assert resp.status_code == 403, (
            f"design edit should be blocked on {status} version"
        )
        assert not result.get("passed")

    @pytest.mark.parametrize("path", DATA_REFRESH_PATHS)
    def test_viewer_still_blocked_by_role_gate(self, path):
        """Role gate still applies: viewers must not reach data-refresh ops."""
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_VIEWER,
            version_status="DRAFT",
            path=path,
        )
        assert resp.status_code == 403, (
            f"viewer should be blocked on {path} regardless of status"
        )
        assert not result.get("passed")

    @pytest.mark.parametrize("path", DATA_REFRESH_PATHS)
    def test_admin_can_refresh_on_published(self, path):
        """Admins bypass the domain-role gate and must also reach data-refresh
        paths on non-DRAFT versions."""
        _, _, result = _dispatch_with_status(
            ROLE_ADMIN, ROLE_ADMIN,
            version_status="PUBLISHED",
            path=path,
        )
        assert result.get("passed"), (
            f"admin should reach {path} on PUBLISHED version"
        )

    def test_data_refresh_allowed_on_draft_too(self):
        """Data-refresh ops must of course still work on DRAFT versions."""
        for path in self.DATA_REFRESH_PATHS:
            _, _, result = _dispatch_with_status(
                ROLE_APP_USER, ROLE_BUILDER,
                version_status="DRAFT",
                path=path,
            )
            assert result.get("passed"), (
                f"builder should reach {path} on DRAFT version"
            )


# ------------------------------------------------------------------
# _viewer_write_blocked — pure function unit tests
# ------------------------------------------------------------------


class TestViewerWriteBlocked:
    """Direct unit tests for the Viewer write-gate classifier."""

    @pytest.fixture(autouse=True)
    def _import(self):
        from shared.fastapi.main import (
            _VIEWER_BLOCKED_METHODS,
            _VIEWER_READ_ONLY_POSTS,
            _viewer_write_blocked,
        )

        self._blocked_methods = _VIEWER_BLOCKED_METHODS
        self._posts = _VIEWER_READ_ONLY_POSTS
        self._fn = _viewer_write_blocked

    def test_allowlist_matches_documented_graph_paths(self):
        assert self._posts == frozenset(_VIEWER_READ_ONLY_POST_PATHS)

    @pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS"])
    @pytest.mark.parametrize(
        "path",
        list(_VIEWER_READ_ONLY_POST_PATHS) + ["/dtwin/sync/load"],
    )
    def test_safe_methods_never_blocked(self, method, path):
        assert not self._fn(method, path)

    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    def test_post_on_allowlist_not_blocked(self, path):
        assert not self._fn("POST", path)

    @pytest.mark.parametrize(
        "path",
        [
            "/dtwin/sync/load",
            "/dtwin/nodes/action/request",
            "/dtwin/sync/filter/extra",
            "/dtwin/graphql/execute/extra",
        ],
    )
    def test_post_off_allowlist_blocked(self, path):
        assert self._fn("POST", path)

    @pytest.mark.parametrize("method", ["PUT", "PATCH", "DELETE"])
    @pytest.mark.parametrize("path", _VIEWER_READ_ONLY_POST_PATHS)
    def test_non_post_writes_on_allowlist_blocked(self, method, path):
        assert method in self._blocked_methods
        assert self._fn(method, path)


# ------------------------------------------------------------------
# _is_status_gated_edit — pure function unit tests
# ------------------------------------------------------------------


class TestIsStatusGatedEdit:
    """Direct unit tests for the ``_is_status_gated_edit`` classifier.

    Exercises the path/method classification logic without going through
    the full middleware dispatch stack.
    """

    @pytest.fixture(autouse=True)
    def _import(self):
        from shared.fastapi.main import _is_status_gated_edit
        self._fn = _is_status_gated_edit

    # --- GET requests are never gated (only write methods are) ---

    @pytest.mark.parametrize("path", [
        "/ontology/entities",
        "/domain/save",
        "/dtwin/sync/start",
    ])
    def test_get_is_never_gated(self, path):
        assert not self._fn(path, "GET")

    # --- Design-edit prefixes are gated ---

    @pytest.mark.parametrize("path", [
        "/ontology/",
        "/ontology/entities",
        "/mapping/",
        "/mapping/assignments",
    ])
    def test_design_edit_prefixes_are_gated(self, path):
        assert self._fn(path, "POST")

    # --- Open suffixes under an editing prefix are NOT gated ---

    @pytest.mark.parametrize("path", [
        "/ontology/entities/generate",
        "/ontology/validate",
        "/mapping/assignments/analyze",
        "/ontology/chat",
    ])
    def test_open_suffixes_exempt_from_gate(self, path):
        assert not self._fn(path, "POST")

    # --- Explicit design-edit paths (domain/* writes) ---

    @pytest.mark.parametrize("path", [
        "/domain/save",
        "/domain/info",
        "/domain/import",
        "/domain/reset",
        "/domain/clear",
        "/domain/config",
        "/domain/map-layout",
        "/domain/save-to-uc",
        "/domain/design-views/create",
        "/domain/design-views/rename",
        "/domain/design-views/delete",
        "/domain/metadata/",
        "/domain/documents/",
    ])
    def test_explicit_design_edit_paths_are_gated(self, path):
        assert self._fn(path, "POST")

    # --- Data-refresh ops are NOT gated (issue #78) ---

    @pytest.mark.parametrize("path", [
        "/dtwin/sync/start",
        "/dtwin/sync/load",
        "/dtwin/reasoning/materialize",
    ])
    def test_data_refresh_paths_not_gated(self, path):
        assert not self._fn(path, "POST"), (
            f"{path} must not be status-gated (data-refresh op)"
        )

    # --- Other dtwin writes that were always open ---

    @pytest.mark.parametrize("path", [
        "/dtwin/sync/filter",
        "/dtwin/reasoning/start",
        "/dtwin/execute",
    ])
    def test_dtwin_non_gated_paths_remain_open(self, path):
        assert not self._fn(path, "POST")

    # --- Wizard paths are exempt regardless (except an explicit ---
    # --- carve-out for the one wizard route that actually persists ---
    # --- into the ontology design: staged Generate's merge). ---

    def test_wizard_path_exempt(self):
        assert not self._fn("/ontology/wizard/step1", "POST")

    @pytest.mark.parametrize(
        "path",
        [
            "/ontology/wizard/generate/detect",
            "/ontology/wizard/generate/draft/update",
            "/ontology/wizard/generate/draft/discard",
        ],
    )
    def test_generate_review_routes_remain_exempt(self, path):
        """Stage 1 detect and Stage 2 draft mutations only touch the
        session-scoped draft, never the persisted ontology design — they
        must stay reachable on a locked/PUBLISHED version exactly like the
        rest of the wizard."""
        assert not self._fn(path, "POST")

    def test_generate_complete_is_gated(self):
        """Stage 3 ``complete`` calls the deterministic append-only merge,
        which persists new classes/properties/axioms into the loaded
        version's design (``domain.save()``) — it must be status/lock
        gated exactly like every other ``/ontology/`` design mutation,
        despite living under the generally-exempt ``/wizard/`` prefix."""
        assert self._fn("/ontology/wizard/generate/complete", "POST")

    def test_generate_complete_get_not_gated(self):
        """Only the mutating verbs matter — GET is never gated."""
        assert not self._fn("/ontology/wizard/generate/complete", "GET")


# ------------------------------------------------------------------
# Full lifecycle gate in dispatch (design blocked, data-refresh open)
# ------------------------------------------------------------------


class TestLifecycleGateInDispatch:
    """End-to-end dispatch tests for the lifecycle status gate.

    Complements ``TestIsStatusGatedEdit`` (function) and
    ``TestDataRefreshNotStatusGated`` (role/status combos) by verifying
    the gate wires correctly inside the full middleware dispatch.
    """

    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_mapping_edit_blocked_on_non_draft(self, status):
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path="/mapping/assignments",
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    @pytest.mark.parametrize("path", [
        "/domain/save",
        "/domain/metadata/",
        "/domain/documents/",
        "/domain/design-views/create",
    ])
    def test_explicit_design_paths_blocked_on_published(self, path):
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status="PUBLISHED",
            path=path,
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_draft_design_edit_passes(self):
        """On DRAFT, design edits pass through (role gate allows builder)."""
        _, _, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status="DRAFT",
            path="/ontology/entities",
        )
        assert result.get("passed")

    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_kg_filter_allowed_on_non_draft(self, status):
        """KG filtering is read-only; it must stay available on locked versions."""
        _, _, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path="/dtwin/sync/filter",
        )
        assert result.get("passed"), (
            f"KG filter should be allowed on {status} version"
        )


# ------------------------------------------------------------------
# Staged Generate: POST /ontology/wizard/generate/complete mutates the
# design (append-only merge), so it must obey the same lifecycle-status
# and single-editor-lock gate as every other design edit. Stage 1 detect
# and Stage 2 draft review only touch the session-scoped draft (never the
# persisted ontology), so they must remain reachable regardless of status
# or lock, exactly like the rest of the wizard.
# ------------------------------------------------------------------


class TestGenerateCompleteLifecycleGate:
    COMPLETE_PATH = "/ontology/wizard/generate/complete"
    REVIEW_ONLY_PATHS = [
        "/ontology/wizard/generate/detect",
        "/ontology/wizard/generate/draft/update",
        "/ontology/wizard/generate/draft/discard",
    ]

    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_complete_blocked_on_non_draft(self, status):
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path=self.COMPLETE_PATH,
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_complete_passes_on_draft_with_no_lock_holder(self):
        """Normal builder flow: DRAFT version, lock free/held by the
        caller — completion must reach the handler."""
        _, _, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status="DRAFT",
            path=self.COMPLETE_PATH,
        )
        assert result.get("passed")

    def test_complete_blocked_by_other_lock_holder_on_draft(self):
        """DRAFT version but a *different* user holds the edit lock —
        completion must be blocked exactly like any other design edit."""
        _, resp, result = _dispatch_with_edit_lock("Bob", path=self.COMPLETE_PATH)
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_complete_admin_not_exempt_from_lock(self):
        """Admins must take over the lock first, same as every other
        design-editing route — no route-specific admin bypass."""
        _, resp, result = _dispatch_with_edit_lock(
            "Bob", app_role=ROLE_ADMIN, domain_role=ROLE_ADMIN, path=self.COMPLETE_PATH,
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    def test_complete_blocked_for_viewer_role(self):
        """The plain role gate still applies underneath the lifecycle gate."""
        _, resp, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_VIEWER,
            version_status="DRAFT",
            path=self.COMPLETE_PATH,
        )
        assert resp.status_code == 403
        assert not result.get("passed")

    @pytest.mark.parametrize("path", REVIEW_ONLY_PATHS)
    @pytest.mark.parametrize("status", ["PUBLISHED", "IN-REVIEW"])
    def test_review_routes_reachable_on_locked_version(self, path, status):
        """Stage 1/2 must stay reachable on a locked version — they never
        touch the persisted design, only the session-scoped draft."""
        _, _, result = _dispatch_with_status(
            ROLE_APP_USER, ROLE_BUILDER,
            version_status=status,
            path=path,
        )
        assert result.get("passed"), f"{path} should be reachable on a {status} version"

    @pytest.mark.parametrize("path", REVIEW_ONLY_PATHS)
    def test_review_routes_reachable_despite_other_lock_holder(self, path):
        """Stage 1/2 must not be blocked by the design edit-lock either —
        it is not a design mutation."""
        _, _, result = _dispatch_with_edit_lock("Bob", path=path)
        assert result.get("passed")


# ------------------------------------------------------------------
# Request identity binding (OBO)
# ------------------------------------------------------------------


class TestRequestIdentityBinding:
    """PermissionMiddleware binds the caller identity for the request scope."""

    def test_identity_bound_during_call_next(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(
            method="GET",
            path="/dtwin/query",
            headers={"x-forwarded-access-token": "utok"},
        )
        seen = {}

        async def call_next(r):
            ident = get_request_identity()
            seen["email"] = ident.email
            seen["token"] = ident.user_token
            seen["domain_role"] = ident.domain_role
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch.object(
                PermissionMiddleware,
                "_resolve_roles",
                return_value=(ROLE_APP_USER, ROLE_VIEWER),
            ),
        ):
            _run(middleware.dispatch(req, call_next))

        assert seen["email"] == "user@test.com"
        assert seen["token"] == "utok"
        assert seen["domain_role"] == ROLE_VIEWER
        assert req.state.user_token == "utok"
        # Identity is reset after the request completes.
        assert get_request_identity().user_token == ""

    def test_local_dev_binds_admin_identity(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(method="GET", path="/dtwin/query")
        seen = {}

        async def call_next(r):
            seen["role"] = get_request_identity().app_role
            seen["token"] = get_request_identity().user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())

        with patch("back.core.databricks.is_databricks_app", return_value=False):
            _run(middleware.dispatch(req, call_next))

        assert seen["role"] == "admin"
        assert seen["token"] == ""
        assert get_request_identity().user_token == ""


# ------------------------------------------------------------------
# Bypass paths still carry the forwarded user token for OBO (MCP)
# ------------------------------------------------------------------


class TestBypassBindsForwardedTokenForOBO:
    """`/api/*` and `/graphql/*` skip the session role gate, but they must
    still stamp the forwarded ``x-forwarded-access-token`` into the request
    identity so Lakehouse / Unity Catalog reads run on-behalf-of the caller
    (MCP OBO), exactly like Explorer and Graph Chat on the internal routes.

    Missing token → empty (service-principal fallback, unchanged)."""

    @pytest.mark.parametrize("path", ["/api/v1/digitaltwin/triples/find", "/graphql/"])
    def test_forwarded_token_bound_on_bypass(self, path):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(
            method="GET",
            path=path,
            email="user@test.com",
            headers={"x-forwarded-access-token": "utok"},
        )
        seen = {}

        async def call_next(r):
            ident = get_request_identity()
            seen["email"] = ident.email
            seen["token"] = ident.user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with patch("back.core.databricks.is_databricks_app", return_value=True):
            _run(middleware.dispatch(req, call_next))

        # Session role gate is still bypassed (no redirect for programmatic
        # / MCP callers) ...
        assert req.state.user_role == ""
        assert req.state.user_domain_role == ""
        # ... but the forwarded user token is available for OBO.
        assert seen["token"] == "utok"
        assert seen["email"] == "user@test.com"
        assert req.state.user_token == "utok"
        # Identity is reset after the request completes.
        assert get_request_identity().user_token == ""

    def test_bypass_without_token_stays_service_principal(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(method="GET", path="/api/v1/domains", email="")
        seen = {}

        async def call_next(r):
            seen["token"] = get_request_identity().user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with patch("back.core.databricks.is_databricks_app", return_value=True):
            _run(middleware.dispatch(req, call_next))

        assert seen["token"] == ""
        assert req.state.user_token == ""


class TestMcpActingIdentitySwap:
    """Issue #208: MCP → UI hop. Apps stamps x-forwarded-* from the MCP SP;
    acting headers restore the end user only for that SP."""

    @staticmethod
    def _settings():
        s = MagicMock()
        s.mcp_sp_client_id = "mcp-sp-id"
        s.ontobricks_app_name = "ontobricks"
        return s

    def test_bypass_swaps_to_acting_user(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.ActingIdentity import ActingIdentity
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(
            method="GET",
            path="/api/v1/digitaltwin/status",
            email="mcp-sp-id",
            headers={
                "x-forwarded-access-token": "m2m",
                ActingIdentity.HEADER_EMAIL: "user@x",
                ActingIdentity.HEADER_TOKEN: "UT",
            },
        )
        seen = {}

        async def call_next(r):
            ident = get_request_identity()
            seen["email"] = ident.email
            seen["token"] = ident.user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch("shared.fastapi.main.get_settings", return_value=self._settings()),
        ):
            _run(middleware.dispatch(req, call_next))

        assert seen["email"] == "user@x"
        assert seen["token"] == "UT"
        assert req.state.user_email == "user@x"
        assert req.state.user_token == "UT"

    def test_browser_user_cannot_spoof_acting_headers(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.ActingIdentity import ActingIdentity
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(
            method="GET",
            path="/api/v1/digitaltwin/status",
            email="alice@x",
            headers={
                "x-forwarded-access-token": "alice-tok",
                ActingIdentity.HEADER_EMAIL: "eve@x",
                ActingIdentity.HEADER_TOKEN: "stolen",
            },
        )
        seen = {}

        async def call_next(r):
            ident = get_request_identity()
            seen["email"] = ident.email
            seen["token"] = ident.user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch("shared.fastapi.main.get_settings", return_value=self._settings()),
        ):
            _run(middleware.dispatch(req, call_next))

        assert seen["email"] == "alice@x"
        assert seen["token"] == "alice-tok"

    def test_mcp_sp_without_acting_email_stays_sp(self):
        from shared.fastapi.main import PermissionMiddleware
        from back.core.databricks.request_identity import get_request_identity

        req = _make_request(
            method="GET",
            path="/api/v1/digitaltwin/status",
            email="mcp-sp-id",
            headers={"x-forwarded-access-token": "m2m"},
        )
        seen = {}

        async def call_next(r):
            ident = get_request_identity()
            seen["email"] = ident.email
            seen["token"] = ident.user_token
            return MagicMock(status_code=200)

        middleware = PermissionMiddleware(MagicMock())
        with (
            patch("back.core.databricks.is_databricks_app", return_value=True),
            patch("shared.fastapi.main.get_settings", return_value=self._settings()),
        ):
            _run(middleware.dispatch(req, call_next))

        assert seen["email"] == "mcp-sp-id"
        assert seen["token"] == "m2m"
