"""Team gate for graph data access on all backends.

The middleware already blocks non-members from domain-scoped HTTP routes, but
Lakebase / Neo4j reads authenticate as the service principal (no UC identity),
so this explicit check is the sole authorization for those stores. It also
guards UC reads as defence in depth. No-op outside Databricks App mode.
"""

from __future__ import annotations

from fastapi import Request

from back.core.databricks import is_databricks_app
from back.core.errors import AuthorizationError
from back.objects.registry import ROLE_ADMIN, ROLE_BUILDER, ROLE_VIEWER, role_level


def assert_domain_graph_read(request: Request) -> None:
    """Raise :class:`AuthorizationError` if the caller may not read the graph.

    App admins bypass the Team requirement (they are treated as domain admin).
    Everyone else must hold at least the Viewer role on the loaded domain.
    """
    if not is_databricks_app():
        return

    app_role = getattr(request.state, "user_role", "") or ""
    if app_role == ROLE_ADMIN:
        return

    domain_role = getattr(request.state, "user_domain_role", "") or ""
    if role_level(domain_role) < role_level(ROLE_VIEWER):
        raise AuthorizationError("You are not a member of this context's team")


def assert_other_domain_graph_read(request: Request, domain_name: str, settings) -> None:
    """Raise if the caller may not read the graph of *another* context.

    Used when a request reaches into a context other than the loaded one (a
    virtual entity's source context). Resolves the caller's role on
    *domain_name* without touching ``request.state``, so the loaded context's
    role is left intact. App admins bypass the Team requirement. No-op outside
    Databricks App mode.
    """
    if not is_databricks_app():
        return
    if (getattr(request.state, "user_role", "") or "") == ROLE_ADMIN:
        return

    from back.objects.domain import SettingsService

    role = SettingsService.resolve_domain_role(request, domain_name, settings)
    if role_level(role) < role_level(ROLE_VIEWER):
        raise AuthorizationError(f"You are not a member of context '{domain_name}' team")


def assert_public_graph_read(request: Request, domain, settings) -> None:
    """Team gate for the **public** ``/api`` + ``/graphql`` graph-read surface.

    ``PermissionMiddleware`` bypasses the session role gate on those prefixes
    (so programmatic / MCP callers are not 302-redirected), which leaves
    ``request.state`` carrying empty roles. This resolves the **forwarded**
    user's role for the **target** (query-param / MCP-selected) *domain* and
    stamps it onto ``request.state`` before delegating to
    :func:`assert_domain_graph_read` — so MCP-driven reads get the same
    Viewer+ / admin-bypass / fail-closed rules as Explorer and Graph Chat.
    Unattended callers with no forwarded user resolve to ``none`` → 403.

    No-op outside Databricks App mode (local / PAT dev is unrestricted).
    """
    if not is_databricks_app():
        return

    from back.objects.domain import SettingsService

    folder = getattr(domain, "domain_folder", "") or ""
    domain_role = SettingsService.resolve_domain_role(request, folder, settings)
    request.state.user_domain_role = domain_role
    if role_level(domain_role) >= role_level(ROLE_ADMIN):
        request.state.user_role = ROLE_ADMIN
    assert_domain_graph_read(request)


def assert_public_graph_write(request: Request, domain, settings) -> None:
    """Builder gate for public routes that **write** to the graph.

    Same role resolution as :func:`assert_public_graph_read`, then requires
    at least the Builder role on the target domain (app admins bypass).
    No-op outside Databricks App mode.
    """
    if not is_databricks_app():
        return
    assert_public_graph_read(request, domain, settings)
    if (getattr(request.state, "user_role", "") or "") == ROLE_ADMIN:
        return
    domain_role = getattr(request.state, "user_domain_role", "") or ""
    if role_level(domain_role) < role_level(ROLE_BUILDER):
        raise AuthorizationError("The Builder role is required to modify this context's graph")
