"""The MCP server reads only PUBLISHED contexts, pinned to their published version.

Exercised on :class:`MCPServerSession` with the registry listing faked as the
backend answers ``GET /api/v1/domains`` (honouring ``published_only``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import httpx
import pytest

_MCP_SRC = Path(__file__).resolve().parents[3] / "src" / "mcp-server"
if str(_MCP_SRC) not in sys.path:
    sys.path.insert(0, str(_MCP_SRC))

try:
    from server import http_client as _http
    from server import session as _session_mod
    from server.constants import API_V1_DOMAINS, PUBLISHED_BLOCKED_TOOLS
    from server.session import MCPServerSession, _DOMAINS_TTL_SECONDS
except ImportError as exc:  # pragma: no cover - env without fastmcp
    pytest.skip(f"MCP server not importable: {exc}", allow_module_level=True)

pytestmark = pytest.mark.unit


class _Registry:
    """Fake ``GET /api/v1/domains`` that filters on ``published_only`` like the backend."""

    def __init__(self, domains):
        self.domains = domains
        self.calls: list[tuple[str, dict]] = []
        self.fail = False

    async def get(self, client, path, params=None):
        self.calls.append((path, dict(params or {})))
        if self.fail:
            raise httpx.ConnectError("registry unreachable")
        if path != API_V1_DOMAINS:
            return {"success": True}
        listed = self.domains
        if (params or {}).get("published_only") == "true":
            listed = [d for d in listed if d.get("published_version")]
        return {"success": True, "domains": listed}


@pytest.fixture
def registry(monkeypatch):
    fake = _Registry(
        [
            {"name": "sales", "published_version": "3", "has_graph": True, "mcp_policy": {}},
            {"name": "draft", "published_version": None, "has_graph": True, "mcp_policy": {}},
        ]
    )
    monkeypatch.setattr(_http, "_get", fake.get)
    monkeypatch.setattr(_http, "_get_auth_headers", lambda mode: {})
    return fake


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(_session_mod, "_now", lambda: now[0])
    return now


def _session() -> MCPServerSession:
    s = MCPServerSession("standalone")
    s.registry.update(catalog="cat", schema="sch", _loaded=True)
    return s


async def test_a_context_without_a_published_version_is_refused(registry) -> None:
    s = _session()

    message = await s.require_domain("list_entity_types", "draft")

    assert message is not None
    assert "no published version" in message
    assert s.selected_domain_name is None


async def test_a_published_context_is_served_pinned_to_its_published_version(registry) -> None:
    s = _session()

    assert await s.require_domain("get_status", "sales") is None

    params = s.domain_params()
    assert params["domain_name"] == "sales"
    assert params["domain_version"] == "3"


async def test_the_listing_asks_the_backend_for_published_contexts_only(registry) -> None:
    s = _session()
    await s.require_domain("get_status", "sales")

    path, params = registry.calls[0]
    assert path == API_V1_DOMAINS
    assert params["published_only"] == "true"


async def test_a_draft_context_is_never_the_unique_default(registry) -> None:
    s = _session()
    await s.ensure_domain_policies()

    assert set(s.domain_policy) == {"sales"}
    assert s.resolve_domain_name() == "sales"


async def test_a_registry_failure_fails_closed(registry) -> None:
    s = _session()
    await s.require_domain("get_status", "sales")
    registry.fail = True

    # Force a re-read: the cached listing is now stale.
    s._domains_loaded_at = float("-inf")
    message = await s.require_domain("get_status", "sales")

    assert message is not None
    assert "no published version" in message


async def test_an_unpublish_takes_effect_once_the_listing_is_stale(registry, clock) -> None:
    s = _session()
    assert await s.require_domain("get_status", "sales") is None

    registry.domains = [{"name": "sales", "published_version": None, "mcp_policy": {}}]
    clock[0] += _DOMAINS_TTL_SECONDS - 1
    assert await s.require_domain("get_status", "sales") is None  # still trusted

    clock[0] += 2
    assert await s.require_domain("get_status", "sales") is not None


async def test_a_new_publish_repins_the_version_after_the_window(registry, clock) -> None:
    s = _session()
    await s.require_domain("get_status", "sales")

    registry.domains = [{"name": "sales", "published_version": "4", "mcp_policy": {}}]
    clock[0] += _DOMAINS_TTL_SECONDS + 1
    await s.require_domain("get_status", "sales")

    assert s.domain_params()["domain_version"] == "4"


async def test_prepared_graph_tools_are_refused_on_a_published_context(registry) -> None:
    s = _session()
    await s.require_domain("get_status", "sales")

    for tool in PUBLISHED_BLOCKED_TOOLS:
        assert s.ensure_tool_allowed(tool) is not None
        assert tool in s.hidden_for("sales")
    assert s.ensure_tool_allowed("get_status") is None


async def test_pin_version_pins_a_request_body_too(registry) -> None:
    s = _session()
    await s.require_domain("get_status", "sales")

    body = s.pin_version({"entity_uri": "u"}, "sales")

    assert body == {"entity_uri": "u", "domain_version": "3"}
