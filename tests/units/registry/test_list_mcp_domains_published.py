"""``list_mcp_domains``: the MCP surface lists and serves published contexts only.

The listing is decided from the cached per-version metadata (``status``,
``last_build``), so these tests inject that metadata directly.
"""

import pytest

from back.objects.registry import RegistryCfg, RegistryService
from tests.units.registry.test_registry_store import _InMemoryStore

pytestmark = pytest.mark.unit


def _svc(details):
    svc = RegistryService(
        RegistryCfg(catalog="c", schema="s", volume="v"), uc=None, store=_InMemoryStore()
    )
    svc.list_domain_details_cached = lambda: (True, details, "")
    return svc


def _details():
    return [
        {
            "name": "sales",
            "description": "Sales",
            "mcp_policy": {},
            "versions": [
                {"version": "1", "status": "PUBLISHED", "last_build": "2026-01-01",
                 "graph_backend": "lakebase"},
                # A newer draft that was never built must not hide the published graph.
                {"version": "2", "status": "DRAFT", "last_build": "", "graph_backend": "lakebase"},
            ],
        },
        {
            "name": "draft_only",
            "description": "Work in progress",
            "mcp_policy": {},
            "versions": [{"version": "1", "status": "DRAFT", "last_build": "2026-01-01"}],
        },
        {
            "name": "two_published",
            "description": "Legacy data",
            "mcp_policy": {},
            "versions": [
                {"version": "9", "status": "PUBLISHED", "last_build": ""},
                {"version": "10", "status": "PUBLISHED", "last_build": ""},
            ],
        },
    ]


def _by_name(rows):
    return {r["name"]: r for r in rows}


def test_published_only_drops_contexts_without_a_published_version():
    ok, rows, _ = _svc(_details()).list_mcp_domains(published_only=True)

    assert ok
    assert [r["name"] for r in rows] == ["sales", "two_published"]


def test_published_entry_reports_the_published_version_and_its_graph():
    rows = _by_name(_svc(_details()).list_mcp_domains(published_only=True)[1])

    assert rows["sales"]["published_version"] == "1"
    assert rows["sales"]["has_graph"] is True
    assert rows["sales"]["graph_backend"] == "lakebase"


def test_highest_numeric_published_version_wins():
    rows = _by_name(_svc(_details()).list_mcp_domains(published_only=True)[1])

    assert rows["two_published"]["published_version"] == "10"
    assert rows["two_published"]["has_graph"] is False


def test_default_listing_is_unchanged_for_the_ui_and_still_reports_the_published_version():
    ok, rows, _ = _svc(_details()).list_mcp_domains()
    by_name = _by_name(rows)

    assert ok
    assert set(by_name) == {"sales", "draft_only", "two_published"}
    # The graph flag still describes the numeric-latest version (the draft here).
    assert by_name["sales"]["has_graph"] is False
    assert by_name["sales"]["published_version"] == "1"
    assert by_name["draft_only"]["published_version"] is None
