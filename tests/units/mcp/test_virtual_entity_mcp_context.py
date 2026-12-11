"""MCP contracts: virtual (reference) entities are labelled with their source context.

A virtual entity lives in another context. The MCP must say so in
``describe_ontology`` (inventory tag) and in the ``[Context]`` block of
``describe_entity`` / ``get_entity_context``, with the source domain and version.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
MCP_SRC = REPO_ROOT / "src" / "mcp-server"

if str(MCP_SRC) not in sys.path:
    sys.path.insert(0, str(MCP_SRC))

VIRTUAL_CLASS = {
    "name": "Customer",
    "uri": "http://example.org/Customer",
    "reference": True,
    "importedFrom": {"domain": "crm", "version": "3"},
}


@pytest.fixture(scope="module")
def formatting():
    try:
        from server import formatting as fmt  # type: ignore[import-not-found]
        from server import tools  # type: ignore[import-not-found]
    except ImportError as exc:
        pytest.skip(f"MCP server not importable: {exc}")
    return fmt, tools


def test_inventory_tag_names_source_domain_and_version(formatting):
    _, tools = formatting
    tags = tools._class_inventory_tags(dict(VIRTUAL_CLASS))
    assert tags[0] == "virtual → crm v3"


def test_inventory_tag_falls_back_when_source_is_unknown(formatting):
    _, tools = formatting
    tags = tools._class_inventory_tags({"name": "Customer", "reference": True})
    assert tags == ["virtual → another context"]


def test_inventory_has_no_virtual_tag_for_local_class(formatting):
    _, tools = formatting
    assert not any(t.startswith("virtual") for t in tools._class_inventory_tags({"name": "Order"}))


def test_context_block_shows_virtual_source_even_without_other_metadata(formatting):
    fmt, _ = formatting
    text = fmt._format_class_context_block("CUST1", dict(VIRTUAL_CLASS))
    assert "[Context — class: Customer]" in text
    assert "virtual → crm v3 — defined in its source context, read-only here" in text


def test_context_block_stays_empty_for_plain_local_class(formatting):
    fmt, _ = formatting
    assert fmt._format_class_context_block("ORD1", {"name": "Order"}) == ""


def test_session_ingest_keeps_virtual_origin(formatting):
    pytest.importorskip("fastmcp")
    from server.session import MCPServerSession  # type: ignore[import-not-found]

    stub = SimpleNamespace(
        class_actions={},
        _st=SimpleNamespace(class_actions_loaded=False),
        ensure_tool_allowed=lambda _name: None,
    )
    stub._state = lambda: stub._st
    MCPServerSession._ingest_class_actions(stub, [dict(VIRTUAL_CLASS)])

    entry = stub.class_actions[VIRTUAL_CLASS["uri"]]
    assert entry["reference"] is True
    assert entry["importedFrom"] == {"domain": "crm", "version": "3"}


def test_api_exposes_only_domain_and_version_of_the_source():
    from api.routers.domains import ClassActionsItem, _virtual_fields

    raw = dict(VIRTUAL_CLASS, importedFrom={
        "domain": "crm", "version": "3",
        "uri": "http://internal/crm", "segment": "crm_seg", "instance_base": "http://x/",
    })
    assert _virtual_fields(raw) == {
        "reference": True,
        "importedFrom": {"domain": "crm", "version": "3"},
    }
    assert _virtual_fields({"name": "Order"}) == {"reference": False, "importedFrom": None}

    item = ClassActionsItem(name="Customer", uri="http://example.org/Customer", **_virtual_fields(raw))
    dumped = item.model_dump(exclude_none=True)
    assert dumped["reference"] is True
    assert dumped["importedFrom"] == {"domain": "crm", "version": "3"}
