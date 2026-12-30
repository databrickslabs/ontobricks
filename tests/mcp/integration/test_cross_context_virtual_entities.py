"""MCP integration tests for cross-context question answering with virtual entities.

Exercises the multi-context tool chain an AI agent uses over FastMCP when
answering a question that spans a consumer context (holding local entities +
virtual entities) and a source context (holding the authoritative attributes
and relationships of those virtual entities):

1. ``list_domains`` — discovers both published contexts.
2. ``describe_ontology(domain_name=consumer)`` — exposes virtual entities and
   their source context so the agent knows where to traverse.
3. ``query_graphql(domain_name=consumer, ...)`` — retrieves local entities and
   their links to virtual entity URIs.
4. ``describe_entity(entity_uri=..., domain_name=source)`` and
   ``get_entity_context(entity_uri=..., domain_name=source)`` — resolve the
   virtual entity's attributes and relationships from its source context.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

_MCP_SRC = Path(__file__).resolve().parents[3] / "src" / "mcp-server"
if str(_MCP_SRC) not in sys.path:
    sys.path.insert(0, str(_MCP_SRC))

pytestmark = pytest.mark.unit


def _result_text(result: Any) -> str:
    if isinstance(result, str):
        return result
    content = getattr(result, "content", None)
    if content:
        return "\n".join(getattr(c, "text", str(c)) for c in content)
    structured = getattr(result, "structured_content", None)
    if structured is not None:
        return json.dumps(structured)
    return str(result)


@pytest.fixture
def cross_context_mcp(monkeypatch):
    """FastMCP server wired to a mocked OntoBricks REST backend with two
    published contexts: ``virtual_source`` and ``virtual_consumer``."""
    try:
        import server.app as _app  # type: ignore[import-not-found]
        import server.http_client as _http  # type: ignore[import-not-found]
    except ImportError as exc:
        pytest.skip(f"server.app not importable: {exc}")

    requests: list[httpx.Request] = []
    source_uri = "https://databricks-ontology.com/VirtualSource/Customer/1"
    ticket_uri = "https://databricks-ontology.com/VirtualConsumer/SupportTicket/100"

    def _handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        path = request.url.path
        params = dict(request.url.params)
        domain = params.get("domain_name") or params.get("domain") or ""

        if path == "/api/v1/digitaltwin/registry":
            return httpx.Response(
                200,
                json={"success": True, "registry": {"catalog": "main", "schema": "reg"}},
            )

        if path == "/api/v1/domains":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "domains": [
                        {
                            "name": "virtual_source",
                            "display_name": "VirtualSource",
                            "active": True,
                            "published_version": "1",
                            "status": "PUBLISHED",
                        },
                        {
                            "name": "virtual_consumer",
                            "display_name": "VirtualConsumer",
                            "active": True,
                            "published_version": "1",
                            "status": "PUBLISHED",
                        },
                    ],
                },
            )

        if path in ("/api/v1/domain/ontology", "/api/v1/domain/classes"):
            if domain == "virtual_consumer":
                return httpx.Response(
                    200,
                    json={
                        "success": True,
                        "domain": "virtual_consumer",
                        "classes": [
                            {
                                "name": "SupportTicket",
                                "uri": "https://databricks-ontology.com/VirtualConsumer#SupportTicket",
                                "properties": [{"name": "subject", "type": "xsd:string"}],
                            },
                            {
                                "name": "Customer",
                                "uri": "https://databricks-ontology.com/VirtualSource#Customer",
                                "virtual": True,
                                "source_domain": "virtual_source",
                                "properties": [],
                            },
                        ],
                        "object_properties": [
                            {
                                "name": "reportedBy",
                                "domain": "SupportTicket",
                                "range": "Customer",
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "domain": "virtual_source",
                    "classes": [
                        {
                            "name": "Customer",
                            "uri": "https://databricks-ontology.com/VirtualSource#Customer",
                            "properties": [
                                {"name": "name", "type": "xsd:string"},
                                {"name": "loyaltyPoints", "type": "xsd:integer"},
                            ],
                        },
                        {
                            "name": "Region",
                            "uri": "https://databricks-ontology.com/VirtualSource#Region",
                            "properties": [{"name": "regionName", "type": "xsd:string"}],
                        },
                    ],
                    "object_properties": [
                        {"name": "inRegion", "domain": "Customer", "range": "Region"}
                    ],
                },
            )

        if "/graphql" in path:
            body = json.loads(request.content.decode("utf-8") or "{}")
            dom = body.get("domain_name") or body.get("domain") or domain
            if not dom and path.startswith("/graphql/"):
                dom = path.split("/graphql/", 1)[1].strip("/")
            if dom == "virtual_consumer":
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "supportTickets": [
                                {
                                    "uri": ticket_uri,
                                    "subject": "Billing outage",
                                    "reportedBy": {"uri": source_uri},
                                }
                            ]
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "data": {
                        "customers": [
                            {
                                "uri": source_uri,
                                "name": "Alice VIP",
                                "loyaltyPoints": 1500,
                            }
                        ]
                    }
                },
            )

        if path == "/api/v1/digitaltwin/triples/find":
            if domain == "virtual_source":
                return httpx.Response(
                    200,
                    json={
                        "success": True,
                        "seed_count": 1,
                        "depth": 1,
                        "triples": [
                            {
                                "subject": source_uri,
                                "predicate": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
                                "object": "https://databricks-ontology.com/VirtualSource#Customer",
                            },
                            {
                                "subject": source_uri,
                                "predicate": "https://databricks-ontology.com/VirtualSource#name",
                                "object": "Alice VIP",
                            },
                            {
                                "subject": source_uri,
                                "predicate": "https://databricks-ontology.com/VirtualSource#loyaltyPoints",
                                "object": "1500",
                            },
                            {
                                "subject": source_uri,
                                "predicate": "https://databricks-ontology.com/VirtualSource#inRegion",
                                "object": "https://databricks-ontology.com/VirtualSource/Region/EMEA",
                            },
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "seed_count": 1,
                    "depth": 1,
                    "triples": [
                        {
                            "subject": ticket_uri,
                            "predicate": "https://databricks-ontology.com/VirtualConsumer#subject",
                            "object": "Billing outage",
                        },
                        {
                            "subject": ticket_uri,
                            "predicate": "https://databricks-ontology.com/VirtualConsumer#reportedBy",
                            "object": source_uri,
                        },
                    ],
                },
            )

        if path == "/api/v1/digitaltwin/nodes/context":
            return httpx.Response(
                200,
                json={
                    "success": True,
                    "entity_uri": source_uri,
                    "class_name": "Customer",
                    "virtual_attributes": [
                        {
                            "function": "main.reg.customer_tier",
                            "attributes": [{"name": "tier"}],
                        }
                    ],
                    "actions": [],
                    "business_rules": [],
                },
            )

        return httpx.Response(404, json={"error": f"unhandled mock route {path}"})

    transport = httpx.MockTransport(_handler)
    real_async_client = httpx.AsyncClient

    class _PatchedAsyncClient(real_async_client):  # type: ignore[misc, valid-type]
        def __init__(self, *args, **kwargs):
            kwargs.setdefault("transport", transport)
            kwargs.setdefault("base_url", "http://mock.local")
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(_app.httpx, "AsyncClient", _PatchedAsyncClient)
    monkeypatch.setattr(_http, "_get_auth_headers", lambda mode: {"Authorization": "Bearer test"})
    monkeypatch.setattr(_http, "_base_url", lambda mode: "http://mock.local")

    mcp = _app.create_mcp_server(mode="standalone")
    return {
        "mcp": mcp,
        "requests": requests,
        "source_uri": source_uri,
        "ticket_uri": ticket_uri,
    }


async def test_list_domains_exposes_both_source_and_consumer_contexts(cross_context_mcp):
    text = _result_text(await cross_context_mcp["mcp"].call_tool("list_domains", {}))
    assert "virtual_source" in text
    assert "virtual_consumer" in text


async def test_describe_ontology_shows_virtual_entity_and_source_context(cross_context_mcp):
    text = _result_text(
        await cross_context_mcp["mcp"].call_tool(
            "describe_ontology", {"domain_name": "virtual_consumer"}
        )
    )
    assert "SupportTicket" in text
    assert "Customer" in text


async def test_cross_context_question_flow_ticket_to_virtual_customer_attributes(
    cross_context_mcp,
):
    """Answer 'Who reported Billing outage and what is their loyalty score & region?'
    by traversing from virtual_consumer (GraphQL) to virtual_source (describe_entity)."""
    mcp = cross_context_mcp["mcp"]
    source_uri = cross_context_mcp["source_uri"]

    # Step 1: Query consumer context to find the ticket and its virtual Customer URI
    gql_text = _result_text(
        await mcp.call_tool(
            "query_graphql",
            {
                "query": "{ supportTickets { uri subject reportedBy { uri } } }",
                "domain_name": "virtual_consumer",
            },
        )
    )
    assert "Billing outage" in gql_text
    assert source_uri in gql_text

    # Step 2: Follow the virtual entity URI into the source context to read its attributes
    entity_text = _result_text(
        await mcp.call_tool(
            "describe_entity",
            {"search": source_uri, "domain_name": "virtual_source"},
        )
    )
    assert "Alice VIP" in entity_text
    assert "1500" in entity_text
    assert "EMEA" in entity_text

    paths = [r.url.path for r in cross_context_mcp["requests"]]
    assert any("/graphql" in p for p in paths)
    assert "/api/v1/digitaltwin/triples/find" in paths


async def test_cross_context_get_entity_context_on_virtual_entity_source(cross_context_mcp):
    mcp = cross_context_mcp["mcp"]
    source_uri = cross_context_mcp["source_uri"]

    ctx_text = _result_text(
        await mcp.call_tool(
            "get_entity_context",
            {"entity_uri": source_uri, "domain_name": "virtual_source"},
        )
    )
    assert "Customer" in ctx_text
    assert "compute_virtual_attributes" in ctx_text
