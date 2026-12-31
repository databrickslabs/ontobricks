"""Binding of a class dashboard to one entity (#264)."""

from unittest.mock import MagicMock, patch

import pytest

from back.objects.digitaltwin.node.NodeDashboardService import NodeDashboardService

MODULE = "back.objects.digitaltwin.node.NodeDashboardService"
BASE = "https://h.com/embed/dashboardsv3/01ef?o=1"
URI = "https://example.com/Customer/C-1"
TRIPLES = [
    {"subject": URI, "predicate": "https://example.com/region", "object": "EMEA"},
    {"subject": URI, "predicate": "https://example.com/FirstName", "object": "Ada"},
]


def _mapping(attribute, widget="w1"):
    return {"attribute": attribute, "pageId": "p1", "widgetId": widget}


async def _resolve(params, *, triples=TRIPLES, store_error=None, meta=None, base=BASE):
    store = MagicMock()
    store.get_triples_for_subjects.return_value = triples
    store.get_triples_for_subjects.side_effect = store_error
    with (
        patch(f"{MODULE}.get_graphdb", return_value=store) as get_store,
        patch(f"{MODULE}.effective_graph_query_table", return_value="c.s.t"),
        patch(
            f"{MODULE}.get_databricks_host_and_token",
            return_value=("https://h.com", "tok"),
        ),
        patch(f"{MODULE}.DatabricksClient") as client,
    ):
        client.return_value.get_dashboard_parameters.return_value = meta or {}
        cls = {"name": "Customer", "dashboard": base, "dashboardParams": params}
        out = await NodeDashboardService.resolve(MagicMock(), MagicMock(), cls, URI)
    return out, get_store


@pytest.mark.asyncio
async def test_each_parameter_gets_its_own_attribute_value():
    out, _ = await _resolve({"cid": _mapping("__ID__"), "reg": _mapping("region", "w2")})
    assert out["embed_url"] == f"{BASE}&f_p1~w1=C-1&f_p1~w2=EMEA"


@pytest.mark.asyncio
async def test_id_only_mapping_does_not_read_the_graph():
    out, get_store = await _resolve({"cid": _mapping("__ID__")})
    assert out["embed_url"] == f"{BASE}&f_p1~w1=C-1"
    get_store.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("mapping", ["region", {"attribute": "REGION"}])
async def test_legacy_and_unlinked_mappings_use_the_keyword(mapping):
    out, _ = await _resolve({"reg": mapping})
    assert out["embed_url"] == f"{BASE}&reg=EMEA"


@pytest.mark.asyncio
async def test_unresolved_attribute_is_dropped_not_replaced_by_the_id():
    out, _ = await _resolve({"cid": _mapping("__ID__"), "x": _mapping("missing", "w2")})
    assert out["embed_url"] == f"{BASE}&f_p1~w1=C-1"


@pytest.mark.asyncio
async def test_graph_failure_falls_back_to_generic_id():
    out, _ = await _resolve({"reg": _mapping("region")}, store_error=RuntimeError("x"))
    assert out["embed_url"] == f"{BASE}&ID=C-1"


@pytest.mark.asyncio
async def test_databricks_error_keeps_the_embed_url():
    out, _ = await _resolve({}, meta={"error": "HTTP 403", "parameters": []})
    assert out["name"] is None
    assert out["embed_url"] == f"{BASE}&ID=C-1"


@pytest.mark.asyncio
async def test_class_without_dashboard_returns_none():
    out, _ = await _resolve({}, base="")
    assert out is None


def test_attribute_matching_ignores_separators_but_not_substrings():
    attributes = {"FirstName": "Ada", "region_code": "42"}
    params = {"a": "first_name", "b": "region"}
    bound = NodeDashboardService.bind_parameters(params, "C-1", attributes)
    assert {k: v["value"] for k, v in bound.items()} == {"a": "Ada"}
