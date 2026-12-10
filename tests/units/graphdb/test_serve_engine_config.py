"""``apply_serve_overrides``: per-backend merge of Serve overrides."""

import pytest

from back.core.graphdb.engine_config import apply_serve_overrides

pytestmark = pytest.mark.unit

GLOBAL = {
    "lakebase": {"database": "gdb", "schema": "g", "sync_mode": "app_managed"},
    "neo4j": {"connections": [{"name": "prod", "uri": "bolt://x", "database": "n"}]},
    "lakehouse": {"warehouse_id": "wh-global"},
}


def test_lakebase_overrides_win_over_global():
    out = apply_serve_overrides(
        "lakebase", GLOBAL, {"schema": "serve", "sync_mode": "managed_synced"}
    )
    assert out["schema"] == "serve"
    assert out["sync_mode"] == "managed_synced"
    assert out["database"] == "gdb"  # inherited


def test_empty_overrides_inherit():
    out = apply_serve_overrides("lakebase", GLOBAL, {"schema": "", "database": None})
    assert out["schema"] == "g" and out["database"] == "gdb"


def test_search_cache_is_pipeline_only():
    out = apply_serve_overrides("lakebase", GLOBAL, {"search_cache": True})
    assert "search_cache" not in out


def test_neo4j_keeps_connections_and_skips_connection_key():
    out = apply_serve_overrides(
        "neo4j", GLOBAL, {"connection": "prod", "database": "other"}
    )
    assert out["connections"][0]["name"] == "prod"
    assert out["database"] == "other"
    assert "connection" not in out


def test_lakehouse_warehouse_override():
    out = apply_serve_overrides("lakehouse", GLOBAL, {"warehouse_id": "wh-x"})
    assert out["warehouse_id"] == "wh-x"


def test_unknown_backend_is_empty():
    assert apply_serve_overrides("none", GLOBAL, {"database": "x"}) == {}


def test_global_not_mutated():
    apply_serve_overrides("lakebase", GLOBAL, {"schema": "serve"})
    assert GLOBAL["lakebase"]["schema"] == "g"
