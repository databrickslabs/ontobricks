"""A scheduled build refreshes the graph cache the Explorer reads.

Regression: the interactive Build rebuilt the adjacency / search companions,
but the scheduled build only reloaded the triples, so Explorer kept serving the
previous graph's edges until someone clicked Refresh cache.
"""

from unittest.mock import MagicMock

import pytest

from back.objects.registry.schedule import build


@pytest.fixture
def rebuilds(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "back.core.graphdb.search_cache.rebuild_graph_cache_if_enabled",
        lambda store, table, domain: calls.append(table),
    )
    return calls


def _store(*, synced=False, adjacency=True):
    store = MagicMock()
    store.is_synced = synced
    store.supports_adjacency = adjacency
    return store


def _write(store, monkeypatch, count):
    monkeypatch.setattr(build, "_count_view_triples", lambda *a, **k: count)
    monkeypatch.setattr(build, "_apply_synced_pipeline", lambda *a, **k: None)
    return build._write_graph_triples(store, MagicMock(), "g", "c.s.v", "dom")


def test_full_rebuild_refreshes_the_cache(monkeypatch, rebuilds):
    store = _store()
    assert _write(store, monkeypatch, 5) == 5
    assert rebuilds == ["g"]


def test_managed_sync_refreshes_the_cache(monkeypatch, rebuilds):
    _write(_store(synced=True), monkeypatch, 5)
    assert rebuilds == ["g"]


def test_empty_view_leaves_the_cache_alone(monkeypatch, rebuilds):
    _write(_store(), monkeypatch, 0)
    assert rebuilds == []


def test_store_without_adjacency_is_skipped(monkeypatch, rebuilds):
    _write(_store(adjacency=False), monkeypatch, 5)
    assert rebuilds == []
