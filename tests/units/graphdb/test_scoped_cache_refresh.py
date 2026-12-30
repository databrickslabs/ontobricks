"""Scoped graph-cache refresh: a write updates only the rows of the entities it touches."""

import importlib
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from back.core.graphdb.SearchCachePolicy import (
    GRAPH_CACHE_STATE_PENDING,
    GRAPH_CACHE_STATE_READY,
    SCOPED_CACHE_REFRESH_MAX_TRIPLES,
    SearchCachePolicy,
)
from back.core.graphdb.adjacency import typed_in_select, typed_out_select
from back.core.graphdb.constants import RDF_TYPE
from back.core.graphdb.entity_search import entity_search_select
from back.core.graphdb.lakebase import _adjacency_ddl, _companion_rebuild
from back.core.graphdb.props import props_select

OWNS = "http://e/owns"
T = {"subject": "http://e/c1", "predicate": OWNS, "object": "http://e/m1"}


def _domain(state=GRAPH_CACHE_STATE_READY, enabled=True, status=None):
    info = {"graph_cache_enabled": enabled, "graph_cache_state": state}
    if status is not None:
        info["status"] = status
    return SimpleNamespace(info=info)


def _store():
    store = MagicMock()
    store.supports_adjacency = True
    return store


class TestPolicy:
    def test_ready_cache_and_small_change_use_the_scoped_refresh(self):
        store, domain = _store(), _domain()
        assert SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", domain, [T], was_ready=True
        )
        store.refresh_adjacency_for.assert_called_once_with("g", [T])
        store.rebuild_adjacency.assert_not_called()
        assert domain.info["graph_cache_state"] == GRAPH_CACHE_STATE_READY

    def test_cache_not_ready_before_the_write_rebuilds_fully(self):
        store = _store()
        SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", _domain(), [T], was_ready=False
        )
        store.rebuild_adjacency.assert_called_once_with("g")
        store.refresh_adjacency_for.assert_not_called()

    def test_large_change_rebuilds_fully(self):
        store = _store()
        many = [T] * (SCOPED_CACHE_REFRESH_MAX_TRIPLES + 1)
        SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", _domain(), many, was_ready=True
        )
        store.rebuild_adjacency.assert_called_once_with("g")

    def test_disabled_cache_is_left_alone(self):
        store = _store()
        assert not SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", _domain(enabled=False), [T], was_ready=True
        )
        store.refresh_adjacency_for.assert_not_called()
        store.rebuild_adjacency.assert_not_called()

    @pytest.mark.parametrize("was_ready", [True, False])
    def test_unserved_version_leaves_the_companions_to_serve(self, was_ready):
        store = _store()
        domain = _domain(status="DRAFT")
        assert not SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", domain, [T], was_ready=was_ready
        )
        store.refresh_adjacency_for.assert_not_called()
        store.rebuild_adjacency.assert_not_called()
        assert domain.info["graph_cache_state"] == GRAPH_CACHE_STATE_PENDING

    def test_served_version_still_refreshes(self):
        store = _store()
        SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", _domain(status="PUBLISHED"), [T], was_ready=True
        )
        store.refresh_adjacency_for.assert_called_once_with("g", [T])

    def test_store_without_adjacency_is_skipped(self):
        store = _store()
        store.supports_adjacency = False
        assert not SearchCachePolicy.refresh_graph_cache_for_triples(
            store, "g", _domain(), [T], was_ready=True
        )

    def test_failed_refresh_marks_the_cache_pending(self):
        store, domain = _store(), _domain()
        store.refresh_adjacency_for.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError):
            SearchCachePolicy.refresh_graph_cache_for_triples(
                store, "g", domain, [T], was_ready=True
            )
        assert domain.info["graph_cache_state"] == GRAPH_CACHE_STATE_PENDING

    @pytest.mark.parametrize(
        "domain, ready",
        [
            (_domain(), True),
            (_domain(state=GRAPH_CACHE_STATE_PENDING), False),
            (_domain(enabled=False), False),
            (None, True),
        ],
    )
    def test_graph_cache_is_ready(self, domain, ready):
        assert SearchCachePolicy.graph_cache_is_ready(domain) is ready


class TestKeys:
    def test_keys_are_the_subjects(self):
        keys = _companion_rebuild.scoped_cache_keys([T, dict(T, object="http://e/m2")])
        assert keys == {"http://e/c1": False}

    def test_a_type_change_marks_the_subject_retyped(self):
        typed = {"subject": "http://e/m1", "predicate": RDF_TYPE, "object": "http://e/Meter"}
        keys = _companion_rebuild.scoped_cache_keys([T, typed])
        assert keys == {"http://e/c1": False, "http://e/m1": True}


class TestScopedSql:
    def test_builders_are_unchanged_without_a_scope(self):
        for sql in (
            typed_out_select("g"),
            typed_in_select("g"),
            entity_search_select("g"),
            props_select("g"),
        ):
            assert " IN " not in sql and " AND (" not in sql

    def test_builders_restrict_to_the_scope(self):
        assert typed_out_select("g", "t.subject IN k").endswith(" AND (t.subject IN k)")
        assert typed_in_select("g", "t.subject IN k").endswith(" AND (t.subject IN k)")
        assert entity_search_select("g", "k").count("AND subject IN k") == 2
        props = props_select("g", "k")
        assert "AND subject IN k" in props
        assert props.endswith("WHERE t.subject IN k")

    def _statements(self, retyped):
        cur = MagicMock()
        _adjacency_ddl.refresh_adjacency_for_keys(cur, "g", "ao", "ai", retyped=retyped)
        return [c.args[0] for c in cur.execute.call_args_list]

    def test_adjacency_refresh_deletes_and_reinserts_the_subject_rows(self):
        sql = self._statements(retyped=False)
        assert sql[0] == f"DELETE FROM ao WHERE src IN (SELECT uri FROM {_adjacency_ddl.CACHE_KEYS_TEMP})"
        assert sql[1].startswith("INSERT INTO ao") and sql[1].endswith("ON CONFLICT DO NOTHING")
        assert "dst IN" not in sql[0]
        assert sql[2].startswith("DELETE FROM ai WHERE src IN")
        assert sql[3].startswith("INSERT INTO ai")

    def test_a_retyped_subject_also_refreshes_its_incoming_edges(self):
        sql = self._statements(retyped=True)
        assert "OR dst IN (SELECT uri FROM _ob_cache_keys WHERE typed)" in sql[0]
        assert "OR t.object IN (SELECT uri FROM _ob_cache_keys WHERE typed)" in sql[1]


class _FakeFlat:
    """Just enough of FlatStore for ``refresh_adjacency_for``."""

    def __init__(self, existing):
        self.existing = existing
        self.executed = []

    def table_exists(self, name):
        return name in self.existing

    def synced_table_name(self, table_name):
        return f"{table_name}_asserted"

    def _sql_relation(self, table_name):
        return table_name

    def adjacency_table_ids(self, table_name):
        return (f"{table_name}_adj_out", f"{table_name}_adj_in")

    def entity_search_table_id(self, table_name):
        return f"{table_name}_es"

    def entity_search_asserted_table_id(self, table_name):
        return f"{table_name}_es_asserted"

    def props_table_id(self, table_name):
        return f"{table_name}_props"

    @contextmanager
    def _txn_cursor(self):
        cur = MagicMock()
        cur.execute.side_effect = lambda sql, *a: self.executed.append(sql)
        yield None, cur


def _refresh(monkeypatch, fake):
    flat_module = importlib.import_module("back.core.graphdb.lakebase.FlatStore")

    rebuilds = []
    monkeypatch.setattr(
        flat_module, "rebuild_graph_companions", lambda store, table: rebuilds.append(table)
    )
    flat_module.FlatStore.refresh_adjacency_for(fake, "g", [T])
    return rebuilds


def test_flat_store_patches_existing_companions(monkeypatch):
    fake = _FakeFlat(set())
    fake.existing = set(_companion_rebuild.companion_tables(fake, "g"))
    assert _refresh(monkeypatch, fake) == []
    deletes = [s for s in fake.executed if s.startswith("DELETE")]
    assert len(deletes) == 8  # adj out/in + props for both families, two searches
    assert not any(s.startswith("TRUNCATE") for s in fake.executed)


def test_flat_store_rebuilds_when_a_companion_is_missing(monkeypatch):
    fake = _FakeFlat(set())
    assert _refresh(monkeypatch, fake) == ["g"]
    assert fake.executed == []
