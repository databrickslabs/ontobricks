"""Certified / Original triple counts and derived breakdown for /sync/stats."""

from __future__ import annotations

import importlib

import pytest

from back.objects.digitaltwin.TwinGraphStats import TwinGraphStats

pytestmark = pytest.mark.unit


class _Store:
    supports_inferred_breakdown = True

    def __init__(self, total=10, original=7, breakdown=None, fail=()):
        self._total = total
        self._original = original
        self._breakdown = breakdown if breakdown is not None else [
            {"category": "reasoning", "label": "Reasoning", "triples": 2},
            {"category": "cohorts", "label": "Cohorts", "triples": 1},
            {"category": "communities", "label": "Communities", "triples": 0},
        ]
        self._fail = set(fail)
        self.aggregate_calls = 0

    def get_aggregate_stats(self, table_name):
        self.aggregate_calls += 1
        if "aggregate" in self._fail:
            raise RuntimeError("boom")
        return {"total": self._total}

    def synced_table_name(self, table_name):
        return f"{table_name}_asserted"

    def count_triples(self, table_name):
        if "count" in self._fail:
            raise RuntimeError("boom")
        assert table_name.endswith("_asserted")
        return self._original

    def get_inferred_breakdown(self, table_name, base_uri):
        if "breakdown" in self._fail:
            raise RuntimeError("boom")
        return self._breakdown


class TestGraphVersions:
    def test_counts_both_graphs_and_sums_derived(self):
        store = _Store()
        result = TwinGraphStats.graph_versions(store, None, "dom_V1", "http://x/")
        assert result["certified"] == {"label": "Overridden Graph", "triples": 10}
        assert result["original"] == {"label": "Original Graph", "triples": 7}
        assert result["derived"]["triples"] == 3
        assert [c["category"] for c in result["derived"]["categories"]] == [
            "reasoning",
            "cohorts",
            "communities",
        ]

    def test_reuses_a_certified_count_the_caller_already_has(self):
        store = _Store()
        result = TwinGraphStats.graph_versions(
            store, None, "dom_V1", "http://x/", certified_total=42
        )
        assert result["certified"]["triples"] == 42
        assert store.aggregate_calls == 0

    def test_a_failed_probe_yields_none_for_that_figure_only(self):
        store = _Store(fail={"count"})
        result = TwinGraphStats.graph_versions(store, None, "dom_V1", "http://x/")
        assert result["original"]["triples"] is None
        assert result["certified"]["triples"] == 10
        assert result["derived"]["triples"] == 3

    def test_a_failed_breakdown_yields_no_derived_block(self):
        store = _Store(fail={"breakdown"})
        result = TwinGraphStats.graph_versions(store, None, "dom_V1", "http://x/")
        assert result["derived"] is None
        assert result["original"]["triples"] == 7

    def test_store_without_breakdown_support_has_no_derived_block(self):
        store = _Store()
        store.supports_inferred_breakdown = False
        result = TwinGraphStats.graph_versions(store, None, "dom_V1", "http://x/")
        assert result["derived"] is None


class TestCacheFreshness:
    @staticmethod
    def _cached(graph_cache):
        return {
            "top_predicates": [{"kind": "relationship"}],
            "analytics_job_blocked_reason": "",
            "entity_types": [],
            "total_triples": 10,
            "graph_cache": graph_cache,
        }

    def test_payload_without_graph_versions_is_stale(self):
        assert TwinGraphStats.cache_is_fresh(self._cached({"companions": []})) is False

    def test_payload_with_graph_versions_is_fresh(self):
        cached = self._cached({"companions": [], "graph_versions": None})
        assert TwinGraphStats.cache_is_fresh(cached) is True

    def test_assemble_carries_graph_versions_into_graph_cache(self, monkeypatch):
        monkeypatch.setattr(
            TwinGraphStats,
            "_graph_cache_block",
            staticmethod(lambda domain, companions, versions: {"graph_versions": versions}),
        )
        monkeypatch.setattr(
            TwinGraphStats,
            "_intelligence_block",
            staticmethod(lambda inferred, communities: {}),
        )

        class _Dt:
            def __init__(self, domain):
                pass

            def classify_predicates(self, preds):
                return preds

        stats_module = importlib.import_module(TwinGraphStats.__module__)
        monkeypatch.setattr(stats_module, "_dt", lambda: _Dt)
        payload = TwinGraphStats.assemble(
            None,
            None,
            agg={"total": 1, "label_count": 0, "distinct_subjects": 1, "distinct_predicates": 1},
            entity_types=[],
            top_predicates=[],
            inferred_count=0,
            job_available=False,
            job_blocked_reason="",
            graph_versions={"certified": {"triples": 1}},
        )
        assert payload["graph_cache"]["graph_versions"] == {"certified": {"triples": 1}}
