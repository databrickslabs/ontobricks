"""ServePipeline and its targets, driven through fakes (no warehouse, no DB)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.errors import (
    InfrastructureError,
    OperationCancelledError,
    ValidationError,
)
from back.core.graphdb.search_cache import GRAPH_CACHE_STATE_PENDING
from back.core.graphdb.serve import ServeContext, ServePipeline
from back.core.graphdb.serve.LakebaseServeTarget import LakebaseServeTarget
from back.core.graphdb.serve.Neo4jServeTarget import Neo4jServeTarget

pytestmark = pytest.mark.unit

SERVED = "c.s.dom_v1_served"


def _domain(**info):
    base = {"name": "Dom", "graph_backend": "databricks"}
    base.update(info)
    return SimpleNamespace(info=base, current_version="1", delta={}, databricks={})


class _Client:
    def __init__(self, rows=None):
        self.rows = rows or []
        self.queries = []

    def execute_query(self, sql):
        self.queries.append(sql)
        return [{"n": len(self.rows)}]

    def iter_rows(self, sql, batch_size=5000):
        self.queries.append(sql)
        if "origin = 'derived'" in sql:
            yield from (r for r in self.rows if r["origin"] == "derived")
        elif "origin = 'asserted'" in sql:
            yield from (r for r in self.rows if r["origin"] == "asserted")
        else:
            yield from self.rows


def _ctx(backend, store, client=None, **kw):
    return ServeContext(
        domain=_domain(),
        settings=None,
        backend=backend,
        overrides=kw.pop("overrides", {}),
        graph_name="Dom_V1",
        served_fqn=SERVED,
        client=client or _Client(),
        store=store,
        **kw,
    )


ROWS = [
    {"subject": "s1", "predicate": "p", "object": "o1", "origin": "asserted"},
    {"subject": "s2", "predicate": "p", "object": "o2", "origin": "derived"},
]


class TestServeContext:
    def test_cancel_check_raises(self):
        ctx = _ctx("neo4j", None, cancel_check=lambda: True)
        with pytest.raises(OperationCancelledError):
            ctx.check_cancelled()

    def test_report_is_forwarded(self):
        seen = []
        ctx = _ctx("neo4j", None, progress=lambda p, m: seen.append((p, m)))
        ctx.report(10, "x")
        assert seen == [(10, "x")]

    def test_search_cache_override_wins_over_domain(self):
        ctx = _ctx("lakebase", None, overrides={"search_cache": False})
        ctx.domain.info["graph_cache_enabled"] = True
        assert ctx.search_cache_enabled() is False

    def test_search_cache_inherits_domain_when_unset(self):
        ctx = _ctx("lakebase", None, overrides={"search_cache": ""})
        ctx.domain.info["graph_cache_enabled"] = False
        assert ctx.search_cache_enabled() is False
        ctx.domain.info["graph_cache_enabled"] = True
        assert ctx.search_cache_enabled() is True


class TestNeo4jTarget:
    def test_loads_asserted_then_derived_with_provenance(self):
        store = MagicMock()
        calls = []
        store.insert_triples.side_effect = lambda name, batch, **kw: calls.append(
            (name, list(batch), kw["derived"])
        )
        ctx = _ctx("neo4j", store, client=_Client(ROWS))
        result = Neo4jServeTarget().serve(ctx)
        store.reset_for_rebuild.assert_called_once_with("Dom_V1")
        assert [c[2] for c in calls] == [False, True]
        assert calls[0][1][0]["subject"] == "s1"
        assert calls[1][1][0]["subject"] == "s2"
        assert result["triple_count"] == 2
        assert result["rules"]["skipped"] is True

    def test_cancel_stops_before_writing(self):
        store = MagicMock()
        ctx = _ctx("neo4j", store, client=_Client(ROWS), cancel_check=lambda: True)
        with pytest.raises(OperationCancelledError):
            Neo4jServeTarget().serve(ctx)
        store.insert_triples.assert_not_called()

    def test_missing_store_is_an_infrastructure_error(self):
        with pytest.raises(InfrastructureError):
            Neo4jServeTarget().serve(_ctx("neo4j", None))


class TestLakebaseAppManaged:
    def _store(self):
        store = MagicMock()
        store.is_synced = False
        store.sync_mode = "app_managed"
        store.supports_adjacency = True
        store.serve_app_managed.side_effect = lambda name, rows, on_progress=None: len(
            list(rows)
        )
        return store

    def test_streams_rows_and_rebuilds_companions(self):
        store = self._store()
        ctx = _ctx("lakebase", store, client=_Client(ROWS))
        result = LakebaseServeTarget().serve(ctx)
        assert store.serve_app_managed.call_args.args[0] == "Dom_V1"
        assert ctx.stats["triple_count"] == 2
        store.rebuild_adjacency.assert_called_once_with("Dom_V1")
        assert result["companions_rebuilt"] is True
        assert result["mode"] == "app_managed"

    def test_search_cache_off_skips_companions(self):
        store = self._store()
        ctx = _ctx(
            "lakebase",
            store,
            client=_Client(ROWS),
            overrides={"search_cache": False},
        )
        result = LakebaseServeTarget().serve(ctx)
        store.rebuild_adjacency.assert_not_called()
        assert result["companions_rebuilt"] is False

    def test_phases_are_reported_in_order(self):
        steps = []
        ctx = _ctx(
            "lakebase",
            self._store(),
            client=_Client(ROWS),
            progress=lambda p, m, step="": steps.append(step),
        )
        LakebaseServeTarget().serve(ctx)
        assert [s for s in steps if s] == ["project", "views", "rules", "companions"]

    def test_search_cache_off_says_so_in_the_companions_step(self):
        seen = []
        ctx = _ctx(
            "lakebase",
            self._store(),
            client=_Client(ROWS),
            overrides={"search_cache": False},
            progress=lambda p, m, step="": seen.append((step, m)),
        )
        LakebaseServeTarget().serve(ctx)
        assert ("companions", "Search cache is off — no companions to rebuild") in seen

    def test_companion_failure_marks_cache_pending_and_raises(self):
        store = self._store()
        store.rebuild_adjacency.side_effect = RuntimeError("boom")
        ctx = _ctx("lakebase", store, client=_Client(ROWS))
        with pytest.raises(RuntimeError):
            LakebaseServeTarget().serve(ctx)
        assert ctx.domain.info["graph_cache_state"] == GRAPH_CACHE_STATE_PENDING


class TestLakebaseManaged:
    def test_registers_syncs_then_creates_views(self):
        store = MagicMock()
        store.is_synced = True
        store.sync_mode = "managed_synced"
        store.sync_table_mode = "snapshot"
        store.sync_timeout_s = 60
        store.supports_adjacency = False
        store.synced_uc_name.return_value = "cat.sch.dom_v1_sync"
        mgr = store.synced_manager.return_value
        mgr.ensure.return_value = SimpleNamespace(name="cat.sch.dom_v1_sync")
        builder = MagicMock()
        builder.lakeflow_primary_key.return_value = ["subject", "predicate", "object_hash"]
        builder.resolve_sync_uc_fallback_catalog.return_value = "cat"
        ctx = _ctx("lakebase", store)
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
            return_value=builder,
        ):
            LakebaseServeTarget().serve(ctx)

        builder.ensure_uc_schema_for_synced.assert_called_once()
        kwargs = mgr.ensure.call_args.kwargs
        assert kwargs["source_table_full_name"] == SERVED
        assert kwargs["primary_key_columns"] == ["subject", "predicate", "object_hash"]
        mgr.trigger_and_wait.assert_called_once()
        store.ensure_served_views.assert_called_once_with(
            "Dom_V1", synced_phy_override=""
        )

    def test_fallback_uc_name_is_forwarded_to_the_views(self):
        store = MagicMock()
        store.is_synced = True
        store.sync_mode = "managed_synced"
        store.supports_adjacency = False
        store.synced_uc_name.return_value = "cat.sch.dom_v1_sync"
        store.synced_manager.return_value.ensure.return_value = SimpleNamespace(
            name="cat.sch.dom_v1_sync_2"
        )
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
            return_value=MagicMock(),
        ):
            LakebaseServeTarget().serve(_ctx("lakebase", store))
        store.ensure_served_views.assert_called_once_with(
            "Dom_V1", synced_phy_override="dom_v1_sync_2"
        )


class TestPipeline:
    def _builder(self, has_client=True):
        b = MagicMock()
        b.has_client.return_value = has_client
        b._get_client.return_value = _Client(ROWS)
        b.materialize_served.return_value = SERVED
        b.graph_view_fqn.return_value = "c.s.dom_v1_graph"
        return b

    def _run(self, backend, builder, **kw):
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_builder",
            return_value=builder,
        ):
            return ServePipeline(
                kw.pop("domain", _domain()), None, backend=backend, **kw
            ).run()

    def test_unknown_backend_is_rejected(self):
        with pytest.raises(ValidationError):
            ServePipeline(_domain(), None, backend="mongo").run()

    def test_ontology_only_cannot_be_served(self):
        with pytest.raises(ValidationError):
            ServePipeline(
                _domain(graph_backend="none"), None, backend="neo4j"
            ).run()

    def test_no_warehouse_is_an_infrastructure_error(self):
        with pytest.raises(InfrastructureError):
            self._run("neo4j", self._builder(has_client=False))

    def test_neo4j_materializes_the_pivot_then_serves(self):
        store = MagicMock()
        builder = self._builder()
        result = self._run("neo4j", builder, store=store)
        builder.materialize_served.assert_called_once()
        assert result["backend"] == "neo4j"
        assert result["triple_count"] == 2
        assert store.insert_triples.call_count == 2

    def test_missing_serve_store_is_an_infrastructure_error(self):
        builder = self._builder()
        with patch(
            "back.core.graphdb.GraphDBFactory.GraphDBFactory.get_serve_store",
            return_value=None,
        ):
            with pytest.raises(InfrastructureError):
                self._run("lakebase", builder)

    def test_lakehouse_serves_in_place_without_a_pivot(self):
        store = MagicMock()
        store.table_exists.return_value = True
        store.supports_adjacency = True
        builder = self._builder()
        result = self._run("lakehouse", builder, store=store)
        builder.materialize_served.assert_not_called()
        builder.shape_data_relation.assert_called_once_with("view")
        builder.clear_overrides.assert_called_once()
        store.rebuild_adjacency.assert_called_once()
        assert result["backend"] == "lakehouse"
        assert result["materialization"] == "view"
        assert result["companions_rebuilt"] is True
        assert result["rules"]["skipped"] is True

    def test_lakehouse_table_override_materializes_a_delta_copy(self):
        store = MagicMock()
        store.table_exists.return_value = True
        store.supports_adjacency = False
        builder = self._builder()
        result = self._run(
            "lakehouse", builder, store=store,
            overrides={"materialization": "table"},
        )
        builder.shape_data_relation.assert_called_once_with("table")
        assert result["materialization"] == "table"

    def test_lakehouse_requires_a_built_graph(self):
        store = MagicMock()
        store.table_exists.return_value = False
        with pytest.raises(ValidationError, match="Prepare"):
            self._run("lakehouse", self._builder(), store=store)

    def test_progress_and_cancel_are_threaded_through(self):
        seen = []
        with pytest.raises(OperationCancelledError):
            self._run(
                "neo4j",
                self._builder(),
                store=MagicMock(),
                progress=lambda p, m: seen.append(p),
                cancel_check=lambda: True,
            )


class TestPipelineResolvesTheStoreOnAnInstance:
    """Regression: ``get_serve_store`` / ``get_build_store`` are instance methods.

    Calling them on the class bound the domain snapshot as ``self`` and failed
    with ``'DomainSnapshot' object has no attribute 'resolve_serve_target'``.
    """

    def test_lakebase_serve_gets_its_store_from_a_factory_instance(self):
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        domain = _domain(serve_config={"backend": "lakebase", "overrides": {}})
        builder = MagicMock()
        builder.has_client.return_value = True
        builder._get_client.return_value = _Client()
        builder.materialize_served.return_value = SERVED
        store = MagicMock(name="lakebase_store")
        seen = {}

        def fake_serve(self, ctx):
            seen["store"] = ctx.store
            return {"mode": "app"}

        with patch.object(GraphDBFactory, "get_builder", return_value=builder), patch.object(
            GraphDBFactory, "_resolve_graph_engine_config", return_value={}
        ), patch.object(GraphDBFactory, "_create_lakebase", return_value=store), patch.object(
            LakebaseServeTarget, "serve", fake_serve
        ):
            ServePipeline(domain, None, backend="lakebase").run()

        assert seen["store"] is store


class TestServeBusinessRulesStep:
    def test_lakebase_clears_overrides_and_runs_selected_rules_before_companions(self):
        from back.core.reasoning.results.InferredTriple import InferredTriple
        from back.core.reasoning.results.ReasoningResult import ReasoningResult

        order = []
        store = MagicMock()
        store.is_synced = False
        store.sync_mode = "app_managed"
        store.supports_adjacency = True
        store.serve_app_managed.side_effect = lambda name, rows, on_progress=None: (
            order.append("load"), len(list(rows))
        )[1]
        store.clear_served_overrides.side_effect = lambda name: order.append("clear_overrides")
        store.insert_triples.side_effect = lambda name, rows, **kw: (
            order.append(("insert", kw.get("origin"))), len(rows)
        )[1]
        store.delete_triples.side_effect = lambda name, rows, **kw: (
            order.append(("delete", kw.get("origin"))), len(rows)
        )[1]
        store.rebuild_adjacency.side_effect = lambda name: order.append("companions")

        fake_result = ReasoningResult(
            inferred_triples=[
                InferredTriple(subject="s1", predicate="p2", object="o2", provenance="rule:RuleA")
            ],
            removed_triples=[{"subject": "s1", "predicate": "p", "object": "o1"}],
        )
        ctx = _ctx(
            "lakebase",
            store,
            client=_Client(ROWS),
            business_rules={"if_then": ["RuleA"], "sparql": ["Complex1"]},
        )
        with patch(
            "back.core.reasoning.ReasoningService.ReasoningService.run_full_reasoning",
            return_value=fake_result,
        ) as run_reasoning:
            res = LakebaseServeTarget().serve(ctx)

        opts = run_reasoning.call_args.kwargs["options"]
        assert opts["tbox"] is False
        assert opts["graph"] is False
        assert opts["if_then"] is True
        assert opts["if_then_rule_names"] == {"RuleA"}
        assert opts["sparql_rules"] is True
        assert opts["sparql_rule_names"] == {"Complex1"}
        assert order == [
            "load",
            "clear_overrides",
            ("insert", "reasoning"),
            ("delete", "reasoning"),
            "companions",
        ]
        assert res["rules"] == {
            "rules_selected": 2,
            "inferred_count": 1,
            "removed_count": 1,
            "skipped": False,
        }

    def test_neo4j_skips_sparql_rules_and_stamps_derived_true(self):
        from back.core.reasoning.results.InferredTriple import InferredTriple
        from back.core.reasoning.results.ReasoningResult import ReasoningResult

        store = MagicMock()
        store.insert_triples.return_value = 1
        fake_result = ReasoningResult(
            inferred_triples=[
                InferredTriple(subject="s1", predicate="p2", object="o2", provenance="rule:RuleA")
            ]
        )
        ctx = _ctx(
            "neo4j",
            store,
            client=_Client(ROWS),
            business_rules={"if_then": ["RuleA"], "sparql": ["SqlOnly"]},
        )
        with patch(
            "back.core.reasoning.ReasoningService.ReasoningService.run_full_reasoning",
            return_value=fake_result,
        ) as run_reasoning:
            res = Neo4jServeTarget().serve(ctx)

        opts = run_reasoning.call_args.kwargs["options"]
        assert opts["if_then"] is True
        assert opts["if_then_rule_names"] == {"RuleA"}
        assert opts["sparql_rules"] is False
        assert opts["sparql_rule_names"] == set()
        # Last insert_triples call is the inferred batch with derived=True
        assert store.insert_triples.call_args.kwargs["derived"] is True
        assert res["rules"]["rules_selected"] == 1
        assert res["rules"]["inferred_count"] == 1

    def test_virtual_entities_evaluate_on_clean_lakehouse_and_write_to_lakebase(self):
        from back.core.graphdb.serve._rules import _CleanLakehouseRuleStore
        from back.core.reasoning.results.InferredTriple import InferredTriple
        from back.core.reasoning.results.ReasoningResult import ReasoningResult

        store = MagicMock()
        store.is_synced = False
        store.sync_mode = "app_managed"
        store.supports_adjacency = False
        store.serve_app_managed.side_effect = lambda name, rows, on_progress=None: len(list(rows))
        store.insert_triples.return_value = 1

        domain = _domain()
        domain.delta = {"catalog": "cat", "schema": "sch"}
        domain.ontology = {
            "classes": [{"name": "Contract", "reference": True}],
            "if_then_rules": [{"name": "RuleV", "enabled": True}],
        }
        ctx = ServeContext(
            domain=domain,
            settings=SimpleNamespace(),
            backend="lakebase",
            overrides={},
            graph_name="Dom_V1",
            served_fqn=SERVED,
            client=_Client(ROWS),
            store=store,
            business_rules={"if_then": ["RuleV"], "sparql": [], "tbox": False, "graph": False},
        )
        fake_result = ReasoningResult(
            inferred_triples=[
                InferredTriple(subject="s1", predicate="p2", object="o2", provenance="rule:RuleV")
            ]
        )
        seen_store = {}

        def _fake_init(self, dom, st, *, rule_ontology=None):
            seen_store["store"] = st
            seen_store["rule_ontology"] = rule_ontology
            self._domain = dom
            self._store = st
            self._rule_ontology = rule_ontology

        with (
            patch(
                "back.objects.digitaltwin.node.VirtualEntityService.VirtualEntityService.rule_ontology",
                return_value=domain.ontology,
            ),
            patch(
                "back.core.reasoning.ReasoningService.ReasoningService.__init__",
                _fake_init,
            ),
            patch(
                "back.core.reasoning.ReasoningService.ReasoningService.run_full_reasoning",
                return_value=fake_result,
            ),
        ):
            res = LakebaseServeTarget().serve(ctx)

        assert isinstance(seen_store["store"], _CleanLakehouseRuleStore)
        ref = seen_store["store"].sql_table_reference("Dom_V1")
        assert "_data" in ref and "_virtual" in ref and "_overrides" not in ref
        assert seen_store["rule_ontology"] is domain.ontology
        store.insert_triples.assert_called_once()
        assert res["rules"]["inferred_count"] == 1

    def test_lakebase_without_virtual_entities_evaluates_directly_on_lakehouse_data(self):
        from back.core.graphdb.serve._rules import _CleanLakehouseRuleStore
        from back.core.reasoning.results.InferredTriple import InferredTriple
        from back.core.reasoning.results.ReasoningResult import ReasoningResult

        store = MagicMock()
        store.is_synced = False
        store.sync_mode = "app_managed"
        store.supports_adjacency = False
        store.serve_app_managed.side_effect = lambda name, rows, on_progress=None: len(list(rows))
        store.insert_triples.return_value = 1

        domain = _domain()
        domain.delta = {"catalog": "cat", "schema": "sch"}
        domain.ontology = {
            "classes": [{"name": "Customer"}],
            "if_then_rules": [{"name": "RulePlain", "enabled": True}],
        }
        ctx = ServeContext(
            domain=domain,
            settings=SimpleNamespace(),
            backend="lakebase",
            overrides={},
            graph_name="Dom_V1",
            served_fqn=SERVED,
            client=_Client(ROWS),
            store=store,
            business_rules={"if_then": ["RulePlain"], "sparql": [], "tbox": False, "graph": False},
        )
        fake_result = ReasoningResult(
            inferred_triples=[
                InferredTriple(subject="s1", predicate="p2", object="o2", provenance="rule:RulePlain")
            ]
        )
        seen_store = {}

        def _fake_init(self, dom, st, *, rule_ontology=None):
            seen_store["store"] = st
            self._domain = dom
            self._store = st
            self._rule_ontology = rule_ontology

        with (
            patch(
                "back.objects.digitaltwin.node.VirtualEntityService.VirtualEntityService.rule_ontology",
                return_value=domain.ontology,
            ),
            patch(
                "back.core.reasoning.ReasoningService.ReasoningService.__init__",
                _fake_init,
            ),
            patch(
                "back.core.reasoning.ReasoningService.ReasoningService.run_full_reasoning",
                return_value=fake_result,
            ),
        ):
            res = LakebaseServeTarget().serve(ctx)

        assert isinstance(seen_store["store"], _CleanLakehouseRuleStore)
        ref = seen_store["store"].sql_table_reference("Dom_V1")
        assert "_data" in ref and "_virtual" not in ref and "UNION ALL" not in ref
        assert store.insert_triples.call_args.kwargs["batch_size"] == 20_000
        assert res["rules"]["inferred_count"] == 1
