"""Regression tests for the Databricks-only triple-store build pipeline."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from back.core.graphdb.delta.BuildPipeline import (
    BuildPipeline,
    lakehouse_build_steps,
)
from back.core.task_manager.TaskManager import TaskManager


@pytest.mark.unit
@pytest.mark.parametrize("legacy_mode", ["view", "table"])
def test_prepare_steps_are_always_virtual(legacy_mode: str) -> None:
    steps = lakehouse_build_steps(legacy_mode)
    assert [step["name"] for step in steps] == [
        "prepare",
        "view",
        "materialize",
        "inferred",
        "virtual",
        "graph_view",
    ]
    assert steps[2]["description"] == "Exposing pass-through data view"


@pytest.mark.unit
def test_prepare_translation_uses_configured_build_transport() -> None:
    pipe = BuildPipeline.__new__(BuildPipeline)
    pipe.tm = MagicMock()
    pipe.task_id = "task-1"
    pipe.domain = SimpleNamespace()
    pipe.settings = SimpleNamespace()
    pipe.host = "host"
    pipe.token = "token"
    pipe.warehouse_id = "wh-build"
    pipe.r2rml_content = "mapping"
    pipe.mapping_config = {}
    pipe.ontology_config = {}
    pipe.base_uri = "https://example.test/"
    pipe.is_api = False

    with (
        patch("back.core.databricks.DatabricksClient") as client_cls,
        patch("back.core.helpers.resolve_build_use_sea", return_value=True),
        patch(
            "back.core.w3c.sparql.extract_r2rml_mappings",
            return_value=([{"entity": "Customer"}], []),
        ),
        patch(
            "back.objects.digitaltwin.DigitalTwin.DigitalTwin."
            "augment_mappings_from_config",
            side_effect=lambda mappings, *_args: mappings,
        ),
        patch(
            "back.objects.digitaltwin.DigitalTwin.DigitalTwin."
            "augment_relationships_from_config",
            side_effect=lambda mappings, *_args: mappings,
        ),
        patch(
            "back.core.w3c.sparql.translate_sparql_to_spark",
            return_value={"success": True, "sql": "SELECT 1"},
        ),
    ):
        assert pipe._prepare_translation() is True

    client_cls.assert_called_once_with(
        host="host",
        token="token",
        warehouse_id="wh-build",
        use_sea=True,
    )


def _minimal_run_pipeline(*, materialization: str = "view"):
    pipe = BuildPipeline.__new__(BuildPipeline)
    pipe.tm = MagicMock()
    pipe.task_id = "task-run"
    pipe.domain = SimpleNamespace(
        info={"name": "dom"},
        current_version=3,
        delta={"catalog": "cat", "schema": "sch"},
    )
    pipe.settings = SimpleNamespace()
    pipe.domain_snap = SimpleNamespace(
        current_version=3, ontology={}, assignment={}
    )
    pipe.domain_name = "dom"
    pipe.view_table = "cat.sch.triplestore_dom_V3"
    pipe.data_table = "cat.sch.triplestore_dom_V3_data"
    pipe.materialization = materialization
    pipe.host = "host"
    pipe.token = "token"
    pipe.warehouse_id = "wh"
    pipe.parts = ["cat", "sch", "triplestore_dom_V3"]
    pipe._build_recorded = False
    pipe.start_time = 0.0
    pipe.phase_times = {}
    pipe.is_api = False
    pipe.build_kind = "ui"
    pipe.entity_mappings = []
    pipe.relationship_mappings = []
    pipe.spark_sql = "SELECT 1"
    pipe.triple_count = 5
    pipe.source_client = MagicMock()
    pipe.overrides_table = "cat.sch.triplestore_dom_V3_overrides"
    pipe.asserted_view = "cat.sch.triplestore_dom_V3_asserted"
    pipe.graph_view = "cat.sch.triplestore_dom_V3_graph"
    pipe.virtual_view = "cat.sch.triplestore_dom_V3_virtual"
    pipe.virtual_sources = []

    pipe._prepare_translation = MagicMock(return_value=True)
    pipe._create_view = MagicMock(return_value=True)
    pipe._materialize_data_table = MagicMock(return_value=True)
    pipe._ensure_overrides_companion = MagicMock()
    pipe._clear_derived_overrides = MagicMock()
    pipe._ensure_graph_view = MagicMock()
    pipe._complete_task = MagicMock()
    pipe._is_cancelled = MagicMock(return_value=False)
    pipe._record_build_run = MagicMock()
    pipe._log_phase = MagicMock()
    return pipe


@pytest.mark.unit
def test_run_builds_no_search_cache_companions() -> None:
    """Prepare never builds adjacency indexes: the cache is a Serve concern."""
    pipe = _minimal_run_pipeline()

    with patch(
        "back.core.graphdb.search_cache.rebuild_graph_cache_if_enabled"
    ) as rebuild, patch("back.core.graphdb.delta.materialize.optimize_table") as opt:
        pipe.run()

    rebuild.assert_not_called()
    opt.assert_not_called()
    pipe._complete_task.assert_called_once()


@pytest.mark.unit
def test_run_advances_only_the_prepare_stages() -> None:
    pipe = _minimal_run_pipeline()

    pipe.run()

    assert [call.args[1] for call in pipe.tm.advance_step.call_args_list] == [
        "Preparing overrides-triples table...",
        "Linking virtual entities...",
        "Creating knowledge graph view...",
    ]
    # No virtual entity: the linking step is entered, then skipped.
    assert [call.args[1] for call in pipe.tm.skip_step.call_args_list] == [
        "No virtual entities to link"
    ]


@pytest.mark.unit
def test_run_sets_terminal_step_statuses_with_real_task_manager() -> None:
    tm = TaskManager()
    task = tm.create_task(
        "lakehouse-prepare", "lakehouse_build", steps=lakehouse_build_steps()
    )
    tm.start_task(task.id, "Preparing mappings...")
    pipe = _minimal_run_pipeline()
    pipe.tm = tm
    pipe.task_id = task.id
    pipe._create_view = lambda: tm.advance_step(  # noqa: E731
        pipe.task_id, f"Creating VIEW {pipe.view_table}..."
    )

    def _materialize_data_table() -> bool:
        tm.advance_step(pipe.task_id, f"Creating pass-through VIEW {pipe.data_table}...")
        return True

    pipe._materialize_data_table = _materialize_data_table

    def _complete_task() -> None:
        tm.complete_task(pipe.task_id, result={"ok": True}, message="done")
        pipe._build_recorded = True

    pipe._complete_task = _complete_task
    try:
        pipe.run()

        task_after = tm.get_task(pipe.task_id)
        assert task_after is not None
        step_statuses = {step.name: step.status for step in task_after.steps}
        assert step_statuses["graph_view"] == "completed"
        assert step_statuses["virtual"] == "skipped"
        assert "optimize" not in step_statuses and "adjacency" not in step_statuses
    finally:
        tm.delete_task(task.id)


@pytest.mark.unit
@pytest.mark.parametrize("record_history,calls", [(True, 1), (False, 0)])
def test_record_history_flag_controls_registry_write_back(record_history, calls) -> None:
    """Ontology Evolve arm builds must not write build_runs for the parent folder."""
    pipe = BuildPipeline.__new__(BuildPipeline)
    pipe.record_history = record_history
    pipe._build_recorded = False
    pipe.domain = SimpleNamespace(uc_domain_folder="dom", current_version="3")
    pipe.domain_snap = SimpleNamespace(current_version="3", ontology={}, assignment={})
    pipe.domain_name = "dom"
    pipe.settings = SimpleNamespace()
    pipe.start_time = 0.0
    pipe.phase_times = {}
    pipe.build_kind = "evolution"
    pipe.triple_count = 1
    pipe.entity_mappings = []
    pipe.relationship_mappings = []
    pipe.spark_sql = ""
    pipe.materialization = "table"
    pipe.view_table = "c.s.v"
    pipe.data_table = "c.s.v_data"
    pipe.task_id = "t"
    svc = MagicMock()
    with patch(
        "back.objects.registry.RegistryService.RegistryService.from_context",
        return_value=svc,
    ):
        pipe._record_build_run("success")
    assert svc.record_build_run.call_count == calls
    assert pipe._build_recorded is True


@pytest.mark.unit
class TestLinkVirtualEntities:
    """The ``…_virtual`` view over the contexts this one references."""

    SOURCES = [
        {
            "source": "Sales",
            "data_fqn": "c.s.sales_data",
            "overrides_fqn": "c.s.sales_overrides",
            "class_uris": ["http://x/Customer"],
        }
    ]

    def _pipe(self, sources):
        pipe = _minimal_run_pipeline()
        pipe.virtual_sources = sources
        return pipe

    def test_creates_the_view_over_the_resolved_sources(self):
        pipe = self._pipe(self.SOURCES)
        with patch(
            "back.core.graphdb.delta.materialize.relation_exists", return_value=True
        ), patch("back.core.graphdb.delta.materialize.ensure_virtual_view") as ensure:
            pipe._link_virtual_entities()

        ensure.assert_called_once_with(
            pipe.source_client, pipe.virtual_view, self.SOURCES, pipe.data_table
        )
        pipe.tm.skip_step.assert_not_called()

    def test_a_source_that_was_never_prepared_is_left_out(self):
        pipe = self._pipe(self.SOURCES)
        with patch(
            "back.core.graphdb.delta.materialize.relation_exists", return_value=False
        ), patch(
            "back.core.graphdb.delta.materialize.ensure_virtual_view"
        ) as ensure:
            pipe._link_virtual_entities()

        # Still linked, with no source: the view is the empty placeholder.
        ensure.assert_called_once_with(
            pipe.source_client, pipe.virtual_view, [], pipe.data_table
        )
        pipe.tm.skip_step.assert_called_once()

    def test_no_virtual_entity_keeps_the_view_as_an_empty_placeholder(self):
        pipe = self._pipe([])
        with patch(
            "back.core.graphdb.delta.materialize.ensure_virtual_view"
        ) as ensure:
            pipe._link_virtual_entities()

        ensure.assert_called_once_with(
            pipe.source_client, pipe.virtual_view, [], pipe.data_table
        )
        pipe.tm.advance_step.assert_called_once()
        pipe.tm.skip_step.assert_called_once()

    def test_a_failure_never_fails_the_prepare_run_and_keeps_the_view(self):
        pipe = self._pipe(self.SOURCES)
        with patch(
            "back.core.graphdb.delta.materialize.relation_exists", return_value=True
        ), patch(
            "back.core.graphdb.delta.materialize.ensure_virtual_view",
            side_effect=RuntimeError("boom"),
        ), patch(
            "back.core.graphdb.delta.materialize.ensure_virtual_placeholder"
        ) as placeholder:
            pipe._link_virtual_entities()  # must not raise

        # ``…_graph`` still references the view, so it must exist.
        placeholder.assert_called_once_with(pipe.source_client, pipe.virtual_view)

    def test_the_graph_views_are_built_on_top_of_the_virtual_view(self):
        pipe = _minimal_run_pipeline()
        pipe._ensure_graph_view = BuildPipeline._ensure_graph_view.__get__(pipe)
        with patch(
            "back.core.graphdb.delta.materialize.ensure_virtual_placeholder"
        ) as placeholder, patch(
            "back.core.graphdb.delta.materialize.ensure_graph_view"
        ) as graph, patch(
            "back.core.graphdb.delta.materialize.ensure_asserted_view"
        ) as asserted:
            pipe._ensure_graph_view()

        placeholder.assert_called_once_with(pipe.source_client, pipe.virtual_view)
        graph.assert_called_once()
        assert graph.call_args.args[-1] == pipe.virtual_view
        asserted.assert_called_once()
        assert asserted.call_args.args[-1] == pipe.virtual_view
