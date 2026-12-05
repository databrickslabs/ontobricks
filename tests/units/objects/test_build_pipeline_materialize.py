"""Tests that the Lakehouse build produces the mapped-triples relation.

``BuildPipeline`` runs the materialisation unconditionally in ``run()``.
Analytics reads the ``…_data`` relation and nothing else, so a build that
skips this step would leave a domain that looks successful and cannot be
analysed.

The *shape* of that relation is the ``build_mode`` choice: a materialized Delta
table by default, or a pass-through view when the domain opted out of copying.
"""

from __future__ import annotations

import re
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from databricks.sql.exc import RequestError


_VIEW = "cat.sch.triplestore_dom_V3"
_DATA = "cat.sch.triplestore_dom_V3_data"


class _StubTM:
    """Minimal task manager that records the outcome of fail_task."""

    def __init__(self) -> None:
        self.failed = False
        self.failure_message = ""
        self.steps: list[str] = []
        self.results: list[dict] = []
        self.messages: list[str] = []

    def advance_step(self, task_id, msg="") -> None:
        self.steps.append(str(msg))

    def update_progress(self, task_id, pct, msg="") -> None:
        self.steps.append(str(msg))

    def skip_step(self, task_id, msg="") -> None:
        self.steps.append(str(msg))

    def fail_task(self, task_id, msg="") -> None:
        self.failed = True
        self.failure_message = str(msg)

    def complete_task(self, task_id, **kw) -> None:
        self.results.append(kw.get("result") or {})
        self.messages.append(str(kw.get("message", "")))

    def start_task(self, task_id, msg="") -> None:
        pass

    def get_task(self, task_id):
        return None

    def is_cancelled(self, task_id) -> bool:
        return False


class _RecordingClient:
    """Stands in for ``DatabricksClient``, recording every SQL call in order.

    Any ``execute_query`` whose SQL contains *fail_on* raises the connector's
    ``RequestError``: what a status poll sends back once the OAuth token
    behind a long-running statement has expired.
    """

    def __init__(self, *, count: int = 5, fail_on: str | None = None) -> None:
        self.calls: list[str] = []
        self._count = count
        self._fail_on = fail_on

    def execute_query(self, sql: str):
        self.calls.append(sql)
        if self._fail_on and self._fail_on in sql:
            raise RequestError("Error during request to server")
        if sql.strip().upper().startswith("SELECT COUNT"):
            return [{"cnt": self._count}]
        return []

    def execute_statement(self, sql: str) -> bool:
        self.calls.append(sql)
        return True


def _reads(sql: str, relation: str) -> bool:
    """True when *sql* selects from *relation* itself, not a longer name."""
    return re.search(rf"\bFROM\s+{re.escape(relation)}(?![\w.])", sql) is not None


def test_the_databricks_build_endpoint_also_materialises():
    """``/dtwin/databricks-build/start`` materialises the mapped snapshot."""
    pipe = _bare_delta_pipeline()

    calls = []
    with patch(
        "back.core.graphdb.delta.materialize.materialize_from_view",
        side_effect=lambda client, view, table: calls.append((view, table)),
    ), patch("back.core.graphdb.delta.materialize.optimize_table"):
        pipe.run()

    assert calls == [(
        "cat.sch.triplestore_dom_V3",
        "cat.sch.triplestore_dom_V3_data",
    )]


def _bare_delta_pipeline(
    materialization: str = "table",
    *,
    triple_count: int = 5,
    real_reporting: bool = False,
):
    """A ``BuildPipeline`` reduced to its relation-building step.

    Driven through ``run()`` rather than the method alone, so dropping the call
    from the sequence fails the test as loudly as gutting the method would.

    *triple_count* of 0 takes the early-exit path (mappings produced nothing).
    *real_reporting* keeps ``_complete_task`` and ``_record_build_run`` intact
    for the tests that assert on what a build reports.
    """
    from back.core.graphdb.delta.BuildPipeline import (
        BuildPipeline,
    )

    pipe = object.__new__(BuildPipeline)
    pipe.tm = _StubTM()
    pipe.task_id = "t-test"
    pipe.domain_name = "dom"
    pipe.view_table = "cat.sch.triplestore_dom_V3"
    pipe.data_table = "cat.sch.triplestore_dom_V3_data"
    pipe.materialization = materialization
    pipe.source_client = _RecordingClient(count=triple_count)
    pipe.start_time = time.time()
    pipe.triple_count = 0
    pipe._build_recorded = False

    pipe._prepare_translation = MagicMock(return_value=True)
    pipe._create_view = MagicMock(return_value=True)
    pipe._ensure_overrides_companion = MagicMock()
    pipe._clear_derived_overrides = MagicMock()
    pipe._ensure_graph_view = MagicMock()
    pipe._rebuild_adjacency_index = MagicMock()
    pipe._log_phase = MagicMock()

    if not real_reporting:
        pipe._record_build_run = MagicMock()
        pipe._complete_task = MagicMock()
        return pipe

    # _record_build_run reaches the registry; the entry it would persist is
    # what these tests are about, so capture it instead of writing it.
    pipe.domain = SimpleNamespace(
        info={"name": "dom"}, current_version=3, uc_domain_folder="dom"
    )
    pipe.domain_snap = SimpleNamespace(
        current_version=3, ontology={}, assignment={}
    )
    pipe.settings = SimpleNamespace()
    pipe.build_kind = "ui"
    pipe.entity_mappings = []
    pipe.relationship_mappings = []
    pipe.spark_sql = ""
    pipe.phase_times = {}
    return pipe


def _run_capturing_reports(pipe):
    """Run *pipe* and return ``(task_results, build_run_entries)``."""
    registry = MagicMock()
    with patch(
        "back.core.graphdb.delta.materialize.apply_data_relation"
    ), patch("back.core.graphdb.delta.materialize.optimize_table"), patch(
        "back.objects.registry.RegistryService.RegistryService.from_context",
        return_value=registry,
    ):
        pipe.run()
    entries = [call[0][1] for call in registry.record_build_run.call_args_list]
    return pipe.tm.results, entries


def test_the_databricks_build_endpoint_honours_view_only():
    pipe = _bare_delta_pipeline("view")

    modes = []
    with patch(
        "back.core.graphdb.delta.materialize.apply_data_relation",
        side_effect=lambda client, view, table, *, mode: modes.append(mode),
    ), patch("back.core.graphdb.delta.materialize.optimize_table") as optimize:
        pipe.run()

    assert modes == ["view"]
    # OPTIMIZE is a Delta table operation; running it on a view fails the build
    # at the last phase, after everything useful already succeeded.
    optimize.assert_not_called()


def test_the_databricks_build_optimizes_a_materialized_table():
    pipe = _bare_delta_pipeline("table")

    with patch(
        "back.core.graphdb.delta.materialize.apply_data_relation"
    ), patch("back.core.graphdb.delta.materialize.optimize_table") as optimize:
        pipe.run()

    optimize.assert_called_once()
    assert optimize.call_args[0][1] == "cat.sch.triplestore_dom_V3_data"


def test_the_build_step_says_which_object_it_is_creating():
    """"Materializing Delta table" is a lie when nothing is being copied."""
    view_pipe = _bare_delta_pipeline("view")
    with patch("back.core.graphdb.delta.materialize.apply_data_relation"), patch(
        "back.core.graphdb.delta.materialize.optimize_table"
    ):
        view_pipe.run()
    assert any("pass-through VIEW" in s for s in view_pipe.tm.steps)
    assert not any("Materializing Delta table" in s for s in view_pipe.tm.steps)

    table_pipe = _bare_delta_pipeline("table")
    with patch("back.core.graphdb.delta.materialize.apply_data_relation"), patch(
        "back.core.graphdb.delta.materialize.optimize_table"
    ):
        table_pipe.run()
    assert any("Materializing Delta table" in s for s in table_pipe.tm.steps)


class TestWhatABuildReports:
    """The mode has to reach the task result and the audited build run.

    Without it, a Runs page cannot explain why one build of a domain took
    minutes and the next took seconds, and support cannot tell whether a
    domain's triples were copied at all.
    """

    def test_a_view_only_build_reports_its_mode(self):
        results, entries = _run_capturing_reports(
            _bare_delta_pipeline("view", real_reporting=True)
        )
        assert results[0]["build_mode"] == "delta_view"
        assert results[0]["materialization"] == "view"
        assert entries[0]["materialization"] == "view"

    def test_a_materialized_build_reports_its_mode(self):
        results, entries = _run_capturing_reports(
            _bare_delta_pipeline("table", real_reporting=True)
        )
        assert results[0]["build_mode"] == "delta_full"
        assert results[0]["materialization"] == "table"
        assert entries[0]["materialization"] == "table"

    def test_an_empty_mapping_still_reports_the_mode(self):
        """The early exit has its own payload, which used to hardcode the mode."""
        results, entries = _run_capturing_reports(
            _bare_delta_pipeline("view", triple_count=0, real_reporting=True)
        )
        assert results[0]["triple_count"] == 0
        assert results[0]["build_mode"] == "delta_view"
        assert results[0]["materialization"] == "view"
        assert entries[0]["materialization"] == "view"


class TestCountingTriples:
    """A Lakehouse build counts what it built and never mistakes an error for 0.

    Reliance's builds ran for an hour, lost the warehouse connection while
    counting the gateway VIEW (the OAuth token expired mid-statement), and
    were reported as successful builds with "no triples generated".
    """

    @pytest.mark.parametrize("materialization", ["table", "view"])
    def test_a_failed_count_fails_the_task_with_the_real_error(self, materialization):
        pipe = _bare_delta_pipeline(materialization, real_reporting=True)
        pipe.source_client = _RecordingClient(fail_on="COUNT(*)")

        _run_capturing_reports(pipe)

        assert pipe.tm.failed is True
        assert "Error during request to server" in pipe.tm.failure_message

    @pytest.mark.parametrize("materialization", ["table", "view"])
    def test_a_failed_count_is_audited_as_an_error(self, materialization):
        pipe = _bare_delta_pipeline(materialization, real_reporting=True)
        pipe.source_client = _RecordingClient(fail_on="COUNT(*)")

        _, entries = _run_capturing_reports(pipe)

        assert [entry["status"] for entry in entries] == ["error"]

    def test_a_materialized_build_scans_the_gateway_view_once(self):
        """Counting the VIEW before the CTAS ran the whole mapping SQL twice."""
        pipe = _bare_delta_pipeline("table")

        pipe.run()

        reads = [sql for sql in pipe.source_client.calls if _reads(sql, _VIEW)]
        assert len(reads) == 1

    def test_a_materialized_build_counts_the_table_it_just_built(self):
        pipe = _bare_delta_pipeline("table")

        pipe.run()

        calls = pipe.source_client.calls
        ctas = next(
            i for i, sql in enumerate(calls)
            if sql.startswith(f"CREATE OR REPLACE TABLE {_DATA} ")
        )
        counts = [
            i for i, sql in enumerate(calls)
            if "COUNT(*)" in sql and _reads(sql, _DATA)
        ]
        assert counts and min(counts) > ctas

    def test_an_empty_materialized_build_warns_that_the_mapping_produced_nothing(self):
        pipe = _bare_delta_pipeline("table", triple_count=0, real_reporting=True)

        results, _ = _run_capturing_reports(pipe)

        assert results[0]["triple_count"] == 0
        assert "no triples generated" in pipe.tm.messages[0]

    def test_an_empty_count_result_fails_the_build(self):
        """COUNT(*) with no row is infrastructure, not an empty mapping."""
        from back.core.errors import InfrastructureError
        from back.core.graphdb.delta import materialize

        class _Empty:
            def execute_query(self, sql: str):
                return []

        with pytest.raises(InfrastructureError, match="returned no row"):
            materialize.count_triples(_Empty(), _VIEW)
