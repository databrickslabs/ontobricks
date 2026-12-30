"""The Serve phases shown as TaskManager steps under the progress bar."""

from __future__ import annotations

import pytest

from back.core.graphdb.serve import ServeContext
from back.core.graphdb.serve.serve_steps import (
    STEP_CHECK,
    STEP_COMPANIONS,
    STEP_PIVOT,
    STEP_PROJECT,
    STEP_RULES,
    STEP_SHAPE,
    STEP_VIEWS,
    serve_steps,
)
from back.core.task_manager import TaskManager

pytestmark = pytest.mark.unit


def _names(backend):
    return [s["name"] for s in serve_steps(backend)]


def test_each_backend_has_its_phases():
    assert _names("lakehouse") == [STEP_CHECK, STEP_SHAPE, STEP_RULES, STEP_COMPANIONS]
    assert _names("lakebase") == [STEP_PIVOT, STEP_PROJECT, STEP_VIEWS, STEP_RULES, STEP_COMPANIONS]
    assert _names("neo4j") == [STEP_PIVOT, STEP_PROJECT, STEP_RULES]


def test_unknown_backend_falls_back_to_one_generic_step():
    assert _names("mystery") == ["serve"]


def test_steps_are_fresh_copies():
    serve_steps("lakebase")[0]["status"] = "done"
    assert "status" not in serve_steps("lakebase")[0]


def _ctx(progress):
    return ServeContext(
        domain=None, settings=None, backend="lakebase", overrides={},
        graph_name="g", served_fqn="c.s.t", progress=progress,
    )


def test_report_without_step_keeps_the_two_argument_callback():
    seen = []
    _ctx(lambda pct, msg: seen.append((pct, msg))).report(10, "go")
    assert seen == [(10, "go")]


def test_report_with_step_passes_the_phase_along():
    seen = []
    _ctx(lambda pct, msg, step="": seen.append((pct, msg, step))).report(
        10, "go", step=STEP_PROJECT
    )
    assert seen == [(10, "go", STEP_PROJECT)]


def test_progress_drives_the_task_steps():
    from back.objects.registry.schedule.TaskContext import TaskContext

    TaskManager._instance = None
    TaskManager._lock.__init__()
    tm = TaskManager()
    task = tm.create_task("Serve", "serve", steps=serve_steps("lakebase"))
    tm.start_task(task.id)
    ctx = TaskContext.__new__(TaskContext)
    ctx.tm, ctx.task_id = tm, task.id

    ctx.progress(5, "Preparing the pivot")
    ctx.progress(40, "Registering…", STEP_PROJECT)
    ctx.progress(85, "Views…", STEP_VIEWS)

    assert [s.status for s in task.steps] == [
        "completed",
        "completed",
        "running",
        "pending",
        "pending",
    ]
    assert task.message == "Views…"
