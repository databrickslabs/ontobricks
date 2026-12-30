"""Tests for back.core.task_manager — async task tracking."""

import logging
import time

import pytest
from back.core.task_manager import TaskManager, TaskStatus, Task, TaskStep
from back.core.task_manager.TaskManager import _format_duration


@pytest.fixture(autouse=True)
def fresh_manager():
    """Reset the TaskManager singleton between tests."""
    TaskManager._instance = None
    TaskManager._lock.__init__()
    yield
    TaskManager._instance = None


@pytest.fixture
def mgr():
    return TaskManager()


class TestTaskStatus:
    def test_enum_values(self):
        assert TaskStatus.PENDING.value == "pending"
        assert TaskStatus.RUNNING.value == "running"
        assert TaskStatus.COMPLETED.value == "completed"
        assert TaskStatus.FAILED.value == "failed"
        assert TaskStatus.CANCELLED.value == "cancelled"


class TestTaskStep:
    def test_to_dict(self):
        step = TaskStep(name="Step1", description="First step")
        d = step.to_dict()
        assert d["name"] == "Step1"
        assert d["description"] == "First step"
        assert d["status"] == "pending"
        assert d["started_at"] is None


class TestTask:
    def test_to_dict(self):
        task = Task(id="abc", name="Test", task_type="unit")
        d = task.to_dict()
        assert d["id"] == "abc"
        assert d["status"] == "pending"
        assert d["progress"] == 0
        assert d["steps"] == []

    def test_to_dict_with_steps(self):
        step = TaskStep(name="s1", description="d1")
        task = Task(id="x", name="T", task_type="t", steps=[step])
        d = task.to_dict()
        assert len(d["steps"]) == 1
        assert d["steps"][0]["name"] == "s1"


class TestTaskManagerSingleton:
    def test_singleton(self):
        a = TaskManager()
        b = TaskManager()
        assert a is b


class TestCreateTask:
    def test_basic_create(self, mgr):
        task = mgr.create_task("Build", "build")
        assert task.name == "Build"
        assert task.task_type == "build"
        assert task.status == TaskStatus.PENDING
        assert len(task.id) == 8

    def test_create_with_steps(self, mgr):
        steps = [
            {"name": "Parse", "description": "Parse input"},
            {"name": "Generate", "description": "Generate output"},
        ]
        task = mgr.create_task("Pipeline", "pipeline", steps=steps)
        assert len(task.steps) == 2
        assert task.steps[0].name == "Parse"
        assert task.steps[1].status == "pending"


class TestTaskLifecycle:
    def test_start(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.start_task(task.id, "Running...")
        assert task.status == TaskStatus.RUNNING
        assert task.started_at is not None
        assert task.message == "Running..."

    def test_start_with_steps(self, mgr):
        task = mgr.create_task("T", "t", steps=[{"name": "s1", "description": "d1"}])
        mgr.start_task(task.id)
        assert task.steps[0].status == "running"
        assert task.steps[0].started_at is not None

    def test_start_nonexistent(self, mgr):
        assert mgr.start_task("nope") is False

    def test_update_progress(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        assert mgr.update_progress(task.id, 50, "Halfway")
        assert task.progress == 50
        assert task.message == "Halfway"

    def test_update_progress_appends_log_entries(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id, "Starting")
        mgr.update_progress(task.id, 10, "Step A")
        mgr.update_progress(task.id, 20, "Step B")
        mgr.update_progress(task.id, 30, "Step B")
        assert [e.message for e in task.log_entries] == ["Starting", "Step A", "Step B"]

    def test_log_entries_skip_iter_payload(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        mgr.update_progress(task.id, 5, "__iter__:{\"round\":1}")
        mgr.update_progress(task.id, 10, "Visible")
        assert [e.message for e in task.log_entries] == ["Starting...", "Visible"]

    def test_to_dict_includes_log_entries(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id, "Go")
        d = task.to_dict()
        assert d["log_entries"] == [{"message": "Go", "at": d["log_entries"][0]["at"]}]

    def test_progress_clamped(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.update_progress(task.id, 200)
        assert task.progress == 100

        task2 = mgr.create_task("T2", "t")
        mgr.update_progress(task2.id, -10)
        assert task2.progress == 0

    def test_update_progress_nonexistent(self, mgr):
        assert mgr.update_progress("nope", 50) is False

    def test_advance_step(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        assert mgr.advance_step(task.id)
        assert task.steps[0].status == "completed"
        assert task.steps[1].status == "running"
        assert task.current_step == 1
        assert task.progress == 50

    def test_begin_step_completes_the_running_step_and_skips_unstarted_ones(self, mgr):
        steps = [{"name": n, "description": n} for n in ("a", "b", "c", "d")]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        assert mgr.begin_step(task.id, "c")
        assert [s.status for s in task.steps] == [
            "completed",
            "skipped",
            "running",
            "pending",
        ]
        assert task.current_step == 2
        assert task.progress == 50

    def test_begin_step_is_idempotent_and_never_goes_back(self, mgr):
        steps = [{"name": n, "description": n} for n in ("a", "b")]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        mgr.begin_step(task.id, "b")
        started = task.steps[1].started_at
        assert mgr.begin_step(task.id, "b")
        assert task.steps[1].started_at == started
        assert mgr.begin_step(task.id, "a") is False
        assert task.current_step == 1

    def test_begin_step_ignores_unknown_names(self, mgr):
        task = mgr.create_task("T", "t", steps=[{"name": "a", "description": "a"}])
        mgr.start_task(task.id)
        assert mgr.begin_step(task.id, "zzz") is False
        assert task.steps[0].status == "running"
        assert mgr.begin_step("nope", "a") is False

    def test_advance_step_no_steps(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.advance_step(task.id) is False

    def test_advance_step_nonexistent(self, mgr):
        assert mgr.advance_step("nope") is False

    def test_skip_step_marks_skipped_and_advances(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
            {"name": "s3", "description": "d3"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        assert mgr.skip_step(task.id, "skip reason")
        assert task.steps[0].status == "skipped"
        assert task.steps[0].started_at is not None
        assert task.steps[0].completed_at is not None
        assert task.steps[1].status == "running"
        assert task.current_step == 1

    def test_skip_step_no_steps(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.skip_step(task.id) is False

    def test_skip_step_nonexistent(self, mgr):
        assert mgr.skip_step("nope") is False

    def test_complete_current_step_marks_running_done(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        assert mgr.complete_current_step(task.id, "Phase done async")
        assert task.steps[0].status == "completed"
        assert task.current_step == 1
        assert task.message == "Phase done async"
        assert task.steps[1].status == "pending"

    def test_complete_current_step_at_last_step_sets_progress_100(self, mgr):
        steps = [{"name": "only", "description": "solo"}]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        assert mgr.complete_current_step(task.id)
        assert task.current_step == 1
        assert task.progress == 100
        assert task.steps[0].status == "completed"

    def test_complete_current_step_no_steps(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.complete_current_step(task.id) is False

    def test_complete_preserves_skipped_status(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        mgr.skip_step(task.id)
        mgr.complete_task(task.id)
        assert task.steps[0].status == "skipped"
        assert task.steps[1].status == "completed"

    def test_skip_step_in_to_dict(self, mgr):
        task = mgr.create_task("T", "t", steps=[{"name": "s1", "description": "d1"}])
        mgr.start_task(task.id)
        mgr.skip_step(task.id)
        d = task.to_dict()
        assert d["steps"][0]["status"] == "skipped"

    def test_complete(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        assert mgr.complete_task(task.id, result={"ok": True}, message="Done")
        assert task.status == TaskStatus.COMPLETED
        assert task.progress == 100
        assert task.result == {"ok": True}
        assert task.completed_at is not None

    def test_complete_marks_remaining_steps(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        mgr.complete_task(task.id)
        assert all(s.status == "completed" for s in task.steps)

    def test_complete_nonexistent(self, mgr):
        assert mgr.complete_task("nope") is False

    def test_fail(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        assert mgr.fail_task(task.id, "Something broke")
        assert task.status == TaskStatus.FAILED
        assert task.error == "Something broke"
        assert "Failed:" in task.message

    def test_fail_marks_current_step(self, mgr):
        steps = [
            {"name": "s1", "description": "d1"},
            {"name": "s2", "description": "d2"},
        ]
        task = mgr.create_task("T", "t", steps=steps)
        mgr.start_task(task.id)
        mgr.advance_step(task.id)
        mgr.fail_task(task.id, "error")
        assert task.steps[1].status == "failed"

    def test_fail_nonexistent(self, mgr):
        assert mgr.fail_task("nope", "err") is False

    def test_cancel_pending(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.cancel_task(task.id)
        assert task.status == TaskStatus.CANCELLED
        assert task.completed_at is not None

    def test_cancel_running(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        assert mgr.cancel_task(task.id)
        assert task.status == TaskStatus.CANCELLED

    def test_cancel_completed_fails(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.complete_task(task.id)
        assert mgr.cancel_task(task.id) is False

    def test_cancel_nonexistent(self, mgr):
        assert mgr.cancel_task("nope") is False

    def test_fail_after_cancel_is_ignored(self, mgr):
        """Once cancelled, a stale worker thread must not flip the task to FAILED."""
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        mgr.cancel_task(task.id)
        assert task.status == TaskStatus.CANCELLED
        assert mgr.fail_task(task.id, "boom") is False
        assert task.status == TaskStatus.CANCELLED
        assert task.error is None

    def test_complete_after_cancel_is_ignored(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        mgr.cancel_task(task.id)
        assert mgr.complete_task(task.id) is False
        assert task.status == TaskStatus.CANCELLED

    def test_fail_after_fail_is_ignored(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        mgr.fail_task(task.id, "first")
        assert mgr.fail_task(task.id, "second") is False
        assert task.error == "first"

    def test_is_cancelled(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.is_cancelled(task.id) is False
        mgr.start_task(task.id)
        assert mgr.is_cancelled(task.id) is False
        mgr.cancel_task(task.id)
        assert mgr.is_cancelled(task.id) is True

    def test_is_cancelled_unknown_task(self, mgr):
        assert mgr.is_cancelled("nope") is False


class TestQueryAndCleanup:
    def test_get_task(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.get_task(task.id) is task
        assert mgr.get_task("unknown") is None

    def test_get_all_tasks(self, mgr):
        mgr.create_task("T1", "t")
        mgr.create_task("T2", "t")
        assert len(mgr.get_all_tasks()) == 2

    def test_get_all_tasks_exclude_completed(self, mgr):
        t1 = mgr.create_task("T1", "t")
        mgr.create_task("T2", "t")
        mgr.complete_task(t1.id)
        active = mgr.get_all_tasks(include_completed=False)
        assert len(active) == 1

    def test_get_active_tasks(self, mgr):
        t1 = mgr.create_task("T1", "t")
        t2 = mgr.create_task("T2", "t")
        mgr.complete_task(t1.id)
        assert len(mgr.get_active_tasks()) == 1

    def test_delete_task(self, mgr):
        task = mgr.create_task("T", "t")
        assert mgr.delete_task(task.id)
        assert mgr.get_task(task.id) is None
        assert mgr.delete_task("nope") is False

    def test_clear_completed(self, mgr):
        t1 = mgr.create_task("T1", "t")
        t2 = mgr.create_task("T2", "t")
        t3 = mgr.create_task("T3", "t")
        mgr.complete_task(t1.id)
        mgr.fail_task(t2.id, "err")
        removed = mgr.clear_completed()
        assert removed == 2
        assert len(mgr.get_all_tasks()) == 1

    def test_cleanup_old_tasks(self, mgr):
        mgr._max_tasks = 5
        tasks = [mgr.create_task(f"T{i}", "t") for i in range(4)]
        for t in tasks:
            mgr.complete_task(t.id)
        mgr.create_task("T4", "t")
        mgr.create_task("T5", "t")
        mgr.create_task("T6", "t")
        assert len(mgr.get_all_tasks()) <= 5

    def test_cleanup_with_cap_of_active_tasks_does_not_raise(self, mgr):
        # All tasks still PENDING: nothing is evictable, the cleanup loop
        # used to pop from an exhausted list and raise IndexError.
        mgr._max_tasks = 5
        for i in range(8):
            mgr.create_task(f"T{i}", "t")
        assert len(mgr.get_all_tasks()) == 8

    def test_cleanup_evicts_again_once_active_tasks_finish(self, mgr):
        mgr._max_tasks = 5
        tasks = [mgr.create_task(f"T{i}", "t") for i in range(8)]
        for t in tasks:
            mgr.complete_task(t.id)
        mgr.create_task("T8", "t")
        assert len(mgr.get_all_tasks()) <= 5


class TestDuration:
    def test_format_duration_buckets(self):
        assert _format_duration(None) == "n/a"
        assert _format_duration(0.25).endswith("ms")
        assert _format_duration(2.5).endswith("s")
        assert "m " in _format_duration(75)
        assert "h " in _format_duration(3700)

    def test_pending_duration_grows_from_creation(self, mgr):
        task = mgr.create_task("T", "t")
        first = task.duration_seconds()
        assert first is not None and first >= 0.0
        time.sleep(0.01)
        second = task.duration_seconds()
        assert second >= first

    def test_running_duration_uses_started_at(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        time.sleep(0.01)
        d = task.duration_seconds()
        assert d is not None and d > 0.0

    def test_completed_duration_is_frozen(self, mgr):
        task = mgr.create_task("T", "t")
        mgr.start_task(task.id)
        time.sleep(0.01)
        mgr.complete_task(task.id)
        first = task.duration_seconds()
        time.sleep(0.02)
        second = task.duration_seconds()
        assert first == second  # terminal duration must not keep growing

    def test_duration_seconds_in_to_dict(self, mgr):
        task = mgr.create_task("T", "t")
        d = task.to_dict()
        assert "duration_seconds" in d
        assert isinstance(d["duration_seconds"], float)

    def test_duration_tolerates_mixed_tz_timestamps(self):
        task = Task(
            id="tz1",
            name="TZ",
            task_type="unit",
            started_at="2026-05-07T08:00:00+00:00",
            completed_at="2026-05-07T08:00:01",
        )
        assert task.duration_seconds() == 1.0


class TestStartEndLogging:
    """Verify the START/END markers and duration suffix in TaskManager logs.

    LogManager.setup() (triggered by other tests in the full suite) sets
    ``propagate=False`` on the ``ontobricks`` logger, so caplog's default
    root-level capture misses them.  We attach the caplog handler directly
    to the TaskManager's logger to make these tests robust to suite order.
    """

    @pytest.fixture
    def task_logs(self, caplog):
        target = logging.getLogger("ontobricks.core.task_manager.TaskManager")
        target.addHandler(caplog.handler)
        target.setLevel(logging.INFO)
        try:
            yield caplog
        finally:
            target.removeHandler(caplog.handler)

    def test_start_log_uses_start_marker(self, mgr, task_logs):
        task = mgr.create_task("MyTask", "demo")
        mgr.start_task(task.id, "Begin")
        assert any(
            "START task" in r.message and task.id in r.message
            for r in task_logs.records
        )

    def test_complete_log_uses_end_marker_with_duration(self, mgr, task_logs):
        task = mgr.create_task("MyTask", "demo")
        mgr.start_task(task.id)
        mgr.complete_task(task.id, message="Done")
        end = [
            r for r in task_logs.records
            if "END task" in r.message and task.id in r.message
        ]
        assert end, "expected END log line on completion"
        assert "completed in" in end[-1].message

    def test_fail_log_uses_end_marker_with_duration(self, mgr, task_logs):
        task = mgr.create_task("MyTask", "demo")
        mgr.start_task(task.id)
        mgr.fail_task(task.id, "boom")
        end = [
            r for r in task_logs.records
            if "END task" in r.message and "failed in" in r.message
        ]
        assert end

    def test_cancel_log_uses_end_marker_with_duration(self, mgr, task_logs):
        task = mgr.create_task("MyTask", "demo")
        mgr.start_task(task.id)
        mgr.cancel_task(task.id)
        end = [
            r for r in task_logs.records
            if "END task" in r.message and "cancelled in" in r.message
        ]
        assert end
