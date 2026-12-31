"""Async Task Manager — in-memory task tracking for long-running operations."""

import uuid
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from back.core.databricks.request_identity import get_request_identity
from back.core.logging import get_logger
from back.core.task_manager.Task import Task, TaskLogEntry, TaskStep
from back.core.task_manager.TaskStatus import TaskStatus

logger = get_logger(__name__)

_MAX_LOG_ENTRIES = 200


def _now_iso() -> str:
    """Return UTC ISO timestamp for API consumers."""
    return datetime.now(timezone.utc).isoformat()


def _format_duration(seconds: Optional[float]) -> str:
    """Human-friendly duration used in log lines and notifications."""
    if seconds is None:
        return "n/a"
    if seconds < 1:
        return f"{int(seconds * 1000)}ms"
    if seconds < 60:
        return f"{seconds:.2f}s"
    minutes, rem = divmod(seconds, 60)
    if minutes < 60:
        return f"{int(minutes)}m {rem:.1f}s"
    hours, rem_min = divmod(minutes, 60)
    return f"{int(hours)}h {int(rem_min)}m"


class TaskManager:
    """Manages async tasks in memory."""

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._tasks: Dict[str, Task] = {}
        self._max_tasks = 100
        self._initialized = True

    def _append_log(self, task: Task, message: Optional[str]) -> None:
        """Append a user-visible log line; skip structured iteration payloads."""
        if not message or message.startswith("__iter__:"):
            return
        if task.log_entries and task.log_entries[-1].message == message:
            return
        task.log_entries.append(TaskLogEntry(message=message, at=_now_iso()))
        if len(task.log_entries) > _MAX_LOG_ENTRIES:
            overflow = len(task.log_entries) - _MAX_LOG_ENTRIES
            del task.log_entries[:overflow]

    def create_task(
        self, name: str, task_type: str, steps: List[Dict[str, str]] = None
    ) -> Task:
        task_id = str(uuid.uuid4())[:8]
        task_steps = []
        if steps:
            for step_def in steps:
                task_steps.append(
                    TaskStep(
                        name=step_def.get("name", ""),
                        description=step_def.get("description", ""),
                    )
                )
        task = Task(
            id=task_id,
            name=name,
            task_type=task_type,
            steps=task_steps,
            owner=get_request_identity().email,
        )
        self._tasks[task_id] = task
        self._cleanup_old_tasks()
        logger.info("Created task %s: %s", task_id, name)
        return task

    def get_task(self, task_id: str) -> Optional[Task]:
        return self._tasks.get(task_id)

    def get_all_tasks(self, include_completed: bool = True) -> List[Task]:
        tasks = list(self._tasks.values())
        if not include_completed:
            tasks = [
                t for t in tasks if t.status in (TaskStatus.PENDING, TaskStatus.RUNNING)
            ]
        tasks.sort(key=lambda t: t.created_at, reverse=True)
        return tasks

    def get_active_tasks(self) -> List[Task]:
        return self.get_all_tasks(include_completed=False)

    def start_task(self, task_id: str, message: str = "Starting...") -> bool:
        task = self._tasks.get(task_id)
        if not task:
            return False
        task.status = TaskStatus.RUNNING
        task.started_at = _now_iso()
        task.message = message
        task.progress = 0
        self._append_log(task, message)
        if task.steps:
            task.steps[0].status = "running"
            task.steps[0].started_at = _now_iso()
            task.current_step = 0
            logger.info(
                "START task %s [%s] — %s (step 1/%s: %s)",
                task_id,
                task.task_type,
                task.name,
                len(task.steps),
                task.steps[0].name,
            )
        else:
            logger.info(
                "START task %s [%s] — %s: %s",
                task_id,
                task.task_type,
                task.name,
                message,
            )
        return True

    def update_progress(self, task_id: str, progress: int, message: str = None) -> bool:
        task = self._tasks.get(task_id)
        if not task:
            return False
        clamped = min(100, max(0, progress))
        task.progress = max(task.progress, clamped)
        if message:
            task.message = message
            self._append_log(task, message)
        return True

    def merge_result(self, task_id: str, patch: Dict[str, Any]) -> bool:
        """Shallow-merge ``patch`` into a running task's ``result`` dict.

        Used to publish incremental payloads (e.g. detected entity labels)
        while the worker is still running. Terminal tasks are left untouched.
        """
        task = self._tasks.get(task_id)
        if not task or task.status in self._TERMINAL_STATUSES:
            return False
        current = task.result if isinstance(task.result, dict) else {}
        merged = dict(current)
        merged.update(patch)
        task.result = merged
        return True

    def advance_step(self, task_id: str, message: str = None) -> bool:
        task = self._tasks.get(task_id)
        if not task or not task.steps:
            return False
        if task.current_step < len(task.steps):
            task.steps[task.current_step].status = "completed"
            task.steps[task.current_step].completed_at = _now_iso()
        task.current_step += 1
        if task.current_step < len(task.steps):
            task.steps[task.current_step].status = "running"
            task.steps[task.current_step].started_at = _now_iso()
            if message:
                task.message = message
            else:
                task.message = task.steps[task.current_step].description
            self._append_log(task, task.message)
            logger.info(
                "Task %s step %s/%s: %s",
                task_id,
                task.current_step + 1,
                len(task.steps),
                task.steps[task.current_step].name,
            )
        step_progress = int((task.current_step / len(task.steps)) * 100)
        task.progress = max(task.progress, step_progress)
        return True

    def begin_step(self, task_id: str, name: str) -> bool:
        """Make the step called *name* the running one (idempotent).

        For workflows whose phases are optional or backend-specific: unlike
        :meth:`advance_step`, the caller names the phase it enters. The running
        step before it is completed and the ones that never started are marked
        skipped. Unknown names and steps already behind are ignored; the task
        message is left to :meth:`update_progress`.
        """
        task = self._tasks.get(task_id)
        if not task or not task.steps:
            return False
        idx = next((i for i, s in enumerate(task.steps) if s.name == name), -1)
        if idx < 0 or idx < task.current_step:
            return False
        now = _now_iso()
        for step in task.steps[task.current_step : idx]:
            if step.status == "running":
                step.status = "completed"
            elif step.status == "pending":
                step.status = "skipped"
                step.started_at = now
            step.completed_at = now
        step = task.steps[idx]
        if step.status != "running":
            step.status = "running"
            step.started_at = now
        task.current_step = idx
        task.progress = max(task.progress, int(idx / len(task.steps) * 100))
        return True

    def complete_current_step(self, task_id: str, message: str = None) -> bool:
        """Mark the currently *running* step as completed without starting the next.

        Unlike ``advance_step``, this does not activate a subsequent step.  Use
        when the step's heavy work continues in another thread (e.g. Volume
        upload) but the tracked job should show this phase as done so the UI
        can move on to ``complete_task``.
        """
        task = self._tasks.get(task_id)
        if not task or not task.steps:
            return False
        if task.current_step >= len(task.steps):
            return False
        step = task.steps[task.current_step]
        if step.status == "running":
            step.status = "completed"
            step.completed_at = _now_iso()
        task.current_step += 1
        if message is not None:
            task.message = message
        n = len(task.steps)
        pct = int((task.current_step / n) * 100) if n else 100
        task.progress = max(task.progress, min(100, pct))
        if task.current_step >= n:
            task.progress = max(task.progress, 100)
        return True

    def skip_step(self, task_id: str, message: str = None) -> bool:
        """Mark the current step as skipped and advance to the next one.

        Use this when a workflow phase isn't executed for the current run
        (e.g. *Checking source tables* when the user forced a full rebuild).
        Without this, the seeded step list and the actual execution drift
        because the next ``advance_step`` call lands a "creating view"
        message inside a row labelled "checking source tables".
        """
        task = self._tasks.get(task_id)
        if not task or not task.steps:
            return False
        now = _now_iso()
        if task.current_step < len(task.steps):
            step = task.steps[task.current_step]
            step.status = "skipped"
            step.started_at = step.started_at or now
            step.completed_at = now
            logger.info(
                "Task %s step %s/%s skipped: %s",
                task_id,
                task.current_step + 1,
                len(task.steps),
                step.name,
            )
        task.current_step += 1
        if task.current_step < len(task.steps):
            task.steps[task.current_step].status = "running"
            task.steps[task.current_step].started_at = _now_iso()
            if message:
                task.message = message
            else:
                task.message = task.steps[task.current_step].description
        step_progress = int((task.current_step / len(task.steps)) * 100)
        task.progress = max(task.progress, step_progress)
        return True

    _TERMINAL_STATUSES = (
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
    )

    def complete_task(
        self, task_id: str, result: Any = None, message: str = "Completed"
    ) -> bool:
        task = self._tasks.get(task_id)
        if not task:
            return False
        if task.status in self._TERMINAL_STATUSES:
            logger.warning(
                "complete_task ignored — task %s already %s",
                task_id,
                task.status.value,
            )
            return False
        task.status = TaskStatus.COMPLETED
        task.completed_at = _now_iso()
        task.progress = 100
        task.message = message
        self._append_log(task, message)
        task.result = result
        for step in task.steps:
            if step.status not in ("completed", "skipped"):
                step.status = "completed"
                step.completed_at = _now_iso()
        logger.info(
            "END task %s [%s] completed in %s — %s",
            task_id,
            task.task_type,
            _format_duration(task.duration_seconds()),
            message,
        )
        return True

    def fail_task(self, task_id: str, error: str) -> bool:
        task = self._tasks.get(task_id)
        if not task:
            return False
        if task.status in self._TERMINAL_STATUSES:
            logger.warning(
                "fail_task ignored — task %s already %s (would-be error: %s)",
                task_id,
                task.status.value,
                error[:200],
            )
            return False
        task.status = TaskStatus.FAILED
        task.completed_at = _now_iso()
        task.error = error
        task.message = f"Failed: {error[:100]}"
        self._append_log(task, task.message)
        if task.steps and task.current_step < len(task.steps):
            task.steps[task.current_step].status = "failed"
        duration = _format_duration(task.duration_seconds())
        logger.error("Task %s failed after %s: %s", task_id, duration, error)
        logger.info(
            "END task %s [%s] failed in %s",
            task_id,
            task.task_type,
            duration,
        )
        return True

    def cancel_task(self, task_id: str) -> bool:
        task = self._tasks.get(task_id)
        if not task:
            return False
        if task.status in (TaskStatus.PENDING, TaskStatus.RUNNING):
            task.status = TaskStatus.CANCELLED
            task.completed_at = _now_iso()
            task.message = "Cancelled"
            logger.info(
                "END task %s [%s] cancelled in %s",
                task_id,
                task.task_type,
                _format_duration(task.duration_seconds()),
            )
            return True
        return False

    def is_cancelled(self, task_id: str) -> bool:
        """Return ``True`` if the task exists and has been cancelled.

        Worker threads should poll this between long-running calls so they
        can bail out cooperatively. Returns ``False`` for unknown tasks so
        a missing task never forces a worker to abort.
        """
        task = self._tasks.get(task_id)
        return task is not None and task.status == TaskStatus.CANCELLED

    def delete_task(self, task_id: str) -> bool:
        if task_id in self._tasks:
            del self._tasks[task_id]
            return True
        return False

    def clear_completed(self) -> int:
        to_remove = [
            tid
            for tid, task in self._tasks.items()
            if task.status
            in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED)
        ]
        for tid in to_remove:
            del self._tasks[tid]
        return len(to_remove)

    def _cleanup_old_tasks(self):
        if len(self._tasks) <= self._max_tasks:
            return
        sorted_tasks = sorted(
            self._tasks.items(),
            key=lambda x: (
                x[1].status in (TaskStatus.PENDING, TaskStatus.RUNNING),
                x[1].created_at,
            ),
        )
        while sorted_tasks and len(self._tasks) > self._max_tasks:
            task_id, task = sorted_tasks.pop(0)
            if task.status not in (TaskStatus.PENDING, TaskStatus.RUNNING):
                del self._tasks[task_id]

    def run_background_task(
        self,
        name: str,
        task_type: str,
        target: Any,
        *args: Any,
        steps: Optional[List[Dict[str, str]]] = None,
        **kwargs: Any,
    ) -> Task:
        """Create a tracked task, run *target* in a daemon thread, return the task."""
        task = self.create_task(name, task_type, steps=steps)
        thread = threading.Thread(
            target=target, args=(task, *args), kwargs=kwargs, daemon=True
        )
        thread.start()
        return task
