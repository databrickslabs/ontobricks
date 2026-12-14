"""Shared state handed to every serve target."""

from __future__ import annotations

from dataclasses import dataclass, field
import time
from typing import Any, Callable, Dict, List, Optional

from back.core.errors import OperationCancelledError
from back.core.graphdb.SearchCachePolicy import SearchCachePolicy
from back.core.graphdb.serve.serve_steps import serve_steps


@dataclass
class ServeContext:
    """Everything one Serve run needs, resolved once by the pipeline."""

    domain: Any
    settings: Any
    backend: str
    overrides: Dict[str, Any]
    graph_name: str
    served_fqn: str
    client: Any = None
    store: Any = None
    progress: Optional[Callable[..., None]] = None
    cancel_check: Optional[Callable[[], bool]] = None
    business_rules: Dict[str, Any] = field(
        default_factory=lambda: {"if_then": [], "sparql": [], "tbox": False, "graph": False}
    )
    stats: Dict[str, Any] = field(default_factory=dict)
    started_at: float = field(default_factory=time.monotonic)
    step_records: List[Dict[str, Any]] = field(default_factory=list)
    _current_step: str = ""
    _current_step_started: float = 0.0
    _step_labels: Dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self._step_labels:
            self._step_labels = {
                s["name"]: s.get("description") or s["name"]
                for s in serve_steps(self.backend)
            }

    def report(self, pct: int, message: str, step: str = "") -> None:
        """Report progress; *step* names the phase entered (see ``serve_steps``)."""
        now = time.monotonic()
        if step and step != self._current_step:
            if self.step_records and self.step_records[-1].get("status") == "running":
                self.step_records[-1]["duration_s"] = round(
                    max(0.0, now - self._current_step_started), 3
                )
                self.step_records[-1]["status"] = "completed"
            self._current_step = step
            self._current_step_started = now
            self.step_records.append(
                {
                    "name": step,
                    "description": self._step_labels.get(step, step),
                    "status": "running",
                    "duration_s": 0.0,
                    "message": message,
                }
            )
        elif self.step_records and message:
            self.step_records[-1]["message"] = message

        if not self.progress:
            return
        if step:
            self.progress(pct, message, step)
        else:
            self.progress(pct, message)

    def finalize_steps(self, status: str = "completed") -> tuple[List[Dict[str, Any]], float]:
        """Close the active step and return ``(step_records, total_duration_s)``."""
        now = time.monotonic()
        if self.step_records and self.step_records[-1].get("status") == "running":
            self.step_records[-1]["duration_s"] = round(
                max(0.0, now - self._current_step_started), 3
            )
            self.step_records[-1]["status"] = status
        total_duration_s = round(max(0.0, now - self.started_at), 3)
        return [dict(r) for r in self.step_records], total_duration_s

    def check_cancelled(self) -> None:
        if self.cancel_check and self.cancel_check():
            raise OperationCancelledError("Serve cancelled")

    def search_cache_enabled(self) -> bool:
        """Companion rebuild switch: the Serve override wins over the domain's."""
        raw = self.overrides.get("search_cache")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return SearchCachePolicy.graph_cache_rebuild_allowed(self.domain)
        return SearchCachePolicy.normalize_graph_cache_enabled(raw)
