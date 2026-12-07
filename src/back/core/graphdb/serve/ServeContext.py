"""Shared state handed to every serve target."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional

from back.core.errors import OperationCancelledError
from back.core.graphdb.SearchCachePolicy import SearchCachePolicy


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
    stats: Dict[str, Any] = field(default_factory=dict)

    def report(self, pct: int, message: str, step: str = "") -> None:
        """Report progress; *step* names the phase entered (see ``serve_steps``)."""
        if not self.progress:
            return
        if step:
            self.progress(pct, message, step)
        else:
            self.progress(pct, message)

    def check_cancelled(self) -> None:
        if self.cancel_check and self.cancel_check():
            raise OperationCancelledError("Serve cancelled")

    def search_cache_enabled(self) -> bool:
        """Companion rebuild switch: the Serve override wins over the domain's."""
        raw = self.overrides.get("search_cache")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return SearchCachePolicy.graph_cache_rebuild_allowed(self.domain)
        return SearchCachePolicy.normalize_graph_cache_enabled(raw)
