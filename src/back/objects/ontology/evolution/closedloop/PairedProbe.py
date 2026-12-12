"""Single independently checkable assertion (target gap or protected regression check)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class PairedProbe:
    """Single independently checkable assertion (target gap or protected regression check)."""

    probe_id: str
    role: str  # "target" | "protected"
    gold: Any
    evaluate: Callable[[Any], Any]
