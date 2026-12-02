"""Outcome of seeding one example context."""

from __future__ import annotations

from dataclasses import dataclass

STATUS_CREATED = "created"
STATUS_EXISTS = "exists"
STATUS_SKIPPED = "skipped"
STATUS_ERROR = "error"


@dataclass(frozen=True)
class SeedResult:
    """Outcome of seeding one context (``folder`` is empty for a global skip)."""

    folder: str
    status: str
    message: str = ""
