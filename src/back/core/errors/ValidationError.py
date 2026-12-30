"""Client-supplied data is invalid (400)."""

from __future__ import annotations

from back.core.errors.OntoBricksError import OntoBricksError


class ValidationError(OntoBricksError):
    """Client-supplied data is invalid (400 by default; 422 when specified)."""

    def __init__(self, message: str = "Validation failed", **kw):
        kw.setdefault("status_code", 400)
        super().__init__(message, **kw)
