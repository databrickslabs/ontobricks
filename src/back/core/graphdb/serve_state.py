"""Operational serving state of a domain version.

Independent of the governance lifecycle (``DRAFT`` / ``IN-REVIEW`` /
``PUBLISHED``, see :mod:`version_lifecycle`): a PUBLISHED version is *served*
from exactly one backend and that serving can be ``serving`` (pipeline
running), ``online``, or ``failed`` without the governance status changing.

The four values live in dedicated ``domain_versions`` columns and are only
written by targeted updates from the Serve pipeline, never through the
``info`` blob.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping

SERVE_NOT_SERVED = "not_served"
SERVE_SERVING = "serving"
SERVE_ONLINE = "online"
SERVE_FAILED = "failed"

SERVE_STATUSES = (SERVE_NOT_SERVED, SERVE_SERVING, SERVE_ONLINE, SERVE_FAILED)

# ``info`` keys backed by registry columns (never persisted in the blob).
SERVE_STATE_KEYS = ("serve_backend", "serve_status", "last_served", "serve_error")

_STATUS_PUBLISHED = "PUBLISHED"


def serve_state_from_row(row: Mapping[str, Any], status: str) -> Dict[str, str]:
    """Build the ``info`` serve-state keys from a ``domain_versions`` row.

    Rows predating Publish & Serve are ``not_served`` by default; a version
    that is already PUBLISHED was, by definition, being read in place, so it
    is reported ``online`` (no migration of existing data needed).
    """
    serve_status = str(row.get("serve_status") or SERVE_NOT_SERVED)
    if serve_status not in SERVE_STATUSES:
        serve_status = SERVE_NOT_SERVED
    if status == _STATUS_PUBLISHED and serve_status == SERVE_NOT_SERVED:
        serve_status = SERVE_ONLINE
    return {
        "serve_backend": str(row.get("serve_backend") or ""),
        "serve_status": serve_status,
        "last_served": str(row.get("last_served") or ""),
        "serve_error": str(row.get("serve_error") or ""),
    }
