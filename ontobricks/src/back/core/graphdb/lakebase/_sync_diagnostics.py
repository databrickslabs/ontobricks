"""Diagnostics for Lakeflow synced tables.

Kept apart from :class:`SyncedTableManager` (a frozen oversized class):
:func:`pipeline_failure_reason` turns an opaque "update ended with FAILED"
into the ERROR events of the Lakeflow pipeline behind it.
"""

from __future__ import annotations

from typing import Any, List

from back.core.logging import get_logger

logger = get_logger(__name__)

_MAX_EVENTS = 20
_MAX_REASON_LEN = 600


def _event_messages(event: Any) -> List[str]:
    """The human-readable messages of one pipeline event (error first)."""
    error = getattr(event, "error", None)
    messages = [
        getattr(exc, "message", None) for exc in (getattr(error, "exceptions", None) or [])
    ]
    messages.append(getattr(event, "message", None))
    return [str(m).strip() for m in messages if m]


def pipeline_failure_reason(
    workspace: Any, pipeline_id: str, update_id: str = ""
) -> str:
    """``": <reason>"`` from the pipeline's ERROR events, or ``""`` when unknown.

    Best effort: reading events must never mask the failure being reported.
    """
    try:
        events = workspace.pipelines.list_pipeline_events(
            pipeline_id=pipeline_id,
            filter="level='ERROR'",
            max_results=_MAX_EVENTS,
            order_by=["timestamp desc"],
        )
        reasons: List[str] = []
        for event in events:
            origin = getattr(event, "origin", None)
            event_update = getattr(origin, "update_id", None) if origin else None
            if update_id and event_update and event_update != update_id:
                continue
            for msg in _event_messages(event):
                first_line = msg.splitlines()[0]
                if first_line not in reasons:
                    reasons.append(first_line)
            if reasons:
                break
    except Exception as exc:  # noqa: BLE001
        logger.debug("Could not read events of pipeline %s: %s", pipeline_id, exc)
        return ""
    return f": {'; '.join(reasons)[:_MAX_REASON_LEN]}" if reasons else ""
