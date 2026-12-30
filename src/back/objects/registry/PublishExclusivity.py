"""One PUBLISHED version per context.

Publishing a version sends the context's previously PUBLISHED version back to
DRAFT. The status flip itself is the store's atomic ``publish_exclusive``;
this class adds what the registry must do for each replaced version: reset
its serve state and write an audit event.
"""

from __future__ import annotations

from typing import Any, List, Tuple

from back.core.logging import get_logger

logger = get_logger(__name__)

_PUBLISHED = "PUBLISHED"
_DRAFT = "DRAFT"


class PublishExclusivity:
    """Stateless helpers working on a :class:`RegistryService`."""

    @staticmethod
    def set_status(svc: Any, folder: str, version: str, status: str) -> Tuple[bool, str]:
        """Persist a lifecycle status; PUBLISHED is exclusive within the context."""
        if (status or "").upper() != _PUBLISHED:
            return svc.store.update_version_status(folder, version, status)
        ok, msg, demoted = svc.store.publish_exclusive(folder, version)
        if ok:
            PublishExclusivity._record_superseded(svc, folder, version, demoted)
        return ok, msg

    @staticmethod
    def others(svc: Any, folder: str, version: str) -> List[str]:
        """PUBLISHED versions of *folder* other than *version* (normally 0 or 1)."""
        return [
            other
            for other in svc.list_versions_sorted(folder)
            if other != version
            and (svc.get_version_status(folder, other) or "").upper() == _PUBLISHED
        ]

    @staticmethod
    def _record_superseded(
        svc: Any, folder: str, version: str, demoted: List[str]
    ) -> None:
        """Reset the serve state and audit each version replaced by *version*.

        Best-effort: the status flip is already committed, so a failed stamp
        or audit write must not fail the publish. The served graph itself is
        left in place (a later re-publish overwrites it).
        """
        for old in demoted:
            try:
                svc.store.stamp_serve_state(
                    folder, old, serve_status="not_served", serve_error=""
                )
                svc.record_review_event(
                    folder,
                    old,
                    "system",
                    "reopened",
                    from_status=_PUBLISHED,
                    to_status=_DRAFT,
                    comment=f"Superseded by version {version}",
                    meta={"source": "superseded", "superseded_by": version},
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Could not record that %s/%s was superseded by %s: %s",
                    folder,
                    old,
                    version,
                    exc,
                )
