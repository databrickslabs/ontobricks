"""Default (sequential) exclusive publish of every registry store."""

from __future__ import annotations

from typing import List, Tuple


class VersionPublishing:
    """Mixed into :class:`RegistryStore`; the Lakebase store overrides it atomically."""

    def publish_exclusive(
        self, folder: str, version: str
    ) -> Tuple[bool, str, List[str]]:
        """Make *version* the **only** PUBLISHED version of *folder*.

        Every other PUBLISHED version is switched to DRAFT. Returns
        ``(ok, message, demoted_versions)``. This default is sequential
        (demote, then publish); stores able to do it in one transaction
        should override it.
        """
        ok, versions, msg = self.list_versions(folder)
        if not ok:
            return False, msg, []
        demoted: List[str] = []
        for other in versions:
            if other == version or self.get_version_status(folder, other) != "PUBLISHED":
                continue
            ok, msg = self.update_version_status(folder, other, "DRAFT")
            if not ok:
                return False, msg, demoted
            demoted.append(other)
        ok, msg = self.update_version_status(folder, version, "PUBLISHED")
        return ok, msg, demoted if ok else []
