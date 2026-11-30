"""Which version a cross-context read serves.

Kept outside :class:`RegistryService` (already at its size budget): it only
uses the service's public version methods.
"""

from __future__ import annotations

from typing import Tuple

from back.objects.registry.version_lifecycle import STATUS_PUBLISHED


def load_read_domain_data(svc, folder: str) -> Tuple[bool, dict, str, str]:
    """Load the version a cross-context read serves.

    The highest-numbered ``PUBLISHED`` version; when none is published, the
    latest draft (the highest-numbered version, whatever its status). Statuses
    come from the cheap per-version lookup, so only the chosen document is read.

    Returns ``(ok, data_dict, version_str, error_msg)``.
    """
    versions = svc.list_versions_sorted(folder)
    if not versions:
        return False, {}, "", f'No versions found for context "{folder}"'
    chosen = next(
        (
            ver
            for ver in versions
            if svc.get_version_status(folder, ver) == STATUS_PUBLISHED
        ),
        versions[0],
    )
    ok, data, msg = svc.read_version(folder, chosen)
    if not ok:
        return False, {}, chosen, msg
    return True, data, chosen, ""
