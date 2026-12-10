"""Which version a cross-context read serves.

Kept outside :class:`RegistryService` (already at its size budget): it only
uses the service's public version methods.
"""

from __future__ import annotations

from typing import Any, Dict, Tuple

from back.objects.registry.version_lifecycle import STATUS_PUBLISHED


def load_pinned_ontology(svc, folder: str, version: str) -> Tuple[bool, Dict[str, Any], str]:
    """Ontology of exactly *folder* at *version*, never the latest.

    Used by every read of a virtual entity's source context: the version a
    reference was imported from is the one that is always served. A missing
    version is an error, not a fallback to another version.

    Returns ``(ok, ontology_dict, error_msg)``.
    """
    if not version:
        return False, {}, f'No version pinned for context "{folder}"'
    ok, data, msg = svc.read_version(folder, version, include_simulations=False)
    if not ok:
        return False, {}, msg
    return True, svc._extract_latest_ontology(data), ""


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
