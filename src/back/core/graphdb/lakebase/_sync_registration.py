"""Replacing an outdated or broken Lakeflow synced-table registration.

Kept apart from :class:`SyncedTableManager` (a frozen oversized class).
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Optional

from back.core.logging import get_logger

logger = get_logger(__name__)


def _norm_name(name: Any) -> str:
    return str(name or "").replace("`", "").strip().lower()


_FIELDS = ("source_table_full_name", "primary_key_columns")


def _spec_fields(synced: Any) -> Dict[str, Any]:
    """``source_table_full_name`` / ``primary_key_columns`` of a synced table.

    Accepts what the manager can hold: an SDK dataclass (``spec``), or the REST
    response as a dict / attribute wrapper, which reports them flat under
    ``status`` rather than under ``spec``.
    """
    out: Dict[str, Any] = {}
    for section in ("spec", "status", "data_synchronization_status"):
        part = (
            synced.get(section)
            if isinstance(synced, dict)
            else getattr(synced, section, None)
        )
        if part is None:
            continue
        for key in _FIELDS:
            value = part.get(key) if isinstance(part, dict) else getattr(part, key, None)
            if value and key not in out:
                out[key] = value
    return out


def registration_is_stale(
    synced: Any,
    source_table_full_name: str,
    primary_key_columns: Optional[Iterable[str]],
) -> bool:
    """True when *synced* is registered against another source or primary key.

    A synced table is bound to its source at creation; reusing one that points
    at an older relation (e.g. a build view from before the ``…_served`` pivot)
    makes every sync fail. Unknown values (a spec the API did not return) are
    never reported as stale.
    """
    spec = _spec_fields(synced)
    source = spec.get("source_table_full_name")
    if source and _norm_name(source) != _norm_name(source_table_full_name):
        return True
    existing_pk = spec.get("primary_key_columns")
    if existing_pk and primary_key_columns:
        return {_norm_name(c) for c in existing_pk} != {
            _norm_name(c) for c in primary_key_columns
        }
    return False


def drop_registration(manager: Any, name: str) -> bool:
    """Delete synced table *name* (and its data); True once it is really gone.

    False means the caller must register under a fallback name instead (the
    DELETE failed, or the control plane still lists the table).
    """
    try:
        manager._w().database.delete_synced_database_table(name=name, purge_data=True)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Could not delete synced table %s (%s) — trying a fallback "
            "registration name",
            name,
            exc,
        )
        return False
    if manager.get(name) is None:
        logger.info("Deleted synced table %s", name)
        return True
    logger.warning(
        "Synced table %s is still visible after DELETE — trying a fallback "
        "registration name",
        name,
    )
    return False
