"""Atomic exclusive publish of a version (one PUBLISHED version per context)."""

from __future__ import annotations

from typing import List, Tuple

from back.core.logging import get_logger
from back.objects.registry.registry_cache import invalidate_registry_cache

logger = get_logger(__name__)


class VersionPublish:
    """Mixin of :class:`LakebaseRegistryStore`: transactional ``publish_exclusive``."""

    def publish_exclusive(
        self, folder: str, version: str
    ) -> Tuple[bool, str, List[str]]:
        """Atomically make *version* the only PUBLISHED version of *folder*.

        One transaction: the context row is locked (concurrent publishes of
        the same context queue up), every other PUBLISHED version goes back
        to DRAFT, then *version* is published. Readers never see zero or two
        PUBLISHED versions. Returns ``(ok, message, demoted_versions)``.
        """
        sch = self._q(self._schema)
        set_status = (
            "SET status = %s, "
            "info = jsonb_set(v.info, '{status}', to_jsonb(%s::text)), "
            "updated_at = now()"
        )
        try:
            self._ensure_domain_versions_status_column()
            with (
                self._connect() as conn,
                conn.transaction(),
                conn.cursor() as cur,
            ):
                cur.execute(
                    f"SELECT id FROM {sch}.domains "
                    "WHERE registry_id = %s AND folder = %s FOR UPDATE",
                    (self._registry(), folder),
                )
                row = cur.fetchone()
                if not row:
                    return False, f"Context '{folder}' not found", []
                domain_id = row[0]
                cur.execute(
                    f"UPDATE {sch}.domain_versions v {set_status} "
                    "WHERE v.domain_id = %s AND v.status = 'PUBLISHED' "
                    "AND v.version <> %s RETURNING v.version",
                    ("DRAFT", "DRAFT", domain_id, version),
                )
                demoted = [r[0] for r in cur.fetchall()]
                cur.execute(
                    f"UPDATE {sch}.domain_versions v {set_status} "
                    "WHERE v.domain_id = %s AND v.version = %s",
                    ("PUBLISHED", "PUBLISHED", domain_id, version),
                )
                if cur.rowcount == 0:
                    # Rolls the demotions back: nothing was published.
                    raise LookupError(
                        f"Version {version} not found for domain {folder}"
                    )
            invalidate_registry_cache(self.cache_key)
            return True, "", demoted
        except LookupError as exc:
            return False, str(exc), []
        except Exception as exc:  # noqa: BLE001
            logger.exception("publish_exclusive failed for %s/%s", folder, version)
            return False, str(exc), []
