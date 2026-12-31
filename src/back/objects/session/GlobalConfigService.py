"""
Global configuration service for OntoBricks.

Manages instance-level settings (shared across sessions). Persisted via
the active :class:`back.objects.registry.store.RegistryStore`:

- Volume backend → ``.global_config.json`` on the UC Volume.
- Lakebase backend → ``global_config`` row on Postgres.

Includes **graph_engine** / **graph_engine_config** with warehouse_id,
default_base_uri, registry ``backend``, Lakebase ``schema`` name, etc.

In local (non-App) mode the same persistence applies when a registry
exists; env vars and fallbacks cover bootstrap and unconfigured
deployments.
"""

import time
from typing import Any, Dict, Optional, Tuple

from back.core.logging import get_logger
from back.core.helpers import (
    DEFAULT_APP_TITLE,
    DEFAULT_AURORA_COLOR,
    DEFAULT_BUTTON_PRIMARY_COLOR,
    DEFAULT_BUTTON_SECONDARY_COLOR,
    DEFAULT_PRIMARY_COLOR,
    normalize_ui_branding,
)
from back.core.query_limits import (
    clamp_explorer_per_type_cap,
    get_graph_chat_result_cap as _effective_result_cap,
    get_graph_query_timeout_s as _effective_timeout_s,
    set_graph_chat_result_cap_override,
    set_graph_query_timeout_override,
)
from back.objects.registry.registry_cache import set_registry_cache_ttl
from shared.llm_target import normalize_allowed_llm_endpoints

logger = get_logger(__name__)

_CACHE_TTL = 300  # seconds — admin-only settings rarely change

# When a backend fetch fails but we still hold a previous (non-empty)
# cache, keep serving it for up to this many seconds before giving up.
# This stops a single Lakebase outage from cascading into multi-second
# request hangs across every endpoint that resolves the graph engine.
_STALE_CACHE_TTL = 30 * 60  # 30 minutes

# After a failed read, non-forced loads serve the fallback (the last successful
# read, else the empty template) for this long before hitting the store again,
# so a Lakebase cold start neither hammers the store nor pins the empty template
# for ``_CACHE_TTL``: an empty ``graph_engine_config`` makes every consumer
# resolve the wrong Lakebase graph schema.
_EMPTY_RETRY_S = 15

# The first failed read of a process that has never read the store (fresh
# start, Lakebase compute waking from scale-to-zero) is retried after these
# pauses before falling back, so its first requests get the stored config
# rather than the empty template. Later failures fail fast (the
# ``_EMPTY_RETRY_S`` fallback paces them) until a read succeeds, so a store
# that stays down does not block every request; a warm process serves its
# last good read instead.
_COLD_START_RETRY_DELAYS_S = (1.0, 2.0)

_UNREADABLE_MSG = "Could not read the current global config — not saved, retry shortly"


def _parse_bool(raw: Any) -> Optional[bool]:
    """Parse a stored toggle: ``None`` when absent or not recognisable.

    JSON can round-trip through a text column in some backends, so ``"false"``
    must not read back as truthy the way a bare ``bool(raw)`` would have it.
    """
    if raw is None or raw == "":
        return None
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    if isinstance(raw, str):
        token = raw.strip().lower()
        if token in {"1", "true", "yes", "on"}:
            return True
        if token in {"0", "false", "no", "off"}:
            return False
    return None


class GlobalConfigService:
    """Read/write instance-wide configuration via the active store."""

    def __init__(self):
        self._cache: Optional[Dict[str, Any]] = None
        self._cache_ts: float = 0.0
        self._retry_after: float = 0.0

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _store_for(host: str, token: str, registry_cfg: Dict[str, str]):
        """Build the Lakebase :class:`RegistryStore` for *registry_cfg*.

        ``host``/``token`` are kept on the signature for backwards
        compatibility with the many call sites that thread them through;
        the Lakebase store sources its credentials from the
        ``PG*`` env vars + Lakebase JWT, so they are ignored here.
        """
        from back.objects.registry import RegistryCfg
        from back.objects.registry.store import RegistryFactory

        del host, token
        cfg = RegistryCfg.from_dict(registry_cfg)
        return RegistryFactory.from_cfg(cfg)

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    def load(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Load and cache the global config from the active store."""
        now = time.time()
        if (
            not force
            and self._cache is not None
            and (now - self._cache_ts) < _CACHE_TTL
        ):
            return self._cache
        if not force and now < self._retry_after:
            return self._fallback(now)

        if not registry_cfg.get("catalog") or not registry_cfg.get("schema"):
            return self._empty()

        data, read_ok = self._read_store(host, token, registry_cfg)
        if read_ok:
            return data
        return self._fallback(now)

    def _read_store(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Tuple[Dict[str, Any], bool]:
        """Read the store once; return ``(data, read_ok)`` for this call only.

        ``read_ok`` is ``True`` only when this call read the store; ``data`` is
        then the stored config (the empty template when none is saved) and
        becomes the cache. On a read error the cache is left untouched and
        ``({}, False)`` is returned, so writers decide from this result rather
        than from shared instance state another request could change.

        Only the first failure of a process that has never read the store
        waits: it is retried after ``_COLD_START_RETRY_DELAYS_S``. Once that
        episode is exhausted, reads fail fast until one succeeds.
        """
        cold = self._cache is None and self._retry_after == 0.0
        retry_delays = list(_COLD_START_RETRY_DELAYS_S) if cold else []
        while True:
            try:
                store = self._store_for(host, token, registry_cfg)
                data = store.load_global_config()
                break
            except Exception as e:
                if not retry_delays:
                    logger.warning("Error loading global config: %s", e)
                    self._retry_after = time.time() + _EMPTY_RETRY_S
                    logger.warning(
                        "Global config unavailable, retrying in %ss", _EMPTY_RETRY_S
                    )
                    return {}, False
                delay = retry_delays.pop(0)
                logger.info(
                    "Global config read failed before any successful read (%s); "
                    "retrying in %.1fs",
                    e,
                    delay,
                )
                time.sleep(delay)

        if data:
            # Apply the persisted process-wide settings so admin overrides
            # survive a cold restart (0 / unset clears the override, so the env
            # var / built-in default applies).
            if "registry_cache_ttl" in data:
                set_registry_cache_ttl(int(data["registry_cache_ttl"]))
            if "graph_query_timeout_s" in data:
                set_graph_query_timeout_override(
                    int(data["graph_query_timeout_s"] or 0) or None
                )
            if "graph_chat_result_cap" in data:
                set_graph_chat_result_cap_override(
                    int(data["graph_chat_result_cap"] or 0) or None
                )
            logger.info("Loaded global config (backend=%s)", store.backend)
        else:
            data = self._empty()
        self._cache = data
        self._cache_ts = time.time()
        self._retry_after = 0.0
        return data, True

    def _fallback(self, now: float) -> Dict[str, Any]:
        """Last successful read while fresh enough (stale-while-revalidate), else defaults."""
        if self._cache and (now - self._cache_ts) < _STALE_CACHE_TTL:
            return self._cache
        return self._empty()

    def get(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        key: str,
        default: str = "",
    ) -> str:
        """Return a single value from the global config."""
        data = self.load(host, token, registry_cfg)
        return data.get(key, default)

    def get_warehouse_id(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> str:
        """Return the globally configured build SQL Warehouse ID."""
        return self.get(host, token, registry_cfg, "warehouse_id")

    def get_build_warehouse_use_sea(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return False because build SQL always uses the Thrift transport."""
        return False

    def get_delta_warehouse_id(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> str:
        """Return the Lakehouse SQL warehouse id from ``graph_engine_config.lakehouse``."""
        from back.core.graphdb.engine_config import resolve_lakehouse_warehouse_id

        return resolve_lakehouse_warehouse_id(
            self.get_graph_engine_config(host, token, registry_cfg)
        )

    def get_delta_warehouse_use_sea(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return ``graph_engine_config.lakehouse.use_sea`` (default ``False``).

        The key name is retained for compatibility. ``True`` means the SQL
        client uses the native Kernel backend required by Lakehouse/RT.
        """
        from back.core.graphdb.engine_config import resolve_lakehouse_use_sea

        return resolve_lakehouse_use_sea(
            self.get_graph_engine_config(host, token, registry_cfg)
        )

    def get_default_base_uri(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> str:
        """Return the globally configured default base URI domain."""
        return self.get(host, token, registry_cfg, "default_base_uri")

    def get_default_emoji(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> str:
        """Return the globally configured default class icon."""
        return self.get(host, token, registry_cfg, "default_emoji")

    def get_ui_branding(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Dict[str, Any]:
        """Return normalized UI branding with legacy ``navbar_logo`` fallback."""
        data = self.load(host, token, registry_cfg)
        raw = data.get("ui_branding")
        candidate = dict(raw) if isinstance(raw, dict) else {}

        normalized = normalize_ui_branding(candidate)
        if not normalized.logo_data_url:
            legacy = str(data.get("navbar_logo", "") or "").strip()
            if legacy:
                candidate["logo_data_url"] = legacy
                normalized = normalize_ui_branding(candidate)

        return normalized.to_dict()

    def get_use_cloud_fetch(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return whether CloudFetch is globally enabled.

        Defaults to ``True`` when the key is absent so existing deployments
        keep CloudFetch enabled unless an admin explicitly disables it.
        """
        raw = self.load(host, token, registry_cfg).get("use_cloud_fetch", True)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, (int, float)):
            return bool(raw)
        if isinstance(raw, str):
            return raw.strip().lower() in {"1", "true", "yes", "on"}
        return True

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    def _save(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        updates: Dict[str, Any],
    ) -> Tuple[bool, str]:
        """Merge *updates* into the stored global config and persist it.

        Refuses to write unless this call read the store: the updates are never
        merged into the cache (possibly stale) or the empty template from a
        failed read, which would overwrite the stored config.
        """
        if not registry_cfg.get("catalog") or not registry_cfg.get("schema"):
            return (
                False,
                "Registry not configured — set catalog and schema in Settings first",
            )

        current, read_ok = self._read_store(host, token, registry_cfg)
        if not read_ok:
            return False, _UNREADABLE_MSG
        data = dict(current)
        data["version"] = data.get("version", 1)
        data.update(updates)

        try:
            store = self._store_for(host, token, registry_cfg)
            ok, msg = store.save_global_config(data)
            if not ok:
                logger.error("Failed to write global config: %s", msg)
                return False, f"Failed to save global config: {msg}"
            self._cache = data
            self._cache_ts = time.time()
            logger.info(
                "Saved global config updates %s (backend=%s)",
                list(updates.keys()),
                store.backend,
            )
            return True, "Global configuration saved"
        except Exception as e:
            logger.exception("Error saving global config: %s", e)
            return False, str(e)

    def set_warehouse_id(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        warehouse_id: str,
    ) -> Tuple[bool, str]:
        """Persist a new build SQL Warehouse ID in the global config file."""
        return self._save(host, token, registry_cfg, {"warehouse_id": warehouse_id})

    def set_build_warehouse(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        warehouse_id: str,
        *,
        use_sea: bool,
    ) -> Tuple[bool, str]:
        """Persist the build warehouse and clear any legacy Kernel transport flag."""
        return self._save(
            host,
            token,
            registry_cfg,
            {
                "warehouse_id": (warehouse_id or "").strip(),
                "warehouse_use_sea": False,
            },
        )

    def set_default_base_uri(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        base_uri: str,
    ) -> Tuple[bool, str]:
        """Persist a new default base URI domain in the global config file."""
        return self._save(host, token, registry_cfg, {"default_base_uri": base_uri})

    def set_default_emoji(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        emoji: str,
    ) -> Tuple[bool, str]:
        """Persist a new default class icon in the global config file."""
        return self._save(host, token, registry_cfg, {"default_emoji": emoji})

    def set_use_cloud_fetch(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        enabled: bool,
    ) -> Tuple[bool, str]:
        """Persist global CloudFetch on/off toggle in the global config file."""
        return self._save(host, token, registry_cfg, {"use_cloud_fetch": bool(enabled)})

    def set_navbar_logo(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        data_url: str,
    ) -> Tuple[bool, str]:
        """Persist the navbar logo as a ``data:`` URL (empty string clears it)."""
        return self.set_ui_branding(
            host,
            token,
            registry_cfg,
            {"logo_data_url": data_url or ""},
        )

    def set_ui_branding(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        branding: Dict[str, Any],
    ) -> Tuple[bool, str]:
        """Persist a normalized UI branding payload under ``ui_branding``."""
        prev_cache = self._cache
        prev_cache_ts = self._cache_ts
        source = (
            self._cache
            if isinstance(self._cache, dict)
            else self.load(host, token, registry_cfg, force=True)
        )
        data = dict(source)
        current = data.get("ui_branding")
        merged = dict(current) if isinstance(current, dict) else {}
        merged.update(dict(branding or {}))

        normalized = normalize_ui_branding(merged)
        merged["version"] = int(merged.get("version") or normalized.version or 1)
        merged["app_title"] = normalized.app_title
        merged["primary_color"] = normalized.primary_color
        merged["aurora_color"] = normalized.aurora_color
        merged["button_primary_color"] = normalized.button_primary_color
        merged["button_secondary_color"] = normalized.button_secondary_color
        merged["logo_data_url"] = normalized.logo_data_url

        updates = {
            "ui_branding": merged,
            # Keep legacy key synchronized to prevent stale resurrection when
            # unified branding is reset to default logo.
            "navbar_logo": merged["logo_data_url"],
        }
        ok, msg = self._save(host, token, registry_cfg, updates)
        if not ok:
            self._cache = prev_cache
            self._cache_ts = prev_cache_ts
        # On success, _save() already refreshed and updated the cache from the
        # force-loaded union. Avoid overwriting it with the pre-save snapshot.
        return ok, msg

    # NOTE: The graph *backend selection* (formerly the global ``graph_engine`` /
    # ``triple_store_backend`` keys) moved to a mandatory per-domain choice —
    # see ``DomainSession.info['graph_backend']`` and ``GraphDBFactory``. Only
    # the engine *connection* config below remains workspace-global.

    def get_graph_engine_config(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Dict[str, Any]:
        """Return per-backend config ``{lakebase, neo4j, lakehouse}``.

        Flat legacy blobs are normalised on read so callers always see the
        nested shape.
        """
        from back.core.graphdb.engine_config import normalize_graph_engine_config

        data = self.load(host, token, registry_cfg)
        cfg = data.get("graph_engine_config")
        return normalize_graph_engine_config(cfg if isinstance(cfg, dict) else {})

    def set_graph_engine_config(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        config: Dict[str, Any],
    ) -> Tuple[bool, str]:
        """Persist per-backend engine config (nested ``lakebase`` / ``neo4j`` / ``lakehouse``).

        Accepts either the nested shape or a legacy flat blob; always stores
        the nested form.
        """
        if not isinstance(config, dict):
            return False, "graph_engine_config must be a JSON object"
        from back.core.graphdb.GraphDBFactory import GraphDBFactory
        from back.core.graphdb.engine_config import normalize_graph_engine_config

        nested = normalize_graph_engine_config(config)
        provisioner = GraphDBFactory.get_provisioner(None, engine="lakebase")
        ok_keys, msg_keys = provisioner.validate_engine_config(
            nested.get("lakebase") or {}
        )
        if not ok_keys:
            return False, msg_keys
        return self._save(host, token, registry_cfg, {"graph_engine_config": nested})

    def set_delta_warehouse_id(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        warehouse_id: str,
        use_sea: Optional[bool] = None,
    ) -> Tuple[bool, str]:
        """Persist the Lakehouse SQL warehouse under ``graph_engine_config.lakehouse``.

        When *use_sea* is provided it is stored alongside ``warehouse_id``;
        when ``None`` any previously saved ``use_sea`` value is preserved.
        """
        from back.core.graphdb.engine_config import normalize_graph_engine_config

        wid = (warehouse_id or "").strip()
        data = self.load(host, token, registry_cfg)
        nested = normalize_graph_engine_config(
            data.get("graph_engine_config")
            if isinstance(data.get("graph_engine_config"), dict)
            else {}
        )
        lh = dict(nested.get("lakehouse") or {})
        lh["warehouse_id"] = wid
        if use_sea is not None:
            lh["use_sea"] = bool(use_sea)
        nested["lakehouse"] = lh
        return self._save(
            host,
            token,
            registry_cfg,
            {"graph_engine_config": nested},
        )

    def get_registry_cache_ttl(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> int:
        """Return the configured registry cache TTL in seconds."""
        val = self.get(host, token, registry_cfg, "registry_cache_ttl", "")
        if val and str(val).isdigit():
            return int(val)
        from back.objects.registry.registry_cache import get_registry_cache_ttl

        return get_registry_cache_ttl()

    def set_registry_cache_ttl(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        ttl: int,
    ) -> Tuple[bool, str]:
        """Persist a new registry cache TTL (seconds) in the global config file."""
        ttl = max(10, int(ttl))
        set_registry_cache_ttl(ttl)
        return self._save(host, token, registry_cfg, {"registry_cache_ttl": ttl})

    def get_graph_query_timeout_s(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> int:
        """Return the effective graph-read statement timeout (seconds).

        The persisted admin value is re-applied through the central clamp in
        :mod:`back.core.query_limits` so the Settings UI shows the same
        (bounded) value the database actually enforces — never a stale
        out-of-range number.
        """
        val = self.get(host, token, registry_cfg, "graph_query_timeout_s", "")
        s = str(val).strip() if val is not None else ""
        if s.isdigit():
            set_graph_query_timeout_override(int(s) or None)
        return _effective_timeout_s()

    def set_graph_query_timeout_s(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        seconds: int,
    ) -> Tuple[bool, str]:
        """Persist and apply the graph-read statement timeout (``0`` = unset)."""
        seconds = max(0, int(seconds))
        set_graph_query_timeout_override(seconds or None)
        # Persist the clamped effective value (not the raw input) so config and
        # the Settings UI can never show a timeout the database won't honour.
        to_save = 0 if seconds <= 0 else _effective_timeout_s()
        return self._save(
            host, token, registry_cfg, {"graph_query_timeout_s": to_save}
        )

    def get_graph_chat_result_cap(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> int:
        """Return the effective Graph Chat triple result cap.

        Re-applies the persisted admin value through the central clamp so the
        Settings UI shows the same bounded cap that is actually enforced.
        """
        val = self.get(host, token, registry_cfg, "graph_chat_result_cap", "")
        s = str(val).strip() if val is not None else ""
        if s.isdigit():
            set_graph_chat_result_cap_override(int(s) or None)
        return _effective_result_cap()

    def set_graph_chat_result_cap(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        count: int,
    ) -> Tuple[bool, str]:
        """Persist and apply the Graph Chat triple result cap (``0`` = unset)."""
        count = max(0, int(count))
        set_graph_chat_result_cap_override(count or None)
        # Persist the clamped effective value so config/UI stay consistent with
        # the enforced cap.
        to_save = 0 if count <= 0 else _effective_result_cap()
        return self._save(
            host, token, registry_cfg, {"graph_chat_result_cap": to_save}
        )

    def get_data_assets_import_limit(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> int:
        """Return the max number of data assets a domain may import (default 40)."""
        from back.core.databricks.uc.MetadataService import MetadataService

        val = self.get(host, token, registry_cfg, "data_assets_import_limit", "")
        if val is None or str(val).strip() == "":
            return MetadataService.DEFAULT_DATA_ASSETS_IMPORT_LIMIT
        return MetadataService.clamp_import_limit(val)

    def set_data_assets_import_limit(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        limit: int,
    ) -> Tuple[bool, str]:
        """Persist the data-assets import cap (clamped 1–500)."""
        from back.core.databricks.uc.MetadataService import MetadataService

        to_save = MetadataService.clamp_import_limit(limit)
        return self._save(
            host, token, registry_cfg, {"data_assets_import_limit": to_save}
        )

    def get_explorer_per_type_cap(self, host: str, token: str, registry_cfg: Dict[str, str]) -> int:
        """Return the default Explorer per-type cap (0 = no cap)."""
        val = self.get(host, token, registry_cfg, "explorer_per_type_cap", "")
        return clamp_explorer_per_type_cap(val)

    def set_explorer_per_type_cap(
        self, host: str, token: str, registry_cfg: Dict[str, str], cap: int
    ) -> Tuple[bool, str]:
        to_save = clamp_explorer_per_type_cap(cap)
        return self._save(host, token, registry_cfg, {"explorer_per_type_cap": to_save})

    def get_edit_lock_ttl_s(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Optional[int]:
        """Return the admin-set edit-lock lease TTL (seconds), or ``None``.

        ``None`` means "not set in the global config" — the caller
        (:meth:`EditLockService._ttl_seconds`) then falls back to the
        ``ONTOBRICKS_EDIT_LOCK_TTL_S`` env var / built-in default. Deliberately
        absent from :meth:`_empty` so an unconfigured / failed load yields the
        empty sentinel rather than masking the env fallback. ``0`` is a valid
        stored value (disables the lease).
        """
        val = self.get(host, token, registry_cfg, "edit_lock_ttl_s", "")
        s = str(val).strip()
        if s.lstrip("-").isdigit():
            return max(0, int(s))
        return None

    def set_edit_lock_ttl_s(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        ttl_s: int,
    ) -> Tuple[bool, str]:
        """Persist the edit-lock lease TTL (seconds; ``0`` disables the lease)."""
        return self._save(
            host, token, registry_cfg, {"edit_lock_ttl_s": max(0, int(ttl_s))}
        )

    def get_analytics_job_enabled(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Optional[bool]:
        """Return the admin's graph-analytics job setting, or ``None`` if unset.

        Three-state on purpose, following :meth:`get_edit_lock_ttl_s`: ``None``
        means "no admin has expressed an opinion", so the caller falls back to
        the ``ONTOBRICKS_ANALYTICS_JOB_ENABLED`` deployment default. A plain
        ``bool`` return would make "admin turned it off" indistinguishable from
        "never configured", and the off case has to be able to override an env
        var that enables it. Deliberately absent from :meth:`_empty` so a failed
        or unconfigured load yields ``None`` rather than masking that fallback.
        """
        return _parse_bool(
            self.load(host, token, registry_cfg).get("analytics_job_enabled", None)
        )

    def set_analytics_job_enabled(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        enabled: bool,
    ) -> Tuple[bool, str]:
        """Persist the admin's graph-analytics job on/off toggle."""
        return self._save(
            host, token, registry_cfg, {"analytics_job_enabled": bool(enabled)}
        )

    def get_evolution_enabled(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return whether an admin turned Ontology → Evolve on (default ``False``).

        Two-state, unlike :meth:`get_analytics_job_enabled`: the feature is
        opt-in and has no deployment default to fall back to, so an unset,
        unreadable or unparseable value all mean "off".
        """
        return bool(
            _parse_bool(self.load(host, token, registry_cfg).get("evolution_enabled"))
        )

    def set_evolution_enabled(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        enabled: bool,
    ) -> Tuple[bool, str]:
        """Persist the admin's Ontology → Evolve on/off toggle."""
        return self._save(
            host, token, registry_cfg, {"evolution_enabled": bool(enabled)}
        )

    def get_communities_enabled(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return whether Intelligence → Communities is on (default ``True``).

        The mirror image of :meth:`get_evolution_enabled`: an experimental
        feature that ships **on**, so only an explicit admin "off" hides it.
        Unset and unparseable values mean "on".
        """
        parsed = _parse_bool(
            self.load(host, token, registry_cfg).get("communities_enabled")
        )
        return True if parsed is None else parsed

    def set_communities_enabled(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        enabled: bool,
    ) -> Tuple[bool, str]:
        """Persist the admin's Intelligence → Communities on/off toggle."""
        return self._save(
            host, token, registry_cfg, {"communities_enabled": bool(enabled)}
        )

    def get_patterns_enabled(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> bool:
        """Return whether Intelligence → Patterns is on (default ``True``).

        Same contract as :meth:`get_communities_enabled`: an experimental
        feature that ships **on**, so only an explicit admin "off" hides it.
        Unset and unparseable values mean "on".
        """
        parsed = _parse_bool(
            self.load(host, token, registry_cfg).get("patterns_enabled")
        )
        return True if parsed is None else parsed

    def set_patterns_enabled(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        enabled: bool,
    ) -> Tuple[bool, str]:
        """Persist the admin's Intelligence → Patterns on/off toggle."""
        return self._save(
            host, token, registry_cfg, {"patterns_enabled": bool(enabled)}
        )

    def get_allowed_llm_endpoints(self, host: str, token: str, registry_cfg: Dict[str, str]) -> list:
        """Return the admin allowlist of ``{name, kind}`` LLMs (empty = allow all)."""
        data = self.load(host, token, registry_cfg)
        return normalize_allowed_llm_endpoints(data.get("allowed_llm_endpoints"))

    def set_allowed_llm_endpoints(
        self, host: str, token: str, registry_cfg: Dict[str, str], endpoints: Any
    ) -> Tuple[bool, str]:
        """Persist the admin allowlist of ``{name, kind}`` LLMs."""
        to_save = normalize_allowed_llm_endpoints(endpoints)
        return self._save(host, token, registry_cfg, {"allowed_llm_endpoints": to_save})

    def get_github_config(
        self, host: str, token: str, registry_cfg: Dict[str, str]
    ) -> Dict[str, Any]:
        """Return the instance GitHub mirror settings (normalised)."""
        from back.objects.registry.gitsync import GitHubConfig

        raw = self.load(host, token, registry_cfg).get("github_config")
        return GitHubConfig.from_dict(raw).to_dict()

    def set_github_config(
        self,
        host: str,
        token: str,
        registry_cfg: Dict[str, str],
        config: Dict[str, Any],
    ) -> Tuple[bool, str]:
        """Persist the instance GitHub mirror settings (one repository per instance)."""
        from back.objects.registry.gitsync import GitHubConfig, github_mirror

        normalized = GitHubConfig.from_dict(config).to_dict()
        ok, msg = self._save(host, token, registry_cfg, {"github_config": normalized})
        if ok:
            github_mirror.invalidate_config()
        return ok, msg

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _empty() -> Dict[str, Any]:
        return {
            "version": 1,
            "warehouse_id": "",
            "warehouse_use_sea": False,
            "default_base_uri": "",
            "default_emoji": "",
            "navbar_logo": "",
            "ui_branding": {
                "version": 1,
                "app_title": DEFAULT_APP_TITLE,
                "primary_color": DEFAULT_PRIMARY_COLOR,
                "aurora_color": DEFAULT_AURORA_COLOR,
                "button_primary_color": DEFAULT_BUTTON_PRIMARY_COLOR,
                "button_secondary_color": DEFAULT_BUTTON_SECONDARY_COLOR,
                "logo_data_url": "",
            },
            "use_cloud_fetch": True,
            "registry_cache_ttl": 300,
            # 0 = unset → env var / built-in default from back.core.query_limits.
            "graph_query_timeout_s": 0,
            "graph_chat_result_cap": 0,
            "data_assets_import_limit": 40,
            "allowed_llm_endpoints": [],
            "graph_engine_config": {},
            "github_config": {},
        }


global_config_service = GlobalConfigService()
