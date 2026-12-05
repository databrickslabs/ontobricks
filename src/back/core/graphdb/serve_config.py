"""Build-mode / serve-config model for the *Lakehouse build + Serve* design.

Two orthogonal per-domain settings replace the legacy ``graph_backend``:

* ``info.build_mode`` — how the Lakehouse (Unity Catalog) graph is built:
  ``table`` (materialized), ``view`` (virtual) or ``none`` (ontology-only).
* ``info.serve_config`` — where PUBLISHED reads are served from:
  ``{"backend": lakehouse|lakebase|neo4j|none, "overrides": {...}}``.

``overrides`` only ever holds **non-secret** keys from a strict per-backend
allowlist; empty values inherit the global ``Settings → Back end`` config.

:func:`normalize_domain_backend_info` is the read-time bridge from the legacy
keys (``graph_backend`` / ``lakehouse_materialization`` / ``neo4j_connection``);
it is pure and never mutates its input.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Tuple

from back.core.errors import ValidationError

BUILD_MODES: Tuple[str, ...] = ("table", "view", "none")
DEFAULT_BUILD_MODE = "table"

SERVE_BACKENDS: Tuple[str, ...] = ("lakehouse", "lakebase", "neo4j", "none")
DEFAULT_SERVE_BACKEND = "lakehouse"

# Strict allowlist of non-secret override keys per serving backend.
SERVE_OVERRIDE_KEYS: Dict[str, Tuple[str, ...]] = {
    "lakehouse": ("warehouse_id", "use_sea", "search_cache"),
    "lakebase": (
        "lakebase_branch",
        "database",
        "schema",
        "sync_mode",
        "sync_table_mode",
        "search_cache",
    ),
    "neo4j": ("connection", "database"),
    "none": (),
}

# Keys that must never be accepted as overrides (credentials / endpoints).
_SECRET_KEY_MARKERS: Tuple[str, ...] = ("password", "token", "secret", "uri")

# Legacy ``graph_backend`` -> serving backend.
_LEGACY_BACKEND_MAP = {
    "databricks": "lakehouse",
    "lakebase": "lakebase",
    "neo4j": "neo4j",
    "none": "none",
}
_LEGACY_DEFAULT_BACKEND = "lakebase"


def _is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _is_secret_key(key: str) -> bool:
    k = key.lower()
    return any(marker in k for marker in _SECRET_KEY_MARKERS)


def validate_serve_config(serve_config: Mapping[str, Any]) -> Dict[str, Any]:
    """Validate and clean a ``serve_config``; return a normalized copy.

    Raises:
        ValidationError: unknown backend, secret / unknown / foreign override
            key, overrides on the ``none`` backend, or a Neo4j config without
            a ``connection``.
    """
    backend = str((serve_config or {}).get("backend") or "").strip().lower()
    if backend not in SERVE_BACKENDS:
        raise ValidationError(
            f"Unknown serve backend {backend!r}; expected one of {SERVE_BACKENDS}"
        )

    raw = (serve_config or {}).get("overrides") or {}
    allowed = SERVE_OVERRIDE_KEYS[backend]
    overrides: Dict[str, Any] = {}
    for key, value in raw.items():
        if _is_secret_key(str(key)):
            raise ValidationError(
                f"Serve override {key!r} is secret-bearing and not allowed; "
                "configure it in Settings."
            )
        if _is_empty(value):
            continue
        if key not in allowed:
            raise ValidationError(
                f"Serve override {key!r} is not allowed for backend {backend!r}"
            )
        overrides[key] = value

    if backend == "neo4j" and "connection" not in overrides:
        raise ValidationError("Neo4j serving requires a named 'connection' override")

    return {"backend": backend, "overrides": overrides}


def _legacy_backend_info(info: Mapping[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """``(build_mode, serve_config)`` derived from the legacy keys only."""
    legacy = str(info.get("graph_backend") or "").strip().lower()
    legacy = legacy if legacy in _LEGACY_BACKEND_MAP else _LEGACY_DEFAULT_BACKEND
    backend = _LEGACY_BACKEND_MAP[legacy]

    if legacy == "none":
        build_mode = "none"
    elif legacy == "databricks":
        mat = str(info.get("lakehouse_materialization") or "").strip().lower()
        build_mode = mat if mat in ("table", "view") else DEFAULT_BUILD_MODE
    else:
        build_mode = DEFAULT_BUILD_MODE

    overrides: Dict[str, Any] = {}
    if legacy == "neo4j" and not _is_empty(info.get("neo4j_connection")):
        overrides["connection"] = info["neo4j_connection"]
    return build_mode, {"backend": backend, "overrides": overrides}


def normalize_domain_backend_info(info: Mapping[str, Any]) -> Dict[str, Any]:
    """Return *info* as a copy carrying ``build_mode`` and ``serve_config``.

    Each new-shape key wins independently when present (an invalid value falls
    back to the default); a missing one is derived from the legacy keys.
    Unrelated keys are preserved.
    """
    out: Dict[str, Any] = dict(info or {})
    build_mode, serve_cfg = _legacy_backend_info(out)

    if out.get("build_mode") is not None:
        mode = str(out["build_mode"] or "").strip().lower()
        build_mode = mode if mode in BUILD_MODES else DEFAULT_BUILD_MODE

    if out.get("serve_config") is not None:
        cfg = out["serve_config"] or {}
        backend = str(cfg.get("backend") or "").strip().lower()
        if backend not in SERVE_BACKENDS:
            backend = DEFAULT_SERVE_BACKEND
        serve_cfg = {
            "backend": backend,
            "overrides": dict(cfg.get("overrides") or {}),
        }

    out["build_mode"] = build_mode
    out["serve_config"] = serve_cfg
    return out


def legacy_keys_for(build_mode: str, serve_config: Mapping[str, Any]) -> Dict[str, str]:
    """Legacy ``graph_backend`` / ``lakehouse_materialization`` / ``neo4j_connection``.

    Kept in sync with the new shape so registry listings and older consumers
    keep working. ``none`` means *ontology-only* (no graph at all).
    """
    backend = str((serve_config or {}).get("backend") or DEFAULT_SERVE_BACKEND)
    if build_mode == "none":
        graph_backend = "none"
    elif backend in ("lakebase", "neo4j"):
        graph_backend = backend
    else:
        graph_backend = "databricks"
    overrides = (serve_config or {}).get("overrides") or {}
    return {
        "graph_backend": graph_backend,
        "lakehouse_materialization": "view" if build_mode == "view" else "table",
        "neo4j_connection": (
            str(overrides.get("connection") or "") if graph_backend == "neo4j" else ""
        ),
    }


_LEGACY_KEYS = ("graph_backend", "lakehouse_materialization", "neo4j_connection")


def apply_backend_update(info: Dict[str, Any], data: Mapping[str, Any]) -> None:
    """Apply an update payload's backend settings onto ``info`` in place.

    New-shape keys (``build_mode`` / ``serve_config``) are validated and win;
    a payload that only carries legacy keys is re-derived so a stale explicit
    pair never masks it. Either way ``info`` ends up with both shapes in sync.

    Raises:
        ValidationError: invalid ``build_mode`` or ``serve_config``.
    """
    current = normalize_domain_backend_info(info)
    mode, cfg = current["build_mode"], current["serve_config"]

    if any(k in data for k in _LEGACY_KEYS):
        merged = {k: info.get(k) for k in _LEGACY_KEYS}
        merged.update({k: data[k] for k in _LEGACY_KEYS if k in data})
        mode, legacy_cfg = _legacy_backend_info(merged)
        if legacy_cfg["backend"] == cfg["backend"]:
            # Same target: keep the overrides chosen at Publish.
            legacy_cfg["overrides"] = {**cfg["overrides"], **legacy_cfg["overrides"]}
        cfg = legacy_cfg

    if data.get("build_mode") is not None:
        raw = str(data["build_mode"]).strip().lower()
        if raw not in BUILD_MODES:
            raise ValidationError(
                f"Unknown build mode {raw!r}; expected one of {BUILD_MODES}"
            )
        mode = raw
    if data.get("serve_config") is not None:
        cfg = validate_serve_config(data["serve_config"])

    info["build_mode"] = mode
    info["serve_config"] = cfg
    info.update(legacy_keys_for(mode, cfg))
