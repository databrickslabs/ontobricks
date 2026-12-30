"""Build-mode / serve-config model for the *Lakehouse prepare + Serve* design.

Two per-domain settings replace the legacy ``graph_backend``:

* ``info.build_mode`` — how the Lakehouse (Unity Catalog) graph is *prepared*:
  always ``view`` (virtual, never materialized) or ``none`` (ontology-only).
  ``none`` is derived from — and kept in sync with — the ``none`` serve backend.
* ``info.serve_config`` — where PUBLISHED reads are served from:
  ``{"backend": lakehouse|lakebase|neo4j|none, "overrides": {...}}``. The
  ``lakehouse`` backend stays virtual unless its ``materialization`` override
  asks for a Delta table.

``overrides`` only ever holds **non-secret** keys from a strict per-backend
allowlist; empty values inherit the global ``Settings → Back end`` config.

:func:`normalize_domain_backend_info` is the read-time bridge from the legacy
keys (``graph_backend`` / ``lakehouse_materialization`` / ``neo4j_connection``);
it is pure and never mutates its input.
"""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Tuple

from back.core.errors import ValidationError

BUILD_MODES: Tuple[str, ...] = ("view", "none")
DEFAULT_BUILD_MODE = "view"
# ``table`` was a build mode before the Lakehouse build became always virtual;
# it is still accepted on input and coerced to ``view``.
_LEGACY_BUILD_MODES: Tuple[str, ...] = ("table", "view", "none")

# Shape of ``…_data`` when the Lakehouse backend serves a PUBLISHED version.
SERVE_MATERIALIZATIONS: Tuple[str, ...] = ("view", "table")
DEFAULT_SERVE_MATERIALIZATION = "view"

SERVE_BACKENDS: Tuple[str, ...] = ("lakehouse", "lakebase", "neo4j", "none")
DEFAULT_SERVE_BACKEND = "lakehouse"

# Rule groups and boolean reasoning phases that can be selected to run on the
# served backend after load.
BUSINESS_RULE_GROUPS: Tuple[str, ...] = ("if_then", "sparql")
BUSINESS_RULE_PHASES: Tuple[str, ...] = ("tbox", "graph")
BUSINESS_RULE_KEYS: Tuple[str, ...] = BUSINESS_RULE_GROUPS + BUSINESS_RULE_PHASES

# Strict allowlist of non-secret override keys per serving backend.
SERVE_OVERRIDE_KEYS: Dict[str, Tuple[str, ...]] = {
    "lakehouse": ("warehouse_id", "use_sea", "search_cache", "materialization"),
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


def _empty_business_rules() -> Dict[str, Any]:
    return {
        **{group: [] for group in BUSINESS_RULE_GROUPS},
        **{phase: False for phase in BUSINESS_RULE_PHASES},
    }


def validate_serve_business_rules(raw: Any) -> Dict[str, Any]:
    """Validate and normalize ``serve_config.business_rules``.

    Returns ``{"if_then": [...], "sparql": [...], "tbox": bool, "graph": bool}``
    with trimmed, deduplicated rule names preserving first-seen order.
    """
    if raw is None:
        return _empty_business_rules()
    if not isinstance(raw, Mapping):
        raise ValidationError(
            "business_rules must be an object with 'if_then'/'sparql' lists "
            "and optional 'tbox'/'graph' booleans"
        )
    unknown = [k for k in raw.keys() if k not in BUSINESS_RULE_KEYS]
    if unknown:
        raise ValidationError(
            f"Unknown business_rules key(s) {unknown!r}; expected {BUSINESS_RULE_KEYS}"
        )
    out: Dict[str, Any] = {}
    for group in BUSINESS_RULE_GROUPS:
        val = raw.get(group)
        if val is None:
            out[group] = []
            continue
        if not isinstance(val, (list, tuple)):
            raise ValidationError(f"business_rules.{group} must be a list of rule names")
        seen: set[str] = set()
        cleaned: List[str] = []
        for item in val:
            if not isinstance(item, str):
                raise ValidationError(f"business_rules.{group} entries must be strings")
            name = item.strip()
            if name and name not in seen:
                seen.add(name)
                cleaned.append(name)
        out[group] = cleaned
    for phase in BUSINESS_RULE_PHASES:
        val = raw.get(phase)
        if val is None:
            out[phase] = False
        elif isinstance(val, bool):
            out[phase] = val
        else:
            raise ValidationError(f"business_rules.{phase} must be a boolean")
    return out


def serve_business_rules(serve_config: Mapping[str, Any]) -> Dict[str, Any]:
    """Safe read-time accessor for ``serve_config.business_rules`` (never raises)."""
    raw = (serve_config or {}).get("business_rules")
    if not isinstance(raw, Mapping):
        return _empty_business_rules()
    out: Dict[str, Any] = {}
    for group in BUSINESS_RULE_GROUPS:
        val = raw.get(group)
        if not isinstance(val, (list, tuple)):
            out[group] = []
            continue
        seen: set[str] = set()
        cleaned: List[str] = []
        for item in val:
            name = str(item or "").strip()
            if name and name not in seen:
                seen.add(name)
                cleaned.append(name)
        out[group] = cleaned
    for phase in BUSINESS_RULE_PHASES:
        out[phase] = bool(raw.get(phase, False))
    return out


def has_serve_business_rules(serve_config: Mapping[str, Any]) -> bool:
    """``True`` when at least one phase or rule is selected for Serve."""
    rules = serve_business_rules(serve_config)
    return bool(
        rules["if_then"] or rules["sparql"] or rules["tbox"] or rules["graph"]
    )


def validate_serve_config(serve_config: Mapping[str, Any]) -> Dict[str, Any]:
    """Validate and clean a ``serve_config``; return a normalized copy.

    Raises:
        ValidationError: unknown backend, secret / unknown / foreign override
            key, overrides on the ``none`` backend, invalid ``business_rules``,
            or a Neo4j config without a ``connection``.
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

    if "materialization" in overrides:
        mat = str(overrides["materialization"]).strip().lower()
        if mat not in SERVE_MATERIALIZATIONS:
            raise ValidationError(
                f"Unknown materialization {mat!r}; expected one of "
                f"{SERVE_MATERIALIZATIONS}"
            )
        overrides["materialization"] = mat

    rules = validate_serve_business_rules((serve_config or {}).get("business_rules"))
    has_rules = has_serve_business_rules({"business_rules": rules})
    if backend == "none" and has_rules:
        raise ValidationError(
            "An ontology-only context cannot run business rules on serve"
        )

    result: Dict[str, Any] = {"backend": backend, "overrides": overrides}
    if has_rules:
        result["business_rules"] = rules
    return result


def serve_materialization(serve_config: Mapping[str, Any]) -> str:
    """``view`` | ``table`` — how the Lakehouse backend shapes ``…_data`` when serving."""
    overrides = (serve_config or {}).get("overrides") or {}
    mat = str(overrides.get("materialization") or "").strip().lower()
    return mat if mat in SERVE_MATERIALIZATIONS else DEFAULT_SERVE_MATERIALIZATION


def _coerce_build_mode(raw: Any) -> str:
    """``view`` | ``none``; the removed ``table`` mode and junk become ``view``."""
    mode = str(raw or "").strip().lower()
    return "none" if mode == "none" else DEFAULT_BUILD_MODE


def _reconcile(mode: str, cfg: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """Keep ``build_mode`` and the serve backend consistent about *ontology-only*."""
    if mode == "none" or cfg.get("backend") == "none":
        return "none", {"backend": "none", "overrides": {}}
    return DEFAULT_BUILD_MODE, cfg


def _legacy_backend_info(info: Mapping[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """``(build_mode, serve_config)`` derived from the legacy keys only."""
    legacy = str(info.get("graph_backend") or "").strip().lower()
    legacy = legacy if legacy in _LEGACY_BACKEND_MAP else _LEGACY_DEFAULT_BACKEND
    backend = _LEGACY_BACKEND_MAP[legacy]

    overrides: Dict[str, Any] = {}
    if legacy == "neo4j" and not _is_empty(info.get("neo4j_connection")):
        overrides["connection"] = info["neo4j_connection"]
    if legacy == "databricks":
        # A Lakehouse domain that opted into a materialized graph keeps it, now
        # as the Serve materialization.
        mat = str(info.get("lakehouse_materialization") or "").strip().lower()
        if mat == "table":
            overrides["materialization"] = "table"

    build_mode = "none" if legacy == "none" else DEFAULT_BUILD_MODE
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
        build_mode = _coerce_build_mode(out["build_mode"])

    if out.get("serve_config") is not None:
        cfg = out["serve_config"] or {}
        backend = str(cfg.get("backend") or "").strip().lower()
        if backend not in SERVE_BACKENDS:
            backend = DEFAULT_SERVE_BACKEND
        serve_cfg = {
            "backend": backend,
            "overrides": dict(cfg.get("overrides") or {}),
        }
        rules = serve_business_rules(cfg)
        if has_serve_business_rules({"business_rules": rules}):
            serve_cfg["business_rules"] = rules

    build_mode, serve_cfg = _reconcile(build_mode, serve_cfg)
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
        "lakehouse_materialization": (
            serve_materialization(serve_config)
            if graph_backend == "databricks"
            else DEFAULT_SERVE_MATERIALIZATION
        ),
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
            # Same target: keep the overrides chosen at Publish — except the
            # Lakehouse materialization, which the legacy key owns (an absent
            # ``table`` means the user went back to the virtual graph).
            kept = {**cfg["overrides"], **legacy_cfg["overrides"]}
            if (
                legacy_cfg["backend"] == "lakehouse"
                and "materialization" not in legacy_cfg["overrides"]
            ):
                kept.pop("materialization", None)
            legacy_cfg["overrides"] = kept
        if cfg.get("business_rules"):
            legacy_cfg["business_rules"] = serve_business_rules(cfg)
        cfg = legacy_cfg

    if data.get("build_mode") is not None:
        raw = str(data["build_mode"]).strip().lower()
        if raw not in _LEGACY_BUILD_MODES:
            raise ValidationError(
                f"Unknown build mode {raw!r}; expected one of {BUILD_MODES}"
            )
        mode = _coerce_build_mode(raw)
    if data.get("serve_config") is not None:
        incoming = dict(data["serve_config"])
        if (
            "business_rules" not in incoming
            and cfg.get("business_rules")
            and str(incoming.get("backend") or "").strip().lower() != "none"
        ):
            incoming["business_rules"] = serve_business_rules(cfg)
        cfg = validate_serve_config(incoming)

    mode, cfg = _reconcile(mode, cfg)
    info["build_mode"] = mode
    info["serve_config"] = cfg
    info.update(legacy_keys_for(mode, cfg))
