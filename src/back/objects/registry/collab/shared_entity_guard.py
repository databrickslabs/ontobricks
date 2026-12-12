"""Guardrail preventing Back to Draft when a context shares virtual entities."""

from __future__ import annotations

from typing import Any, Dict, List

from back.core.errors import ConflictError
from back.core.logging import get_logger

logger = get_logger(__name__)


def find_virtual_entity_consumers(
    svc: Any, folder: str, version: str = ""
) -> List[Dict[str, Any]]:
    """Return virtual-entity references in other contexts pointing at *(folder, version)*."""
    list_bridges = getattr(svc, "list_all_bridges", None)
    if not callable(list_bridges):
        return []
    try:
        res = list_bridges(published_only=False)
    except Exception:  # noqa: BLE001
        logger.debug("Could not check virtual-entity consumers for %s/%s", folder, version)
        return []
    if not isinstance(res, tuple) or len(res) < 2:
        return []
    ok, domains = res[0], res[1]
    if not ok or not isinstance(domains, list):
        return []

    target_key = (folder or "").strip().lower()
    target_ver = str(version or "").strip()
    consumers: List[Dict[str, Any]] = []
    for dom in domains:
        consumer_name = dom.get("name") or ""
        if not consumer_name or consumer_name.lower() == target_key:
            continue
        for vl in dom.get("virtual_links") or []:
            if (vl.get("source_domain") or "").strip().lower() != target_key:
                continue
            src_ver = str(vl.get("source_version") or "").strip()
            if target_ver and src_ver and src_ver != target_ver:
                continue
            consumers.append(
                {
                    "entity": vl.get("source_class_name") or vl.get("class") or "",
                    "consumer_domain": consumer_name,
                    "consumer_version": str(dom.get("version") or ""),
                    "source_version": src_ver,
                }
            )
    return consumers


def reopen_blocked_reason(consumers: List[Dict[str, Any]]) -> str:
    """Human-readable explanation and remediation when Back to Draft is blocked."""
    if not consumers:
        return ""
    count = len(consumers)
    noun = "entity is" if count == 1 else "entities are"
    return (
        f"Cannot send this version back to Draft because {count} shared "
        f"{noun} used as a virtual entity in another context. "
        "To send this version back to Draft, open each referencing context "
        "in Ontology Studio and unlink the virtual entity (or retarget it "
        "to another version) first."
    )


def assert_reopen_allowed(svc: Any, folder: str, version: str = "") -> None:
    """Raise ``ConflictError`` if *(folder, version)* is referenced as a virtual entity."""
    consumers = find_virtual_entity_consumers(svc, folder, version)
    if consumers:
        raise ConflictError(reopen_blocked_reason(consumers))


def _extract_ontology_classes(data: Any, version: str = "") -> List[Dict[str, Any]]:
    """Extract ontology classes from a version document (top-level or nested)."""
    if not isinstance(data, dict):
        return []
    ont = data.get("ontology")
    classes = ont.get("classes") if isinstance(ont, dict) else None
    if isinstance(classes, list) and classes:
        return classes
    if version:
        versions = data.get("versions")
        vdata = versions.get(version) if isinstance(versions, dict) else None
        vont = vdata.get("ontology") if isinstance(vdata, dict) else None
        vclasses = vont.get("classes") if isinstance(vont, dict) else None
        if isinstance(vclasses, list):
            return vclasses
    return []


def _resolve_external_status(
    svc: Any, source_domain: str, source_version: str
) -> str:
    """Return the uppercase lifecycle status of *(source_domain, source_version)*."""
    if source_version:
        get_status = getattr(svc, "get_version_status", None)
        if callable(get_status):
            try:
                raw = get_status(source_domain, source_version)
                return str(raw).strip().upper() if raw else "NOT FOUND"
            except Exception:  # noqa: BLE001
                logger.debug(
                    "Could not check status for %s/%s", source_domain, source_version
                )
                return "UNKNOWN"
        return "UNKNOWN"

    find_pub = getattr(svc, "find_published_version", None)
    if callable(find_pub):
        try:
            pub_ver = find_pub(source_domain)
            return "PUBLISHED" if pub_ver else "DRAFT"
        except Exception:  # noqa: BLE001
            logger.debug(
                "Could not check published version for %s", source_domain
            )
            return "UNKNOWN"
    return "UNKNOWN"


def find_virtual_entity_dependencies(
    svc: Any, data: Dict[str, Any], version: str = ""
) -> List[Dict[str, Any]]:
    """Return external context versions referenced by virtual entities in *data*.

    Each entry describes one non-excluded reference class and whether its
    referenced external context version is currently ``PUBLISHED``.
    """
    classes = _extract_ontology_classes(data, version)
    status_cache: Dict[tuple, str] = {}
    deps: List[Dict[str, Any]] = []
    for cls in classes:
        if not isinstance(cls, dict) or not cls.get("reference") or cls.get("excluded"):
            continue
        imported = cls.get("importedFrom") or {}
        if not isinstance(imported, dict):
            continue
        source_domain = str(imported.get("domain") or "").strip()
        if not source_domain:
            continue
        source_version = str(imported.get("version") or "").strip()
        cache_key = (source_domain.lower(), source_version)
        if cache_key not in status_cache:
            status_cache[cache_key] = _resolve_external_status(
                svc, source_domain, source_version
            )
        status = status_cache[cache_key]
        deps.append(
            {
                "entity": str(cls.get("name") or ""),
                "source_domain": source_domain,
                "source_version": source_version,
                "status": status,
                "is_published": status == "PUBLISHED",
            }
        )
    return deps


def publish_blocked_virtual_reason(dependencies: List[Dict[str, Any]]) -> str:
    """Human-readable explanation when Publish is blocked by unpublished virtual entities."""
    unpublished = [d for d in dependencies if not d.get("is_published")]
    if not unpublished:
        return ""
    count = len(unpublished)
    noun = "entity belongs" if count == 1 else "entities belong"
    contexts: List[str] = []
    seen = set()
    for d in unpublished:
        dom = d.get("source_domain") or ""
        ver = d.get("source_version") or ""
        st = d.get("status") or "UNPUBLISHED"
        label = f"{dom} v{ver} ({st})" if ver else f"{dom} ({st})"
        if label not in seen:
            seen.add(label)
            contexts.append(label)
    return (
        f"Cannot publish this version because {count} virtual {noun} to "
        f"an unpublished external context version ({', '.join(contexts)}). "
        "Publish the referenced external context version(s) first, or unlink "
        "or retarget the virtual entities in Ontology Studio."
    )


def assert_publish_virtual_entities_allowed(
    svc: Any, data: Dict[str, Any], version: str = ""
) -> None:
    """Raise ``ConflictError`` if any virtual entity references an unpublished context version."""
    deps = find_virtual_entity_dependencies(svc, data, version)
    reason = publish_blocked_virtual_reason(deps)
    if reason:
        raise ConflictError(reason)
