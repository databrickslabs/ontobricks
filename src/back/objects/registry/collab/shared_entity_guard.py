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
