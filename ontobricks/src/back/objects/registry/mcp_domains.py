"""The MCP domain listing: each context, with the version the MCP surface serves.

Kept outside :class:`RegistryService` (already at its size budget). It reads
only the cached per-version metadata (``status``, ``last_build``) and the
service's public read methods.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from back.core.logging import get_logger
from back.core.mcp_tools import coerce_mcp_policy
from back.objects.registry.version_lifecycle import STATUS_PUBLISHED

logger = get_logger(__name__)


def published_entry(
    versions: List[Dict[str, Any]], sort_key: Callable[[Any], List[int]]
) -> Optional[Dict[str, Any]]:
    """The highest-numbered PUBLISHED entry of a metadata version list, or None."""
    published = [
        v for v in versions if str(v.get("status") or "").upper() == STATUS_PUBLISHED
    ]
    if not published:
        return None
    return max(published, key=sort_key)


def _ontology_declared(svc, name: str, served: Dict[str, Any]) -> bool:
    """Whether the served version of *name* declares at least one class."""
    try:
        ok, data, _msg = svc.read_version(name, served["version"])
        if not ok:
            return False
        ver_data = data.get("versions", {}).get(served["version"], {})
        ont = ver_data.get("ontology", data.get("ontology", {}))
        return bool(ont.get("classes"))
    except Exception:
        logger.debug("Could not inspect ontology for domain %s", name)
        return False


def list_mcp_domain_entries(
    svc,
    details: List[Dict[str, Any]],
    *,
    published_only: bool = False,
    require_ontology: bool = False,
) -> List[Dict[str, Any]]:
    """The MCP domain records built from the cached registry *details*.

    The graph backend and availability describe the version served: the
    published one when *published_only* is set, else the numeric-latest version
    (any lifecycle status), as the UI GraphQL listing expects. *require_ontology*
    keeps only the contexts whose served version declares a class.
    """
    from back.core.graphdb.GraphDBFactory import normalize_graph_backend

    key = svc._version_sort_key
    result: List[Dict[str, Any]] = []
    for d in details:
        name = d.get("name", "")
        versions = list(d.get("versions") or [])
        if not versions:
            continue
        latest = max(versions, key=key)
        published = published_entry(versions, key)
        if published_only and published is None:
            continue
        served = published if published_only else latest
        if require_ontology and not _ontology_declared(svc, name, served):
            continue
        result.append(
            {
                "name": name,
                "description": d.get("description", ""),
                "mcp_policy": coerce_mcp_policy(d.get("mcp_policy")),
                "graph_backend": normalize_graph_backend(served.get("graph_backend")),
                "has_graph": bool(served.get("last_build")),
                "published_version": published["version"] if published else None,
            }
        )
    return result
