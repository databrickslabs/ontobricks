"""Shared RDF parsing utilities."""

from typing import Any, Dict, Optional

from rdflib import Graph

from back.core.logging import get_logger

logger = get_logger(__name__)

_DEFAULT_FORMATS = ("turtle", "xml", "n3", "nt", "json-ld")

__all__ = [
    "is_reused_iri",
    "parse_rdf_flexible",
    "replace_exact_uris",
    "uri_local_name",
    "uri_namespace",
]


def uri_namespace(uri: str) -> Optional[str]:
    """Return *uri* up to and including its last ``#`` or ``/``."""
    idx = max(uri.rfind("#"), uri.rfind("/"))
    return uri[: idx + 1] if idx >= 0 else None


def is_reused_iri(item: Dict[str, Any], base_uri: str) -> bool:
    """True when *item* carries an IRI this context did not mint (#286).

    Either its provenance (``importedFrom.uri``) holds that very IRI, or its
    namespace is not the context's *base_uri*. Such an IRI identifies a shared
    term: renaming the item here must not change it. Mirrored by
    ``isIriLocked`` in ``ontology-shared-panels.js``.
    """
    uri = str(item.get("uri") or "")
    if not uri:
        return False
    origin = item.get("importedFrom")
    if isinstance(origin, dict) and origin.get("uri") == uri:
        return True
    namespace = uri_namespace(uri)
    if not base_uri or namespace is None:
        return False
    return namespace.rstrip("#/") != base_uri.rstrip("#/")


def uri_local_name(uri: str) -> str:
    """Extract the local name (fragment or last path segment) from a URI."""
    if "#" in uri:
        return uri.rsplit("#", 1)[-1]
    return uri.rsplit("/", 1)[-1]


def replace_exact_uris(node: Any, renames: Dict[str, str]) -> Any:
    """Copy of *node* where every string equal to a key of *renames* is replaced.

    Only whole values match (SQL text and longer strings are left alone), and
    ``importedFrom`` is provenance, so it is never rewritten.
    """
    if isinstance(node, str):
        return renames.get(node, node)
    if isinstance(node, list):
        return [replace_exact_uris(item, renames) for item in node]
    if isinstance(node, dict):
        return {
            key: value if key == "importedFrom" else replace_exact_uris(value, renames)
            for key, value in node.items()
        }
    return node


def parse_rdf_flexible(
    data: str,
    formats: tuple = _DEFAULT_FORMATS,
) -> Graph:
    """Try parsing *data* as RDF in each format until one succeeds.

    Args:
        data: The serialised RDF content.
        formats: Ordered tuple of rdflib format names to try.

    Returns:
        A parsed :class:`rdflib.Graph`.

    Raises:
        ValueError: If none of the formats succeed.
    """
    graph = Graph()
    last_exc = None
    for fmt in formats:
        try:
            graph.parse(data=data, format=fmt)
            return graph
        except Exception as exc:
            logger.debug("RDF parse attempt failed for format %s", fmt, exc_info=True)
            last_exc = exc
            graph = Graph()
    raise ValueError(
        f"Could not parse RDF content (tried {', '.join(formats)})"
    ) from last_exc
