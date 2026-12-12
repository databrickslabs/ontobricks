"""Cross-context links declared in a domain ontology.

Pure helper behind :meth:`RegistryService.list_all_bridges` (Home "Context
ecosystem" canvas): no I/O, so it is trivial to test.
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple


def extract_domain_links(
    ontology: Dict[str, Any],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Return ``(bridges, virtual_links)`` for one ontology.

    * ``bridges`` come from ``classes[].bridges`` (a class declares a counterpart
      entity in another context).
    * ``virtual_links`` come from reference classes (``reference`` +
      ``importedFrom.domain``): the entity lives in the owning context.
    """
    bridges: List[Dict[str, Any]] = []
    virtual_links: List[Dict[str, Any]] = []
    for cls in ontology.get("classes", []):
        imported = cls.get("importedFrom") or {}
        if cls.get("reference") and imported.get("domain"):
            virtual_links.append(
                {
                    "class": cls.get("name", ""),
                    "class_uri": cls.get("uri", ""),
                    "emoji": cls.get("emoji", "📦"),
                    "source_domain": imported["domain"],
                    "source_version": imported.get("version", ""),
                    # A linked class keeps the name of its source entity.
                    "source_class_name": cls.get("name", ""),
                    "source_class_uri": imported.get("uri", ""),
                }
            )
        for b in cls.get("bridges") or []:
            bridges.append(
                {
                    "source_class": cls.get("name", ""),
                    "source_class_uri": cls.get("uri", ""),
                    "source_emoji": cls.get("emoji", "📦"),
                    "target_domain": b.get("target_domain")
                    or b.get("target_project", ""),
                    "target_class_name": b.get("target_class_name", ""),
                    "target_class_uri": b.get("target_class_uri", ""),
                    "label": b.get("label", ""),
                }
            )
    return bridges, virtual_links


def restrict_to_published(entries: List[Dict[str, Any]]) -> None:
    """Keep only the links between PUBLISHED contexts, in place.

    *entries* are the per-domain dicts built by ``RegistryService`` (``name``,
    ``status``, ``bridges``, ``virtual_links``). Unpublished contexts keep their
    entry but lose every link; a link to an unpublished target/source is dropped.
    """
    published = {e["name"] for e in entries if e.get("status") == "PUBLISHED"}
    for e in entries:
        if e["name"] not in published:
            e["bridges"] = []
            e["virtual_links"] = []
            continue
        e["bridges"] = [b for b in e["bridges"] if b.get("target_domain") in published]
        e["virtual_links"] = [
            v for v in e["virtual_links"] if v.get("source_domain") in published
        ]
