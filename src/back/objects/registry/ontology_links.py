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
