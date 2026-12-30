"""Reference classes: entities linked from another context (see ``EntityImport``).

A reference class is mapped in its source context, so this context must not
hold an entity mapping for it. Relationships may still point at it: their
mapping is made here, the entity is not. The checks live here, not in ``Mapping``.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Optional

from back.core.errors import ValidationError


class ReferenceClass:
    """Guards for reference classes: no entity mapping, no edit."""

    @staticmethod
    def refuse_entity_mapping(classes: Iterable[Dict[str, Any]], ontology_class: str) -> None:
        """Raise ``ValidationError`` when *ontology_class* is a reference class."""
        if not ontology_class:
            return
        for cls in classes:
            if ontology_class in (cls.get("uri"), cls.get("name")) and cls.get("reference"):
                source = (cls.get("importedFrom") or {}).get("domain") or "another context"
                raise ValidationError(
                    f'"{cls.get("name")}" is mapped in {source}; '
                    "unlink it to map it in this context"
                )

    @staticmethod
    def refuse_edit(cls: Dict[str, Any]) -> None:
        """Raise ``ValidationError`` when *cls* is a reference class (read-only here)."""
        if cls.get("reference"):
            source = (cls.get("importedFrom") or {}).get("domain") or "another context"
            raise ValidationError(
                f'"{cls.get("name")}" belongs to {source} and cannot be edited here; '
                "unlink it to edit it in this context"
            )

    @staticmethod
    def for_instance_iri(
        classes: Iterable[Dict[str, Any]], instance_iri: str
    ) -> Optional[Dict[str, Any]]:
        """The non-excluded reference class that mints *instance_iri*, if any.

        A virtual entity's IRI lives in its source context's namespace:
        ``{instance_base}{segment}/{id}`` (see ``reference_bridge``). Classes
        without a source context or an incomplete snapshot never match.
        """
        for cls in classes:
            if not cls.get("reference") or cls.get("excluded"):
                continue
            origin = cls.get("importedFrom") or {}
            base, segment = origin.get("instance_base"), origin.get("segment")
            if origin.get("domain") and base and segment and instance_iri.startswith(
                f"{base}{segment}/"
            ):
                return cls
        return None

    @staticmethod
    def virtual_entities(classes: Iterable[Dict[str, Any]]) -> list:
        """Auto-Map hint: the non-excluded reference classes, with their source context.

        The mapping agent has no table for these entities; it needs to know which
        relationship endpoints are virtual (see ``agents.agent_auto_assignment``).
        """
        return [
            {
                "uri": cls.get("uri", ""),
                "name": cls.get("name", ""),
                "label": cls.get("label") or cls.get("name", ""),
                "source_context": (cls.get("importedFrom") or {}).get("domain") or "",
            }
            for cls in classes
            if cls.get("reference") and not cls.get("excluded")
        ]

    @staticmethod
    def agent_ontology(
        classes: Iterable[Dict[str, Any]],
        entities: list,
        relationships: list,
    ) -> Dict[str, Any]:
        """Ontology payload for the mapping agent, flagging virtual endpoints.

        Relationships to a reference class are mapped here without an entity
        mapping for that end, so the agent must be told which classes are virtual.
        """
        payload: Dict[str, Any] = {"entities": entities, "relationships": relationships}
        virtual = ReferenceClass.virtual_entities(classes)
        if virtual:
            payload["virtual_entities"] = virtual
        return payload

    @staticmethod
    def virtual_endpoint(
        ont_index: Dict[str, Any], class_ref: str, label_ref: str
    ) -> Optional[Dict[str, Any]]:
        """The reference class *class_ref* (URI) or *label_ref* (name) points at, if any."""
        for key in (class_ref, label_ref):
            if not key:
                continue
            cls = ont_index["classes"].get(key) or ont_index["class_names"].get(key)
            if cls and cls.get("reference"):
                return cls
        return None

    @staticmethod
    def endpoint_check(
        role: str,
        resolved: Optional[Dict[str, Any]],
        ont_index: Dict[str, Any],
        class_ref: str,
        label_ref: str,
    ) -> Dict[str, str]:
        """Diagnostic for one relationship endpoint: mapped here, virtual, or missing."""
        check = f"{role}_entity"
        if resolved:
            name = resolved.get("ontology_class_label") or resolved.get("ontology_class", "?")
            return {"check": check, "status": "ok", "detail": f"Resolves to entity '{name}'"}
        virtual = ReferenceClass.virtual_endpoint(ont_index, class_ref, label_ref)
        if virtual:
            origin = (virtual.get("importedFrom") or {}).get("domain") or "another context"
            return {
                "check": check,
                "status": "ok",
                "detail": f"Virtual entity '{virtual.get('name')}' (mapped in {origin})",
            }
        name = label_ref or class_ref or "(empty)"
        return {
            "check": check,
            "status": "error",
            "detail": f"{role.capitalize()} entity '{name}' not found in entity mappings",
        }
