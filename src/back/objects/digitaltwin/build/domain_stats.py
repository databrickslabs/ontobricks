"""Ontology + mapping statistics recorded with a Lakehouse build run."""

from __future__ import annotations

from typing import Any, Dict, Optional


def collect_domain_stats(
    ontology: Optional[Dict[str, Any]],
    assignment: Optional[Dict[str, Any]],
    *,
    constraints=None,
    if_then_rules=None,
    axioms=None,
    shacl_shapes=None,
) -> Dict[str, Any]:
    """Ontology + mapping statistics recorded with a build run.

    Mirrors the counts shown in the domain Cockpit so the build trace
    carries the same ontology/mapping picture that was live at build
    time. Pure and defensive: never raises; missing data yields zeros.
    """
    try:
        ont = ontology or {}
        classes = ont.get("classes", []) or []
        properties = ont.get("properties", []) or []
        obj_props = [p for p in properties if p.get("type") == "ObjectProperty"]
        attr_props = [p for p in properties if p.get("type") != "ObjectProperty"]

        asg = assignment or {}
        entities = asg.get("entities", asg.get("data_source_mappings", [])) or []
        relationships = (
            asg.get("relationships", asg.get("relationship_mappings", [])) or []
        )
        excluded_ent = [m for m in entities if m.get("excluded")]
        excluded_rel = [m for m in relationships if m.get("excluded")]

        # Default constraints to the ontology-embedded list when not passed.
        cons = constraints if constraints is not None else ont.get("constraints", [])

        return {
            "ontology": {
                "classes": len(classes),
                "properties": len(properties),
                "object_properties": len(obj_props),
                "attributes": len(attr_props),
                "constraints": len(cons or []),
                "if_then_rules": len(if_then_rules or []),
                "axioms": len(axioms or []),
                "shacl_shapes": len(shacl_shapes or []),
            },
            "mapping": {
                "entity_mappings": len(entities),
                "relationship_mappings": len(relationships),
                "excluded_entities": len(excluded_ent),
                "excluded_relationships": len(excluded_rel),
                "active_entity_mappings": len(entities) - len(excluded_ent),
                "active_relationship_mappings": (
                    len(relationships) - len(excluded_rel)
                ),
            },
        }
    except Exception:  # noqa: BLE001
        return {}
