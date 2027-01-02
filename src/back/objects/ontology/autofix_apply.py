"""Validate and apply Auto-fix operations against a domain session."""

from __future__ import annotations

import copy
from typing import Any, Callable, Dict, List, Optional

from back.core.logging import get_logger
from back.core.w3c.PropertyUsages import USAGES_KEY, PropertyUsages
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.Editor import Editor
from back.objects.ontology.autofix_ops import ALLOWED_OPS

logger = get_logger(__name__)


def apply_operations(
    domain, operations: List[Dict[str, Any]], *, allowed=ALLOWED_OPS
) -> Dict[str, Any]:
    """Apply confirmed Auto-fix ops atomically to ``domain``.

    Works on deep copies; commits only when every op succeeds. Rename/merge
    triggers URI rewrite and mapping remap. *allowed* restricts the op
    vocabulary (Sanity Checks uses ``ALLOWED_OPS``, Evolve ``EVOLVE_OPS``);
    see ``_apply_all`` for the order ops run in.
    """
    if not operations:
        return {"success": False, "error": "No operations to apply.", "applied": 0}

    for op in operations:
        if op.get("op") not in allowed:
            return {
                "success": False,
                "error": f"Unknown operation: {op.get('op')}",
                "applied": 0,
            }

    old_classes = copy.deepcopy(domain.get_classes())
    old_properties = copy.deepcopy(domain.get_properties())
    old_groups = copy.deepcopy(list(domain.groups or []))
    snapshot = _capture_undo_snapshot(
        domain, old_classes, old_properties, old_groups, operations
    )

    classes = copy.deepcopy(old_classes)
    properties = copy.deepcopy(old_properties)
    groups = copy.deepcopy(old_groups)

    try:
        relationships = _apply_all(domain, operations, classes, properties, groups)
    except _ApplyError as exc:
        return {"success": False, "error": str(exc), "applied": 0}

    class_renames, property_renames = ClassModel.rewrite_renamed_uris(
        old_classes,
        classes,
        old_properties,
        properties,
        (domain._data.get("ontology") or {}).get("base_uri") or "",
    )

    domain._data["autofix_undo_snapshot"] = snapshot
    ont = domain._data.setdefault("ontology", {})
    ont["classes"] = classes
    ont["properties"] = properties
    ont["groups"] = groups
    if relationships is not None:
        domain._data.setdefault("assignment", {})["relationships"] = relationships

    editor = Editor(domain)
    editor.remap_mapping_uris(class_renames, property_renames)

    class_uris = {c.get("uri") for c in classes if c.get("uri")}
    property_uris = {p.get("uri") for p in properties if p.get("uri")}
    editor.prune_mappings_to_ontology_uris(class_uris, property_uris)

    _record_autofix_audit(
        domain, snapshot["rule"], operations, class_renames, property_renames
    )
    if hasattr(domain, "save"):
        domain.save()

    config = {
        "classes": classes,
        "properties": properties,
        "groups": groups,
        "base_uri": ont.get("base_uri", ""),
        "name": ont.get("name", ""),
        "description": ont.get("description", ""),
    }
    logger.info("Applied %d Auto-fix operation(s)", len(operations))
    return {
        "success": True,
        "applied": len(operations),
        "can_undo": True,
        "uri_renames": {"classes": class_renames, "properties": property_renames},
        "attribute_uris": ClassModel.attribute_uris(config),
        "findings_remaining_hint": True,
    }


def _capture_undo_snapshot(
    domain,
    old_classes: List[Dict[str, Any]],
    old_properties: List[Dict[str, Any]],
    old_groups: List[Dict[str, Any]],
    operations: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Build a pre-apply snapshot of ontology and mappings for single-step undo."""
    old_entities = (
        copy.deepcopy(list(domain.get_entity_mappings() or []))
        if hasattr(domain, "get_entity_mappings")
        else []
    )
    old_relationships = (
        copy.deepcopy(list(domain.get_relationship_mappings() or []))
        if hasattr(domain, "get_relationship_mappings")
        else []
    )
    return {
        "classes": old_classes,
        "properties": old_properties,
        "groups": old_groups,
        "entities": old_entities,
        "relationships": old_relationships,
        "rule": _extract_rule(operations),
        "applied": len(operations),
    }


def _record_autofix_audit(
    domain,
    rule: str,
    operations: List[Dict[str, Any]],
    class_renames: Dict[str, str],
    property_renames: Dict[str, str],
) -> None:
    """Buffer an audit trail entry for a successful Auto-fix batch."""
    if not hasattr(domain, "record_change"):
        return
    audit_source = (
        "agent" if any(op.get("source") == "ai" for op in operations) else "user"
    )
    summary = (
        f"Auto-fix ({rule}): applied {len(operations)} operation(s)"
        if rule
        else f"Auto-fix: applied {len(operations)} operation(s)"
    )
    domain.record_change(
        "autofix_apply",
        entity_type="ontology",
        entity_ref=rule,
        summary=summary,
        source=audit_source,
        meta={
            "rule": rule,
            "applied": len(operations),
            "operations": [
                {
                    "op": op.get("op"),
                    "target": op.get("target") or {},
                    "params": op.get("params") or {},
                    "source": op.get("source") or "",
                    "finding_id": op.get("finding_id") or "",
                }
                for op in operations
            ],
            "uri_renames": {
                "classes": class_renames,
                "properties": property_renames,
            },
        },
    )


def _extract_rule(operations: List[Dict[str, Any]]) -> str:
    """Derive the Sanity Checks rule ID from the first operation's finding_id."""
    for op in operations:
        fid = str(op.get("finding_id") or "")
        if ":" in fid:
            return fid.split(":", 1)[0]
    return ""


def undo_last_autofix(domain) -> Dict[str, Any]:
    """Restore the pre-apply snapshot captured by the last ``apply_operations``."""
    snapshot = domain._data.pop("autofix_undo_snapshot", None)
    if not snapshot:
        return {"success": False, "error": "No Auto-fix to undo."}

    ont = domain._data.setdefault("ontology", {})
    ont["classes"] = copy.deepcopy(snapshot.get("classes") or [])
    ont["properties"] = copy.deepcopy(snapshot.get("properties") or [])
    ont["groups"] = copy.deepcopy(snapshot.get("groups") or [])

    asgn = domain._data.setdefault("assignment", {})
    asgn["entities"] = copy.deepcopy(snapshot.get("entities") or [])
    asgn["relationships"] = copy.deepcopy(snapshot.get("relationships") or [])

    rule = str(snapshot.get("rule") or "")
    undone = int(snapshot.get("applied") or 0)
    if hasattr(domain, "record_change"):
        summary = (
            f"Undid Auto-fix ({rule}): restored {undone} operation(s)"
            if rule
            else f"Undid Auto-fix: restored {undone} operation(s)"
        )
        domain.record_change(
            "autofix_undo",
            entity_type="ontology",
            entity_ref=rule,
            summary=summary,
            source="user",
            meta={"rule": rule, "undone": undone},
        )

    if hasattr(domain, "save"):
        domain.save()

    config = {
        "classes": ont["classes"],
        "properties": ont["properties"],
        "groups": ont["groups"],
        "base_uri": ont.get("base_uri", ""),
        "name": ont.get("name", ""),
        "description": ont.get("description", ""),
    }
    logger.info("Undid last Auto-fix (%d operation(s))", undone)
    return {
        "success": True,
        "undone": undone,
        "rule": rule,
        "can_undo": False,
        "attribute_uris": ClassModel.attribute_uris(config),
    }


def _apply_all(domain, operations, classes, properties, groups):
    """Run the ontology ops in order, then any relationship-mapping ops.

    Mapping ops go last so a mapping may target a relationship added in the
    same batch. Returns the new relationship mappings, or None when the
    batch has no mapping op and the assignment must be left alone.

    Sanity Checks never produces ``add_relationship`` or
    ``set_relationship_mapping``: both are outside ``ALLOWED_OPS`` (and
    ``make_operation`` refuses them), so its ops still run once each, in
    the order given, and the relationship mappings change only through
    the URI remap.
    """
    for op in operations:
        if op.get("op") != "set_relationship_mapping":
            _apply_one(op, classes, properties, groups)
    mapping_ops = [o for o in operations if o.get("op") == "set_relationship_mapping"]
    if not mapping_ops:
        return None
    relationships = copy.deepcopy(list(domain.get_relationship_mappings() or []))
    for op in mapping_ops:
        _set_relationship_mapping(op, classes, properties, relationships)
    return relationships


class _ApplyError(Exception):
    """Raised when a single op cannot be applied; triggers atomic abort."""


def _find_by_name(items: List[Dict[str, Any]], name: str) -> Optional[Dict[str, Any]]:
    for item in items:
        if item.get("name") == name:
            return item
    return None


def _existing_names(
    classes: List[Dict[str, Any]], properties: List[Dict[str, Any]]
) -> set[str]:
    names = {str(c.get("name") or "") for c in classes}
    names.update(str(p.get("name") or "") for p in properties)
    names.discard("")
    return names


def _target_name(op: Dict[str, Any]) -> str:
    return str((op.get("target") or {}).get("name") or "")


def _prop_noun(op: Dict[str, Any]) -> str:
    kind = (op.get("target") or {}).get("kind") or ""
    if kind == "attribute":
        return "Attribute"
    if kind == "property":
        return "Relationship"
    return "Attribute or relationship"


def _resolve_item(
    kind: str,
    name: str,
    classes: List[Dict[str, Any]],
    properties: List[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    if kind == "class":
        return _find_by_name(classes, name)
    if kind in ("property", "attribute"):
        return _find_by_name(properties, name)
    return _find_by_name(classes, name) or _find_by_name(properties, name)


def _rewrite_name_refs(
    old: str,
    new: str,
    classes: List[Dict[str, Any]],
    properties: List[Dict[str, Any]],
    groups: List[Dict[str, Any]],
) -> None:
    for cls in classes:
        if cls.get("parent") == old:
            cls["parent"] = new
        for attr in cls.get("dataProperties") or []:
            if attr.get("name") == old:
                attr["name"] = new
                if "localName" in attr:
                    attr["localName"] = new
    for prop in properties:
        PropertyUsages.rename_class(prop, old, new)
    for group in groups:
        members = group.get("members") or []
        group["members"] = [new if m == old else m for m in members]


def _op_clear_parent(op, classes, properties, groups) -> None:
    name = _target_name(op)
    cls = _find_by_name(classes, name)
    if not cls:
        raise _ApplyError(f"Entity '{name}' not found.")
    cls["parent"] = ""
    cls.pop("parent_uri", None)


def _op_set_parent(op, classes, properties, groups) -> None:
    name = _target_name(op)
    parent = str((op.get("params") or {}).get("parent") or "")
    cls = _find_by_name(classes, name)
    if not cls:
        raise _ApplyError(f"Entity '{name}' not found.")
    if parent and not _find_by_name(classes, parent):
        raise _ApplyError(f"Parent entity '{parent}' not found.")
    cls["parent"] = parent


def _set_endpoint(
    prop: Dict[str, Any], side: str, value: str, classes: List[Dict[str, Any]]
) -> None:
    """Set or clear one end of a relationship.

    When it links several pairs, the edit targets the first pair whose end is
    missing or unknown; clearing that end drops the pair and keeps the others.
    """
    pairs = prop.get(USAGES_KEY)
    if not pairs:
        prop[side] = value
        return
    broken = next((p for p in pairs if not _find_by_name(classes, p[side])), pairs[0])
    kept = [p for p in pairs if value or p is not broken]
    if value:
        broken[side] = value
    prop.update(kept[0])
    prop[USAGES_KEY] = kept
    PropertyUsages.normalize(prop)


def _op_clear_domain(op, classes, properties, groups) -> None:
    name = _target_name(op)
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    _set_endpoint(prop, "domain", "", classes)


def _is_attribute(prop: Dict[str, Any]) -> bool:
    return str(prop.get("type") or "").replace("owl:", "") == "DatatypeProperty"


def _sync_attribute_owner(
    prop: Dict[str, Any], owner: str, classes: List[Dict[str, Any]]
) -> None:
    """Keep ``dataProperties`` in step with an attribute's owning entity.

    Drops the attribute from every entity that lists it, then adds it to
    ``owner`` when one is given. Idempotent, so re-applying is safe.
    """
    name = prop.get("name") or ""
    for cls in classes:
        attrs = cls.get("dataProperties") or []
        cls["dataProperties"] = [a for a in attrs if a.get("name") != name]
    if not owner:
        return
    cls = _find_by_name(classes, owner)
    attrs = list(cls.get("dataProperties") or [])
    attrs.append(
        {
            "name": name,
            "localName": name,
            "label": prop.get("label") or name,
            "uri": prop.get("uri") or "",
            **ClassModel.enum_fields(prop),
        }
    )
    cls["dataProperties"] = attrs


def _op_set_domain(op, classes, properties, groups) -> None:
    name = _target_name(op)
    domain_name = str((op.get("params") or {}).get("domain") or "")
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    if domain_name and not _find_by_name(classes, domain_name):
        raise _ApplyError(f"Entity '{domain_name}' not found.")
    _set_endpoint(prop, "domain", domain_name, classes)
    if _is_attribute(prop):
        _sync_attribute_owner(prop, domain_name, classes)


def _op_clear_range(op, classes, properties, groups) -> None:
    name = _target_name(op)
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    _set_endpoint(prop, "range", "", classes)


def _op_set_range(op, classes, properties, groups) -> None:
    name = _target_name(op)
    range_name = str((op.get("params") or {}).get("range") or "")
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    _set_endpoint(prop, "range", range_name, classes)


def _op_remove_group_member(op, classes, properties, groups) -> None:
    params = op.get("params") or {}
    group_name = str(params.get("group") or _target_name(op))
    member = str(params.get("member") or "")
    group = _find_by_name(groups, group_name)
    if not group:
        raise _ApplyError(f"Group '{group_name}' not found.")
    if not member:
        raise _ApplyError("remove_group_member requires params.member.")
    members = list(group.get("members") or [])
    if member not in members:
        raise _ApplyError(f"Member '{member}' not in group '{group_name}'.")
    group["members"] = [m for m in members if m != member]


def _op_attach_attribute(op, classes, properties, groups) -> None:
    name = _target_name(op)
    entity = str((op.get("params") or {}).get("entity") or "")
    prop = _find_by_name(properties, name)
    cls = _find_by_name(classes, entity)
    if not prop:
        raise _ApplyError(f"Attribute '{name}' not found.")
    if not cls:
        raise _ApplyError(f"Entity '{entity}' not found.")
    attrs = list(cls.get("dataProperties") or [])
    if any(a.get("name") == name for a in attrs):
        raise _ApplyError(f"Entity '{entity}' already has attribute '{name}'.")
    prop["domain"] = entity
    attrs.append(
        {
            "name": name,
            "localName": name,
            "label": prop.get("label") or name,
            "uri": prop.get("uri") or "",
            **ClassModel.enum_fields(prop),
        }
    )
    cls["dataProperties"] = attrs


def _op_remove_property(op, classes, properties, groups) -> None:
    name = _target_name(op)
    idx = next((i for i, p in enumerate(properties) if p.get("name") == name), -1)
    if idx < 0:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    properties.pop(idx)
    for cls in classes:
        attrs = cls.get("dataProperties") or []
        cls["dataProperties"] = [a for a in attrs if a.get("name") != name]


def _op_set_label(op, classes, properties, groups) -> None:
    kind = (op.get("target") or {}).get("kind") or ""
    name = _target_name(op)
    item = _resolve_item(kind, name, classes, properties)
    if not item:
        raise _ApplyError(f"Target '{name}' not found.")
    item["label"] = str((op.get("params") or {}).get("label") or "")


def _op_set_description(op, classes, properties, groups) -> None:
    kind = (op.get("target") or {}).get("kind") or ""
    name = _target_name(op)
    item = _resolve_item(kind, name, classes, properties)
    if not item:
        raise _ApplyError(f"Target '{name}' not found.")
    item["description"] = str((op.get("params") or {}).get("description") or "")


def _op_rename(op, classes, properties, groups) -> None:
    kind = (op.get("target") or {}).get("kind") or ""
    name = _target_name(op)
    new_name = str((op.get("params") or {}).get("new_name") or "")
    if not new_name:
        raise _ApplyError("rename requires params.new_name.")
    if new_name in _existing_names(classes, properties):
        raise _ApplyError(f"Rename collision: '{new_name}' already exists.")
    item = _resolve_item(kind, name, classes, properties)
    if not item:
        raise _ApplyError(f"Target '{name}' not found.")
    item["name"] = new_name
    if "localName" in item:
        item["localName"] = new_name
    _rewrite_name_refs(name, new_name, classes, properties, groups)


def _op_merge_into(op, classes, properties, groups) -> None:
    kind = (op.get("target") or {}).get("kind") or ""
    name = _target_name(op)
    survivor = str((op.get("params") or {}).get("survivor") or "")
    if not survivor:
        raise _ApplyError("merge_into requires params.survivor.")
    if survivor == name:
        raise _ApplyError("Cannot merge an item into itself.")
    if not _resolve_item(kind, name, classes, properties):
        raise _ApplyError(f"Merge source '{name}' not found.")
    if not _resolve_item(kind, survivor, classes, properties):
        raise _ApplyError(f"Merge survivor '{survivor}' not found.")
    _rewrite_name_refs(name, survivor, classes, properties, groups)
    if kind == "class":
        classes[:] = [c for c in classes if c.get("name") != name]
        return
    properties[:] = [p for p in properties if p.get("name") != name]
    for cls in classes:
        attrs = cls.get("dataProperties") or []
        cls["dataProperties"] = [a for a in attrs if a.get("name") != name]


def _op_add_relationship(op, classes, properties, groups) -> None:
    """Add an object property between two existing classes."""
    name = _target_name(op)
    params = op.get("params") or {}
    uri = str(params.get("uri") or "")
    source, target = str(params.get("domain") or ""), str(params.get("range") or "")
    if not name or not uri:
        raise _ApplyError("A new relationship needs a name and a URI.")
    if name in _existing_names(classes, properties):
        raise _ApplyError(f"The name '{name}' is already used.")
    if any(p.get("uri") == uri for p in properties) or any(
        c.get("uri") == uri for c in classes
    ):
        raise _ApplyError(f"The URI '{uri}' is already used.")
    for cls_name in (source, target):
        if not _find_by_name(classes, cls_name):
            raise _ApplyError(f"Entity '{cls_name}' not found.")
    properties.append(
        {
            "uri": uri,
            "name": name,
            "label": str(params.get("label") or name),
            "description": str(params.get("description") or ""),
            "type": "ObjectProperty",
            "domain": source,
            "range": target,
            "direction": "forward",
            "properties": [],
        }
    )


_MAPPING_PARAMS = ("sql_query", "source_id_column", "target_id_column")


def _set_relationship_mapping(op, classes, properties, relationships) -> None:
    """Create or replace the mapping of one relationship, keyed by its URI."""
    name = _target_name(op)
    params = op.get("params") or {}
    prop = _find_by_name(properties, name)
    if not prop or prop.get("type") != "ObjectProperty":
        raise _ApplyError(f"Relationship '{name}' not found.")
    missing = [k for k in _MAPPING_PARAMS if not str(params.get(k) or "").strip()]
    if missing:
        raise _ApplyError(f"Mapping for '{name}' is missing {', '.join(missing)}.")
    source = _find_by_name(classes, str(prop.get("domain") or ""))
    target = _find_by_name(classes, str(prop.get("range") or ""))
    if not source or not target:
        raise _ApplyError(f"Relationship '{name}' needs an existing domain and range.")
    mapping = {
        "property": prop.get("uri", ""),
        "property_label": prop.get("label") or name,
        "sql_query": str(params["sql_query"]),
        "source_class": source.get("uri", ""),
        "source_class_label": source.get("label") or source.get("name", ""),
        "target_class": target.get("uri", ""),
        "target_class_label": target.get("label") or target.get("name", ""),
        "source_table": str(params.get("source_table") or ""),
        "target_table": str(params.get("target_table") or ""),
        "source_id_column": str(params["source_id_column"]),
        "target_id_column": str(params["target_id_column"]),
        "direction": "forward",
    }
    reused = PropertyUsages.reused_uris(properties)
    relationships[:] = [
        r for r in relationships if not PropertyUsages.same_mapping(r, mapping, reused)
    ]
    relationships.append(mapping)


_HANDLERS: Dict[str, Callable] = {
    "clear_parent": _op_clear_parent,
    "set_parent": _op_set_parent,
    "clear_domain": _op_clear_domain,
    "set_domain": _op_set_domain,
    "clear_range": _op_clear_range,
    "set_range": _op_set_range,
    "remove_group_member": _op_remove_group_member,
    "attach_attribute": _op_attach_attribute,
    "remove_property": _op_remove_property,
    "set_label": _op_set_label,
    "set_description": _op_set_description,
    "rename": _op_rename,
    "merge_into": _op_merge_into,
    "add_relationship": _op_add_relationship,
}


def _apply_one(
    op: Dict[str, Any],
    classes: List[Dict[str, Any]],
    properties: List[Dict[str, Any]],
    groups: List[Dict[str, Any]],
) -> None:
    handler = _HANDLERS.get(op.get("op") or "")
    if not handler:
        raise _ApplyError(f"Unhandled operation: {op.get('op')}")
    handler(op, classes, properties, groups)
