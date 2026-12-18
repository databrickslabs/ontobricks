"""Validate and apply Auto-fix operations against a domain session."""

from __future__ import annotations

import copy
from typing import Any, Callable, Dict, List, Optional

from back.core.logging import get_logger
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
    ont_existing = domain._data.get("ontology") or {}
    horn_rules = copy.deepcopy(list(ont_existing.get("horn_rules") or []))

    classes = copy.deepcopy(old_classes)
    properties = copy.deepcopy(old_properties)
    groups = copy.deepcopy(old_groups)

    try:
        relationships, rules_changed = _apply_all(
            domain, operations, classes, properties, groups, horn_rules
        )
    except _ApplyError as exc:
        return {"success": False, "error": str(exc), "applied": 0}

    class_renames, property_renames = ClassModel.rewrite_renamed_uris(
        old_classes, classes, old_properties, properties
    )

    prev_ont = copy.deepcopy(domain._data.get("ontology"))
    prev_asgn = copy.deepcopy(domain._data.get("assignment"))
    prev_dom = copy.deepcopy(domain._data.get("domain"))
    try:
        ont = domain._data.setdefault("ontology", {})
        ont["classes"] = classes
        ont["properties"] = properties
        ont["groups"] = groups
        if rules_changed:
            if horn_rules:
                ont["horn_rules"] = horn_rules
            else:
                ont.pop("horn_rules", None)
        if relationships is not None:
            domain._data.setdefault("assignment", {})["relationships"] = relationships

        editor = Editor(domain)
        editor.remap_mapping_uris(class_renames, property_renames)

        class_uris = {c.get("uri") for c in classes if c.get("uri")}
        property_uris = {p.get("uri") for p in properties if p.get("uri")}
        editor.prune_mappings_to_ontology_uris(class_uris, property_uris)

        if hasattr(domain, "save"):
            domain.save()
    except Exception:
        for key, prev in (("ontology", prev_ont), ("assignment", prev_asgn), ("domain", prev_dom)):
            if prev is None:
                domain._data.pop(key, None)
            else:
                domain._data[key] = prev
        raise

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
        "uri_renames": {"classes": class_renames, "properties": property_renames},
        "attribute_uris": ClassModel.attribute_uris(config),
        "findings_remaining_hint": True,
    }


def _apply_all(domain, operations, classes, properties, groups, horn_rules):
    """Run ontology, closed-loop rule/precondition, and relationship-mapping ops."""
    rules_changed = False
    for op in operations:
        name = op.get("op")
        if name == "set_relationship_mapping":
            continue
        if name == "add_horn_rule":
            _op_add_horn_rule(op, classes, horn_rules)
            rules_changed = True
        elif name == "retract_horn_rule":
            _op_retract_horn_rule(op, horn_rules)
            rules_changed = True
        else:
            _apply_one(op, classes, properties, groups)
    mapping_ops = [o for o in operations if o.get("op") == "set_relationship_mapping"]
    if not mapping_ops:
        return None, rules_changed
    relationships = copy.deepcopy(list(domain.get_relationship_mappings() or []))
    for op in mapping_ops:
        _set_relationship_mapping(op, classes, properties, relationships)
    return relationships, rules_changed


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
        if prop.get("domain") == old:
            prop["domain"] = new
        if prop.get("range") == old:
            prop["range"] = new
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


def _op_clear_domain(op, classes, properties, groups) -> None:
    name = _target_name(op)
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    prop["domain"] = ""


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
    prop["domain"] = domain_name
    if _is_attribute(prop):
        _sync_attribute_owner(prop, domain_name, classes)


def _op_clear_range(op, classes, properties, groups) -> None:
    name = _target_name(op)
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    prop["range"] = ""


def _op_set_range(op, classes, properties, groups) -> None:
    name = _target_name(op)
    range_name = str((op.get("params") or {}).get("range") or "")
    prop = _find_by_name(properties, name)
    if not prop:
        raise _ApplyError(f"{_prop_noun(op)} '{name}' not found.")
    prop["range"] = range_name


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
    relationships[:] = [
        r for r in relationships if r.get("property") != mapping["property"]
    ]
    relationships.append(mapping)


def _json_safe_atom_value(val: Any) -> Any:
    from decimal import Decimal

    if isinstance(val, Decimal):
        if val.is_finite():
            return int(val) if val == int(val) else float(val)
        return str(val)
    if isinstance(val, (set, frozenset, tuple)):
        return [_json_safe_atom_value(x) for x in sorted(val, key=lambda item: (type(item).__name__, str(item)))]
    if isinstance(val, list):
        return [_json_safe_atom_value(x) for x in val]
    return copy.deepcopy(val)


def _op_add_horn_rule(op, classes, horn_rules) -> None:
    """Append one typed Dynamic Horn rule onto the ontology document (acyclic-checked)."""
    from back.core.errors import ValidationError
    from back.objects.ontology.evolution.closedloop.HornRuleProposal import HornRuleProposal

    target = op.get("target") or {}
    params = op.get("params") or {}
    cls_name = str(target.get("class") or "")
    rule_id = str(params.get("rule_id") or "").strip()
    body = params.get("body")
    if not cls_name or not _find_by_name(classes, cls_name):
        raise _ApplyError(f"Horn rule target class '{cls_name}' not found.")
    if not rule_id or not isinstance(body, list) or not body:
        raise _ApplyError("add_horn_rule requires params.rule_id and non-empty params.body.")
    if any(r.get("rule_id") == rule_id for r in horn_rules):
        raise _ApplyError(f"Horn rule '{rule_id}' already exists.")
    norm_body = []
    for atom in body:
        if not isinstance(atom, dict) or "predicate" not in atom or "op" not in atom or "value" not in atom:
            raise _ApplyError("add_horn_rule body atoms must include predicate, op, and value.")
        norm_body.append(
            {
                "predicate": str(atom["predicate"]),
                "op": str(atom["op"]),
                "value": _json_safe_atom_value(atom["value"]),
            }
        )
    entry = {
        "rule_id": rule_id,
        "target_class": cls_name,
        "head_predicate": str(target.get("predicate") or ""),
        "head_value": str(params.get("head_value") or ""),
        "body": norm_body,
        "patch_id": str(params.get("patch_id") or ""),
    }
    try:
        proposals = [HornRuleProposal.from_dict(r) for r in (*horn_rules, entry)]
        HornRuleProposal.validate_batch(proposals)
    except (ValidationError, KeyError, TypeError) as exc:
        raise _ApplyError(f"Invalid Horn rule batch: {exc}") from exc
    horn_rules.append(entry)


def _op_retract_horn_rule(op, horn_rules) -> None:
    """Remove a previously added Dynamic Horn rule by ``rule_id`` (and optional ``patch_id``)."""
    params = op.get("params") or {}
    rule_id = str(params.get("rule_id") or "").strip()
    patch_id = str(params.get("patch_id") or "").strip()
    before = len(horn_rules)
    horn_rules[:] = [
        r
        for r in horn_rules
        if not (r.get("rule_id") == rule_id and (not patch_id or r.get("patch_id") == patch_id))
    ]
    if len(horn_rules) == before:
        raise _ApplyError(f"Horn rule '{rule_id}' not found.")


def _find_class_action(classes, cls_name: str, action_name: str) -> Dict[str, Any]:
    cls = _find_by_name(classes, cls_name)
    if not cls:
        raise _ApplyError(f"Action target class '{cls_name}' not found.")
    for act in cls.get("actions") or []:
        if isinstance(act, dict) and action_name in (act.get("fullName"), act.get("function")):
            return act
    raise _ApplyError(f"Action '{action_name}' not found on class '{cls_name}'.")


def _op_tighten_action_precondition(op, classes, properties, groups) -> None:
    """Attach learned SHACL precondition shape(s) to a class action."""
    target = op.get("target") or {}
    params = op.get("params") or {}
    shapes = params.get("shapes")
    if not isinstance(shapes, list) or not shapes or not all(isinstance(s, dict) for s in shapes):
        raise _ApplyError("tighten_action_precondition requires non-empty params.shapes list.")
    act = _find_class_action(classes, str(target.get("class") or ""), str(target.get("action") or ""))
    existing = list(act.get("pre_shapes") or [])
    existing_ids = {str(s.get("id")) for s in existing if isinstance(s, dict) and s.get("id")}
    seen_new: set[str] = set()
    for sh in shapes:
        sid = str(sh.get("id") or "").strip()
        stype = str(sh.get("shacl_type") or "").strip()
        if not sid or not stype:
            raise _ApplyError("Each precondition shape must define non-empty 'id' and 'shacl_type'.")
        if sid in existing_ids or sid in seen_new:
            raise _ApplyError(f"Precondition shape '{sid}' already attached or duplicated.")
        seen_new.add(sid)
        existing.append(copy.deepcopy(sh))
    act["pre_shapes"] = existing


def _op_relax_action_precondition(op, classes, properties, groups) -> None:
    """Remove learned SHACL precondition shape(s) (primary + companion) atomically."""
    target = op.get("target") or {}
    raw_ids = target.get("shape_ids") or ([target.get("shape_id")] if target.get("shape_id") else [])
    remove_ids = {str(s) for s in raw_ids if s}
    if not remove_ids:
        raise _ApplyError("relax_action_precondition requires target.shape_id or target.shape_ids.")
    act = _find_class_action(classes, str(target.get("class") or ""), str(target.get("action") or ""))
    existing = list(act.get("pre_shapes") or [])
    existing_ids = {str(s.get("id")) for s in existing if isinstance(s, dict) and s.get("id")}
    missing = sorted(remove_ids - existing_ids)
    if missing:
        raise _ApplyError(f"Precondition shape(s) {missing} not found.")
    kept = [s for s in existing if not (isinstance(s, dict) and str(s.get("id")) in remove_ids)]
    if kept:
        act["pre_shapes"] = kept
    else:
        act.pop("pre_shapes", None)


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
    "tighten_action_precondition": _op_tighten_action_precondition,
    "relax_action_precondition": _op_relax_action_precondition,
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
