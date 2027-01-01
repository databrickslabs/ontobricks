"""Allowed values of enumeration attributes, resolved from one place.

Data Quality, mapping diagnostics and SHACL export all read the allowed values
through this class, so a rule can never diverge from the attribute it describes.
"""

from __future__ import annotations

import hashlib
import re
from typing import Any, Dict, Iterator, List, NamedTuple, Optional

from back.core.errors import ValidationError
from back.core.w3c.enum_values import (
    CODE_LIST_FIELD_KEY,
    CODE_LIST_KEY,
    ENUM_KEY,
    code_list_ref_error,
    enum_literals,
    enum_values_error,
)
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.CodeList import CodeList
from shared.config.constants import DEFAULT_BASE_URI

_MESSAGE_VALUES = 5


class _EnumAttribute(NamedTuple):
    """An enumeration attribute as it applies to one class."""

    cls: Dict[str, Any]
    name: str
    uri: str
    values: List[str]
    inherited: bool


class Enumeration:
    """Resolve allowed values and derive the matching SHACL shapes."""

    @staticmethod
    def allowed_values(
        attribute: Any, ontology: Optional[Dict[str, Any]] = None
    ) -> List[str]:
        """Allowed text values of *attribute*; empty when it is unconstrained.

        An attribute with a ``codeListUri`` reads its values from that code list
        in *ontology* (#364). Inline lists do not need *ontology*.
        """
        if not isinstance(attribute, dict):
            return []
        uri = attribute.get(CODE_LIST_KEY)
        if uri:
            code_lists = (ontology or {}).get("code_lists") or []
            return CodeList.values(code_lists, uri, attribute.get(CODE_LIST_FIELD_KEY))
        return enum_literals(attribute.get(ENUM_KEY))

    @staticmethod
    def validate_classes(classes: List[Dict[str, Any]]) -> None:
        """Raise ``ValidationError`` on an empty or repeated allowed value."""
        for cls in classes or []:
            for attribute in cls.get("dataProperties") or []:
                if not isinstance(attribute, dict):
                    continue
                error = code_list_ref_error(attribute) or enum_values_error(
                    attribute.get(ENUM_KEY)
                )
                if error:
                    raise ValidationError(
                        f"{cls.get('name', '')}.{attribute.get('name', '')}: {error}"
                    )

    @staticmethod
    def attributes(
        ontology: Dict[str, Any], *, include_inherited: bool = True
    ) -> Iterator[_EnumAttribute]:
        """Yield the enumeration attributes of every local class.

        Inherited lists are read from the declaring ancestor, never from the
        copy stored on the child, which would go stale when the parent changes.
        Virtual entities are skipped: they hold no triples in this context.
        """
        classes = [c for c in ontology.get("classes") or [] if isinstance(c, dict)]
        by_name = {c.get("name"): c for c in classes if c.get("name")}
        for cls in classes:
            if not cls.get("name") or cls.get("reference"):
                continue
            seen: set = set()
            lineage = [cls["name"], *ClassModel.ancestor_names(classes, cls["name"])]
            for owner_name in lineage:
                owner = by_name.get(owner_name)
                if owner is None:
                    continue
                for attribute in owner.get("dataProperties") or []:
                    if not isinstance(attribute, dict):
                        continue
                    name = attribute.get("name") or attribute.get("localName")
                    values = Enumeration.allowed_values(attribute, ontology)
                    if not name or name in seen:
                        continue
                    if attribute.get("inherited") and not values:
                        continue  # the declaring ancestor is visited next
                    seen.add(name)
                    inherited = owner is not cls or bool(attribute.get("inherited"))
                    if values and (include_inherited or not inherited):
                        yield _EnumAttribute(
                            cls,
                            name,
                            Enumeration._attribute_uri(ontology, attribute, name),
                            values,
                            inherited,
                        )

    @staticmethod
    def _base(ontology: Dict[str, Any]) -> str:
        base = ontology.get("base_uri") or DEFAULT_BASE_URI
        return base if base.endswith(("#", "/")) else base + "#"

    @staticmethod
    def _attribute_uri(
        ontology: Dict[str, Any], attribute: Dict[str, Any], name: str
    ) -> str:
        uri = attribute.get("uri") or ""
        if uri:
            return uri
        local = re.sub(r"_+", "_", re.sub(r"\W", "_", name)).strip("_")
        return Enumeration._base(ontology) + local

    @staticmethod
    def _shape_id(class_name: str, attribute_name: str) -> str:
        key = f"{class_name}|{attribute_name}"
        safe = re.sub(r"[^A-Za-z0-9_]", "_", f"{class_name}_{attribute_name}")[:60]
        return f"enum_{safe}_{hashlib.sha256(key.encode()).hexdigest()[:8]}"

    @staticmethod
    def derived_shapes(
        ontology: Dict[str, Any], *, include_inherited: bool = True
    ) -> List[Dict[str, Any]]:
        """Build the read-only ``sh:in`` shapes implied by the ontology."""
        from back.core.w3c.shacl.SHACLService import SHACLService

        shapes = []
        for item in Enumeration.attributes(
            ontology, include_inherited=include_inherited
        ):
            class_name = item.cls["name"]
            shown = ", ".join(item.values[:_MESSAGE_VALUES])
            if len(item.values) > _MESSAGE_VALUES:
                shown += f" (+{len(item.values) - _MESSAGE_VALUES} more)"
            shape = SHACLService.create_shape(
                category="conformance",
                target_class=class_name,
                target_class_uri=item.cls.get("uri")
                or Enumeration._base(ontology) + class_name,
                property_path=item.name,
                property_uri=item.uri,
                shacl_type="sh:in",
                parameters={"sh:in": list(item.values)},
                message=f"{class_name}.{item.name} must be one of: {shown}",
                shape_id=Enumeration._shape_id(class_name, item.name),
            )
            shape["derived"] = True
            shape["source"] = "enumeration"
            shapes.append(shape)
        return shapes

    @staticmethod
    def without_derived(
        shapes: List[Dict[str, Any]], ontology: Any
    ) -> List[Dict[str, Any]]:
        """Drop imported shapes that only restate an attribute's allowed values.

        Exported SHACL contains the derived shapes; storing them on re-import
        would freeze a copy that no longer follows the attribute.
        """
        if not isinstance(ontology, dict):
            return shapes

        def _key(shape: Dict[str, Any]) -> tuple:
            params = shape.get("parameters") or {}
            return (
                shape.get("target_class_uri"),
                shape.get("property_uri"),
                tuple(params.get("sh:in") or ()),
                len(params),
            )

        derived = {_key(s) for s in Enumeration.derived_shapes(ontology)}
        return [
            s
            for s in shapes
            if s.get("shacl_type") != "sh:in" or _key(s) not in derived
        ]

    @staticmethod
    def effective_shapes(
        domain: Any, *, include_inherited: bool = True
    ) -> List[Dict[str, Any]]:
        """Stored shapes of *domain* followed by the derived enumeration shapes.

        Pass ``include_inherited=False`` when the consumer already applies a
        class shape to its subclasses.
        """
        stored = getattr(domain, "shacl_shapes", None)
        stored = list(stored) if isinstance(stored, (list, tuple)) else []
        ontology = getattr(domain, "ontology", None)
        if not isinstance(ontology, dict):
            return stored
        return stored + Enumeration.derived_shapes(
            ontology, include_inherited=include_inherited
        )
