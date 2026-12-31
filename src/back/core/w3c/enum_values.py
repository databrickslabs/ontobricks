"""Shape of an attribute's ``enumValues`` list, shared by the model and OWL layers.

An entry is ``{"value": str, "label"?: str, "notation"?: str, "definition"?: str}``.
Values are plain text, compared exactly and case-sensitively.
"""

from __future__ import annotations

from typing import Any, Dict, List

ENUM_KEY = "enumValues"
ENUM_METADATA_FIELDS = ("label", "notation", "definition")


def normalize_enum_values(raw: Any) -> List[Dict[str, str]]:
    """Return clean entries: blanks and repeated values dropped, first one wins."""
    if not isinstance(raw, (list, tuple)):
        return []
    entries: List[Dict[str, str]] = []
    seen: set = set()
    for item in raw:
        source = item if isinstance(item, dict) else {"value": item}
        value = source.get("value")
        value = "" if value is None else str(value)
        if not value.strip() or value in seen:
            continue
        seen.add(value)
        entry = {"value": value}
        for field in ENUM_METADATA_FIELDS:
            text = str(source.get(field) or "").strip()
            if text:
                entry[field] = text
        entries.append(entry)
    return entries


def enum_literals(raw: Any) -> List[str]:
    """Return only the allowed text values, in order."""
    return [entry["value"] for entry in normalize_enum_values(raw)]


def enum_values_error(raw: Any) -> str:
    """Return why *raw* is not a valid list, or ``""`` when it is."""
    if raw is None:
        return ""
    if not isinstance(raw, list):
        return "allowed values must be a list"
    seen: set = set()
    for item in raw:
        value = item.get("value") if isinstance(item, dict) else item
        if not isinstance(value, str) or not value.strip():
            return "an allowed value cannot be empty and must be text"
        if value in seen:
            return f"allowed value '{value}' is listed twice"
        seen.add(value)
    return ""
