"""Allowed values of an attribute, shared by the model and OWL layers.

An attribute takes its allowed values either inline, as an ``enumValues`` list
(an entry is ``{"value": str, "label"?: str, "notation"?: str, "definition"?: str}``),
or from a reusable code list (#364) referenced by ``codeListUri`` and read through
``codeListValueField`` (``notation`` or ``label``). Never both.

Values are plain text, compared exactly and case-sensitively.
"""

from __future__ import annotations

from typing import Any, Dict, List

ENUM_KEY = "enumValues"
ENUM_METADATA_FIELDS = ("label", "notation", "definition")

CODE_LIST_KEY = "codeListUri"
CODE_LIST_FIELD_KEY = "codeListValueField"
CODE_LIST_FIELDS = ("notation", "label")
DEFAULT_CODE_LIST_FIELD = "notation"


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


def code_list_ref(raw: Any) -> Dict[str, str]:
    """Return the code-list reference of an attribute, or ``{}`` when it has none."""
    if not isinstance(raw, dict):
        return {}
    uri = str(raw.get(CODE_LIST_KEY) or "").strip()
    if not uri:
        return {}
    field = str(raw.get(CODE_LIST_FIELD_KEY) or "").strip()
    if field not in CODE_LIST_FIELDS:
        field = DEFAULT_CODE_LIST_FIELD
    return {CODE_LIST_KEY: uri, CODE_LIST_FIELD_KEY: field}


def code_list_ref_error(raw: Any) -> str:
    """Return why the attribute mixes inline values and a code list, else ``""``."""
    if not isinstance(raw, dict) or not raw.get(CODE_LIST_KEY):
        return ""
    if raw.get(ENUM_KEY):
        return "an attribute takes either an allowed-value list or a code list, not both"
    field = raw.get(CODE_LIST_FIELD_KEY)
    if field is not None and field not in CODE_LIST_FIELDS:
        return "the code list value must be 'notation' or 'label'"
    return ""
