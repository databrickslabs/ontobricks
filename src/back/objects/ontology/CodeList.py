"""Reusable code lists held at context level (#364).

A code list is a flat SKOS concept scheme: a scheme URI, a label and an
ordered set of concepts. Attributes reference a list by its scheme URI, so
one list can back several attributes. ``skos:broader`` links are kept on each
concept but are not displayed in 0.11.0.

Every helper here is pure: it takes and returns plain dicts, so the session
and API layers decide when to persist.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import urlparse

from back.core.errors import ValidationError
from back.core.w3c.enum_values import (
    CODE_LIST_FIELDS,
    CODE_LIST_KEY,
    DEFAULT_CODE_LIST_FIELD,
)

_SLUG_RE = re.compile(r"[^A-Za-z0-9]+")


def _text(value: Any) -> str:
    return str(value).strip() if value is not None else ""


def _slug(value: str) -> str:
    return _SLUG_RE.sub("_", value).strip("_")


def _is_http_uri(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _namespace(base_uri: str) -> str:
    """Namespace of the context's terms, with the same separator as the classes.

    A base without a trailing ``#`` or ``/`` gets ``#``, as ``ClassModel`` and
    ``Enumeration`` do: ``https://x/Onto`` gives ``https://x/Onto#Class`` and
    ``https://x/Onto#CodeList/Status``, never ``https://x/Onto/CodeList/Status``.
    """
    base = _text(base_uri)
    if not base:
        return ""
    return base if base.endswith(("#", "/")) else base + "#"


class CodeList:
    """Normalise, validate and edit the ``code_lists`` collection of an ontology."""

    # ------------------------------------------------------------------
    # Normalisation
    # ------------------------------------------------------------------

    @staticmethod
    def mint_scheme_uri(base_uri: str, label: str) -> str:
        """Return the scheme URI minted for a list created in the Studio."""
        namespace = _namespace(base_uri)
        slug = _slug(label)
        if not namespace or not slug:
            raise ValidationError(
                "A code list needs a base URI and a label to mint its URI."
            )
        return f"{namespace}CodeList/{slug}"

    @staticmethod
    def normalize(raw: Any, base_uri: str = "") -> Dict[str, Any]:
        """Return a cleaned copy of one code list; mint missing URIs from *base_uri*."""
        if not isinstance(raw, dict):
            raise ValidationError("A code list must be an object.")
        label = _text(raw.get("label"))
        uri = _text(raw.get("uri")) or CodeList.mint_scheme_uri(base_uri, label)
        concepts = raw.get("concepts") or []
        if not isinstance(concepts, list):
            raise ValidationError(f"Code list '{label or uri}': concepts must be a list.")
        used: set = set()
        cleaned = []
        for concept in concepts:
            item = CodeList._normalize_concept(concept, uri, used)
            used.add(item["uri"])
            cleaned.append(item)
        return {
            "uri": uri,
            "label": label,
            "description": _text(raw.get("description")),
            "concepts": cleaned,
        }

    @staticmethod
    def _normalize_concept(raw: Any, scheme_uri: str, used: set) -> Dict[str, Any]:
        if not isinstance(raw, dict):
            raise ValidationError("A code list concept must be an object.")
        label = _text(raw.get("label"))
        notation = _text(raw.get("notation"))
        uri = _text(raw.get("uri")) or CodeList._mint_concept_uri(
            scheme_uri, notation or label, used
        )
        alt_labels: List[str] = []
        for alt in raw.get("altLabels") or []:
            text = _text(alt)
            if text and text not in alt_labels:
                alt_labels.append(text)
        broader = []
        for parent in raw.get("broader") or []:
            text = _text(parent)
            if text and text not in broader:
                broader.append(text)
        return {
            "uri": uri,
            "label": label,
            "notation": notation,
            "altLabels": alt_labels,
            "definition": _text(raw.get("definition")),
            "broader": broader,
        }

    @staticmethod
    def _mint_concept_uri(scheme_uri: str, key: str, used: set) -> str:
        """Mint ``<scheme>/<key>`` for a concept created without a URI."""
        slug = _slug(key)
        if not slug:
            raise ValidationError("A concept needs a label or a notation.")
        candidate = f"{scheme_uri}/{slug}"
        uri, counter = candidate, 2
        while uri in used:
            uri = f"{candidate}_{counter}"
            counter += 1
        return uri

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def validate(lists: Iterable[Dict[str, Any]]) -> None:
        """Raise :class:`ValidationError` on the first invalid list or concept."""
        seen_schemes: set = set()
        for entry in lists:
            label = _text(entry.get("label"))
            uri = _text(entry.get("uri"))
            if not label:
                raise ValidationError("Every code list needs a label.")
            if not _is_http_uri(uri):
                raise ValidationError(
                    f"Code list '{label}': the URI must be an http(s) URL."
                )
            if uri in seen_schemes:
                raise ValidationError(f"Duplicate code list URI: {uri}")
            seen_schemes.add(uri)
            seen_concepts: set = set()
            for concept in entry.get("concepts") or []:
                concept_uri = _text(concept.get("uri"))
                if not _is_http_uri(concept_uri):
                    raise ValidationError(
                        f"Code list '{label}': concept URI must be an http(s) URL."
                    )
                if concept_uri in seen_concepts:
                    raise ValidationError(
                        f"Code list '{label}': duplicate concept URI {concept_uri}."
                    )
                seen_concepts.add(concept_uri)
                if not _text(concept.get("label")) and not _text(concept.get("notation")):
                    raise ValidationError(
                        f"Code list '{label}': concept {concept_uri} needs a label "
                        "or a notation."
                    )

    # ------------------------------------------------------------------
    # Lookup and edition
    # ------------------------------------------------------------------

    @staticmethod
    def find(lists: Iterable[Dict[str, Any]], uri: str) -> Optional[Dict[str, Any]]:
        """Return the code list whose scheme URI is *uri*, or ``None``."""
        for entry in lists:
            if entry.get("uri") == uri:
                return entry
        return None

    @staticmethod
    def upsert(
        lists: List[Dict[str, Any]], entry: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Return a new list with *entry* replacing the same URI, or appended."""
        result = [dict(item) for item in lists]
        for index, item in enumerate(result):
            if item.get("uri") == entry.get("uri"):
                result[index] = entry
                return result
        result.append(entry)
        return result

    @staticmethod
    def remove(lists: List[Dict[str, Any]], uri: str) -> List[Dict[str, Any]]:
        """Return a new list without the code list *uri*."""
        return [dict(item) for item in lists if item.get("uri") != uri]

    @staticmethod
    def merge(
        existing: Iterable[Dict[str, Any]], incoming: Iterable[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Return *existing* with each *incoming* list upserted by URI.

        Importing never deletes a code list the context already has; a list
        with the same URI is replaced by the imported one.
        """
        merged = [dict(item) for item in existing]
        for entry in incoming:
            merged = CodeList.upsert(merged, entry)
        return merged

    # ------------------------------------------------------------------
    # Resolution and usage
    # ------------------------------------------------------------------

    @staticmethod
    def values(
        code_lists: Iterable[Dict[str, Any]], uri: str, field: Optional[str]
    ) -> List[str]:
        """Allowed values read from the list *uri*, through its notation or label.

        Concepts without the chosen field are left out. An unknown list gives
        no values, so the attribute is unconstrained until the reference is fixed.
        """
        entry = CodeList.find(code_lists, uri)
        if entry is None:
            return []
        key = field if field in CODE_LIST_FIELDS else DEFAULT_CODE_LIST_FIELD
        values: List[str] = []
        for concept in entry.get("concepts") or []:
            value = _text(concept.get(key))
            if value and value not in values:
                values.append(value)
        return values

    @staticmethod
    def where_used(ontology: Dict[str, Any], uri: str) -> List[str]:
        """Names ``Class.attribute`` of the own attributes that reference *uri*.

        Inherited copies are skipped: the declaring class is the one listed.
        """
        used: List[str] = []
        for cls in ontology.get("classes") or []:
            if not isinstance(cls, dict):
                continue
            for attr in cls.get("dataProperties") or []:
                if not isinstance(attr, dict) or attr.get("inherited"):
                    continue
                if attr.get(CODE_LIST_KEY) == uri:
                    used.append(f"{cls.get('name', '')}.{attr.get('name', '')}")
        return used
