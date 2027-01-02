"""Business terms of the registry glossaries (Semantic > Glossary).

A glossary is a ``skos:ConceptScheme`` and a term a ``skos:Concept``. ``broader``
and ``related`` are stored; ``narrower`` is always derived. Every helper is pure.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import urlparse

from back.core.errors import ValidationError

STATUSES = ("draft", "approved", "deprecated")
_SLUG_RE = re.compile(r"[^\w]+")


def _text(value: Any) -> str:
    return str(value).strip() if value is not None else ""


def _slug(value: str) -> str:
    return _SLUG_RE.sub("_", value).strip("_")


def _unique(values: Iterable[Any]) -> List[str]:
    return list(dict.fromkeys(text for text in map(_text, values) if text))


def _items(raw: Dict[str, Any], field: str) -> Iterable[Any]:
    """Collection held by *field*; a bare string would be read letter by letter."""
    values = raw.get(field) or []
    if not isinstance(values, (list, tuple, set)):
        raise ValidationError(f"Term field '{field}' must be a list.")
    return values


def _require_http(uri: str, what: str) -> None:
    parsed = urlparse(uri)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValidationError(f"{what}: the URI must be an http(s) URL.")


def _free_uri(candidate: str, used: Iterable[str]) -> str:
    """*candidate*, or its first ``_2``, ``_3``... variant that is not in *used*."""
    taken = set(used)
    uri, counter = candidate, 2
    while uri in taken:
        uri, counter = f"{candidate}_{counter}", counter + 1
    return uri


class Glossary:
    """Normalise, validate and link business terms."""

    # ------------------------------------------------------------------
    # Normalisation
    # ------------------------------------------------------------------

    @staticmethod
    def normalize_glossary(raw: Any, base_uri: str = "") -> Dict[str, Any]:
        """Cleaned glossary; its URI is minted from *base_uri* when missing."""
        if not isinstance(raw, dict):
            raise ValidationError("A glossary must be an object.")
        label = _text(raw.get("label"))
        if not label:
            raise ValidationError("A glossary needs a label.")
        uri = _text(raw.get("uri"))
        if not uri:
            base = _text(base_uri)
            slug = _slug(label)
            if not base or not slug:
                raise ValidationError(
                    "A glossary needs a base URI and a label to mint its URI."
                )
            uri = f"{base if base.endswith(('#', '/')) else base + '#'}Glossary/{slug}"
        _require_http(uri, f"Glossary '{label}'")
        return {
            "uri": uri,
            "label": label,
            "description": _text(raw.get("description")),
            "updated_at": _text(raw.get("updated_at")),
        }

    @staticmethod
    def normalize_term(
        raw: Any, glossary_uri: str, used: Iterable[str] = ()
    ) -> Dict[str, Any]:
        """Cleaned term; a missing URI is minted and avoids those in *used*."""
        if not isinstance(raw, dict):
            raise ValidationError("A term must be an object.")
        label = _text(raw.get("label"))
        uri = _text(raw.get("uri")) or Glossary._mint(glossary_uri, label, used)
        _require_http(uri, f"Term '{label or uri}'")
        status = _text(raw.get("status")) or "draft"
        if status not in STATUSES:
            raise ValidationError(f"Unknown term status: {status}")
        return {
            "uri": uri,
            "glossary_uri": glossary_uri,
            "label": label,
            "definition": _text(raw.get("definition")),
            "notation": _text(raw.get("notation")),
            "altLabels": _unique(_items(raw, "altLabels")),
            "broader": _unique(_items(raw, "broader")),
            "related": _unique(_items(raw, "related")),
            "attributes": Glossary._attributes(_items(raw, "attributes"), uri),
            "status": status,
            "owner": _text(raw.get("owner")),
            "updated_at": _text(raw.get("updated_at")),
            "updated_by": _text(raw.get("updated_by")),
        }

    @staticmethod
    def _mint(glossary_uri: str, label: str, used: Iterable[str]) -> str:
        slug = _slug(label)
        if not slug:
            raise ValidationError("A term needs a label.")
        return _free_uri(f"{glossary_uri}/{slug}", used)

    @staticmethod
    def _attributes(raw: Iterable[Any], term_uri: str) -> List[Dict[str, str]]:
        """Cleaned attributes; a minted URI avoids those the term already uses."""
        items = list(raw)
        if not all(isinstance(item, dict) for item in items):
            raise ValidationError("A term attribute must be an object.")
        used = {_text(item.get("uri")) for item in items}
        seen: set = set()
        cleaned: List[Dict[str, str]] = []
        for item in items:
            label = _text(item.get("label")) or _text(item.get("name"))
            name = _slug(_text(item.get("name")) or label)
            if not name:
                raise ValidationError("Every attribute needs a label.")
            if name.lower() in seen:
                raise ValidationError(f"Duplicate attribute: {label}")
            seen.add(name.lower())
            uri = _text(item.get("uri")) or _free_uri(
                f"{term_uri}/attribute/{name}", used
            )
            used.add(uri)
            cleaned.append({
                "uri": uri,
                "name": name,
                "label": label,
                "description": _text(item.get("description")),
                "datatype": _text(item.get("datatype")),
            })
        return cleaned

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def validate_term(term: Dict[str, Any]) -> None:
        """Rules of a manual edit: a label and a description."""
        if not term["label"]:
            raise ValidationError("A term needs a label.")
        if not term["definition"]:
            raise ValidationError(f"Term '{term['label']}' needs a description.")

    @staticmethod
    def check_cycles(terms: Iterable[Dict[str, Any]]) -> None:
        """Raise when ``broader`` links form a loop, naming its terms."""
        index = {t["uri"]: t for t in terms}
        done: set = set()
        for start in index:
            if start in done:
                continue
            path = [start]
            stack = [(start, iter(index[start]["broader"]))]
            while stack:
                uri, parents = stack[-1]
                parent = next((p for p in parents if p in index and p not in done), None)
                if parent is None:
                    stack.pop()
                    path.pop()
                    done.add(uri)
                elif parent in path:
                    loop = [*path[path.index(parent):], parent]
                    names = " > ".join(index[u]["label"] or u for u in loop)
                    raise ValidationError(f"Broader links form a loop: {names}")
                else:
                    path.append(parent)
                    stack.append((parent, iter(index[parent]["broader"])))

    # ------------------------------------------------------------------
    # Links
    # ------------------------------------------------------------------

    @staticmethod
    def with_links(terms: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Views where ``narrower`` is derived and ``related`` is symmetric."""
        views = [{**t, "related": list(t["related"]), "narrower": []} for t in terms]
        index = {v["uri"]: v for v in views}
        for view in views:
            for parent in view["broader"]:
                if parent in index:
                    index[parent]["narrower"].append(view["uri"])
        for uri, other in [(v["uri"], r) for v in views for r in v["related"]]:
            if other in index and uri not in index[other]["related"]:
                index[other]["related"].append(uri)
        return views

    @staticmethod
    def apply_edit(
        terms: Iterable[Dict[str, Any]],
        edited: Dict[str, Any],
        narrower: Optional[Iterable[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Terms to write when *edited* is saved, itself first.

        A related link removed here is also removed from the other term, and
        *narrower* (when given) rewrites ``broader`` on the children.
        """
        uri = edited["uri"]
        children = None if narrower is None else set(_unique(narrower))
        if uri in edited["broader"] or uri in edited["related"] or uri in (children or ()):
            raise ValidationError(f"Term '{edited['label']}' cannot be linked to itself.")
        result = {t["uri"]: t for t in terms}
        result[uri] = edited
        changed = [edited]
        for other in list(result.values()):
            if other["uri"] == uri:
                continue
            related = other["related"]
            if uri in related and other["uri"] not in edited["related"]:
                related = [r for r in related if r != uri]
            broader = other["broader"]
            if children is not None:
                if other["uri"] in children and uri not in broader:
                    broader = [*broader, uri]
                elif other["uri"] not in children and uri in broader:
                    broader = [b for b in broader if b != uri]
            if related != other["related"] or broader != other["broader"]:
                updated = {**other, "related": related, "broader": broader}
                result[other["uri"]] = updated
                changed.append(updated)
        Glossary.check_cycles(result.values())
        return changed
