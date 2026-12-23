"""Resolve an Explorer Find term to the ontology classes it names (issue #332)."""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable
from typing import Any

from back.core.w3c.rdf_utils import uri_local_name

# Whitespace, underscores and hyphens are word separators, not content:
# "Clinical Study", "clinical_study", "clinical-study" and "ClinicalStudy"
# all compare equal.
_SEPARATORS = re.compile(r"[\s_\-]+")


class ClassTermMatcher:
    """Map a search term to the IRIs of classes whose local name or label equals it."""

    @staticmethod
    def normalise(text: Any) -> str:
        """Case-, Unicode- and separator-insensitive key; ``""`` for non-strings."""
        if not isinstance(text, str):
            return ""
        folded = unicodedata.normalize("NFKC", text).casefold()
        return _SEPARATORS.sub("", folded)

    @staticmethod
    def class_uris(classes: Iterable[Any], term: str) -> list[str]:
        """IRIs of every class whose local name or label equals *term*.

        Whole-term equality after :meth:`normalise` — never substring or fuzzy
        matching, so "stud" does not pull in ``Study``. Every matching class is
        returned (first-seen ontology order, de-duplicated): two namespaces
        declaring ``Study`` both contribute. Entries that are not dicts or have
        no string IRI are skipped; missing or non-string labels are ignored.
        No subclass expansion.
        """
        key = ClassTermMatcher.normalise(term)
        if not key:
            return []
        matched: list[str] = []
        for cls in classes or ():
            if not isinstance(cls, dict):
                continue
            uri = cls.get("uri")
            if not isinstance(uri, str) or not uri.strip():
                continue
            uri = uri.strip()
            if uri in matched:
                continue
            names = (
                cls.get("name"),
                cls.get("localName"),
                uri_local_name(uri),
                cls.get("label"),
            )
            if any(ClassTermMatcher.normalise(n) == key for n in names):
                matched.append(uri)
        return matched
