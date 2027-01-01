"""Context-level code lists: list, save, delete, import and export (#364).

The service reads and writes ``domain.code_lists`` and saves the session. It
does not know about HTTP; the internal API maps its errors to status codes.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.core.errors import ConflictError, NotFoundError, ValidationError
from back.core.w3c.skos import SkosCodeListGenerator, SkosCodeListParser
from back.objects.semantic.CodeList import CodeList

MAX_IMPORT_CHARS = 5 * 1024 * 1024


class CodeListService:
    """Manage the reusable code lists of one context."""

    def __init__(self, domain: Any) -> None:
        self._domain = domain

    def list(self) -> List[Dict[str, Any]]:
        """Every code list, with the attributes that use it (``used_by``)."""
        ontology = self._domain.ontology
        return [
            {**entry, "used_by": CodeList.where_used(ontology, entry["uri"])}
            for entry in self._domain.code_lists
        ]

    def save(
        self,
        raw: Any,
        *,
        base_uri: str = "",
        create: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Create or update one code list and return it.

        When *raw* has no ``uri``, one is minted from *base_uri* (falling back
        to the context ontology ``base_uri``). Creating a list whose URI
        already exists is refused with 409 so a new list can never overwrite an
        existing one.
        """
        base = base_uri or self._domain.ontology.get("base_uri") or ""
        has_uri = isinstance(raw, dict) and bool(str(raw.get("uri") or "").strip())
        creating = (not has_uri) if create is None else bool(create)
        entry = CodeList.normalize(raw, base_uri=base)
        current = self._domain.code_lists
        if creating and CodeList.find(current, entry["uri"]) is not None:
            raise ConflictError(f"A code list already exists at {entry['uri']}.")
        updated = CodeList.upsert(current, entry)
        CodeList.validate(updated)
        self._domain.code_lists = updated
        self._domain.save()
        return entry

    def delete(self, uri: str) -> List[Dict[str, Any]]:
        """Remove the code list *uri*; refused while an attribute still uses it."""
        current = self._domain.code_lists
        if CodeList.find(current, uri) is None:
            raise NotFoundError(f"No code list at {uri}.")
        users = CodeList.where_used(self._domain.ontology, uri)
        if users:
            raise ConflictError(
                "The code list is used by " + ", ".join(users) + ". "
                "Remove it from those attributes first."
            )
        self._domain.code_lists = CodeList.remove(current, uri)
        self._domain.save()
        return self.list()

    def import_skos(self, content: str, fmt: str = "turtle") -> Dict[str, Any]:
        """Merge the SKOS concept schemes of *content* into the context.

        Existing lists with the same URI are replaced; other lists are kept.
        Returns the parse report, with ``code_lists`` as the number of lists read.
        """
        if len(content or "") > MAX_IMPORT_CHARS:
            raise ValidationError("The SKOS file is larger than 5 MB.")
        parsed, report = SkosCodeListParser.parse(content or "", fmt=fmt)
        if not parsed:
            raise ValidationError("No SKOS concept scheme found in the file.")
        merged = CodeList.merge(self._domain.code_lists, parsed)
        CodeList.validate(merged)
        self._domain.code_lists = merged
        self._domain.save()
        return report

    def export_skos(self, fmt: str = "turtle") -> str:
        """Serialise every code list as SKOS in *fmt*."""
        return SkosCodeListGenerator.generate(self._domain.code_lists, fmt=fmt)
