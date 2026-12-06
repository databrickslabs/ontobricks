"""Run-time guard: a business rule never writes to a virtual entity.

A virtual entity's IRI lives in its source context's namespace,
``{instance_base}{segment}/{id}`` (see ``ReferenceClass.for_instance_iri``).
Rules may read its attributes, but a derived triple (assert) or a removal
(retract / DELETE) whose subject or object is such an IRI is dropped. The
authoring validation (``Rules.virtual_write_errors``) refuses the explicit
cases when the rule is saved; this guard covers the untyped variables that
only bind to a virtual entity when the rule runs.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List

from back.core.helpers import sql_escape


def virtual_prefixes(ontology: Dict[str, Any] | None) -> List[str]:
    """IRI prefixes of the virtual entities of *ontology* (empty when none)."""
    prefixes: List[str] = []
    for cls in (ontology or {}).get("classes", []) or []:
        if not cls.get("reference") or cls.get("excluded"):
            continue
        origin = cls.get("importedFrom") or {}
        base, segment = origin.get("instance_base"), origin.get("segment")
        if origin.get("domain") and base and segment:
            prefix = f"{base}{segment}/"
            if prefix not in prefixes:
                prefixes.append(prefix)
    return prefixes


def is_virtual_iri(value: Any, prefixes: Iterable[str]) -> bool:
    text = str(value or "")
    return any(text.startswith(prefix) for prefix in prefixes)


def not_virtual_sql(expr: str, prefixes: Iterable[str]) -> str:
    """SQL condition that is true when *expr* is not a virtual entity IRI.

    ``SUBSTRING`` compares the exact prefix, so a ``_`` or ``%`` in an IRI is
    never read as a LIKE wildcard.
    """
    tests = [
        f"SUBSTRING({expr}, 1, {len(prefix)}) = '{sql_escape(prefix)}'"
        for prefix in prefixes
    ]
    return f"NOT ({' OR '.join(tests)})" if tests else "1 = 1"


def drop_virtual_rows(rows: Iterable[Any], prefixes: List[str]) -> List[Any]:
    """Rows (dicts or objects with subject/object) that touch no virtual entity."""
    if not prefixes:
        return list(rows)
    kept: List[Any] = []
    for row in rows:
        if isinstance(row, dict):
            subject, obj = row.get("subject"), row.get("object")
        else:
            subject, obj = getattr(row, "subject", None), getattr(row, "object", None)
        if is_virtual_iri(subject, prefixes) or is_virtual_iri(obj, prefixes):
            continue
        kept.append(row)
    return kept
