"""Run-time guard: a business rule never writes to a virtual entity.

A virtual entity's IRI lives in its source context's namespace,
``{instance_base}{segment}/{id}`` (see ``ReferenceClass.for_instance_iri``).
Rules may read its attributes, but a derived triple (assert) or a removal
(retract / DELETE) on such an IRI is dropped, except a *relationship*: it is
mapped and stored in this context (the source never sees it), so a rule may
link or unlink a virtual entity like any other. The
authoring validation (``Rules.virtual_write_errors``) refuses the explicit
cases when the rule is saved; this guard covers the untyped variables that
only bind to a virtual entity when the rule runs.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Set

from back.core.helpers import sql_escape

_LOCAL_NAME_RE = re.compile(r"[^/#]+$")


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


def relationship_names(ontology: Dict[str, Any] | None) -> Set[str]:
    """Lowercased local names of the relationships (object properties) of *ontology*."""
    names: Set[str] = set()
    for prop in (ontology or {}).get("properties", []) or []:
        kind = str(prop.get("type") or "").replace("owl:", "")
        is_object = kind == "ObjectProperty" or (
            not kind and prop.get("domain") and prop.get("range")
        )
        name = prop.get("name") or prop.get("localName")
        if is_object and name:
            names.add(str(name).lower())
    return names


def is_relationship_iri(predicate: Any, relationships: Iterable[str]) -> bool:
    match = _LOCAL_NAME_RE.search(str(predicate or ""))
    return bool(match) and match.group(0).lower() in relationships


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


def drop_virtual_rows(
    rows: Iterable[Any], prefixes: List[str], relationships: Iterable[str] = ()
) -> List[Any]:
    """Rows (dicts or objects with subject/predicate/object) that write no virtual entity.

    A row whose predicate is one of *relationships* is kept: relationships live
    in this context, whatever their endpoints.
    """
    if not prefixes:
        return list(rows)
    kept: List[Any] = []
    for row in rows:
        get = row.get if isinstance(row, dict) else lambda key: getattr(row, key, None)
        if is_relationship_iri(get("predicate"), relationships):
            kept.append(row)
        elif not (is_virtual_iri(get("subject"), prefixes) or is_virtual_iri(get("object"), prefixes)):
            kept.append(row)
    return kept
