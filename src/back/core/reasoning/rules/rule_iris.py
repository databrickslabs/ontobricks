"""Shorten ontology IRIs in a Complex (SPARQL) rule to prefix-less ``:name`` form.

A rule written with a full IRI such as ``<https://x/onto#owns>`` is compared
verbatim, but the triple store holds ontology properties under the **data
namespace** (``base_uri`` with a trailing ``/``, see ``rule_uri_map``). The
``#`` IRI therefore matches nothing and a removal silently hides no triple.
A ``:owns`` name is resolved through the rule URI map to the data namespace,
so it always matches the stored triples.

The rewrite is limited to IRIs in the ontology namespace whose local name is a
known class or property: other IRIs, string literals and comparison operators
are left untouched.
"""

from __future__ import annotations

import re
from typing import Iterable, List

# A string literal (group 1, kept as-is) or an IRI reference (group 2).
_TOKEN_RE = re.compile(r"""("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|<([^<>\s]*)>""")


def _ontology_namespaces(base_uri: str) -> List[str]:
    """Both separators the ontology may use for *base_uri* (``#`` and ``/``)."""
    if not base_uri:
        return []
    core = base_uri.rstrip("#/")
    return [base_uri, core + "#", core + "/"]


def shorten_ontology_iris(query: str, base_uri: str, local_names: Iterable[str]) -> str:
    """Rewrite ``<base…#name>`` IRIs of known *local_names* to ``:name``.

    *local_names* are class and property names of the loaded ontology; matching
    is case-insensitive, like the rule URI map.
    """
    namespaces = _ontology_namespaces(base_uri)
    known = {name.lower() for name in local_names if name}
    if not query or not namespaces or not known:
        return query

    def _replace(match: "re.Match[str]") -> str:
        if match.group(1) is not None:
            return match.group(1)
        iri = match.group(2)
        for ns in namespaces:
            if not iri.startswith(ns):
                continue
            local = iri[len(ns):]
            if local and "#" not in local and "/" not in local and local.lower() in known:
                # Keep a separator after a word character (``a<…>`` must not
                # become the prefixed name ``a:Contract``).
                lead = " " if match.start() and not query[match.start() - 1].isspace() else ""
                return f"{lead}:{local}"
        return match.group(0)

    return _TOKEN_RE.sub(_replace, query)
