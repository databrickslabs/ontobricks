"""Rewrite a registry version document so it can live under a new context identity.

Shared by the ``.obx`` import (``rename`` action) and :class:`DomainCloner`.
Extracted from :class:`ObxSettings` (Fowler Extract Class); behavior unchanged.
"""

from __future__ import annotations

import copy
from typing import Any, Dict


class DomainRename:
    """Pure helpers: new display name, new Base URI prefix, cleared graph runtime."""

    @staticmethod
    def normalize_base_prefix(uri: str) -> str:
        """Strip the trailing ``/`` / ``#`` of a Base URI."""
        return (uri or "").rstrip("/#")

    @staticmethod
    def rewrite_uri_prefix(value: str, old_prefix: str, new_prefix: str) -> str:
        """Swap *old_prefix* for *new_prefix* when *value* lives under it."""
        if not value or not old_prefix:
            return value
        old = DomainRename.normalize_base_prefix(old_prefix)
        new = DomainRename.normalize_base_prefix(new_prefix)
        if not old or not value.startswith(old):
            return value
        rest = value[len(old) :]
        if rest and rest[0] not in "/#":
            return value
        sep = (
            "#"
            if (new_prefix or "").endswith("#")
            else ("/" if (new_prefix or "").endswith("/") else "#")
        )
        if rest.startswith("#") or rest.startswith("/"):
            rest = rest[1:]
        return f"{new}{sep}{rest}" if rest else f"{new}{sep}"

    @staticmethod
    def rewrite_uri_strings(node: Any, old_prefix: str, new_prefix: str) -> Any:
        """Recursively rewrite every string of *node* that lives under *old_prefix*."""
        if isinstance(node, dict):
            return {
                k: DomainRename.rewrite_uri_strings(v, old_prefix, new_prefix)
                for k, v in node.items()
            }
        if isinstance(node, list):
            return [
                DomainRename.rewrite_uri_strings(v, old_prefix, new_prefix)
                for v in node
            ]
        if isinstance(node, str):
            return DomainRename.rewrite_uri_prefix(node, old_prefix, new_prefix)
        return node

    @staticmethod
    def prepare_renamed_version_doc(
        doc: Dict[str, Any],
        version: str,
        display_name: str,
        base_uri: str,
        *,
        base_uri_auto: bool = True,
    ) -> Dict[str, Any]:
        """Rewrite identity, URIs, and clear graph runtime for a renamed version."""
        prepared = copy.deepcopy(doc)
        old_base = ""
        ont = prepared.get("ontology")
        if isinstance(ont, dict):
            old_base = ont.get("base_uri") or ""
        if not old_base:
            nested0 = (prepared.get("versions") or {}).get(version) or {}
            if isinstance(nested0, dict):
                n_ont = nested0.get("ontology") or {}
                if isinstance(n_ont, dict):
                    old_base = n_ont.get("base_uri") or ""

        def rewrite_identity(node: Dict[str, Any], *, root: bool = False) -> None:
            info = node.get("info")
            if root or isinstance(info, dict):
                info = node.setdefault("info", {})
                info["name"] = display_name
                info["last_build"] = ""
            ontology = node.get("ontology")
            if isinstance(ontology, dict):
                ontology["base_uri"] = base_uri
                ontology["base_uri_auto"] = base_uri_auto
                ontology["name"] = display_name
            if "last_build" in node:
                node["last_build"] = ""
            triplestore = node.get("triplestore")
            if isinstance(triplestore, dict):
                triplestore["stats"] = {}

        rewrite_identity(prepared, root=True)
        versions = prepared.get("versions")
        nested = versions.get(version) if isinstance(versions, dict) else None
        if isinstance(nested, dict):
            rewrite_identity(nested)

        if old_base and DomainRename.normalize_base_prefix(
            old_base
        ) != DomainRename.normalize_base_prefix(base_uri):
            rewritten = DomainRename.rewrite_uri_strings(
                prepared, old_base, base_uri
            )
            prepared.clear()
            prepared.update(rewritten)
        return prepared
