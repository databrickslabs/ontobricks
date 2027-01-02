"""Re-home the IRIs OntoBricks minted under the context Base URI.

A context's own classes and relationships must live under its Base URI
(``{base}{LocalName}``). Cloning, importing or renaming a Base URI could leave
them in a namespace that belongs to another context or to an older default
(``https://ontobricks.com/ontology#``). :class:`IriAlignment` plans the moves,
then rewrites every reference (ontology, mappings, design layout) by exact
value. Code lists minted as ``{base}CodeList/{slug}`` move with their concepts.
A virtual entity gets back the IRI of its source class. External
vocabularies (FIBO, schema.org...), copied entities and relationships imported
from another context are never touched.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, Iterable, Set
from urllib.parse import urlparse

from back.core.errors import ValidationError
from back.core.logging import get_logger
from back.core.w3c.rdf_utils import replace_exact_uris, uri_local_name

if TYPE_CHECKING:
    from back.objects.session.DomainSession import DomainSession

logger = get_logger(__name__)

# Hosts OntoBricks has used to mint IRIs; anything else is an external vocabulary.
_OWNED_HOSTS = (
    "databricks-ontology.com",
    "ontology.databricks.com",
    "ontobricks.com",
)
_MAX_REPORTED = 200
# Path of the code lists minted by ``CodeList.mint_scheme_uri``.
_CODE_LIST_PATH = "CodeList/"


def _is_absolute(uri: Any) -> bool:
    return isinstance(uri, str) and uri.startswith(("http://", "https://"))


def _namespace(uri: str) -> str:
    """Namespace part of *uri*: everything up to and including the last ``#`` or ``/``."""
    cut = max(uri.rfind("#"), uri.rfind("/"))
    return uri[: cut + 1]


def _host(uri: str) -> str:
    return (urlparse(uri).hostname or "").lower()


def _with_separator(base: str) -> str:
    return base if base.endswith(("#", "/")) else base + "#"


class IriAlignment:
    """Plan and apply the alignment of a context's IRIs on its Base URI."""

    def __init__(self, domain: "DomainSession") -> None:
        self._domain = domain

    # ------------------------------------------------------------------
    # Planning (pure)
    # ------------------------------------------------------------------

    @staticmethod
    def plan(
        ontology: Dict[str, Any], base_uri: str, *, extra_hosts: Iterable[str] = ()
    ) -> Dict[str, str]:
        """Return ``{old_iri: new_iri}`` for the items that must move.

        Own classes, relationships and code lists move under *base_uri*; a
        virtual entity takes back the IRI of its source class (``importedFrom.uri``).

        ``extra_hosts`` are Base URIs (or hosts) that also count as minted by
        this context, e.g. the one it was cloned from.
        """
        target = _with_separator(base_uri)
        hosts: Set[str] = {_host(target), *_OWNED_HOSTS}
        hosts.update(_host(h) for h in extra_hosts if h)
        classes = ontology.get("classes") or []
        properties = ontology.get("properties") or []

        foreign = {
            _namespace(cls["importedFrom"]["uri"])
            for cls in classes
            if isinstance(cls.get("importedFrom"), dict)
            and _is_absolute(cls["importedFrom"].get("uri"))
        }
        taken = {
            item.get("uri") for item in (*classes, *properties) if _is_absolute(item.get("uri"))
        }

        renames: Dict[str, str] = {}
        for cls in classes:
            if not cls.get("reference"):
                continue
            old = cls.get("uri")
            new = (cls.get("importedFrom") or {}).get("uri")
            if _is_absolute(new) and new != old and new not in taken and new not in renames.values():
                renames[old or ""] = new
        renames.pop("", None)
        candidates = [
            c for c in classes if not c.get("reference") and not c.get("importedFrom")
        ] + list(properties)
        for item in candidates:
            old = item.get("uri")
            if not _is_absolute(old) or old in renames:
                continue
            namespace = _namespace(old)
            if namespace == target or namespace in foreign or _host(old) not in hosts:
                continue
            new = target + (uri_local_name(old) or item.get("name") or "")
            if new == target or new in taken or new in renames.values():
                continue
            renames[old] = new
        renames.update(
            IriAlignment._plan_code_lists(
                ontology.get("code_lists") or [], target, hosts, foreign
            )
        )
        return renames

    @staticmethod
    def _plan_code_lists(
        code_lists: Iterable[Dict[str, Any]],
        target: str,
        hosts: Set[str],
        foreign: Set[str],
    ) -> Dict[str, str]:
        """Moves of the minted code lists, each with the concepts under its IRI.

        A list moves whole or not at all, so its values never end up split
        between two namespaces.
        """
        code_lists = list(code_lists)
        taken = {entry.get("uri") for entry in code_lists}
        renames: Dict[str, str] = {}
        for entry in code_lists:
            old = entry.get("uri")
            if not _is_absolute(old) or _host(old) not in hosts:
                continue
            namespace, marker, slug = old.rpartition(_CODE_LIST_PATH)
            if not marker or not slug or not namespace.endswith(("#", "/")):
                continue
            new = f"{target}{_CODE_LIST_PATH}{slug}"
            if namespace == target or namespace in foreign or new in taken:
                continue
            taken.add(new)
            renames[old] = new
            for concept in entry.get("concepts") or []:
                uri = concept.get("uri")
                if _is_absolute(uri) and uri.startswith(old + "/"):
                    renames[uri] = new + uri[len(old):]
        return renames

    # ------------------------------------------------------------------
    # Applying
    # ------------------------------------------------------------------

    @staticmethod
    def apply_renames(domain: "DomainSession", renames: Dict[str, str]) -> None:
        """Point every reference of the session (ontology, mappings, layout) at the new IRIs."""
        if not renames:
            return
        for section in (domain.ontology, domain.assignment, domain.design_layout):
            for key in list(section):
                section[key] = replace_exact_uris(section[key], renames)

    @staticmethod
    def align_version_doc(
        doc: Dict[str, Any], version: str, base_uri: str, *, old_base: str = ""
    ) -> Dict[str, str]:
        """Align one registry version document in place (used when cloning)."""
        body = (doc.get("versions") or {}).get(str(version))
        if not isinstance(body, dict) or not isinstance(body.get("ontology"), dict):
            return {}
        renames = IriAlignment.plan(body["ontology"], base_uri, extra_hosts=[old_base])
        if renames:
            doc["versions"][str(version)] = replace_exact_uris(body, renames)
        return renames

    def align(self, *, dry_run: bool = False) -> Dict[str, Any]:
        """Align the session's own IRIs on its Base URI; ``dry_run`` only reports."""
        s = self._domain
        base = (s.ontology.get("base_uri") or "").strip()
        if not _is_absolute(base):
            raise ValidationError("Set an absolute Base URI in Configuration first")

        renames = self.plan(s.ontology, base)
        moved = set(renames)
        result: Dict[str, Any] = {
            "success": True,
            "dry_run": dry_run,
            "base_uri": _with_separator(base),
            "renamed": len(renames),
            "classes": sum(1 for c in s.get_classes() if c.get("uri") in moved),
            "properties": sum(
                1 for p in s.ontology.get("properties") or [] if p.get("uri") in moved
            ),
            "code_lists": sum(
                1 for c in s.ontology.get("code_lists") or [] if c.get("uri") in moved
            ),
            "uri_renames": dict(list(renames.items())[:_MAX_REPORTED]),
        }
        if dry_run or not renames:
            return result

        self.apply_renames(s, renames)
        s.clear_generated_content()
        s.record_change(
            "iris_aligned",
            entity_type="ontology",
            summary=f"{len(renames)} IRIs aligned on {result['base_uri']}",
            meta={"renamed": len(renames), "uri_renames": result["uri_renames"]},
        )
        s.save()
        logger.info("Aligned %d IRIs on %s", len(renames), result["base_uri"])
        return result
