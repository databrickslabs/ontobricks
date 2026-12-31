"""Copy terms of a standard vocabulary into the current ontology (issue #287).

Classes, and the vocabulary relationships between the classes selected, go through
:meth:`EntityImport.import_entities` (copy mode): the original IRIs, labels and
comments are kept and nothing is minted under the context Base URI. Selected object
properties are copied on their own; their source and target stay empty unless the
declared class is already here with the same IRI, so the user binds them later.
Copies carry ``importedFrom = {vocabulary, vocabulary_label, version, uri}``. The
loaded vocabulary file is never modified, and Link / Rename are refused: a
standard term has no source context to link to, and a new name would invent an
IRI that the vocabulary does not define.
"""

from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Any

from back.core.errors import ValidationError
from back.core.logging import get_logger
from back.objects.ontology.EntityImport import EntityImport
from back.objects.ontology.VocabularyCatalogService import VocabularyCatalogService

if TYPE_CHECKING:
    from back.objects.session.DomainSession import DomainSession

logger = get_logger(__name__)


class VocabularyImport:
    """Copy selected classes and object properties of a standard vocabulary into the session."""

    def __init__(self, session: DomainSession) -> None:
        self._domain = session

    def import_terms(
        self,
        vocabulary_id: str,
        content: str,
        entities: list[str],
        properties: list[str],
        *,
        links: list[str] = (),
        renames: dict[str, str] = None,
    ) -> dict[str, Any]:
        """Copy *entities* (class names) and *properties* (object property names) of the file *content*."""
        if links:
            raise ValidationError("Standard vocabulary terms can only be copied, not linked")
        if renames:
            raise ValidationError(
                "Standard vocabulary terms keep their name: renaming would invent an IRI"
            )
        meta = VocabularyCatalogService.get(vocabulary_id)
        source = VocabularyCatalogService.ontology(meta.id, content)
        version = VocabularyCatalogService.source_meta(meta, content)["version"]
        entities = list(dict.fromkeys(n for n in entities or [] if n))
        properties = list(dict.fromkeys(n for n in properties or [] if n))
        if not entities and not properties:
            raise ValidationError("Select at least one entity or relationship to copy")
        terms = {t["name"]: t for t in source["terms"]}
        unknown = [n for n in properties if n not in terms]
        if unknown:
            raise ValidationError(f"Unknown properties in {meta.label}: {', '.join(unknown)}")
        not_object = [n for n in properties if not terms[n]["importable"]]
        if not_object:
            raise ValidationError(
                f"Only object properties can be copied as relationships: {', '.join(not_object)}"
            )

        provenance = {
            "vocabulary": meta.id,
            "vocabulary_label": meta.label,
            "version": version,
        }
        result = {
            "success": True,
            "imported": [],
            "linked": [],
            "uri_renames": {},
            "skipped": [],
            "relationships": [],
            "skipped_relationships": [],
        }
        if entities:
            result.update(
                EntityImport(self._domain).import_entities(
                    source,
                    entities,
                    {},
                    source_domain=meta.label,
                    source_version=version,
                )
            )
            self._mark_provenance(result["imported"], result["relationships"], provenance)

        copied, skipped = self._copy_properties([terms[n] for n in properties], source, provenance)
        result["relationships"] = result["relationships"] + copied
        result["skipped_relationships"] = result["skipped_relationships"] + skipped
        self._bind_prefix(meta.prefix, meta.namespace)
        self._domain.clear_generated_content()
        if copied:
            self._domain.record_change(
                "properties_imported",
                entity_type="property",
                entity_ref=meta.label,
                summary=f"{len(copied)} relationships from {meta.label}",
                meta={"source_version": version, "relationships": copied},
            )
        self._domain.save()
        logger.info(
            "Vocabulary import from %s v%s: entities=%d relationships=%d skipped=%d",
            meta.label,
            version,
            len(result["imported"]),
            len(result["relationships"]),
            len(result["skipped"]) + len(skipped),
        )
        return result

    def _mark_provenance(
        self, class_names: list[str], relationship_names: list[str], provenance: dict[str, str]
    ) -> None:
        """Replace the registry-context provenance written by EntityImport with the vocabulary one."""
        classes = set(class_names)
        for cls in self._domain.get_classes():
            if cls.get("name") in classes:
                origin = cls.get("importedFrom") or {}
                cls["importedFrom"] = {**provenance, "uri": origin.get("uri", cls.get("uri", ""))}
        rels = set(relationship_names)
        for prop in self._domain.get_properties():
            if prop.get("name") in rels and not prop.get("importedFrom"):
                prop["importedFrom"] = {**provenance, "uri": prop.get("uri", "")}

    def _copy_properties(
        self,
        selected: list[dict[str, Any]],
        source: dict[str, Any],
        provenance: dict[str, str],
    ) -> tuple:
        properties = list(self._domain.get_properties())
        by_uri = {p.get("uri") for p in properties if p.get("uri")}
        names = {(p.get("name") or "").lower() for p in properties if p.get("name")}
        class_by_uri = {
            c.get("uri"): c.get("name") for c in self._domain.get_classes() if c.get("uri")
        }
        modelled = {p["name"]: p for p in source["properties"]}
        copied: list[str] = []
        skipped: list[dict[str, str]] = []
        for term in selected:
            if term["uri"] in by_uri:
                skipped.append({"name": term["name"], "reason": "exists"})
                continue
            if term["name"].lower() in names:
                skipped.append({"name": term["name"], "reason": "name_exists"})
                continue
            prop = copy.deepcopy(modelled[term["name"]])
            # Endpoints only when the declared class is here under the same IRI.
            prop["domain"] = class_by_uri.get(term["domain_uri"], "") if term["domain_uri"] else ""
            prop["range"] = class_by_uri.get(term["range_uri"], "") if term["range_uri"] else ""
            prop["domain_uri"] = term["domain_uri"] if prop["domain"] else ""
            prop["range_uri"] = term["range_uri"] if prop["range"] else ""
            prop["importedFrom"] = {**provenance, "uri": term["uri"]}
            properties.append(prop)
            by_uri.add(term["uri"])
            names.add(term["name"].lower())
            copied.append(term["name"])
        if copied:
            self._domain.ontology["properties"] = properties
        return copied, skipped

    def _bind_prefix(self, prefix: str, namespace: str) -> None:
        """Bind the vocabulary prefix for OWL export and ``prefix:localName`` display."""
        extras = self._domain.ontology.setdefault("rdf_extras", {}) or {}
        self._domain.ontology["rdf_extras"] = extras
        prefixes = extras.setdefault("prefixes", {})
        if prefix not in prefixes and namespace not in prefixes.values():
            prefixes[prefix] = namespace
