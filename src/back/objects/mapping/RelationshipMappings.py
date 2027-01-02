"""Relationship mapping store extracted from :class:`Mapping`.

A relationship has one mapping, except a reused one that links several
source/target pairs: it then has one mapping per pair (#286).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional, Tuple

from back.core.w3c.PropertyUsages import PropertyUsages

if TYPE_CHECKING:
    from back.objects.session.DomainSession import DomainSession


class RelationshipMappings:
    """Edit the relationship mappings of the current domain session."""

    def __init__(self, domain: "DomainSession") -> None:
        self._domain = domain

    def _reused(self) -> set:
        return PropertyUsages.reused_uris(self._domain.get_properties())

    def upsert(self, new: Dict[str, Any]) -> Tuple[bool, Dict[str, Any]]:
        """Add *new*, or replace the mapping of the same pair. Saves the session.

        Excluding covers the whole relationship, so a new pair inherits it.
        """
        domain = self._domain
        mappings = domain.get_relationship_mappings()
        reused = self._reused()
        if "excluded" not in new and any(
            m.get("excluded") for m in mappings if m.get("property") == new["property"]
        ):
            new["excluded"] = True
        index = self._find(mappings, new, reused)
        old = dict(mappings[index]) if index is not None else {}
        if index is None:
            mappings.append(new)
        else:
            mappings[index] = new

        domain.assignment["relationships"] = mappings
        domain.clear_generated_content()
        meta = domain.diff_meta(old, new)
        was_update = index is not None
        if not was_update or meta:
            self._record("updated" if was_update else "added", new, reused, meta)
        domain.save()
        return was_update, new

    def delete(self, property_uri: str, source_class: str = "", target_class: str = "") -> bool:
        """Delete the mapping of one pair, or of the whole relationship without a pair."""
        domain = self._domain
        target = {
            "property": property_uri, "source_class": source_class, "target_class": target_class,
        }
        reused = self._reused() if source_class or target_class else set()
        mappings = domain.get_relationship_mappings()
        kept = [m for m in mappings if not PropertyUsages.same_mapping(m, target, reused)]
        if len(kept) == len(mappings):
            return False
        domain.assignment["relationships"] = kept
        domain.clear_generated_content()
        self._record("removed", target, reused, None)
        domain.save()
        return True

    def set_excluded(self, uris: Iterable[str], excluded: bool) -> None:
        """Exclude or include whole relationships, every pair included."""
        entries = self._domain.assignment.setdefault("relationships", [])
        for uri in uris:
            own = [m for m in entries if m.get("property") == uri]
            for mapping in own:
                if excluded:
                    mapping["excluded"] = True
                else:
                    mapping.pop("excluded", None)
            if excluded and not own:
                entries.append({"property": uri, "excluded": True})

    def by_ref(self, mappings: Optional[List[Dict[str, Any]]]) -> Dict[str, Dict[str, Any]]:
        """*mappings* keyed by the reference the change log uses for them."""
        reused = self._reused()
        return {self._ref(m, reused): m for m in mappings or [] if m.get("property")}

    @staticmethod
    def merge(
        existing: List[Dict[str, Any]],
        incoming: List[Dict[str, Any]],
        ontology: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Upsert Auto-Map results, preserving an existing ``excluded`` flag.

        Auto-Map only knows the first pair of a relationship, so its result
        never replaces the mapping of another pair.
        """
        ontology = ontology or {}
        properties = ontology.get("properties") or []
        reused = PropertyUsages.reused_uris(properties)
        merged = list(existing)
        for new in incoming:
            uri = new.get("property", "")
            if uri in reused:
                prop = next(p for p in properties if p.get("uri") == uri)
                new["source_class"], new["target_class"] = PropertyUsages.class_uris(
                    prop, ontology.get("classes") or []
                )[0]
            index = RelationshipMappings._find(merged, new, reused)
            if index is None:
                merged.append(new)
                continue
            if merged[index].get("excluded") and "excluded" not in new:
                new["excluded"] = True
            merged[index] = new
        return merged

    @staticmethod
    def _find(
        mappings: List[Dict[str, Any]], wanted: Dict[str, Any], reused: Iterable[str]
    ) -> Optional[int]:
        return next(
            (i for i, m in enumerate(mappings) if PropertyUsages.same_mapping(m, wanted, reused)),
            None,
        )

    @staticmethod
    def _ref(mapping: Dict[str, Any], reused: Iterable[str]) -> str:
        uri = mapping.get("property", "")
        if uri not in reused:
            return uri
        return f"{uri} ({mapping.get('source_class', '')} -> {mapping.get('target_class', '')})"

    def _record(
        self, verb: str, mapping: Dict[str, Any], reused: Iterable[str], meta: Optional[Dict]
    ) -> None:
        ref = self._ref(mapping, reused)
        self._domain.record_change(
            f"mapping_relationship_{verb}",
            entity_type="mapping_relationship",
            entity_ref=ref,
            summary=ref,
            **({} if meta is None else {"meta": meta}),
        )
