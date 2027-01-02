"""Source/target pairs of a relationship, shared by the model and OWL layers (#286).

A relationship usually links one source to one target (``domain`` / ``range``).
A reused one, such as ``dcterms:creator``, can serve several pairs: it then
carries ``usages``, an ordered list of ``{"domain": str, "range": str}``.

``usages`` exists only from two pairs up and its first entry always equals
``domain`` / ``range``, so code that knows a single pair keeps working.
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

USAGES_KEY = "usages"
# Set on the rows of :meth:`PropertyUsages.expand` that share one property.
REUSED_KEY = "reused"


def _pair(domain: Any, range_: Any) -> Dict[str, str]:
    return {"domain": str(domain or "").strip(), "range": str(range_ or "").strip()}


class PropertyUsages:
    """Read and edit the pairs of one property dict, in place."""

    @staticmethod
    def pairs(prop: Dict[str, Any]) -> List[Dict[str, str]]:
        """Every distinct pair, the ``domain`` / ``range`` one first."""
        stored = prop.get(USAGES_KEY)
        rest = stored[1:] if isinstance(stored, list) else []
        result: List[Dict[str, str]] = []
        for raw in [prop, *(item for item in rest if isinstance(item, dict))]:
            pair = _pair(raw.get("domain"), raw.get("range"))
            if (pair["domain"] or pair["range"]) and pair not in result:
                result.append(pair)
        return result

    @staticmethod
    def _store(prop: Dict[str, Any], pairs: List[Dict[str, str]]) -> None:
        first = pairs[0] if pairs else _pair("", "")
        prop["domain"], prop["range"] = first["domain"], first["range"]
        if len(pairs) > 1:
            prop[USAGES_KEY] = pairs
        else:
            prop.pop(USAGES_KEY, None)

    @staticmethod
    def normalize(prop: Dict[str, Any]) -> None:
        """Restore the invariant after an edit; single-pair properties are untouched."""
        if USAGES_KEY in prop:
            PropertyUsages._store(prop, PropertyUsages.pairs(prop))

    @staticmethod
    def add(prop: Dict[str, Any], domain: str, range_: str) -> bool:
        """Add a pair; ``False`` when the property already has it."""
        pairs, pair = PropertyUsages.pairs(prop), _pair(domain, range_)
        if pair in pairs:
            return False
        PropertyUsages._store(prop, [*pairs, pair])
        return True

    @staticmethod
    def rename_class(prop: Dict[str, Any], old: str, new: str) -> None:
        """Point every pair that uses class *old* at *new*."""
        pairs = [
            {side: new if name == old else name for side, name in pair.items()}
            for pair in PropertyUsages.pairs(prop)
        ]
        if pairs:
            PropertyUsages._store(prop, [p for i, p in enumerate(pairs) if p not in pairs[:i]])

    @staticmethod
    def remove_class(prop: Dict[str, Any], name: str) -> None:
        """Drop the pairs that use class *name*."""
        PropertyUsages._store(
            prop, [p for p in PropertyUsages.pairs(prop) if name not in p.values()]
        )

    @staticmethod
    def class_uris(
        prop: Dict[str, Any], classes: Iterable[Dict[str, Any]]
    ) -> List[Tuple[str, str]]:
        """The pairs of *prop* as (source, target) class URIs, as mappings store them."""
        uris = {c.get("name"): c.get("uri") or "" for c in classes}
        return [
            (uris.get(pair["domain"], ""), uris.get(pair["range"], ""))
            for pair in PropertyUsages.pairs(prop)
        ]

    @staticmethod
    def reused_uris(properties: Iterable[Dict[str, Any]]) -> Set[str]:
        """URIs of the relationships that link several pairs."""
        return {str(p.get("uri") or "") for p in properties if p.get(USAGES_KEY)} - {""}

    @staticmethod
    def same_mapping(
        left: Dict[str, Any], right: Dict[str, Any], reused: Iterable[str]
    ) -> bool:
        """True when two relationship mappings fill the same pair.

        The property alone identifies a mapping, except for the *reused* ones,
        which have one mapping per pair.
        """
        if left.get("property") != right.get("property"):
            return False
        return left.get("property") not in reused or all(
            (left.get(key) or "") == (right.get(key) or "")
            for key in ("source_class", "target_class")
        )

    @staticmethod
    def live_mappings(
        mappings: List[Dict[str, Any]],
        old_props: Iterable[Dict[str, Any]],
        new_props: Iterable[Dict[str, Any]],
        classes: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """*mappings* without those of pairs a reused relationship lost in an edit.

        A mapping made while the relationship had a single pair was found by its
        property alone, so its classes may be out of date: it is then moved, in
        place, to the first pair instead of being lost. An exclusion, which has
        no query, covers the whole relationship and stays.
        """
        had_several = PropertyUsages.reused_uris(old_props)
        pairs_by_uri = {
            p["uri"]: PropertyUsages.class_uris(p, classes)
            for p in new_props
            if p.get("uri") and (p.get(USAGES_KEY) or p["uri"] in had_several)
        }
        kept = []
        for mapping in mappings:
            uri = mapping.get("property")
            pairs = pairs_by_uri.get(uri)
            pair = (mapping.get("source_class") or "", mapping.get("target_class") or "")
            if pairs and pair not in pairs and mapping.get("sql_query"):
                if uri in had_several:
                    continue
                mapping["source_class"], mapping["target_class"] = pairs[0]
            kept.append(mapping)
        return kept

    @staticmethod
    def expand(properties: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """One single-pair copy per usage; single-pair properties are passed through."""
        rows: List[Dict[str, Any]] = []
        for prop in properties:
            if not prop.get(USAGES_KEY):
                rows.append(prop)
                continue
            base = {k: v for k, v in prop.items() if k != USAGES_KEY}
            rows.extend(
                {**base, **pair, REUSED_KEY: True} for pair in PropertyUsages.pairs(prop)
            )
        return rows

    @staticmethod
    def single_range_links(properties: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Expanded rows whose source has one target only.

        A source with two targets accepts either one, which a per-target
        ``sh:class`` check would reject.
        """
        rows = PropertyUsages.expand(properties)
        targets = Counter((r.get("uri"), r.get("domain")) for r in rows if r.get(REUSED_KEY))
        return [
            r for r in rows
            if not r.get(REUSED_KEY) or targets[(r.get("uri"), r.get("domain"))] == 1
        ]

    @staticmethod
    def mapping_of(
        row: Dict[str, Any],
        mappings: Iterable[Dict[str, Any]],
        classes: Iterable[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        """The mapping that fills *row*, a property or one of its expanded pairs."""
        uri = row.get("uri") or row.get("name")
        own = [m for m in mappings if m.get("property") == uri]
        if not row.get(REUSED_KEY):
            return own[0] if own else None
        pair = PropertyUsages.class_uris(row, classes)[0]
        return next(
            (m for m in own if (m.get("source_class"), m.get("target_class")) == pair), None
        )

    @staticmethod
    def is_cut_off(prop: Dict[str, Any], excluded_names: Set[str]) -> bool:
        """True when every pair of *prop* uses a class of *excluded_names*."""
        pairs = PropertyUsages.pairs(prop)
        return bool(pairs) and all(excluded_names & set(p.values()) for p in pairs)
