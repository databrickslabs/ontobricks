"""Every entity of every context, grouped by concept (Semantic > Entities)."""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional

ROLE_DEFINED = "defined"
ROLE_COPIED = "copied"
ROLE_LINKED = "linked"

KIND_SHARED = "shared"
KIND_PARTIAL = "partial"
KIND_HOMONYM = "homonym"
KIND_UNIQUE = "unique"

_KINDS = (KIND_SHARED, KIND_PARTIAL, KIND_HOMONYM, KIND_UNIQUE)

DEFAULT_EMOJI = "📦"


class EntityAtlas:
    """Group the entities of several contexts by name and tell how they relate.

    Pure: the caller reads the ontologies and keeps only the contexts the user
    may see. Entities whose names differ only by case or separators are the same
    concept. A concept found in several contexts is ``shared`` when a link, a
    copy, a bridge or a common IRI ties all of them together, ``partial`` when only
    some are tied, and a ``homonym`` when every context defines it on its own.
    """

    @staticmethod
    def build(contexts: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
        """Return ``{contexts, entities, summary}``.

        *contexts* are the rows of ``RegistryStore.list_latest_ontologies``
        (``name``, ``version``, ``status``, ``ontology.classes``). A link to a
        context that is not in *contexts* is reported without its name.
        """
        rows = sorted(contexts, key=lambda row: str(row["name"]).lower())
        visible = {row["name"] for row in rows}
        groups: Dict[str, List[Dict[str, Any]]] = {}
        context_map: Dict[str, Dict[str, Any]] = {}
        context_keys: Dict[str, set[str]] = {}
        for row in rows:
            classes = [
                cls
                for cls in (row.get("ontology") or {}).get("classes") or []
                if cls.get("name")
            ]
            version = str(row.get("version") or "")
            status = row.get("status") or ""
            entry = context_map.setdefault(
                row["name"],
                {
                    "name": row["name"],
                    "version": version,
                    "status": status,
                    "entity_count": 0,
                    "version_count": 0,
                    "versions": [],
                },
            )
            entry["versions"].append(
                {"version": version, "status": status, "entity_count": len(classes)}
            )
            entry["version_count"] = len(entry["versions"])
            seen_keys = context_keys.setdefault(row["name"], set())
            for cls in classes:
                key = EntityAtlas.key(cls["name"])
                seen_keys.add(key)
                groups.setdefault(key, []).append(
                    EntityAtlas._occurrence(row["name"], cls, version, status)
                )
            entry["entity_count"] = len(seen_keys)

        context_views = list(context_map.values())

        entities = [EntityAtlas._entity(key, found, visible) for key, found in groups.items()]
        entities.sort(key=lambda e: (-len(e["contexts"]), e["label"].lower()))
        kinds = [entity["kind"] for entity in entities]
        return {
            "contexts": context_views,
            "entities": entities,
            "summary": {
                "contexts": len(context_views),
                "entities": len(entities),
                **{kind: kinds.count(kind) for kind in _KINDS},
            },
        }

    @staticmethod
    def key(name: str) -> str:
        """Identity of a concept: its name without case nor separators."""
        lowered = str(name).strip().lower()
        return "".join(char for char in lowered if char.isalnum()) or lowered

    @staticmethod
    def _occurrence(
        context: str, cls: Dict[str, Any], version: str = "", status: str = ""
    ) -> Dict[str, Any]:
        imported = cls.get("importedFrom") or {}
        source = imported.get("domain") or ""
        role = ROLE_DEFINED
        if source:
            role = ROLE_LINKED if cls.get("reference") else ROLE_COPIED
        return {
            "context": context,
            "version": version,
            "status": status,
            "name": cls["name"],
            "label": cls.get("label") or cls["name"],
            "emoji": cls.get("emoji") or DEFAULT_EMOJI,
            "description": cls.get("description") or cls.get("comment") or "",
            "uri": cls.get("uri") or "",
            "parent": cls.get("parent") or "",
            "role": role,
            "origin": {"context": source, "version": str(imported.get("version") or "")}
            if source
            else None,
            "origin_uri": imported.get("uri") or "",
            "attributes": sorted(
                {p["name"] for p in cls.get("dataProperties") or [] if p.get("name")},
                key=str.lower,
            ),
            "bridges": [
                {
                    "context": b.get("target_domain") or b.get("target_project") or "",
                    "entity": b.get("target_class_name") or "",
                }
                for b in cls.get("bridges") or []
            ],
        }

    @staticmethod
    def _entity(
        key: str, occurrences: List[Dict[str, Any]], visible: set[str]
    ) -> Dict[str, Any]:
        names = list(dict.fromkeys(o["context"] for o in occurrences))
        definitions = EntityAtlas._definitions(key, occurrences)
        if len(names) == 1:
            kind = KIND_UNIQUE
        elif len(definitions) == 1:
            kind = KIND_SHARED
        else:
            kind = KIND_HOMONYM if len(definitions) == len(names) else KIND_PARTIAL
        # The definition speaks for the concept; a linked entity stores little.
        main = next((o for o in occurrences if o["role"] == ROLE_DEFINED), occurrences[0])
        return {
            "key": key,
            "name": main["name"],
            "label": main["label"],
            "emoji": main["emoji"],
            "description": main["description"]
            or next((o["description"] for o in occurrences if o["description"]), ""),
            "kind": kind,
            "contexts": names,
            "definitions": definitions,
            "attributes": EntityAtlas._attributes(occurrences),
            "occurrences": [EntityAtlas._public(o, visible) for o in occurrences],
        }

    @staticmethod
    def _definitions(key: str, occurrences: List[Dict[str, Any]]) -> List[List[str]]:
        """Contexts grouped by common definition, largest group first.

        A link, a copy, a bridge or a common IRI ties two contexts together.
        """
        parent: Dict[str, str] = {}

        def root(node: str) -> str:
            parent.setdefault(node, node)
            while parent[node] != node:
                node = parent[node]
            return node

        def join(left: str, right: str) -> None:
            parent[root(left)] = root(right)

        for occ in occurrences:
            node = f"context:{occ['context']}"
            root(node)
            if occ["origin"]:
                join(node, f"context:{occ['origin']['context']}")
            for uri in (occ["uri"], occ["origin_uri"]):
                if uri:
                    join(node, f"uri:{uri}")
            for bridge in occ["bridges"]:
                if bridge["context"] and EntityAtlas.key(bridge["entity"]) == key:
                    join(node, f"context:{bridge['context']}")
        groups: Dict[str, List[str]] = {}
        for name in dict.fromkeys(o["context"] for o in occurrences):
            groups.setdefault(root(f"context:{name}"), []).append(name)
        return sorted(groups.values(), key=lambda names: (-len(names), names))

    @staticmethod
    def _attributes(occurrences: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Attributes of the concept with the contexts that declare each, most common first."""
        found: Dict[str, Dict[str, Any]] = {}
        for occ in occurrences:
            for name in occ["attributes"]:
                entry = found.setdefault(EntityAtlas.key(name), {"name": name, "contexts": []})
                if occ["context"] not in entry["contexts"]:
                    entry["contexts"].append(occ["context"])
        return sorted(found.values(), key=lambda a: (-len(a["contexts"]), a["name"].lower()))

    @staticmethod
    def _public(occ: Dict[str, Any], visible: set[str]) -> Dict[str, Any]:
        """The occurrence as sent to the browser, without the names of hidden contexts."""
        origin: Optional[Dict[str, Any]] = occ["origin"]
        if origin and origin["context"] not in visible:
            origin = None
        public = {k: v for k, v in occ.items() if k not in ("origin", "origin_uri", "bridges")}
        return {
            **public,
            "origin": origin,
            "bridges": [b for b in occ["bridges"] if b["context"] in visible],
        }
