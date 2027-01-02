"""Copy or link entities, and the relationships between them, from another domain.

Every selected entity is either copied (mapped here) or virtual: marked
``reference`` and mapped in the source context. A virtual entity absent from
the current context is created as a reference class; a same-named local class
is converted into one. Fowler Extract Class. ``Ontology`` keeps a one-line
delegator.
"""

from __future__ import annotations

import copy
import re
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Tuple

from back.core.errors import NotFoundError, ValidationError
from back.core.logging import get_logger
from back.core.w3c.PropertyUsages import REUSED_KEY, PropertyUsages
from back.core.w3c.r2rml.InstanceIdentity import InstanceIdentity
from back.core.w3c.r2rml.R2RMLGenerator import R2RMLGenerator
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.IriAlignment import IriAlignment

if TYPE_CHECKING:
    from back.objects.session.DomainSession import DomainSession

logger = get_logger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DOMAIN_BOUND_FIELDS = (
    "datasets",
    "dataset",
    "bridges",
    "actions",
    "dashboard",
    "dashboardParams",
)

# Source fields a virtual entity shows read-only in Studio (Model, Behaviour,
# Links and attributes). Identity and provenance stay on the local class.
_MIRRORED_FIELDS = (
    "dataProperties",
    "virtualAttributes",
    "actions",
    "business_rules",
    "dataset",
    "datasets",
    "dashboard",
    "dashboardParams",
    "bridges",
    "parent",
    "parentClass",
    "description",
    "comment",
    "emoji",
)

Resolver = Callable[[str], Tuple[Optional[str], bool]]

# ``(context name, context version)``: the version a virtual entity is pinned to.
Pin = Tuple[str, str]


def _uri_base(base_uri: str) -> str:
    base = base_uri or ""
    return base if base.endswith(("#", "/")) else base + "#"


def _local_name(uri: str) -> str:
    value = uri or ""
    if "#" in value:
        return value.rsplit("#", 1)[-1]
    return value.rsplit("/", 1)[-1]


def _source_base(src_uri: str, source: Dict[str, Any]) -> str:
    base = (source.get("base_uri") or "").strip()
    if base:
        return _uri_base(base)
    value = (src_uri or "").strip()
    local = _local_name(value)
    if value and local and value.endswith(local):
        return value[: -len(local)]
    return ""


def _imported_uri(
    src_uri: str,
    name: str,
    original_name: str,
    source: Dict[str, Any],
    target_base: str,
) -> str:
    """Keep the source IRI; on rename, rewrite the local name under the source base."""
    src_uri = (src_uri or "").strip()
    name = (name or "").strip()
    original_name = (original_name or "").strip()
    if name and original_name and name != original_name:
        src_base = _source_base(src_uri, source)
        if src_base:
            return src_base + name
    if src_uri.startswith(("http://", "https://")):
        return src_uri
    return target_base + name


def _source_iri_fixes(source: Dict[str, Any]) -> Dict[str, str]:
    """``{stale: corrected}`` IRIs of the source context's own classes.

    A source class minted in another namespace (e.g. a cloned context never
    re-homed) is linked under the IRI it should have in its own Base URI.
    """
    base = (source.get("base_uri") or "").strip()
    return IriAlignment.plan(source, base) if base.startswith(("http://", "https://")) else {}


def _normalized(source: Dict[str, Any]) -> Dict[str, Any]:
    """Deep copy of *source* with top-level datatype properties folded into classes."""
    source = copy.deepcopy(source)
    ClassModel.sync_class_data_properties(source)
    return source


def _relationships(ontology: Dict[str, Any]) -> List[Dict[str, Any]]:
    names = {c.get("name") for c in ontology.get("classes") or [] if c.get("name")}
    return [
        p for p in PropertyUsages.expand(ontology.get("properties") or [])
        if p.get("name") and p.get("domain") in names and p.get("range") in names
    ]


def _source_class(source: Dict[str, Any], reference: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The class of *source* a virtual entity points at: matched by IRI, then by name."""
    uri = (reference.get("importedFrom") or {}).get("uri") or ""
    classes = [c for c in source.get("classes") or [] if c.get("name")]
    return (
        next((c for c in classes if uri and c.get("uri") == uri), None)
        or next((c for c in classes if c["name"] == reference.get("name")), None)
    )


def _virtual_ancestors(
    classes: List[Dict[str, Any]], cls: Dict[str, Any]
) -> List[Dict[str, Any]]:
    """Virtual classes up the parent chain of *cls*, nearest first."""
    by_name = {c.get("name"): c for c in classes if c.get("name")}
    chain = ClassModel.ancestor_names(classes, cls.get("name") or "")
    return [by_name[n] for n in chain if n in by_name and by_name[n].get("reference")]


def _snapshot(source: Dict[str, Any], cls: Dict[str, Any]) -> Dict[str, str]:
    """Where the source context mints the instance IRIs of *cls* (frozen at link time).

    A source class that is itself virtual is minted in the namespace of its own
    frozen snapshot (chained link: A → B → C), not in the source context's base:
    the source's R2RML uses that snapshot for the class's instances.
    """
    origin = cls.get("importedFrom") or {}
    if cls.get("reference") and origin.get("instance_base") and origin.get("segment"):
        return {"instance_base": origin["instance_base"], "segment": origin["segment"]}
    return {
        "instance_base": R2RMLGenerator.normalize_base(R2RMLGenerator.base_uri_of(source)),
        "segment": InstanceIdentity.instance_segment(source, cls),
    }


def _stale_detail(
    snap: Dict[str, Any],
    pin: Pin,
    sources: Dict[Pin, Dict[str, Any]],
) -> Optional[str]:
    """Why the snapshot *snap* is stale, or ``None`` when it still matches."""
    domain_name, version = pin
    if pin not in sources:
        return f"Could not read context '{domain_name}' version {version} to verify this virtual entity."
    source = _normalized(sources[pin])
    source_cls = next(
        (c for c in source.get("classes") or [] if c.get("uri") == snap.get("uri")),
        None,
    )
    if source_cls is None:
        return f"The entity no longer exists in context '{domain_name}' version {version}."
    current = _snapshot(source, source_cls)
    stored = {"instance_base": snap.get("instance_base"), "segment": snap.get("segment")}
    if current == stored:
        return None
    return (
        f"Context '{domain_name}' version {version} now mints instances under "
        f"{current['instance_base']}{current['segment']}/ (snapshot: "
        f"{stored['instance_base']}{stored['segment']}/). Import the entity "
        f"again in Virtual mode to refresh the snapshot."
    )


def _catalog_entity(
    cls: Dict[str, Any], target_uris: Dict[str, str], mapped_uris: set
) -> Dict[str, Any]:
    key = cls["name"].lower()
    exists = key in target_uris
    return {
        "name": cls["name"],
        "label": cls.get("label") or cls["name"],
        "emoji": cls.get("emoji") or "📦",
        "description": cls.get("description") or cls.get("comment") or "",
        "parent": cls.get("parent") or cls.get("parentClass") or "",
        "attributes": len(cls.get("dataProperties") or []),
        "exists": exists,
        "existing_mapped": exists and target_uris[key] in mapped_uris,
    }


class EntityImport:
    """Copy or link a selection of source entities into the session."""

    def __init__(self, session: "DomainSession") -> None:
        self._domain = session

    @staticmethod
    def pin_of(cls: Dict[str, Any]) -> Optional[Pin]:
        """The source version *cls* was imported from, or ``None`` for a local class."""
        origin = cls.get("importedFrom") or {}
        domain_name = origin.get("domain") or ""
        if not domain_name:
            return None
        return domain_name, str(origin.get("version") or "")

    @staticmethod
    def build_catalog(
        source: Dict[str, Any],
        target: Dict[str, Any],
        assignment: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Entities and relationships of *source*, flagged against *target* names.

        ``existing_mapped`` tells whether the same-named class of *target* already
        has an active entity mapping in *assignment* (the modal warns about it).
        """
        source = _normalized(source)
        target_uris = {
            (c.get("name") or "").lower(): c.get("uri") or c.get("name")
            for c in target.get("classes") or []
            if c.get("name")
        }
        mapped_uris = {
            e.get("ontology_class")
            for e in (assignment or {}).get("entities", [])
            if not e.get("excluded")
        }
        entities = [
            _catalog_entity(c, target_uris, mapped_uris)
            for c in source.get("classes") or []
            if c.get("name")
        ]
        relationships = [
            {"name": p["name"], "domain": p["domain"], "range": p["range"]}
            for p in _relationships(source)
        ]
        return {"entities": entities, "relationships": relationships}

    @staticmethod
    def find_matches(
        name: str, sources: List[Tuple[str, str, Dict[str, Any]]]
    ) -> List[Dict[str, Any]]:
        """Entities called *name* (case-insensitive) in each ``(domain, version, ontology)``.

        Used by Studio "Add Entity" to warn that a new name already exists in
        another context, before the user chooses to copy, link or create it.
        """
        key = (name or "").strip().lower()
        if not key:
            return []
        matches: List[Dict[str, Any]] = []
        for domain_name, version, source in sources:
            for cls in _normalized(source).get("classes") or []:
                if (cls.get("name") or "").lower() != key:
                    continue
                matches.append({
                    "domain": domain_name,
                    "version": version,
                    "name": cls["name"],
                    "label": cls.get("label") or cls["name"],
                    "emoji": cls.get("emoji") or "📦",
                    "attributes": len(cls.get("dataProperties") or []),
                })
        return matches

    @staticmethod
    def source_view(source: Dict[str, Any], reference: Dict[str, Any]) -> Dict[str, Any]:
        """What a virtual entity shows, read-only, from its source context.

        *source* is the ontology of the exact version pinned in ``importedFrom``;
        the source class is matched by IRI, then by name. Nothing is stored here:
        the fields come back for display only, with the disjoint and equivalent
        constraints the source declares on that class.
        """
        source = _normalized(source)
        src_cls = _source_class(source, reference)
        if src_cls is None:
            domain_name = (reference.get("importedFrom") or {}).get("domain") or ""
            raise NotFoundError(
                f"The entity no longer exists in context '{domain_name}'."
            )
        # Every mirrored field is returned (``None`` when the source lacks it) so
        # the panel never keeps a stale local value.
        entity = {field: copy.deepcopy(src_cls.get(field)) for field in _MIRRORED_FIELDS}
        constraints = [
            copy.deepcopy(c)
            for c in source.get("constraints") or []
            if c.get("className") == src_cls["name"]
        ]
        return {"entity": entity, "constraints": constraints}

    @staticmethod
    def virtual_parent_pins(ontology: Dict[str, Any]) -> set:
        """Pinned source versions of the virtual entities that a local class inherits from."""
        classes = (ontology or {}).get("classes") or []
        return {
            EntityImport.pin_of(v)
            for cls in classes
            if not cls.get("reference")
            for v in _virtual_ancestors(classes, cls)
        } - {None}

    @staticmethod
    def with_virtual_inheritance(
        ontology: Dict[str, Any], sources: Dict[Pin, Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Copy of *ontology* where classes inheriting from a virtual entity see its attributes.

        A virtual entity stores no attributes (its source context is the truth),
        so the stored inheritance carries nothing down. Each non-virtual class
        gets the source attributes of its virtual ancestors, flagged
        ``inherited`` / ``inheritedFrom`` like any inherited attribute. ``sources``
        maps each pinned ``(context, version)`` to its ontology; an unreadable
        source leaves its descendants untouched. *ontology* is not mutated.
        """
        classes = (ontology or {}).get("classes") or []
        normalized = {pin: _normalized(src) for pin, src in sources.items()}
        out_classes: List[Dict[str, Any]] = []
        for cls in classes:
            extra = [] if cls.get("reference") else EntityImport._source_attributes(
                classes, cls, normalized
            )
            if extra:
                cls = {**cls, "dataProperties": [*(cls.get("dataProperties") or []), *extra]}
            out_classes.append(cls)
        return {**ontology, "classes": out_classes}

    @staticmethod
    def reference_pins(ontology: Dict[str, Any]) -> set:
        """Pinned source versions that the ontology's virtual entities are mapped in."""
        return {
            EntityImport.pin_of(cls)
            for cls in (ontology or {}).get("classes") or []
            if cls.get("reference") and not cls.get("excluded")
        } - {None}

    @staticmethod
    def with_virtual_attributes(
        ontology: Dict[str, Any], sources: Dict[Pin, Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Copy of *ontology* where each virtual entity lists its source attributes.

        Business rules read a virtual entity's attributes, so the rule engines
        and the rule editor see them as its ``dataProperties``, flagged
        ``virtual`` with their ``fromContext``. Nothing is stored: the attributes
        come from the pinned source version read at call time. A source that
        cannot be read contributes nothing. *ontology* is not mutated.
        """
        classes = (ontology or {}).get("classes") or []
        normalized = {pin: _normalized(src) for pin, src in sources.items()}
        out_classes: List[Dict[str, Any]] = []
        for cls in classes:
            extra = (
                EntityImport._reference_attributes(cls, normalized)
                if cls.get("reference") and not cls.get("excluded")
                else []
            )
            if extra:
                cls = {**cls, "dataProperties": [*(cls.get("dataProperties") or []), *extra]}
            out_classes.append(cls)
        return {**ontology, "classes": out_classes}

    @staticmethod
    def _reference_attributes(
        reference: Dict[str, Any], sources: Dict[Pin, Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Source attributes of a virtual entity that its stored class does not carry."""
        pin = EntityImport.pin_of(reference)
        source = sources.get(pin) if pin else None
        src_cls = _source_class(source, reference) if source else None
        seen = {p.get("name") for p in reference.get("dataProperties") or []}
        added: List[Dict[str, Any]] = []
        for prop in (src_cls or {}).get("dataProperties") or []:
            name = prop.get("name")
            if not name or name in seen:
                continue
            seen.add(name)
            added.append({**copy.deepcopy(prop), "virtual": True, "fromContext": pin[0]})
        return added

    @staticmethod
    def _source_attributes(
        classes: List[Dict[str, Any]],
        cls: Dict[str, Any],
        sources: Dict[Pin, Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Attributes *cls* inherits from its virtual ancestors and does not carry yet."""
        seen = {p.get("name") for p in cls.get("dataProperties") or []}
        added: List[Dict[str, Any]] = []
        for virtual in reversed(_virtual_ancestors(classes, cls)):
            pin = EntityImport.pin_of(virtual)
            source = sources.get(pin) if pin else None
            src_cls = _source_class(source, virtual) if source else None
            for prop in (src_cls or {}).get("dataProperties") or []:
                name = prop.get("name")
                if not name or name in seen:
                    continue
                seen.add(name)
                added.append({
                    "name": name,
                    "localName": prop.get("localName", name),
                    "label": prop.get("label", name),
                    "uri": prop.get("uri", ""),
                    "inherited": True,
                    "inheritedFrom": virtual["name"],
                    # The local virtual class holds no list to resolve from.
                    **ClassModel.enum_fields(prop),
                })
        return added

    @staticmethod
    def snapshot_warnings(
        ontology: Dict[str, Any], sources: Dict[Pin, Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Diagnostics rows for virtual entities whose source snapshot went stale.

        ``sources`` maps each pinned ``(context, version)`` to its ontology. A
        virtual entity is reported when its frozen ``importedFrom`` snapshot
        (instance base and segment) no longer matches what its pinned version
        mints, when the source entity is gone, or when that version was not
        readable.
        """
        rows: List[Dict[str, Any]] = []
        for cls in (ontology or {}).get("classes") or []:
            pin = EntityImport.pin_of(cls)
            if not cls.get("reference") or pin is None:
                continue
            snap = cls.get("importedFrom") or {}
            domain_name = pin[0]
            detail = _stale_detail(snap, pin, sources)
            if detail is None:
                continue
            rows.append(
                {
                    "ontology_class": cls.get("uri") or cls.get("name") or "",
                    "label": cls.get("label") or cls.get("name") or "",
                    "source": f"Virtual: {domain_name}",
                    "available_columns": [],
                    "row_count": None,
                    "status": "warning",
                    "checks": [
                        {"check": "reference_snapshot", "status": "warning", "detail": detail}
                    ],
                }
            )
        return rows

    def import_entities(
        self,
        source: Dict[str, Any],
        names: List[str],
        renames: Dict[str, str],
        *,
        source_domain: str,
        source_version: str,
        links: Iterable[str] = (),
    ) -> Dict[str, Any]:
        """Copy *names* and make *links* virtual (plus resolvable relationships)."""
        s = self._domain
        source = _normalized(source)
        names = list(dict.fromkeys(names))
        links = list(dict.fromkeys(links or []))
        source_by_name = {c["name"]: c for c in source.get("classes") or [] if c.get("name")}
        self._validate_selection(names, links, renames or {}, source_by_name)

        classes = list(s.get_classes())
        properties = list(s.get_properties())
        existing = {c["name"].lower(): c["name"] for c in classes if c.get("name")}
        renames = {k: (v or "").strip() for k, v in (renames or {}).items() if k in names}
        self._validate_renames(renames, existing)
        base = _uri_base(s.ontology.get("base_uri") or "")
        resolve = self._resolver(renames, existing, set(names) | set(links))
        linked, uri_renames = self._link_classes(
            links, source_by_name, source, existing, classes,
            base, resolve, source_domain, source_version,
        )
        imported, skipped = self._import_classes(
            names, source_by_name, source, base, resolve,
            source_domain, source_version, classes,
        )
        relationships, skipped_relationships = self._import_relationships(
            source, base, resolve, properties, set(names) | set(links),
        )

        if imported or linked or relationships:
            s.ontology["classes"] = classes
            s.ontology["properties"] = properties
            IriAlignment.apply_renames(s, uri_renames)
            s.clear_generated_content()
            s.record_change(
                "entities_imported",
                entity_type="class",
                entity_ref=source_domain,
                summary=(
                    f"{len(imported)} entities, {len(linked)} links, "
                    f"{len(relationships)} relationships from {source_domain}"
                ),
                meta={
                    "source_version": source_version,
                    "entities": imported,
                    "linked": linked,
                    "uri_renames": uri_renames,
                    "relationships": relationships,
                },
            )
            s.save()
        logger.info(
            "Entity import from %s v%s: imported=%d linked=%d skipped=%d relationships=%d",
            source_domain, source_version, len(imported), len(linked),
            len(skipped), len(relationships),
        )
        return {
            "success": True,
            "imported": imported,
            "linked": linked,
            "uri_renames": uri_renames,
            "skipped": skipped,
            "relationships": relationships,
            "skipped_relationships": skipped_relationships,
        }

    def unlink_reference(self, name: str) -> Dict[str, Any]:
        """Turn a linked class back into a local one; its provenance is kept."""
        s = self._domain
        classes = list(s.get_classes())
        cls = next((c for c in classes if c.get("name") == name), None)
        if cls is None:
            raise NotFoundError(f'Unknown entity "{name}"')
        if not cls.get("reference"):
            raise ValidationError(f'"{name}" is not linked to another context')
        source = (cls.get("importedFrom") or {}).get("domain", "")
        cls.pop("reference", None)
        s.ontology["classes"] = classes
        s.clear_generated_content()
        s.record_change(
            "entity_unlinked",
            entity_type="class",
            entity_ref=cls.get("uri", ""),
            summary=f"{name} unlinked from {source or 'another context'}",
        )
        s.save()
        return {"success": True, "name": name}

    def repin_reference(
        self, name: str, source: Dict[str, Any], target_version: str
    ) -> Dict[str, Any]:
        """Retarget a virtual entity to *target_version* of its source context."""
        s = self._domain
        classes = list(s.get_classes())
        cls = next((c for c in classes if c.get("name") == name), None)
        if cls is None:
            raise NotFoundError(f'Unknown entity "{name}"')
        if not cls.get("reference"):
            raise ValidationError(f'"{name}" is not a virtual entity')
        origin = dict(cls.get("importedFrom") or {})
        source_domain = origin.get("domain", "")
        if not source_domain:
            raise ValidationError(f'"{name}" has no source context')
        norm_source = _normalized(source)
        src_cls = _source_class(norm_source, cls)
        if src_cls is None:
            raise ValidationError(
                f'Entity "{name}" does not exist in {source_domain} v{target_version}'
            )
        origin["version"] = target_version
        if src_cls.get("uri"):
            origin["uri"] = src_cls["uri"]
        origin.update(_snapshot(norm_source, src_cls))
        cls["importedFrom"] = origin
        s.ontology["classes"] = classes
        s.clear_generated_content()
        s.record_change(
            "entity_repinned",
            entity_type="class",
            entity_ref=cls.get("uri", ""),
            summary=f"{name} repinned to {source_domain} v{target_version}",
        )
        s.save()
        return {
            "success": True,
            "name": name,
            "domain": source_domain,
            "version": target_version,
            "importedFrom": origin,
        }

    @staticmethod
    def _validate_selection(
        names: List[str],
        links: List[str],
        renames: Dict[str, str],
        source_by_name: Dict[str, Dict[str, Any]],
    ) -> None:
        unknown = [n for n in names + links if n not in source_by_name]
        if unknown:
            raise ValidationError(f"Unknown entities in source context: {', '.join(unknown)}")
        both = sorted(set(names) & set(links))
        if both:
            raise ValidationError(f"Entities cannot be copied and linked at once: {', '.join(both)}")
        renamed_links = sorted(set(links) & set(renames))
        if renamed_links:
            raise ValidationError(f"Linked entities cannot be renamed: {', '.join(renamed_links)}")

    @staticmethod
    def _link_classes(
        links: List[str],
        source_by_name: Dict[str, Dict[str, Any]],
        source: Dict[str, Any],
        existing: Dict[str, str],
        classes: List[Dict[str, Any]],
        base: str,
        resolve: Resolver,
        source_domain: str,
        source_version: str,
    ) -> Tuple[List[str], Dict[str, str]]:
        """Make each virtual entity a reference class: convert the same-named local class,
        or create it from the source entity when this context does not have it.

        A converted class takes the source class IRI so both contexts name the
        class alike. Returns the linked names and the ``{old: new}`` IRI renames
        the caller must propagate to every reference (mappings, constraints, ...).
        """
        by_name = {c["name"]: c for c in classes if c.get("name")}
        linked: List[str] = []
        renames: Dict[str, str] = {}
        fixes = _source_iri_fixes(source)
        for name in links:
            src = source_by_name[name]
            if src.get("uri") in fixes:
                src = {**src, "uri": fixes[src["uri"]]}
            local = by_name.get(existing.get(name.lower()))
            if local is None:
                local = EntityImport._copy_class(
                    src, name, source, base, resolve, source_domain, source_version
                )
                classes.append(local)
            else:
                renames.update(EntityImport._adopt_source_uri(local, src, classes))
            local["reference"] = True
            local["importedFrom"] = {
                "domain": source_domain,
                "version": source_version,
                "uri": src.get("uri", ""),
                **_snapshot(source, src),
            }
            linked.append(local["name"])
        return linked, renames

    @staticmethod
    def _adopt_source_uri(
        local: Dict[str, Any], src: Dict[str, Any], classes: List[Dict[str, Any]]
    ) -> Dict[str, str]:
        """Give *local* the IRI of *src*; ``{old: new}`` when it changed, else ``{}``.

        Kept as is when the source has no absolute IRI or when another local
        class already owns it (two classes must never share an IRI).
        """
        new_uri = (src.get("uri") or "").strip()
        old_uri = local.get("uri") or ""
        if not new_uri.startswith(("http://", "https://")) or new_uri == old_uri:
            return {}
        if any(c is not local and c.get("uri") == new_uri for c in classes):
            return {}
        local["uri"] = new_uri
        return {old_uri: new_uri} if old_uri else {}

    def _resolver(
        self, renames: Dict[str, str], existing: Dict[str, str], selected: set
    ) -> Resolver:
        """Name of each endpoint and whether this import creates it (existing ones are reused)."""
        def resolve(name: str) -> Tuple[Optional[str], bool]:
            if name in renames:
                return renames[name], True
            if name.lower() in existing:
                return existing[name.lower()], False
            if name in selected:
                return name, True
            return None, False

        return resolve

    def _import_classes(
        self,
        names: List[str],
        source_by_name: Dict[str, Dict[str, Any]],
        source: Dict[str, Any],
        base: str,
        resolve: Resolver,
        source_domain: str,
        source_version: str,
        classes: List[Dict[str, Any]],
    ) -> Tuple[List[str], List[Dict[str, str]]]:
        imported: List[str] = []
        skipped: List[Dict[str, str]] = []
        for name in names:
            new_name, is_new = resolve(name)
            if not is_new:
                skipped.append({"name": name, "reason": "exists"})
                continue
            classes.append(self._copy_class(
                source_by_name[name],
                new_name,
                source,
                base,
                resolve,
                source_domain,
                source_version,
            ))
            imported.append(new_name)
        return imported, skipped

    @staticmethod
    def _import_relationships(
        source: Dict[str, Any],
        base: str,
        resolve: Resolver,
        properties: List[Dict[str, Any]],
        selected: set,
    ) -> Tuple[List[str], List[Dict[str, str]]]:
        """Import the source relationships between entities selected in this import.

        Both endpoints must be in *selected*: a local class that merely shares
        its name with an endpoint does not bring the relationship along. At least
        one endpoint must be new (copied or linked) so nothing is duplicated when
        both already exist.
        """
        used_names = {p.get("name") for p in properties if p.get("name")}
        relationships: List[str] = []
        skipped_relationships: List[Dict[str, str]] = []
        for prop in _relationships(source):
            if prop["domain"] not in selected or prop["range"] not in selected:
                continue
            domain, domain_new = resolve(prop["domain"])
            range_, range_new = resolve(prop["range"])
            if not domain or not range_ or not (domain_new or range_new):
                continue
            uri = _imported_uri(prop.get("uri", ""), prop["name"], prop["name"], source, base)
            shared = next((p for p in properties if uri and p.get("uri") == uri), None)
            if shared and prop.get(REUSED_KEY):
                if PropertyUsages.add(shared, domain, range_) and prop["name"] not in relationships:
                    relationships.append(prop["name"])
                continue
            if prop["name"] in used_names:
                skipped_relationships.append({"name": prop["name"], "reason": "name_exists"})
                continue
            new_prop = copy.deepcopy(prop)
            new_prop.pop(REUSED_KEY, None)
            new_prop.update(domain=domain, range=range_, uri=uri)
            properties.append(new_prop)
            used_names.add(prop["name"])
            relationships.append(prop["name"])
        return relationships, skipped_relationships

    @staticmethod
    def _validate_renames(renames: Dict[str, str], existing: Dict[str, str]) -> None:
        seen = set()
        for source_name, new_name in renames.items():
            key = new_name.lower()
            if not _NAME_RE.match(new_name):
                raise ValidationError(f'Invalid name "{new_name}" for {source_name}')
            if key in existing or key in seen:
                raise ValidationError(f'An entity named "{new_name}" already exists')
            seen.add(key)

    @staticmethod
    def _copy_class(
        src: Dict[str, Any],
        new_name: str,
        source: Dict[str, Any],
        base: str,
        resolve: Resolver,
        source_domain: str,
        source_version: str,
    ) -> Dict[str, Any]:
        cls = copy.deepcopy(src)
        for field in _DOMAIN_BOUND_FIELDS:
            cls.pop(field, None)
        cls.pop("parentClass", None)
        if cls.get("label") in (None, "", src["name"]):
            cls["label"] = new_name
        cls["name"] = new_name
        cls["localName"] = new_name
        cls["uri"] = _imported_uri(src.get("uri", ""), new_name, src["name"], source, base)
        parent = src.get("parent") or src.get("parentClass") or ""
        cls["parent"] = (resolve(parent)[0] or "") if parent else ""
        for attr in cls.get("dataProperties") or []:
            if attr.get("name"):
                attr["uri"] = _imported_uri(
                    attr.get("uri", ""), attr["name"], attr["name"], source, base
                )
        cls["importedFrom"] = {
            "domain": source_domain,
            "version": source_version,
            "uri": src.get("uri", ""),
        }
        return cls
