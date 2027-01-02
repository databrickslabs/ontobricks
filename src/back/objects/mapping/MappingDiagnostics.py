"""Mapping diagnostics: SQL column checks, entity/relationship cross-references, and live probes."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Tuple

from back.core.helpers.SQLHelpers import SQLHelpers
from back.core.w3c.PropertyUsages import PropertyUsages
from back.core.w3c.r2rml.InstanceIdentity import InstanceIdentity
from back.core.w3c.rdf_utils import uri_local_name
from back.objects.mapping.AllowedValueProbe import AllowedValueProbe
from back.objects.ontology.ReferenceClass import ReferenceClass

if TYPE_CHECKING:
    from back.objects.mapping.Mapping import Mapping


def _source_sql_checks(
    source: str, sql_query: str, *, empty_detail: str, ok_detail: str
) -> List[Dict[str, str]]:
    """Source-defined check plus illegal collapsed Unity Catalog FQN quoting."""
    if source:
        checks = [{"check": "source", "status": "ok", "detail": ok_detail}]
    else:
        checks = [{"check": "source", "status": "error", "detail": empty_detail}]
    quoting = SQLHelpers.collapsed_uc_fqn_check(sql_query)
    if quoting:
        checks.append(quoting)
    return checks


class MappingDiagnostics:
    """Comprehensive validation for entity and relationship mappings."""

    def __init__(self, mapping: Mapping) -> None:
        """Bind diagnostics to a ``Mapping`` instance."""
        self._mapping = mapping

    def run(self, *, client: Any = None) -> Dict[str, Any]:
        """Run comprehensive validation on all entity and relationship mappings.

        Checks column existence in source SQL, entity-relationship
        cross-references, ontology consistency, and — when *client* is
        provided — verifies that the app's SQL principal has SELECT on
        every distinct source table referenced by the mapping. Row counts
        are recorded on each item; an empty source is a warning, a
        successful query with rows is not treated as an issue.
        """
        domain = self._mapping._domain
        ontology = domain.ontology or {}
        assignment = domain.assignment or {}

        ont_index = self._build_ontology_index(ontology)
        entities = assignment.get("entities", [])
        relationships = assignment.get("relationships", [])
        entity_lookup = self._build_entity_lookup(entities)

        active_entities = [e for e in entities if not e.get("excluded")]
        # A relationship whose source *or* target entity has been excluded is
        # itself implicitly excluded — flagging it as a "missing entity" error
        # would be misleading because the user deliberately dropped that side.
        excluded_lookup = self._index_entities_by_alias(
            [e for e in entities if e.get("excluded")]
        )
        active_rels = [
            r
            for r in relationships
            if not r.get("excluded")
            and not self._references_excluded_entity(r, excluded_lookup)
        ]

        entity_results = [
            self._diagnose_entity(ent, ont_index) for ent in active_entities
        ]
        InstanceIdentity.flag_collisions(ontology, active_entities, entity_results)
        rel_results = [
            self._diagnose_relationship(rel, entity_lookup, ont_index)
            for rel in active_rels
        ]

        if client is not None:
            self._apply_live_warehouse_checks(
                client, active_entities, entity_results, active_rels, rel_results
            )

        permission_section = self._mapping._run_permission_checks(client)
        return self._build_report(entity_results, rel_results, permission_section)

    def _apply_live_warehouse_checks(
        self,
        client: Any,
        active_entities: List[Dict[str, Any]],
        entity_results: List[Dict[str, Any]],
        active_rels: List[Dict[str, Any]],
        rel_results: List[Dict[str, Any]],
    ) -> None:
        """Probe each SQL query for row presence and live schema drift."""
        live_columns = self._mapping._fetch_live_columns(client)
        self._apply_item_probes(
            client,
            active_entities,
            entity_results,
            lambda ent: self._mapping._entity_drift_checks(ent, live_columns),
        )
        AllowedValueProbe(self._mapping._domain.ontology or {}).apply(
            client, active_entities, entity_results
        )
        for result in entity_results:
            result["status"] = self._aggregate_status(result["checks"])
        self._apply_item_probes(
            client,
            active_rels,
            rel_results,
            lambda rel: self._mapping._relationship_drift_checks(rel, live_columns),
        )

    def _apply_item_probes(
        self,
        client: Any,
        items: List[Dict[str, Any]],
        results: List[Dict[str, Any]],
        drift_fn: Any,
    ) -> None:
        """Attach row-count probes and drift checks to each item result."""
        for item, result in zip(items, results):
            sql = (item.get("sql_query") or "").strip()
            if sql:
                data_check, count = self._probe_query_rows(sql, client)
                result["row_count"] = count
                # Rows present is informational (row_count badge), not an issue.
                if data_check["status"] != "ok":
                    result["checks"].append(data_check)
            result["checks"].extend(drift_fn(item))
            result["status"] = self._aggregate_status(result["checks"])

    @staticmethod
    def _build_report(
        entity_results: List[Dict[str, Any]],
        rel_results: List[Dict[str, Any]],
        permission_section: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Aggregate entity, relationship, and permission diagnostic results."""
        perm_checks = permission_section["checks"]
        perm_summary = permission_section["summary"]

        def _count(status: str) -> int:
            return (
                sum(1 for e in entity_results if e["status"] == status)
                + sum(1 for r in rel_results if r["status"] == status)
                + perm_summary[{"ok": "ok", "warning": "warnings", "error": "errors"}[status]]
            )

        return {
            "success": True,
            "entities": entity_results,
            "relationships": rel_results,
            "permissions": perm_checks,
            "summary": {
                "total": len(entity_results) + len(rel_results) + len(perm_checks),
                "ok": _count("ok"),
                "warnings": _count("warning"),
                "errors": _count("error"),
            },
        }

    @classmethod
    def _references_excluded_entity(
        cls, rel: Dict[str, Any], excluded_lookup: Dict[str, Dict]
    ) -> bool:
        """Return ``True`` when *rel*'s source or target resolves to an excluded entity."""
        if not excluded_lookup:
            return False
        src = cls._resolve_entity(
            excluded_lookup,
            rel.get("source_class", ""),
            rel.get("source_class_label", ""),
        )
        tgt = cls._resolve_entity(
            excluded_lookup,
            rel.get("target_class", ""),
            rel.get("target_class_label", ""),
        )
        return bool(src or tgt)

    @staticmethod
    def _probe_query_rows(
        sql_query: str, client: Any
    ) -> Tuple[Dict[str, str], Optional[int]]:
        """Run ``COUNT(*)`` over *sql_query* and report row presence + count."""
        try:
            probe = SQLHelpers.probe_source(sql_query)
            rows = client.execute_query(
                f"SELECT COUNT(*) AS cnt FROM ({probe}) AS _diag_count"
            )
            count = 0
            if rows:
                first = rows[0]
                value = (
                    next(iter(first.values()))
                    if isinstance(first, dict)
                    else first[0]
                )
                count = int(value) if value is not None else 0
            if count > 0:
                return (
                    {
                        "check": "has_data",
                        "status": "ok",
                        "detail": f"Query returns {count:,} row(s)",
                    },
                    count,
                )
            return (
                {
                    "check": "has_data",
                    "status": "warning",
                    "detail": "Query returns no rows — source table may be empty",
                },
                0,
            )
        except Exception as exc:  # noqa: BLE001
            return (
                {
                    "check": "has_data",
                    "status": "error",
                    "detail": f"Query execution failed: {exc}",
                },
                None,
            )

    @staticmethod
    def _build_ontology_index(ontology: Dict[str, Any]) -> Dict[str, Dict]:
        """Build URI- and name-keyed lookup tables for classes and properties."""
        return {
            "classes": {
                c.get("uri", ""): c
                for c in ontology.get("classes", [])
                if c.get("uri")
            },
            "class_names": {
                c.get("name", ""): c
                for c in ontology.get("classes", [])
                if c.get("name")
            },
            "props": {
                p.get("uri", ""): p
                for p in ontology.get("properties", [])
                if p.get("uri")
            },
            "prop_names": {
                p.get("name", ""): p
                for p in ontology.get("properties", [])
                if p.get("name")
            },
        }

    @staticmethod
    def _index_entities_by_alias(entities: List[Dict]) -> Dict[str, Dict]:
        """Index *entities* by every alias (table, label, class URI, local name)."""
        entity_lookup: Dict[str, Dict] = {}
        for m in entities:
            for key in (
                m.get("table"),
                m.get("ontology_class_label"),
                (m.get("ontology_class_label") or "").lower(),
                m.get("ontology_class"),
            ):
                if key:
                    entity_lookup[key] = m
            class_uri = m.get("ontology_class", "")
            if class_uri:
                local = uri_local_name(class_uri)
                if local:
                    entity_lookup[local] = m
                    entity_lookup[local.lower()] = m
        return entity_lookup

    @classmethod
    def _build_entity_lookup(cls, entities: List[Dict]) -> Dict[str, Dict]:
        """Index non-excluded entity mappings by every alias used downstream."""
        return cls._index_entities_by_alias(
            [m for m in entities if not m.get("excluded")]
        )

    @staticmethod
    def _aggregate_status(checks: List[Dict[str, str]]) -> str:
        """Return the worst status (``error`` > ``warning`` > ``ok``) in *checks*."""
        worst = "ok"
        for c in checks:
            if c["status"] == "error":
                return "error"
            if c["status"] == "warning":
                worst = "warning"
        return worst

    @staticmethod
    def _column_in_output(column: str, available_cols: Optional[Set[str]]) -> bool:
        """Return True when *column* is one of the SELECT output names."""
        if not column or not available_cols:
            return True
        needle = column.strip().strip('`"')
        if needle in available_cols or column in available_cols:
            return True
        for name in available_cols:
            token = str(name).replace("`", "").strip().split()[-1]
            if token == needle:
                return True
        return False

    @classmethod
    def _column_check(
        cls,
        check_name: str,
        column: str,
        available_cols: Optional[Set[str]],
    ) -> Dict[str, str]:
        """Build a single column-presence check dict."""
        if available_cols and not cls._column_in_output(column, available_cols):
            return {
                "check": check_name,
                "status": "error",
                "detail": f"Column '{column}' not in source output {sorted(available_cols)}",
            }
        return {
            "check": check_name,
            "status": "ok",
            "detail": f"Column '{column}' found",
        }

    @classmethod
    def _attribute_checks(
        cls,
        attr_map: Dict[str, Any],
        excluded_attrs: Set[str],
        available_cols: Optional[Set[str]],
        *,
        check_col_excluded: bool = False,
    ) -> List[Dict[str, str]]:
        """Build column-presence checks for mapped attributes."""
        checks: List[Dict[str, str]] = []
        for attr_name, col_name in attr_map.items():
            if not col_name or attr_name in excluded_attrs:
                continue
            if check_col_excluded and col_name in excluded_attrs:
                continue
            if available_cols:
                checks.append(
                    cls._column_check(f"attribute:{attr_name}", col_name, available_cols)
                )
        return checks

    @staticmethod
    def _check_ontology_class(
        class_uri: str, ont_index: Dict[str, Dict]
    ) -> Optional[Dict[str, str]]:
        """Verify that *class_uri* exists in the domain ontology."""
        if not class_uri:
            return None
        if class_uri in ont_index["classes"]:
            return {
                "check": "ontology_class",
                "status": "ok",
                "detail": f"Class '{uri_local_name(class_uri)}' found",
            }
        local = uri_local_name(class_uri)
        if local in ont_index["class_names"]:
            return {
                "check": "ontology_class",
                "status": "ok",
                "detail": f"Class '{local}' found",
            }
        return {
            "check": "ontology_class",
            "status": "warning",
            "detail": f"Class '{class_uri}' not found in ontology",
        }

    @classmethod
    def _diagnose_entity(
        cls, ent: Dict[str, Any], ont_index: Dict[str, Dict]
    ) -> Dict[str, Any]:
        """Validate a single entity mapping (source, id/label/attribute columns, ontology class)."""
        from back.objects.digitaltwin import DigitalTwin

        label = ent.get("ontology_class_label") or ent.get(
            "ontology_class", "Unknown"
        )
        class_uri = ent.get("ontology_class", "")
        sql_query = (ent.get("sql_query") or "").strip()
        source = sql_query or ent.get("table") or ""
        id_col = ent.get("id_column", "")
        label_col = ent.get("label_column", "")
        excluded_attrs = set(ent.get("excluded_attributes") or [])

        checks = _source_sql_checks(
            source,
            sql_query,
            empty_detail="No SQL query or table defined",
            ok_detail="Source defined",
        )
        available_cols = (
            DigitalTwin._extract_select_columns(sql_query) if sql_query else None
        )

        if not id_col:
            checks.append(
                {
                    "check": "id_column",
                    "status": "error",
                    "detail": "No ID column defined",
                }
            )
        else:
            checks.append(cls._column_check("id_column", id_col, available_cols))

        if label_col:
            checks.append(cls._column_check("label_column", label_col, available_cols))

        checks.extend(
            cls._attribute_checks(
                ent.get("attribute_mappings", {}), excluded_attrs, available_cols
            )
        )
        class_check = cls._check_ontology_class(class_uri, ont_index)
        if class_check:
            checks.append(class_check)

        return {
            "ontology_class": class_uri,
            "label": label,
            "status": cls._aggregate_status(checks),
            "source": source,
            "available_columns": sorted(available_cols) if available_cols else None,
            "row_count": None,
            "checks": checks,
        }

    @staticmethod
    def _check_relationship_property(
        prop_uri: str,
        prop_label: str,
        resolved_src: Optional[Dict[str, Any]],
        resolved_tgt: Optional[Dict[str, Any]],
        ont_index: Dict[str, Dict],
    ) -> List[Dict[str, str]]:
        """Validate relationship property existence plus domain/range alignment."""
        ont_prop = ont_index["props"].get(prop_uri) or ont_index["prop_names"].get(
            prop_label
        )
        if not ont_prop:
            if not prop_uri:
                return []
            return [
                {
                    "check": "ontology_property",
                    "status": "warning",
                    "detail": f"Property '{prop_uri}' not found in ontology",
                }
            ]

        def _names(entity: Optional[Dict[str, Any]]) -> Set[str]:
            uri = (entity or {}).get("ontology_class", "")
            label = (entity or {}).get("ontology_class_label") or ""
            return {label.lower(), uri.lower(), uri_local_name(uri).lower()}

        # A reused relationship is checked against the pair this mapping fills.
        sources, targets = _names(resolved_src), _names(resolved_tgt)
        ont_prop = next(
            (
                row
                for row in PropertyUsages.expand([ont_prop])
                if row.get("domain", "").lower() in sources
                and row.get("range", "").lower() in targets
            ),
            ont_prop,
        )

        checks: List[Dict[str, str]] = [
            {
                "check": "ontology_property",
                "status": "ok",
                "detail": f"Property '{ont_prop.get('name', prop_uri)}' found",
            }
        ]
        for expected, resolved, check_name, desc, side in (
            (ont_prop.get("domain", ""), resolved_src, "domain_match", "Ontology context", "source"),
            (ont_prop.get("range", ""), resolved_tgt, "range_match", "Ontology range", "target"),
        ):
            if not (expected and resolved):
                continue
            ent_name = (resolved.get("ontology_class_label") or "").lower()
            ent_uri = resolved.get("ontology_class", "")
            local = uri_local_name(ent_uri)
            if (
                expected.lower() != ent_name
                and expected != ent_uri
                and expected.lower() != local.lower()
            ):
                checks.append(
                    {
                        "check": check_name,
                        "status": "warning",
                        "detail": f"{desc} is '{expected}' but {side} entity is '{ent_name or local}'",
                    }
                )
        return checks

    @classmethod
    def _diagnose_relationship(
        cls,
        rel: Dict[str, Any],
        entity_lookup: Dict[str, Dict],
        ont_index: Dict[str, Dict],
    ) -> Dict[str, Any]:
        """Validate a single relationship mapping (SQL columns, endpoints, property domain/range)."""
        from back.objects.digitaltwin import DigitalTwin

        prop_uri = rel.get("property", "")
        prop_label = rel.get("property_label") or prop_uri
        sql_query = (rel.get("sql_query") or "").strip()
        src_class = rel.get("source_class", "")
        src_label = rel.get("source_class_label", "")
        tgt_class = rel.get("target_class", "")
        tgt_label = rel.get("target_class_label", "")
        src_id_col = rel.get("source_id_column") or rel.get("source_column", "")
        tgt_id_col = rel.get("target_id_column") or rel.get("target_column", "")
        excluded_attrs = set(rel.get("excluded_attributes") or [])

        available_cols = (
            DigitalTwin._extract_select_columns(sql_query) if sql_query else None
        )
        checks = _source_sql_checks(
            sql_query,
            sql_query,
            empty_detail="No SQL query defined",
            ok_detail="SQL query defined",
        )

        if src_id_col and src_id_col not in excluded_attrs:
            checks.append(
                cls._column_check("source_id_column", src_id_col, available_cols)
            )
        if tgt_id_col and tgt_id_col not in excluded_attrs:
            checks.append(
                cls._column_check("target_id_column", tgt_id_col, available_cols)
            )

        checks.extend(
            cls._attribute_checks(
                rel.get("attribute_mappings") or {},
                excluded_attrs,
                available_cols,
                check_col_excluded=True,
            )
        )

        resolved_src = cls._resolve_entity(entity_lookup, src_class, src_label)
        checks.append(
            ReferenceClass.endpoint_check(
                "source", resolved_src, ont_index, src_class, src_label
            )
        )
        resolved_tgt = cls._resolve_entity(entity_lookup, tgt_class, tgt_label)
        checks.append(
            ReferenceClass.endpoint_check(
                "target", resolved_tgt, ont_index, tgt_class, tgt_label
            )
        )

        checks.extend(
            cls._check_relationship_property(
                prop_uri, prop_label, resolved_src, resolved_tgt, ont_index
            )
        )

        return {
            "property": prop_uri,
            "label": prop_label,
            "source_class": src_label or src_class,
            "target_class": tgt_label or tgt_class,
            "status": cls._aggregate_status(checks),
            "available_columns": sorted(available_cols) if available_cols else None,
            "row_count": None,
            "checks": checks,
        }

    @staticmethod
    def _resolve_entity(
        entity_lookup: Dict[str, Dict],
        class_ref: str,
        label_ref: str,
    ) -> Optional[Dict]:
        """Resolve a class reference to an entity mapping using multiple keys."""
        for key in (class_ref, label_ref, (label_ref or "").lower()):
            if key and key in entity_lookup:
                return entity_lookup[key]
        if class_ref:
            local = uri_local_name(class_ref)
            for key in (local, local.lower()):
                if key in entity_lookup:
                    return entity_lookup[key]
        return None
