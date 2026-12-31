"""Live check of mapped source columns against an attribute's allowed values."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.core.helpers.SQLHelpers import SQLHelpers
from back.core.logging import get_logger
from back.core.w3c.rdf_utils import uri_local_name
from back.objects.ontology.Enumeration import Enumeration

logger = get_logger(__name__)

#: Distinct unexpected values shown per attribute.
MAX_VALUES = 20


class AllowedValueProbe:
    """Report source values that an enumeration attribute does not allow."""

    def __init__(self, ontology: Dict[str, Any]) -> None:
        self._by_class: Dict[str, Dict[str, List[str]]] = {}
        for item in Enumeration.attributes(ontology):
            for key in (item.cls.get("uri"), item.cls["name"]):
                if key:
                    self._by_class.setdefault(key, {})[item.name] = item.values

    def apply(
        self,
        client: Any,
        entities: List[Dict[str, Any]],
        results: List[Dict[str, Any]],
    ) -> None:
        """Append one check per mapped enumeration attribute that has a problem."""
        for entity, result in zip(entities, results):
            if not result.get("row_count"):
                continue  # empty or failing query: already reported
            failed = {c["check"] for c in result["checks"] if c["status"] != "ok"}
            excluded = set(entity.get("excluded_attributes") or [])
            allowed = self._allowed_for(entity)
            for name, column in (entity.get("attribute_mappings") or {}).items():
                if (
                    not column
                    or name not in allowed
                    or name in excluded
                    or f"attribute:{name}" in failed
                ):
                    continue
                check = self._check(client, entity["sql_query"], name, column, allowed[name])
                if check:
                    result["checks"].append(check)

    def _allowed_for(self, entity: Dict[str, Any]) -> Dict[str, List[str]]:
        uri = entity.get("ontology_class") or ""
        for key in (uri, uri_local_name(uri), entity.get("ontology_class_label")):
            if key and key in self._by_class:
                return self._by_class[key]
        return {}

    @staticmethod
    def _sql(sql_query: str, column: str, allowed: List[str]) -> str:
        quoted = "`" + column.strip("`").replace("`", "``") + "`"
        value = f"CAST({quoted} AS STRING)"
        literals = ", ".join(SQLHelpers.sql_literal(v) for v in allowed)
        return (
            f"SELECT DISTINCT {value} AS val "
            f"FROM ({SQLHelpers.probe_source(sql_query)}) AS _diag_enum "
            f"WHERE {value} <> '' AND {value} NOT IN ({literals}) "
            f"ORDER BY val LIMIT {MAX_VALUES + 1}"
        )

    @classmethod
    def _check(
        cls, client: Any, sql_query: str, name: str, column: str, allowed: List[str]
    ) -> Optional[Dict[str, str]]:
        try:
            rows = client.execute_query(cls._sql(sql_query, column, allowed)) or []
        except Exception as exc:  # noqa: BLE001 - one failed probe must not stop the report
            logger.warning("Allowed-value probe failed for %s: %s", name, exc)
            detail = f"Could not check the values of column '{column}': {exc}"
        else:
            found = [str(r["val"] if isinstance(r, dict) else r[0]) for r in rows]
            if not found:
                return None
            shown = ", ".join(f"'{v}'" for v in found[:MAX_VALUES])
            if len(found) > MAX_VALUES:
                shown += ", and more"
            detail = f"Column '{column}' has values that are not allowed: {shown}"
        return {"check": f"enum_values:{name}", "status": "warning", "detail": detail}
