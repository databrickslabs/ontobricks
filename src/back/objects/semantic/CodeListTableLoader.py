"""Load distinct values from a Unity Catalog table into a SKOS code list."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Dict, List, Optional

from back.core.databricks.uc.identifiers import quote_uc_fqn
from back.core.errors import ValidationError

DEFAULT_MAX_VALUES = 100
HARD_MAX_VALUES = 5000


def _quote_col(name: str) -> str:
    cleaned = str(name or "").strip().strip("`")
    if not cleaned:
        raise ValidationError("Column name is required.")
    return "`" + cleaned.replace("`", "``") + "`"


def _row_get(row: Any, key: str, idx: int) -> Any:
    if isinstance(row, dict):
        return row.get(key)
    return row[idx] if idx < len(row) else None


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _count(value: Any) -> int:
    try:
        return int(value) if value is not None else 0
    except (TypeError, ValueError):
        return 0


class CodeListTableLoader:
    """Preview distinct values from a UC table and merge them into concepts."""

    @staticmethod
    def build_preview_sql(
        catalog: str,
        schema: str,
        table: str,
        value_column: str,
        *,
        label_column: str = "",
        definition_column: str = "",
        max_values: int = DEFAULT_MAX_VALUES,
    ) -> str:
        """Build a single aggregated SQL query for distinct values and counts."""
        if not all([str(catalog or "").strip(), str(schema or "").strip(), str(table or "").strip()]):
            raise ValidationError("Catalog, schema, and table are required.")
        fqn = quote_uc_fqn(str(catalog).strip(), str(schema).strip(), str(table).strip())
        val_col = _quote_col(value_column)
        val_expr = f"CAST({val_col} AS STRING)"

        select_parts = [f"{val_expr} AS val"]
        if str(label_column or "").strip():
            lbl_col = _quote_col(label_column)
            select_parts.append(f"MIN(CAST({lbl_col} AS STRING)) AS lbl")
        if str(definition_column or "").strip():
            def_col = _quote_col(definition_column)
            select_parts.append(f"MIN(CAST({def_col} AS STRING)) AS defn")
        select_parts.append("COUNT(*) AS cnt")

        limit = int(max_values) + 1
        return (
            f"SELECT {', '.join(select_parts)} "
            f"FROM {fqn} "
            f"WHERE {val_col} IS NOT NULL AND TRIM({val_expr}) <> '' "
            f"GROUP BY {val_expr} "
            f"ORDER BY cnt DESC, val ASC "
            f"LIMIT {limit}"
        )

    @classmethod
    def preview(
        cls,
        client: Any,
        *,
        catalog: str,
        schema: str,
        table: str,
        value_column: str,
        label_column: str = "",
        definition_column: str = "",
        max_values: int = DEFAULT_MAX_VALUES,
        existing_concepts: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Run the distinct-value query and return preview rows, warnings and merge plan."""
        cap = cls._cap(max_values)
        has_label = bool(str(label_column or "").strip())
        has_def = bool(str(definition_column or "").strip())
        sql = cls.build_preview_sql(
            catalog,
            schema,
            table,
            value_column,
            label_column=label_column,
            definition_column=definition_column,
            max_values=cap,
        )
        rows = client.execute_query(sql) or []
        exceeded = len(rows) > cap
        values, whitespace_count = cls._parse_rows(rows[:cap], has_label, has_def)

        result: Dict[str, Any] = {
            "values": values,
            "total_distinct": len(values),
            "exceeded": exceeded,
            "max_values": cap,
            "warnings": cls._warnings(values, exceeded, value_column, cap, whitespace_count),
        }
        if existing_concepts is not None:
            result["merge"] = cls.merge_concepts(existing_concepts, values)
        return result

    @staticmethod
    def _cap(max_values: Any) -> int:
        try:
            cap = int(max_values)
        except (TypeError, ValueError) as exc:
            raise ValidationError("Max distinct values must be an integer.") from exc
        if cap < 1 or cap > HARD_MAX_VALUES:
            raise ValidationError(
                f"Max distinct values must be between 1 and {HARD_MAX_VALUES}."
            )
        return cap

    @staticmethod
    def _parse_rows(
        rows: List[Any], has_label: bool, has_def: bool
    ) -> tuple[List[Dict[str, Any]], int]:
        """Trim each row into a preview value; returns the values and how many were trimmed."""
        values: List[Dict[str, Any]] = []
        whitespace_count = 0
        for row in rows:
            val_str = _text(_row_get(row, "val", 0))
            trimmed = val_str.strip()
            if not trimmed:
                continue
            if val_str != trimmed:
                whitespace_count += 1
            idx = 1
            lbl = ""
            if has_label:
                lbl = _text(_row_get(row, "lbl", idx)).strip()
                idx += 1
            defn = ""
            if has_def:
                defn = _text(_row_get(row, "defn", idx)).strip()
                idx += 1
            values.append(
                {
                    "value": trimmed,
                    "label": lbl,
                    "definition": defn,
                    "count": _count(_row_get(row, "cnt", idx)),
                }
            )
        return values, whitespace_count

    @staticmethod
    def _warnings(
        values: List[Dict[str, Any]],
        exceeded: bool,
        value_column: str,
        cap: int,
        whitespace_count: int,
    ) -> List[str]:
        warnings: List[str] = []
        if exceeded:
            warnings.append(
                f"Column '{value_column}' has more than {cap} distinct values. "
                f"Increase the limit or pick a lower-cardinality column."
            )
        by_lower: Dict[str, set] = defaultdict(set)
        for item in values:
            by_lower[item["value"].lower()].add(item["value"])
        case_groups = [sorted(group) for group in by_lower.values() if len(group) > 1]
        if case_groups:
            examples = ", ".join("/".join(g) for g in case_groups[:5])
            warnings.append(f"Case variants detected: {examples}")
        if whitespace_count:
            warnings.append(
                f"{whitespace_count} value(s) had leading or trailing whitespace and were trimmed."
            )
        return warnings

    @staticmethod
    def merge_concepts(
        existing_concepts: List[Dict[str, Any]],
        incoming_values: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Merge *incoming_values* into *existing_concepts* while keeping missing ones.

        Existing concepts keep their URI, altLabels, broader links, and any
        non-empty label/definition when the incoming row leaves them blank.
        Existing concepts absent from *incoming_values* are preserved and
        reported in ``missing_from_table`` so the UI can warn the user.
        """
        existing_by_key: Dict[str, Dict[str, Any]] = {}
        ordered_existing: List[Dict[str, Any]] = []
        for raw in existing_concepts or []:
            if not isinstance(raw, dict):
                continue
            key = str(raw.get("notation") or raw.get("label") or "").strip()
            if not key:
                continue
            copy = dict(raw)
            existing_by_key[key] = copy
            ordered_existing.append(copy)

        matched_keys: set = set()
        added: List[Dict[str, Any]] = []
        updated_count = 0

        for item in incoming_values or []:
            val = str(item.get("value") or "").strip()
            if not val:
                continue
            lbl = str(item.get("label") or "").strip()
            defn = str(item.get("definition") or "").strip()
            matched_keys.add(val)

            if val in existing_by_key:
                target = existing_by_key[val]
                changed = False
                if lbl and lbl != str(target.get("label") or "").strip():
                    target["label"] = lbl
                    changed = True
                if defn and defn != str(target.get("definition") or "").strip():
                    target["definition"] = defn
                    changed = True
                if changed:
                    updated_count += 1
            else:
                added.append({"notation": val, "label": lbl or val, "definition": defn})

        missing_from_table = [
            str(c.get("notation") or c.get("label") or "").strip()
            for c in ordered_existing
            if str(c.get("notation") or c.get("label") or "").strip() not in matched_keys
        ]

        return {
            "concepts": ordered_existing + added,
            "added_count": len(added),
            "updated_count": updated_count,
            "kept_count": len(ordered_existing) - len(missing_from_table),
            "missing_from_table": missing_from_table,
        }
