"""Translate ``sh:in`` constraints for the SQL and in-memory shape evaluators.

Values are compared as exact text. An empty value is not a violation: a missing
value is what a completeness rule (``sh:minCount``) reports.
"""

from typing import Any, Callable, Dict, List, Optional

from back.core.graphdb.constants import RDF_TYPE
from back.core.helpers import sql_escape


def values(params: Dict[str, Any]) -> List[str]:
    """The allowed values of a shape, as text."""
    raw = params.get("sh:in")
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    return [str(item) for item in items if item is not None and str(item) != ""]


def violation_sql(
    table: str, cls_uri: str, prop_uri: str, params: Dict[str, Any]
) -> Optional[str]:
    """Select the values of *prop_uri* that are outside the list."""
    allowed = values(params)
    if not allowed or not cls_uri or not prop_uri:
        return None
    literals = ", ".join(f"'{sql_escape(value)}'" for value in allowed)
    return (
        f"SELECT t1.subject AS s, t2.object AS val\n"
        f"FROM {table} t1\n"
        f"JOIN {table} t2 ON t1.subject = t2.subject "
        f"AND t2.predicate = '{sql_escape(prop_uri)}'\n"
        f"WHERE t1.predicate = '{RDF_TYPE}' AND t1.object = '{sql_escape(cls_uri)}'\n"
        f"  AND t2.object <> '' AND t2.object NOT IN ({literals})"
    )


def violations(
    cls_uri: str,
    prop_uri: str,
    params: Dict[str, Any],
    class_instances: Callable[[str], set],
    subj_by_pred: Dict[str, Dict[str, List[str]]],
) -> List[Dict[str, str]]:
    """In-memory counterpart of :func:`violation_sql`."""
    allowed = set(values(params))
    if not allowed or not cls_uri or not prop_uri:
        return []
    by_subject = subj_by_pred.get(prop_uri, {})
    return [
        {"s": subject, "val": value}
        for subject in class_instances(cls_uri)
        for value in by_subject.get(subject, [])
        if value and value not in allowed
    ]
