"""Scoring for the Auto-Map "relationship to a virtual entity" SQL contract.

A virtual (reference) entity is mapped in another context: it has no table here.
A relationship that touches one is mapped from the LOCAL table alone: the local
end is that entity's identifier, the virtual end is the column holding the
virtual entity's identifier (a foreign key), with no join and no virtual table.

The scorer is a pure, deterministic judge over the SQL the agent produced,
against the constraints declared in
``tests/eval/datasets/agent_auto_assignment/virtual_endpoint.jsonl``. The dry
run feeds it a reference SQL to prove the judge accepts a correct answer.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

VALID_CONSTRAINTS = {
    "virtual_sql_two_columns",
    "virtual_end_column",
    "virtual_local_column",
    "virtual_no_join_to_virtual",
    "virtual_not_null_filter",
    "virtual_end_is_source",
}

MIN_EXAMPLES = 10


def load_examples(path: Path) -> List[Dict[str, Any]]:
    """Load and validate the virtual-endpoint JSONL dataset."""
    examples = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if len(examples) < MIN_EXAMPLES:
        raise ValueError(f"{path} has {len(examples)} examples; minimum is {MIN_EXAMPLES}")
    ids = [str(ex.get("id", "")) for ex in examples]
    if any(not i for i in ids) or len(ids) != len(set(ids)):
        raise ValueError(f"{path} contains missing or duplicate ids")
    for ex in examples:
        if not ex["input"]["ontology"].get("virtual_entities"):
            raise ValueError(f"{ex['id']}: no virtual entity declared")
        for constraint in ex["expected"]["constraints"]:
            if constraint.get("kind") not in VALID_CONSTRAINTS:
                raise ValueError(f"{ex['id']}: unknown constraint {constraint.get('kind')}")
    return examples


def _expr_for_alias(sql: str, alias: str) -> Optional[str]:
    """The select expression aliased ``AS <alias>``, without backticks."""
    match = re.search(rf"(?is)([`\w.]+)\s+AS\s+{alias}\b", sql or "")
    return match.group(1).replace("`", "").strip() if match else None


def _constraints(example: Dict[str, Any]) -> List[Dict[str, Any]]:
    return example["expected"]["constraints"]


def _virtual_alias(example: Dict[str, Any]) -> str:
    is_source = any(c["kind"] == "virtual_end_is_source" for c in _constraints(example))
    return "source_id" if is_source else "target_id"


def score_example(example: Dict[str, Any], sql: str) -> Dict[str, float]:
    """Score one produced SQL; ``weighted`` is the mean constraint satisfaction."""
    virtual_alias = _virtual_alias(example)
    local_alias = "target_id" if virtual_alias == "source_id" else "source_id"
    checks: List[float] = []
    for constraint in _constraints(example):
        kind, value = constraint["kind"], str(constraint.get("value", ""))
        if kind == "virtual_sql_two_columns":
            ok = _expr_for_alias(sql, "source_id") is not None and _expr_for_alias(sql, "target_id") is not None
        elif kind == "virtual_end_column":
            ok = (_expr_for_alias(sql, virtual_alias) or "").lower() == value.lower()
        elif kind == "virtual_local_column":
            ok = (_expr_for_alias(sql, local_alias) or "").lower() == value.lower()
        elif kind == "virtual_no_join_to_virtual":
            ok = not re.search(r"(?i)\bjoin\b", sql or "") and len(
                re.findall(r"(?i)\bfrom\b", sql or "")
            ) == 1
        elif kind == "virtual_not_null_filter":
            ok = bool(re.search(rf"(?i)`?{re.escape(value)}`?\s+is\s+not\s+null", sql or ""))
        elif kind == "virtual_end_is_source":
            ok = True  # direction marker, consumed by _virtual_alias
        else:  # pragma: no cover — guarded by load_examples
            ok = False
        checks.append(1.0 if ok else 0.0)
    return {"weighted": sum(checks) / len(checks) if checks else 1.0}


def reference_sql(example: Dict[str, Any]) -> str:
    """A correct answer built from the example's own constraints (dry run)."""
    by_kind = {c["kind"]: c.get("value") for c in _constraints(example)}
    virtual_alias = _virtual_alias(example)
    local_col, virtual_col = by_kind["virtual_local_column"], by_kind["virtual_end_column"]
    source, target = (
        (virtual_col, local_col) if virtual_alias == "source_id" else (local_col, virtual_col)
    )
    table = example["input"]["source"]["full_name"]
    return (
        f"SELECT `{source}` AS source_id, `{target}` AS target_id "
        f"FROM {table} WHERE `{virtual_col}` IS NOT NULL"
    )


def run_contract(
    *,
    dataset_path: Path,
    threshold: float,
    run_name: str = "virtual-endpoint-baseline",
    mlflow_experiment: Optional[str] = None,
    mlflow_tracking_uri: Optional[str] = None,
) -> float:
    """Dry run: score the reference SQL for every example; return the aggregate."""
    examples = load_examples(dataset_path)
    scores = []
    per_tag: Dict[str, List[float]] = {}
    for example in examples:
        weighted = score_example(example, reference_sql(example))["weighted"]
        scores.append(weighted)
        for tag in example.get("tags", []):
            per_tag.setdefault(tag, []).append(weighted)
        print(f"[{'PASS' if weighted >= threshold else 'FAIL'}] {example['id']}: {weighted:.3f}")
    aggregate = sum(scores) / len(scores)
    print(f"Aggregate: {aggregate:.3f} (threshold {threshold:.3f})")

    if mlflow_experiment:
        import mlflow

        if mlflow_tracking_uri:
            mlflow.set_tracking_uri(mlflow_tracking_uri)
        mlflow.set_experiment(mlflow_experiment)
        with mlflow.start_run(run_name=run_name) as run:
            mlflow.log_metric("virtual_endpoint_sql_correctness", aggregate)
            for tag, vals in per_tag.items():
                mlflow.log_metric(f"tag_{tag}", sum(vals) / len(vals))
            mlflow.log_artifact(str(dataset_path))
            print(f"MLflow run: {run.info.run_id}")

    if aggregate < threshold:
        raise SystemExit(f"Virtual-endpoint contract {aggregate:.3f} is below {threshold:.3f}")
    return aggregate
