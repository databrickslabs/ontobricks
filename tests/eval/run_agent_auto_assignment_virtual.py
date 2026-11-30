"""Virtual-endpoint SQL-generation contract eval for agent_auto_assignment.

Auto-Map must map a relationship to a virtual entity from the local table's
foreign key: two columns, no join, no table for the virtual entity.

Dry run (default) — proves the judge accepts a correct reference answer::

    uv run --frozen python tests/eval/run_agent_auto_assignment_virtual.py

Live scoring against a workspace is not wired yet (same status as
``run_agent_auto_assignment_metric.py``).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "tests" / "eval") not in sys.path:
    sys.path.insert(0, str(ROOT / "tests" / "eval"))

from virtual_endpoint_contract import run_contract  # noqa: E402

DATASET = ROOT / "tests/eval/datasets/agent_auto_assignment/virtual_endpoint.jsonl"
THRESHOLDS = ROOT / "tests/eval/thresholds.yaml"


def _threshold() -> float:
    import yaml

    data = yaml.safe_load(THRESHOLDS.read_text(encoding="utf-8"))
    return float(data["auto_assignment"]["virtual_endpoint_sql_correctness"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--run-name", default="auto-assignment-virtual-endpoint")
    parser.add_argument("--mlflow-experiment", default=None)
    parser.add_argument(
        "--mlflow-tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI", "databricks")
    )
    args = parser.parse_args()
    if args.live:
        parser.error(
            "Live Auto-Map scoring is not wired yet; the dry run validates the judge."
        )
    run_contract(
        dataset_path=DATASET,
        threshold=_threshold(),
        run_name=args.run_name,
        mlflow_experiment=args.mlflow_experiment,
        mlflow_tracking_uri=args.mlflow_tracking_uri,
    )


if __name__ == "__main__":
    main()
