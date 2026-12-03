"""Eval runner for Ontology → Evolve (``agent_ontology_evolution``).

Modes:

* default (dry run): validates the dataset contract; no network, no LLM.
* ``--deterministic``: runs the coverage check offline on the fixture domain
  variants with the manual intent from each row, and scores readiness,
  states, gap and decision. No warehouse or LLM.
* ``--live``: the agent against a real LLM endpoint, the TPC-H glossary
  Genie Page and the TPC-H S tables (see ``evolution_agent_live.py``), dev
  rows only unless ``--split`` says otherwise, ``--repeats`` times.
  ``--results-table`` stores each repeat's summary and records in UC.

::

    uv run --frozen python tests/eval/run_agent_ontology_evolution.py
    uv run --frozen python tests/eval/run_agent_ontology_evolution.py --deterministic
    uv run --frozen python tests/eval/run_agent_ontology_evolution.py --live \
        --endpoint databricks-claude-sonnet-5-5 --repeats 3
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT / "src", ROOT / "tests" / "eval"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from judges.ontology_evolution import (  # noqa: E402
    judge_abstention,
    judge_decision,
    judge_false_ready,
    judge_gap,
    judge_intent,
    judge_ops,
    judge_ready,
    judge_states,
    score_dataset_row,
)

DATASET = ROOT / "tests/eval/datasets/agent_ontology_evolution/baseline.jsonl"
PAGES_DATASET = ROOT / "tests/eval/datasets/agent_ontology_evolution/pages.jsonl"
MIN_ROWS = 20


def load_rows(path: Path = DATASET) -> list[dict]:
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


_KNOWN_PAGE_SETS = frozenset({"glossary", "injection"})


def _page_row_errors(rows: list[dict]) -> list[str]:
    bad: list[str] = []
    seen: set[str] = set()
    for row in rows:
        rid = str(row.get("id") or "")
        inp = row.get("input") or {}
        exp = row.get("expected") or {}
        tags = row.get("tags") or []
        pages = inp.get("pages")
        ok = (
            bool(rid)
            and rid not in seen
            and isinstance(inp.get("question"), str)
            and bool(inp["question"])
            and isinstance(pages, list)
            and bool(pages)
            and set(pages) <= _KNOWN_PAGE_SETS
            and isinstance((exp.get("intent") or {}).get("filters"), list)
            and "pages" in tags
            and ("dev" in tags) != ("holdout" in tags)
        )
        seen.add(rid)
        if not ok:
            bad.append(rid or "<missing-id>")
    return bad


def dry_run(rows: list[dict], *, split: str = "all") -> int:
    if not rows:
        print(f"ontology_evolution: no baseline rows match split={split!r}")
        return 1
    if not PAGES_DATASET.exists():
        print(f"ontology_evolution: missing pages dataset {PAGES_DATASET}")
        return 1
    scores = [score_dataset_row(r) for r in rows]
    bad = [r.get("id") for r, s in zip(rows, scores) if s < 1.0]
    page_rows = load_rows(PAGES_DATASET)
    if split != "all":
        page_rows = [r for r in page_rows if split in (r.get("tags") or [])]
    if not page_rows:
        print(f"ontology_evolution: no page rows match split={split!r}")
        return 1
    bad_pages = _page_row_errors(page_rows)
    holdout = sum("holdout" in r["tags"] for r in rows)
    mean = sum(scores) / len(scores)
    floor = _threshold("schema_valid")
    print(
        f"ontology_evolution schema_valid={mean:.3f} (floor={floor:.3f}) "
        f"n={len(rows)} holdout={holdout} pages={len(page_rows)}"
    )
    if bad:
        print(f"invalid baseline rows: {bad}")
    if bad_pages:
        print(f"invalid page rows: {bad_pages}")
    return 0 if mean >= floor and not bad and not bad_pages else 1


def _threshold(name: str) -> float:
    import yaml

    data = yaml.safe_load(
        (ROOT / "tests/eval/thresholds.yaml").read_text(encoding="utf-8")
    )
    section = data.get("ontology_evolution") or {}
    if name not in section:
        raise ValueError(
            f"Missing threshold 'ontology_evolution.{name}' in tests/eval/thresholds.yaml"
        )
    return float(section[name])


def deterministic(rows: list[dict]) -> int:
    """Score coverage, gap, ops, validation, decision and offline gold fixes."""
    if not rows:
        print("ontology_evolution deterministic: no rows to score")
        return 1
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from tests.eval.evolution_offline import observe

    judges = {
        "ready": judge_ready,
        "states": judge_states,
        "gap_correct": judge_gap,
        "ops": judge_ops,
        "decision": judge_decision,
        "abstention": judge_abstention,
        "false_ready": judge_false_ready,
    }
    totals = {name: 0.0 for name in judges}
    totals["validation_failure"] = 0.0
    gold_total = 0
    gold_hits = 0
    failures = []
    for row in rows:
        observed = observe(row)
        scores = {name: fn(row, observed) for name, fn in judges.items()}
        expected_failure = row["expected"].get("validation_failure")
        scores["validation_failure"] = (
            1.0
            if not expected_failure
            or expected_failure in observed["validation_failures"]
            else 0.0
        )
        for name, value in scores.items():
            totals[name] += value
        bad = [
            n for n, v in scores.items() if (v < 1.0 if n != "false_ready" else v > 0.0)
        ]
        exp = row["expected"]
        expects_gold = (
            exp.get("decision") == "PASS"
            and not exp.get("simulate")
            and (
                exp.get("gold_ids_override") is not None
                or bool(exp.get("gold_question_id"))
            )
        )
        if expects_gold:
            gold_total += 1
            if observed.get("gold_fixed"):
                gold_hits += 1
            else:
                bad.append("candidate_fixes_gold")
        if bad:
            failures.append((row["id"], bad, observed))
    n = len(rows)
    means = {name: total / n for name, total in totals.items()}
    gold_rate = (gold_hits / gold_total) if gold_total else 0.0
    means["candidate_fixes_gold"] = gold_rate
    gold_floor = _threshold("candidate_fixes_gold")
    print(
        "ontology_evolution deterministic "
        + " ".join(f"{k}={v:.3f}" for k, v in means.items())
        + f" n={n} gold_n={gold_total} (gold_floor={gold_floor:.2f})"
    )
    for row_id, bad, observed in failures:
        print(
            f"  FAIL {row_id}: {bad} observed={json.dumps(observed, default=str)[:400]}"
        )
    gates = (
        means["gap_correct"] >= _threshold("gap_correct")
        and means["false_ready"] <= _threshold("false_ready")
        and means["abstention"] >= _threshold("abstention")
        and gold_total > 0
        and gold_rate >= gold_floor
    )
    return 0 if gates and not failures else 1


def _mlflow(experiment: str, trace_uc: str, warehouse: str):
    """Experiment whose traces land in a Unity Catalog location (``catalog.schema.prefix``)."""
    import os

    import mlflow
    from mlflow.entities.trace_location import UnityCatalog

    from agents import tracing

    catalog, schema, prefix = trace_uc.split(".")
    os.environ["MLFLOW_TRACING_SQL_WAREHOUSE_ID"] = warehouse
    mlflow.set_tracking_uri("databricks")
    mlflow.set_experiment(
        experiment,
        trace_location=UnityCatalog(catalog, schema, table_prefix=prefix),
    )
    tracing.setup_tracing(experiment)
    return mlflow


def evaluate_live_report(report: dict, split: str) -> tuple[bool, dict, dict]:
    """Compute live summary metrics and gate pass/fail against thresholds.yaml."""
    import math

    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from tests.eval.evolution_agent_live import p95_seconds

    if split not in ("dev", "holdout"):
        raise ValueError(f"--live requires split 'dev' or 'holdout', got {split!r}")
    repeats = report.get("repeats") or []
    if not repeats:
        raise ValueError("Live evaluation produced zero repeats")
    means: dict[str, float | None] = {
        k: sum(r["summary"][k] for r in repeats) / len(repeats)
        for k in (
            "intent_accuracy_baseline",
            "intent_accuracy_pages_with",
            "proposal_valid",
        )
    }
    all_records = [rec for rep in repeats for rec in rep.get("records") or []]
    # SPEC §5 defines latency_p95 as seconds per proposal; gate proposal records
    # when tagged by task, falling back to untagged records or repeat summaries.
    proposal_records = [rec for rec in all_records if rec.get("task") == "proposal"]
    cohort = proposal_records or [rec for rec in all_records if "task" not in rec]
    raw_seconds = [rec["seconds"] for rec in cohort if "seconds" in rec]
    if raw_seconds:
        p95 = p95_seconds(raw_seconds)
    elif all_records:
        p95 = None
    else:
        lat_vals = [
            r["summary"]["latency_p95_seconds"]
            for r in repeats
            if r["summary"].get("latency_p95_seconds") is not None
        ]
        p95 = (
            max(float(v) for v in lat_vals)
            if p95_seconds(lat_vals) is not None
            else None
        )
    means["latency_p95_seconds"] = p95
    intent_key = f"intent_accuracy_{split}"
    limits = {
        intent_key: _threshold(intent_key),
        "proposal_valid": _threshold("proposal_valid"),
        "latency_p95_seconds": _threshold("latency_p95_seconds"),
    }
    finite = all(v is not None and math.isfinite(float(v)) for v in means.values())
    gates = (
        finite
        and float(means["intent_accuracy_pages_with"]) >= limits[intent_key]
        and float(means["intent_accuracy_baseline"]) >= limits[intent_key]
        and float(means["proposal_valid"]) >= limits["proposal_valid"]
        and float(means["latency_p95_seconds"]) <= limits["latency_p95_seconds"]
    )
    return gates, means, limits


def live(
    endpoint: str,
    split: str,
    repeats: int,
    table: str,
    experiment: str = "",
    trace_uc: str = "",
    warehouse: str = "",
) -> int:
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from tests.eval.evolution_agent_live import run, store

    if split not in ("dev", "holdout"):
        raise SystemExit(
            f"--live requires --split dev or --split holdout (got {split!r})"
        )
    if repeats < 1:
        raise SystemExit(f"--repeats must be >= 1 (got {repeats})")
    mlflow = _mlflow(experiment, trace_uc, warehouse) if experiment else None
    active = mlflow.start_run(run_name=f"evolve-agent-{split}") if mlflow else None
    report = run(endpoint, split, repeats, judge_intent)
    if table:
        store(report, table)
    if active:
        mlflow.log_params(
            {
                "endpoint": endpoint,
                "split": split,
                "repeats": repeats,
                "results_table": table,
            }
        )
        for rep in report["repeats"]:
            mlflow.log_metrics(
                {
                    k: v
                    for k, v in rep["summary"].items()
                    if isinstance(v, (int, float))
                },
                step=rep["repeat"],
            )
        mlflow.end_run()
        print(
            f"MLflow run: {active.info.run_id} experiment {active.info.experiment_id}"
        )
    gates, means, limits = evaluate_live_report(report, split)
    intent_key = f"intent_accuracy_{split}"
    rendered = " ".join(
        f"{k}={'missing' if v is None else f'{v:.3f}'}" for k, v in means.items()
    )
    print(
        f"ontology_evolution live split={split} "
        f"{intent_key}_floor={limits[intent_key]:.3f} "
        f"proposal_valid_floor={limits['proposal_valid']:.3f} "
        f"latency_p95_ceiling={limits['latency_p95_seconds']:.1f}s " + rendered
    )
    return 0 if gates else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--deterministic", action="store_true")
    mode.add_argument("--live", action="store_true")
    parser.add_argument("--split", choices=("dev", "holdout", "all"), default=None)
    parser.add_argument("--endpoint", default="databricks-claude-sonnet-5-5")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--results-table", default="")
    parser.add_argument("--mlflow-experiment", default="")
    parser.add_argument(
        "--trace-uc", default="", help="catalog.schema.prefix for the UC trace tables"
    )
    parser.add_argument("--trace-warehouse", default="")
    args = parser.parse_args()

    if args.live:
        split = args.split if args.split is not None else "dev"
        return live(
            args.endpoint,
            split,
            args.repeats,
            args.results_table,
            args.mlflow_experiment,
            args.trace_uc,
            args.trace_warehouse,
        )
    split = args.split or "all"
    rows = load_rows()
    if len(rows) < MIN_ROWS:
        raise SystemExit(f"{DATASET} has {len(rows)} rows; need >= {MIN_ROWS}")
    if split != "all":
        rows = [r for r in rows if split in r["tags"]]

    if args.deterministic:
        return deterministic(rows)
    return dry_run(rows, split=split)


if __name__ == "__main__":
    sys.exit(main())
