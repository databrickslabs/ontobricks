# Closed-Loop Ontology Evolution Evaluation Harness

`tests/eval/ClosedLoopBenchmark.py` runs the 3-arm live evaluation of the SLCE v3 engine (ABox bitemporal overrides, Semantic join discovery, Dynamic CEGAR Horn-rule induction, and Kinetic SHACL action guards) against real Unity Catalog Delta, Lakebase PG17, and a Databricks Foundation Model API endpoint, logging results to MLflow and cleaning up all temporary UC/PG schemas on exit.

## Prerequisites

1. A pinned copy of the `amazon-agi/tau2-bench-verified` Retail dataset containing `db.json`, `tasks.json`, `policy.md`, and `pinned_sha.txt`.
2. A Databricks CLI profile with access to a Unity Catalog schema, a SQL warehouse, a Lakebase PG17 endpoint, and a Foundation Model serving endpoint.

## Required Environment Variables

```bash
export DATABRICKS_CONFIG_PROFILE="<your-databricks-profile>"
export REGISTRY_CATALOG="<your-uc-catalog>"
export DATABRICKS_SQL_WAREHOUSE_ID="<your-sql-warehouse-id>"
export LAKEBASE_HOST="<your-lakebase-pg-host>"
export LAKEBASE_ENDPOINT="projects/<project>/branches/<branch>/endpoints/<endpoint>"
export PGUSER="<your-pg-user>"
export TAU2_RETAIL_DIR="/path/to/tau2-retail"

# Optional overrides:
export CLOSED_LOOP_LLM_ENDPOINT="databricks-claude-sonnet-5-5"
export MLFLOW_EXPERIMENT="/Shared/ontobricks-closed-loop-eval"
```

## Running

```bash
uv run --frozen python tests/eval/ClosedLoopBenchmark.py
```

Pass `--keep-schemas` to retain the temporary UC Delta and Lakebase PG17 schemas for inspection instead of dropping them during teardown.
