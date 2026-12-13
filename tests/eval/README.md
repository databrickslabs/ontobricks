# OntoBricks Agent Evals

Eval harness lives in `tests/eval/`. Each agent has:

- `tests/eval/datasets/<agent>/baseline.jsonl` — frozen, hand-curated examples.
- `tests/eval/datasets/<agent>/synthetic.jsonl` — `databricks-synthetic-data-generation` output (optional).
- `tests/eval/datasets/<agent>/regression.jsonl` — production failures we've fixed; never retired.
- `tests/eval/run_<agent>.py` — runner that loads the dataset, calls the agent (locally or against a serving endpoint), evaluates against `tests/eval/judges/`, and writes the run to MLflow.
- `tests/eval/judges/<judge>.py` — per-judge implementations (rule-based, schema validators, LLM-judges).
- `tests/eval/thresholds.yaml` — per-agent thresholds (judge score, top-K accuracy, latency, cost).

## Status (CNS T-M4)

| Agent | Baseline | Runner | Judge | Threshold |
|---|---|---|---|---|
| `agent_owl_generator` | 🟡 seed (3 examples) | ❌ | ❌ | (proposed in SPEC) |
| `agent_ontology_assistant` | 🟡 seed (3 examples) | ❌ | ❌ | (proposed in SPEC) |
| `agent_auto_assignment` | 🟡 seed (3 examples) | ❌ | ❌ | (proposed in SPEC) |
| `agent_auto_icon_assign` | 🟡 seed (3 examples) | ❌ | ❌ | (proposed in SPEC) |
| `agent_dtwin_chat` | 🟡 seed (3 examples) | ❌ | ❌ | (proposed in SPEC) |
| `agent_simulation_facts` | 🟢 27 examples | 🟡 dry-run schema | 🟡 rule-based | SPEC §5 |
| `agent_complex_rule_builder` | 🟢 15 examples + 3 regression | 🟢 dry-run + live (MLflow) | 🟢 rule-based | aggregate 0.80 |
| `agent_ontology_evolution` | 🟢 baseline + TPC-H pages | 🟢 dry-run + deterministic (incl. offline gold) + live (MLflow) | 🟢 rule-based | `thresholds.yaml` (`ontology_evolution`) |

**Recommended first to fully build:** `agent_auto_icon_assign` (deterministic top-K classification; trivial judge). The SPEC scaffold flags this.

## Row schema

```json
{
  "id": "<unique stable id>",
  "input": {...},
  "expected": {
    "contains": ["substring or URI must appear in output"],
    "schema": {"...": "JSON schema fragment the output must satisfy"},
    "constraints": [{"kind": "exact_match", "field": "icon_id", "value": "..."}]
  },
  "tags": ["happy" | "ambiguous" | "adversarial" | "synthetic" | "regression"]
}
```

Per-agent the `expected` shape may use different keys — see each agent's SPEC.md.

## Min sizes (gated by `eval-gate.yml`)

- New agent: ≥ 20 examples in `baseline.jsonl`.
- Material change to existing agent: ≥ 10 examples.
- Hotfix / regression test: ≥ 3 examples in `regression.jsonl`.

## How to fill an empty agent (M2.P4 workflow)

1. Invoke the `ai-feature` skill — it walks the brainstorming → SPEC → dataset → runner → eval flow.
2. Expand the 3-example seed in `baseline.jsonl` to ≥ 20.
3. Implement the judge(s) in `tests/eval/judges/`.
4. Implement the runner in `tests/eval/run_<agent>.py`.
5. Pin a threshold in `tests/eval/thresholds.yaml`.
6. Run the baseline locally — paste the MLflow URI into your PR.
7. When G2 (`eval-gate.yml`) flips out of calibration mode, the gate becomes hard.

## Large-schema stress run (owl_generator, issue #173)

`large_schema_stress.py` runs the real staged Generate chain
(`detect_entities` → `infer_relations` → `infer_attributes` → `infer_axioms`)
on synthetic schemas shaped like the #173 reports (`wide_table_164`,
`wide_table_360`, `wide_table_450`, `many_tables_100x18`, and `doc_only_large`:
no tables, one ~300k-character sectioned document) and reports, per stage,
items produced, LLM calls, truncated calls, largest request size and token
usage — plus Stage-1 visibility: tables and column names in the metadata
outline, columns reachable through `get_table_columns`, silent truncations
(must be 0), largest tool result, detection passes, and the largest document
read.

```bash
uv run --frozen python tests/eval/large_schema_stress.py \
  --host "$DATABRICKS_HOST" --token "$DATABRICKS_TOKEN" \
  --endpoint <foundation-model-endpoint> \
  --mlflow-experiment /Shared/ontobricks/agents/owl_generator
```

Exit code is non-zero if any scenario fails; with `--mlflow-experiment` the
metrics and the JSON report are logged to one MLflow run whose URI is printed
(paste it into the PR). `--fake` runs the same chain against a deterministic
offline endpoint (no host, token or endpoint needed, no LLM calls) — it
checks the plumbing (bounded tools, paging, detection passes), not model
quality. Offline coverage of the harness itself:
`tests/eval/test_large_schema_stress.py`.

Large selections are split into detection passes of related tables (at most
15 tables / 300 columns each). The built-in grouper is deterministic and has
no extra dependencies; installing the optional extra
(`uv sync --extra schemagate`) makes `table_grouping.group_tables` use
schemagate's in-process table selection instead, falling back to the built-in
grouper on any error.

## Ontology → Evolve (`agent_ontology_evolution`)

- **Dry-run contract (baseline + pages):** `uv run --frozen python tests/eval/run_agent_ontology_evolution.py`
- **Deterministic + offline gold (`candidate_fixes_gold: 1.00`, also enforced in pytest G1):**
  `uv run --frozen python tests/eval/run_agent_ontology_evolution.py --deterministic`
- **Live agent eval (3 repeats, MLflow + UC traces):**
  ```bash
  uv run --frozen python tests/eval/run_agent_ontology_evolution.py --live --split holdout --repeats 3 \
    --mlflow-experiment <experiment-path> --trace-uc <catalog.schema.prefix> --trace-warehouse <warehouse-id>
  ```
- **Live Delta + Lakebase gold check (release checklist):**
  ```bash
  uv run --frozen python tests/eval/evolution_live.py --tier S --variant base \
    --target orders_by_supplier --checks customers_in_nation orders_by_customer
  ```
  Exits `0` only when `decision == "PASS"`, the target outcome is `fixed`, and all protected checks are `unchanged`.

## CI integration

- `.github/workflows/eval-gate.yml` — G2 gate (currently in 2-week calibration: reports without blocking).
- `.github/workflows/nightly.yml` → eval-drift detector (planned at M2.P7).
