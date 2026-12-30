# example_customer

Customer journey of an energy provider (electricity, gas, dual-fuel): customers,
contracts, subscriptions, meters, readings, invoices, payments, calls, claims
and interactions.

The context contains the **ontology (OWL)**, the **mapping (R2RML source)** and
the list of data sources. The graph is not built: open the context in OntoBricks
and build it from the UI once the tables exist.

The ontology also references Unity Catalog objects, created by the installer
next to the tables: the functions `customer_churn_risk` (Customer class action)
and `customer_data_quality_kpis` (Customer virtual attribute), the metric views
`call_metrics`, `invoice_metrics` and `subscription_metrics`, and the view
`vw_customer_360`.

## Install

```bash
./examples/example_customer/install.sh                    # tables + context
./examples/example_customer/install.sh <UI_APP_NAME> --catalog main --schema example_customer
./examples/example_customer/install.sh --no-data          # context only
./examples/example_customer/install.sh --data-only        # tables + UC objects only
./examples/example_customer/install.sh --no-uc-objects    # skip functions / metric views / view
./examples/example_customer/install.sh --size medium --drop-existing
make install-example ARGS="--size medium"
```

Needs the Databricks CLI signed in (`databricks auth login`). The context
import calls the app's admin API, so the CLI user must be an app admin. Both
steps are idempotent: tables that hold rows are kept (unless
`--drop-existing`), and an existing `example_customer` context is left alone.

Default target is `<registry catalog>.example_customer`; see
`scripts/deploy.config.sh` (`EXAMPLE_CATALOG`, `EXAMPLE_SCHEMA`).

## Automatic seeding

The deployed app imports the context at startup when it is missing (same code
as the deploy step). `EXAMPLE_LOAD_DATA=true` in `scripts/deploy.config.sh`
also creates the tables during `make deploy`.

## Files

| File | Purpose |
|------|---------|
| `example_customer.obx` | The shipped context (tokenised, workspace-independent) |
| `install.sh` | Creates the tables and UC objects, imports the context |
| `data/generate_data.py` | Generates and loads the 10 Delta tables |
| `data/create_uc_objects.py` | Runs the `uc/**/*.sql` files (functions, metric views, view) |
| `uc/` | One tokenised `CREATE OR REPLACE` statement per UC object |
| `build_example_obx.py` | Rebuilds the `.obx` from a full OntoBricks export |
| `_install_helpers.py` | JSON and token helpers used by `install.sh` |

## Regenerate the `.obx`

```bash
python3 examples/example_customer/build_example_obx.py <full-export.obx> \
    --source-folder <context folder> --source-version <version>
```

Keeps the ontology, mapping, diagram layout and data-source list; keeps the
class actions and virtual attributes that point at a function of the example
schema; drops simulations, knowledge pages, LLM endpoint, graph state, workspace
jobs and dashboard links; renames the context to
`example_customer`; tokenises `catalog.schema`. It fails if a workspace-specific
name survives.

## Tables

`customer`, `contract`, `subscription`, `meter`, `meter_reading`, `invoice`,
`payment`, `call`, `claim`, `interaction` (Delta, managed). See
[`data/README.md`](data/README.md).

## UC functions, metric views and view

| Object | Kind | Used by |
|--------|------|---------|
| `customer_churn_risk(p_customer_id)` | scalar function | Customer class action |
| `customer_data_quality_kpis(p_customer_id)` | table function | Customer virtual attribute |
| `call_metrics`, `invoice_metrics`, `subscription_metrics` | metric views | data sources |
| `vw_customer_360` | view | data source |

They are created in `<catalog>.<schema>` with `CREATE OR REPLACE`, so a re-run
refreshes them. The job-based class action of the original context is not
shipped (a job belongs to a workspace). Metric views need a SQL warehouse that
supports them (recent serverless or pro warehouse); a failure on one object is
reported and the other objects are still created. Grant `EXECUTE` on the
functions and `SELECT` on the views to the app service principal and users.
