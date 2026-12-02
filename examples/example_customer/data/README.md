# Customer journey dataset

`generate_data.py` creates synthetic data for an energy provider and loads it
straight into Unity Catalog Delta tables through the SQL warehouse (no CSV
files). It is deterministic (`--seed`, default 42).

```bash
python3 generate_data.py --catalog main --schema example_customer \
    --warehouse <warehouse id>          # DATABRICKS_HOST / DATABRICKS_TOKEN in env
```

`install.sh` fills the connection settings from the Databricks CLI. A table that
already holds rows is kept; use `--drop-existing` to rebuild. The generic
analytical views (`vw_customer_360`, `vw_billing_summary`, `vw_consumption_analysis`)
are created only with `--with-views`. The UC functions, metric views and
`vw_customer_360` the ontology references come from `../uc/` and are created by
`create_uc_objects.py` (run by `install.sh`).

## Tables and sizes

| Table | default | medium | large |
|-------|--------:|-------:|------:|
| customer | 200 | 1,000 | 10,000 |
| contract | 300 | 1,500 | 15,000 |
| subscription | 350 | 1,750 | 17,500 |
| meter | 400 | 2,000 | 20,000 |
| meter_reading | 1,000 | 5,000 | 50,000 |
| invoice | 800 | 4,000 | 40,000 |
| payment | 700 | 3,500 | 35,000 |
| call | 300 | 1,500 | 15,000 |
| claim | 150 | 750 | 7,500 |
| interaction | 500 | 2,500 | 25,000 |
| **total** | **~4,700** | **~23,500** | **~235,000** |

Above ~50,000 rows the load uses Parquet staging and needs a Volume
(`--volume`); `install.sh --size large` sets it to
`/Volumes/<catalog>/<schema>/staging`.

## Relationships

```
customer ─┬─ contract ─┬─ subscription
          │            ├─ meter ── meter_reading
          │            └─ invoice ── payment
          ├─ call
          ├─ claim (also → contract)
          └─ interaction
```
