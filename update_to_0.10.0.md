# Updating OntoBricks to 0.10.0

This guide covers a fresh 0.10.0 install and an in-place upgrade from 0.9.x.
Older lines must reach 0.9 first (`releases/ReleaseNotes_V0.9.0.md` and, for
pre-0.8 registries, `scripts/migrations/upgrade_0.7_to_0.8.sql`).

For an explicit, auditable one-shot SQL migration of the Lakebase registry from
0.9.x to 0.10.0, use **`scripts/migrations/upgrade_0.9_to_0.10.sql`**. Schema
migrations and service-principal grants are also applied automatically by the
deployment path (`make deploy` / `make bootstrap-lakebase` /
`scripts/update-deployed-app.sh`).

## Supported paths

- **Fresh installation:** deploy 0.10.0 to new Databricks Apps and initialize a
  new registry.
- **In-place upgrade:** keep the existing UI and MCP app names, resource
  bindings, registry data, and app URLs while replacing 0.9.x code with 0.10.0.

## Before you start

1. Schedule a maintenance window and stop registry writes.
2. Back up Lakebase (`pg_dump`) and `scripts/deploy.config.sh` **before**
   checking out 0.10.0. Sample defaults move from `09x` to `10x`; a pull can
   overwrite a working 0.9 config and create **new** apps.

   ```bash
   pg_dump "$PGURL" --format=custom --file=ontobricks-before-0.10.dump
   cp scripts/deploy.config.sh scripts/deploy.config.sh.pre-0.10
   databricks apps get <UI_APP_NAME> -o json > ui-app.pre-0.10.json
   databricks apps get <MCP_APP_NAME> -o json > mcp-app.pre-0.10.json
   ```

3. Confirm the CLI workspace and `psql`:

   ```bash
   databricks current-user me
   psql --version
   ```

4. Install the committed 0.10.0 dependency set without rewriting `uv.lock`:

   ```bash
   uv sync --frozen --extra lakebase
   ```

## Fresh 0.10.0 installation

1. Provision warehouse and Lakebase (`scripts/bootstrap/setup-lakebase.sh`).
2. Edit `scripts/deploy.config.sh` for this **new** instance (do not reuse a 0.9 backup).
3. `make deploy-check` then `make deploy`.
4. Confirm SQL warehouse and postgres bindings on both apps.
5. **Settings → Registry → Initialize**, then `make bootstrap-lakebase`.
6. Grant **end users** (not only the app SP) Unity Catalog `SELECT` / `USE` /
   `EXECUTE` on data they will query. UC **reads** run on-behalf-of the
   signed-in user. Builds still use the app service principal.

See `docs/deployment.md` for first-install permissions, including the OBO
section.

## Upgrade an existing 0.9.x deployment

### Keep `scripts/deploy.config.sh`

After checkout, restore the backup if git replaced the file:

```bash
cp scripts/deploy.config.sh.pre-0.10 scripts/deploy.config.sh
```

Keep live 0.9 knobs: `DEFAULT_INSTANCE_ID`, warehouse, UC catalog/schema,
Lakebase project/branch/database/schema, and DAB target. Changing
`DEFAULT_INSTANCE_ID` to `10x` creates `ontobricks-10x` /
`mcp-ontobricks-10x` — a parallel install, not an in-place upgrade.

### Option A — Explicit one-shot SQL migration (recommended for DBAs / manual upgrades)

Run `scripts/migrations/upgrade_0.9_to_0.10.sql` as the Lakebase schema/table
owner before or right after deploying 0.10.0:

```bash
# Default schema (ontobricks_registry):
psql "$PGURL" -f scripts/migrations/upgrade_0.9_to_0.10.sql

# Custom registry schema (matches LAKEBASE_SCHEMA / REGISTRY_SCHEMA):
psql "$PGURL" -v reg_schema=<LAKEBASE_SCHEMA> \
     -f scripts/migrations/upgrade_0.9_to_0.10.sql
```

The script is wrapped in a transaction (`ON_ERROR_STOP on`), is idempotent
(`ADD COLUMN IF NOT EXISTS` / `CREATE TABLE IF NOT EXISTS`), requires no data
backfill, and runs a built-in sanity check before committing. After running it,
ensure app service-principal grants are up to date with `make bootstrap-lakebase`.

### Option B — Automatic migration during deploy

Redeploy with the existing apps. The deployment scripts apply code and pending
registry DDL automatically via Lakebase bootstrap:

```bash
scripts/update-deployed-app.sh <UI_APP_NAME> <MCP_APP_NAME>
```

Or, with a restored `deploy.config.sh` that still matches the live instance:

```bash
make deploy
```

`scripts/update-deployed-app.sh` does not rewrite `deploy.config.sh`. It reads
warehouse, Lakebase, and `app.yaml` from the live apps, redeploys both, and
runs Lakebase bootstrap as the schema owner.

Do not change app names or DAB target. App names are immutable; a rename
under the same Terraform state replaces the app.

### Registry changes in 0.10.0

| Object | Type | Purpose |
|--------|------|---------|
| `domain_versions.serve_backend` | column (`text NOT NULL DEFAULT ''`) | Active serving backend (`lakehouse`, `lakebase`, `neo4j`, `none`) for Initialize and Publish & Serve. |
| `domain_versions.serve_status` | column (`text NOT NULL DEFAULT 'not_served'` + `CHECK`) | Operational serving state (`not_served`, `serving`, `online`, `failed`). Pre-existing `PUBLISHED` rows with `not_served` are normalized at read time as `online`. |
| `domain_versions.last_served` | column (`text NOT NULL DEFAULT ''`) | Timestamp of the last completed Serve run. |
| `domain_versions.serve_error` | column (`text NOT NULL DEFAULT ''`) | Last Serve error message (if `serve_status = 'failed'`). |
| `simulations` | table | Named what-if simulation sandboxes per `(domain_id, version)`. |
| `simulation_runs` | table + index `idx_simulation_runs_domain_version` | Append-only history of what-if simulation runs. |
| `evolution_runs` | table + index `idx_evolution_runs_domain_parent` | Ontology Evaluate run state (compare-and-swap guarded by `revision`). |
| `evolution_results` | table + index `idx_evolution_results_run` | Append-only per-question evaluation log for Ontology Evaluate. |
| `community_runs` | table + index `idx_community_runs_domain_version` | One row per Community Detection run that finished. Backs **Settings → Automation → Runs → Community runs**. |
| `pattern_runs` | table + index `idx_pattern_runs_domain_version` | One row per Pattern Detection run that finished. Backs **Settings → Automation → Runs → Pattern runs**. |

Verify after the upgrade (read-only):

```bash
psql "$PGURL" -tAc "SELECT column_name FROM information_schema.columns
  WHERE table_schema = '<LAKEBASE_SCHEMA>'
    AND table_name = 'domain_versions'
    AND column_name IN ('serve_backend', 'serve_status', 'last_served', 'serve_error')
  ORDER BY 1"

psql "$PGURL" -tAc "SELECT table_name FROM information_schema.tables
  WHERE table_schema = '<LAKEBASE_SCHEMA>'
    AND table_name IN ('simulations', 'simulation_runs', 'evolution_runs',
                       'evolution_results', 'community_runs', 'pattern_runs')
  ORDER BY 1"
```

All 4 columns and all 6 tables must be listed. If any are missing, run
`scripts/migrations/upgrade_0.9_to_0.10.sql` or `make bootstrap-lakebase` as
the schema owner.

### After the code is live

- Confirm each user or group that queries Lakehouse data holds the UC grants
  (fail-closed: no silent fallback to the app SP).
- External / non-UI clients: HTTP `/ontology/swrl/*` moved to
  `/ontology/if-then/*`; inference field and phase `swrl` → `if_then`. Legacy
  stored rules still load.
- Health probes that parsed `GET /health` `checks` must use admin-only
  `GET /settings/diagnostics/readiness`. HTTP 200 liveness is unchanged.
- Non-browser clients posting to internal web routes need `/api/v1/` or
  `/graphql/` (CSRF).
- **MCP serves published contexts only** in 0.10.0; verify that contexts
  expected by MCP clients have a `PUBLISHED` version.

## Existing contexts after the upgrade

The registry migration only adds the serve-state columns and the new tables. It
does not rewrite context data, so existing contexts still open and load after
the upgrade. What each context needs depends on its state:

| Context state in 0.9.x | What 0.10.0 does | What to do |
|------------------------|------------------|------------|
| **PUBLISHED** | Reported as `online` on its legacy backend, and reads keep working. | Optional, but recommended: run **Refresh Backend** (Publication header) or **Refresh serve** (Context Backend page) to build the 0.10.0 `…_served` pivot and stamp the serve state. |
| **DRAFT** (never published) | Serve state is `not_served`. Nothing to migrate. | Open **Context → Setup → Initialize** and check the Status tab before publishing. |
| **Has virtual entities** | The `…_virtual` view is created at Initialize. | **Re-run Initialize** so the view exists. Publishing is blocked until every source context referenced by a virtual entity is itself PUBLISHED. |
| **Has Decision Tables or Aggregate rules** | Removed. Saved data is no longer read or written. | Recreate those rules as **Simple (IF-THEN)** or **Complex (SPARQL CONSTRUCT)**. |
| **Has Complex (SPARQL) rules** | The compiler refuses any construct outside its supported subset, on save and at run time. | Open each Complex rule, save it, and run it once to confirm it compiles. |
| **Entity or property names that differ only by case** | New duplicates are refused by the API. | Check the ontology for case-only duplicates and rename them if needed. |
| **Hierarchy instance IRI scope enabled** (opt-in, off by default) | Enabling it regenerates the R2RML. | Rebuild the graph so parent and subclass instances merge. |

Notes:

- Existing contexts keep their current **Search cache** setting. New contexts start
  with the cache off.
- Re-running **Initialize** is only required for contexts with virtual entities.
  Other contexts need no re-initialization for the upgrade itself.
- Contexts that MCP clients use must have a PUBLISHED version. MCP lists and reads
  only published contexts.

## Post-upgrade verification

1. Both apps stay on the expected names and reach `RUNNING`:

   ```bash
   databricks apps get <UI_APP_NAME> -o json
   databricks apps get <MCP_APP_NAME> -o json
   ```

   Recheck after a minute; dependency failures can appear after the first
   start response.

2. Resource bindings (SQL warehouse, postgres) unchanged.
3. `https://<UI_APP_URL>/healthz`.
4. All 4 `domain_versions` serve columns and all 6 new tables exist (queries
   under [Registry changes in 0.10.0](#registry-changes-in-0100)).
5. Open an existing context. Confirm it loads cleanly (no `column
   v.serve_backend does not exist` error), MCP policy still loads, and a
   read-only MCP tool succeeds.

## Rollback

1. Check out the previous 0.9.x source.
2. Restore `scripts/deploy.config.sh.pre-0.10`.
3. Redeploy with the same app names (`scripts/update-deployed-app.sh` or
   `make deploy`).

The 0.10.0 additive columns and tables are backwards-compatible with 0.9.x.
Restore the database dump only if registry data was damaged for a reason
unrelated to this upgrade.

## Troubleshooting

- **`Failed to load context from registry` / `column v.serve_backend does not exist`:**
  the `domain_versions` serve-state columns were not yet added (the app SP
  cannot `ALTER TABLE` on human-owned tables). Run
  `scripts/migrations/upgrade_0.9_to_0.10.sql` or `make bootstrap-lakebase` as
  the schema/table owner.
- **New apps (`ontobricks-10x`):** restore `deploy.config.sh.pre-0.10` (or set
  `DEFAULT_INSTANCE_ID` to the live suffix) and redeploy. Leave accidental 10x
  apps stopped if unused.
- **Empty Graph Explorer / mapping browse for some users:** missing per-user
  UC grants (OBO). The app SP grant is not enough for reads.
- **Broken SWRL API clients:** retarget to `/ontology/if-then/*` and the
  `if_then` inference field/phase.
- **`must be owner of table …`:** run `upgrade_0.9_to_0.10.sql` /
  `make bootstrap-lakebase` as the schema/table owner.
- **Community or Pattern runs tab is empty after the upgrade:** verify
  `community_runs` and `pattern_runs` exist and run a Detect task. Runs before
  the upgrade are not backfilled.
- **MCP cannot reach the UI:** redeploy once the UI URL is available so
  `ONTOBRICKS_URL` is rewritten into the MCP `app.yaml`.
