# OntoBricks — Release Notes V0.9.5

**Release window:** December 2026<br>
**Type:** Patch release (v0.9.4 → v0.9.5)<br>
**Test status:** `uv run --frozen pytest -q -m "not scenario"`: 9920 passed, 337 skipped, 8 deselected.

This release is a patch on v0.9.4. It hardens the app on Lakebase Autoscaling
(synced tables, bare branch names, a clear error when the app role cannot use the
graph schema, resilient global-config reads while compute wakes), stops the Cohort
Builder from taking the app down, prevents `TaskManager` cleanup from crashing
under bursts of active tasks, fixes Graph Chat for users with non-ASCII display
names, closes several smaller gaps in deploy, Unity Catalog metadata and
Explorer search, and hardens dependencies (`filelock>=4.3.0`) and internal code
quality. No registry schema migration and no breaking MCP tool names.

---

## Highlights

- **Cohort Builder can no longer OOM-kill the app** — editing rules fired three live
  counters per edit, and each request loaded a private, uncapped copy of the whole
  graph, so a burst of edits exhausted memory. Previews now share one single-flight
  triple cache, run behind a concurrency gate, and fail closed when the graph size is
  unknown. The designer makes one `counters` call per edit and aborts the stale one.
  ([#323](https://github.com/databrickslabs/ontobricks/issues/323))
- **Lakebase synced tables work on Autoscaling** — they were registered through the
  legacy `/api/2.0/database` endpoints, which answer "Database instance is not found"
  for a project. Autoscaling projects now use `/api/2.0/postgres/synced_tables`;
  Lakebase Provisioned keeps the exact previous behaviour.
  ([#316](https://github.com/databrickslabs/ontobricks/pull/316))
- **Bare Lakebase branch names resolve against the project** — Settings → Graph DB
  pre-fills the branch from `LAKEBASE_BRANCH` (for example `production`) next to a full
  project path, which the credential layer could not resolve. The branch is now joined
  with the project everywhere it is used.
  ([#324](https://github.com/databrickslabs/ontobricks/pull/324))
- **Clear error when the app role cannot use the graph schema** — a Build against a
  schema created by another role used to fail with "permission denied for schema
  public", naming the wrong schema. It now fails fast with the schema and the exact
  `scripts/bootstrap/lakebase-perms.sh` command to run.
  ([#325](https://github.com/databrickslabs/ontobricks/pull/325))
- **Graph Chat works for non-ASCII display names** — every tool call failed with
  "'ascii' codec can't encode characters" for users such as Korean-named accounts.
  Loopback headers are now re-encoded as the bytes they arrived with.
  ([#311](https://github.com/databrickslabs/ontobricks/pull/311))
- **No more access-denied window after a deploy** — `databricks bundle deploy` rewrites
  the app ACL and dropped the app service principal's own `CAN_MANAGE`; users landed on
  `/access-denied?reason=bootstrap` until the last deploy step ran. Permissions are
  now restored before the apps start.
  ([#312](https://github.com/databrickslabs/ontobricks/pull/312))
- **Explorer keeps the searched entities when the expand cap is hit** — entities are
  ranked by their nearest hop before the cap, so the seeds and their direct neighbours
  survive instead of being dropped in favour of level-2 neighbours.
  ([#314](https://github.com/databrickslabs/ontobricks/pull/314))
- **Unity Catalog metadata no longer shows phantom columns** — tables with auto
  liquid clustering or partitioning appended "# Clustering Information" /
  "# Partition Information" rows to `DESCRIBE`, which were counted as columns.
  ([#315](https://github.com/databrickslabs/ontobricks/pull/315))
- **Knowledge Graph search defaults to "Contains"** — the Find panel preselected
  "Starts with", which hid terms in the middle of a label or URI while the backend
  already defaulted to "contains". "Starts with" remains available.
  ([#330](https://github.com/databrickslabs/ontobricks/issues/330))
- **Failed global-config reads can no longer wipe saved settings** — when Lakebase
  compute was waking from scale-to-zero, a failed read was cached as an empty
  config and a subsequent save could merge into that empty blob. Failed reads now
  serve the last good config, retry once on cold start, and block saves whose own
  read failed.
  ([#313](https://github.com/databrickslabs/ontobricks/pull/313),
  [#319](https://github.com/databrickslabs/ontobricks/issues/319))
- **`TaskManager` cleanup no longer crashes under active-task bursts** — when more
  than 100 tasks were concurrently `PENDING`/`RUNNING`, `_cleanup_old_tasks` drained
  its candidate list and raised `IndexError: pop from empty list` on every new task.
  ([#337](https://github.com/databrickslabs/ontobricks/pull/337))
- **Security floor and code-review hardening** — raised the transitive `filelock`
  floor to `>=4.3.0` (`4.3.3` in `uv.lock`) to clear 30 open Dependabot alerts, and
  resolved code-review findings (MCP HTTP client `ContextVar` mutable default,
  `test_sql_query` `warehouse_id` logging, closure loop-variable bindings, forward
  references and unused locals).

---

## Cohorts

- Live previews share a **single-flight triple cache**: one graph load per graph
  (per-graph lock, 30 s TTL, at most 2 graphs retained). A graph above the cap gets a
  negative cache entry. The cache is dropped after `materialize`.
- A **process-wide concurrency gate** limits parallel previews
  (`ONTOBRICKS_COHORT_PREVIEW_CONCURRENCY`, default `2`). A saturated request returns
  `{"busy": true}` after 5 s and the UI shows a hint.
- The size guard now **fails closed**: when the `COUNT` errors, the preview returns
  `too_large` with `size_unknown` instead of loading the graph. The cap is
  configurable with `ONTOBRICKS_COHORT_PREVIEW_MAX_TRIPLES` (default `100000`), and
  backends without a cheap count are checked after the load.
- New `POST /dtwin/cohorts/preview/counters` returns class, matching and edge counts
  from one graph load. The designer uses it instead of the `class-stats`, `node-count`
  and `edge-count` calls and cancels the stale in-flight request.
- *Explain* is guarded like the other previews, and every preview goes through one
  `_run_preview` helper. The UI shows hints for `too_large`, `size_unknown` and `busy`
  in the counters, trace, explain and sample-values picker.
- Lowering `ONTOBRICKS_GRAPH_QUERY_TIMEOUT_S` is not a workaround for this problem; it
  does not bound memory.

## Lakebase

- **Synced tables on Autoscaling.** A manager bound to a project branch creates
  through the Postgres API (`spec.branch`, `spec.postgres_database`). It falls back to
  the database API only when the Postgres API cannot serve that project or branch
  (not enabled, route missing, or a not-found that names the project or branch). A
  missing source table, catalog or pipeline surfaces as is. Get and delete try the
  Postgres API first and the database API for tables registered there. Errors are
  classified from the SDK `error_code` and HTTP status class, not message substrings.
  A manager bound to a Provisioned instance never calls the Postgres API.
- **`purge_data=False`.** The Postgres delete has no purge option and always drops the
  Postgres table. `delete_synced_database_table(purge_data=False)` now probes the
  Postgres API first and raises a `ValidationError` for a table registered there
  instead of dropping it with a warning. Legacy tables are deleted through the
  database API with `purge_data=false` as before. All current callers pass
  `purge_data=True`.
- **Project matching** for the create fallback matches `projects/<project>` or a
  quoted name only, not a bare word such as "main table not found".
- **Bare branch resolution.** `resolve_lakebase_branch_path()` joins a bare branch with
  `lakebase_project` (adding `projects/` to a bare project id). A full path, an empty
  branch (Provisioned) or a missing project is returned unchanged. It is used by
  `GraphDBFactory`, the graph DB, tables and permissions health probes, the Lakebase
  engine settings, and `GET /settings/graph-engine/lakebase-pg-schemas`, which now
  accepts the project selected in the form (the schema picker sends it).
- **Schema privilege check.** Postgres drops a schema the session has no `USAGE` on
  from the `search_path`, so an unqualified `CREATE TABLE` fell through to `public`.
  `ensure_schema_writable()` checks `USAGE` and `CREATE` right after
  `CREATE SCHEMA IF NOT EXISTS` and raises an `InfrastructureError` naming the schema
  and the `lakebase-perms.sh` command. Same behaviour on Autoscaling and Provisioned.

## Explorer and Knowledge Graph

- The expand query ranks entities by `MIN(hop)` before the cap
  (`ranked_entity_ctes()`, shared by the Lakebase and Delta expand), and orders by the
  `hop` alias because Databricks SQL resolves `ORDER BY MIN(hop)` to `MIN(MIN(hop))`
  and fails. Remaining limit: a single level larger than the cap is still truncated
  without an `ORDER BY`.
- Knowledge Graph → Find preselects **Contains**; the JavaScript fallback is also
  `contains`. Searching by class name, attribute value or synonym is tracked
  separately as feature requests.

## Graph Chat

The Graph Chat, Graph Interpreter and Cohort agents build their loopback client from
one helper (`loopback_forwarded_headers()` selects, `loopback_wire_headers()`
re-encodes as latin-1, or UTF-8 for real Unicode). The change is transport-only: no
prompt or tool-schema change, so no eval delta. One behaviour change: `metrics/interpret`
used to forward only `x-forwarded-*` and `x-csrf-token`; it now forwards the same set
as chat (adds `x-real-*` and `referer`). Its only loopback call goes through the same
`PermissionMiddleware`.

## Deploy

`scripts/deploy.sh` has a new step 6c that runs `scripts/bootstrap/app-permissions.sh`
for both apps after `bundle deploy` (and the 6b re-deploy) and before step 8 starts
them. It honours `--no-bootstrap` and only warns on failure. Step 10 stays as an
idempotent backstop; both share `grant_app_self_permissions()`.

## Unity Catalog

`get_table_columns()` stops at the first blank or `#` row of the `DESCRIBE` result, so
clustering and partition sections no longer inflate column counts or flag phantom
columns as missing descriptions.

## Registry and Task Manager

- **Global-config read resilience (#313 / #319).** `GlobalConfig.load_global_config()`
  now raises on read errors instead of returning `{}` (returning `{}` only when no row
  exists). `GlobalConfigService` stores only successful reads in its shared cache,
  serves the last good read of any age on failure (with a 10 s retry window), and
  retries a cold-start first read (`1 s`, then `2 s`) while Lakebase compute wakes.
  Saves (`_save` / `_save_merged`) refuse to write unless the read in the same call
  succeeded, and process-wide setters (`set_registry_cache_ttl`,
  `set_graph_query_timeout_s`, `set_graph_chat_result_cap`) apply their override only
  after a successful save. `GitHubMirror.config_for()` no longer caches failed config
  reads for 60 s, and `BuildScheduler` calls `global_config_service.invalidate()`
  instead of clearing private cache attributes.
- **TaskManager cleanup overflow (#337).** `_cleanup_old_tasks()` in
  `src/back/core/task_manager/TaskManager.py` now bounds its eviction loop by
  remaining candidates (`while sorted_tasks and len(self._tasks) > self._max_tasks`),
  so active tasks are never evicted and bursts above `_max_tasks` do not raise
  `IndexError`.

## Security and code quality

- **Transitive `filelock>=4.3.0` (`4.3.3` in `uv.lock`).** Clears 30 open Dependabot
  alerts (5 moderate, 25 low; GHSA-jcf5-mpj4-xfg8 and related, plus GHSA-386w-3w6q-9c53)
  affecting `SoftFileLock` / `ReadWriteLock` / `StrictSoftFileLock` via `torch`,
  `huggingface-hub` (`pitfalls` extra) and `pip-audit` (`cachecontrol`, dev group).
  `filelock` is not imported directly in `src/`.
- **Global code-review fixes.** Replaced a mutable `ContextVar` default in
  `src/mcp-server/server/http_client.py`, fixed `test_sql_query` in
  `src/api/routers/internal/mapping.py` so errors log the actual `warehouse_id`
  instead of `"?"`, bound loop variables in closures (`IofImportService.py`,
  `Mapping.py`), added missing `TYPE_CHECKING` imports (`Ontology.py`,
  `DomainSession.py`), and removed seven unused locals.

---

## Documentation

`docs/advanced_features.md` (cohort preview endpoint, safeguards and environment
variables), `README.md`, `docs/README.md`.

---

## Upgrade notes

- No configuration change required and no registry schema migration. One transitive
  dependency security floor was raised: `filelock>=4.3.0` (`4.3.3` in `uv.lock`).
- **Deploy.** Run `make deploy` to pick up the new pre-start permission step. Use
  `--no-bootstrap` only if you restore the app permissions another way.
- **Lakebase.** If a Build now fails with the new schema-privilege error, the app role
  lacks `USAGE` / `CREATE` on the graph schema: run
  `scripts/bootstrap/lakebase-perms.sh` with the command shown in the message. This
  replaces the old "permission denied for schema public" failure; it does not add a
  new requirement.
- **Lakebase Autoscaling.** Synced tables are now created through the Postgres API. If
  that API is not enabled for the project, creation falls back to the database API as
  before. A bare `LAKEBASE_BRANCH` in a saved Graph DB config needs no edit.
- **`purge_data=False`.** Code calling `delete_synced_database_table(purge_data=False)`
  on an Autoscaling table now gets a `ValidationError`; the Postgres API cannot keep
  the data.
- **Cohorts.** On graphs above the cap, or when the size cannot be determined, the live
  counters show `—`; use *Save rule* and *Materialise*, or narrow the rule. When two
  previews already run, a third shows a "busy" hint; raise
  `ONTOBRICKS_COHORT_PREVIEW_CONCURRENCY` only if the app has the memory for it. The
  separate `node-count` and `edge-count` routes remain available.
- **Explorer search.** The default match is now *Contains*, so searches return more
  results than with *Starts with*; pick *Starts with* from the Match list to keep the
  old behaviour.
- **Graph Chat.** `metrics/interpret` now forwards `x-real-*` and `referer` headers
  on its loopback call.

---

## Contributors

Most fixes in this release were contributed by **Simyung Yang**
([@SimyungYang](https://github.com/SimyungYang)): PRs
[#311](https://github.com/databrickslabs/ontobricks/pull/311),
[#312](https://github.com/databrickslabs/ontobricks/pull/312),
[#313](https://github.com/databrickslabs/ontobricks/pull/313),
[#314](https://github.com/databrickslabs/ontobricks/pull/314),
[#315](https://github.com/databrickslabs/ontobricks/pull/315),
[#316](https://github.com/databrickslabs/ontobricks/pull/316),
[#324](https://github.com/databrickslabs/ontobricks/pull/324) and
[#325](https://github.com/databrickslabs/ontobricks/pull/325), and by **Amine
Kerboute** ([@CactusQuill](https://github.com/CactusQuill)): PR
[#337](https://github.com/databrickslabs/ontobricks/pull/337). Thank you.
