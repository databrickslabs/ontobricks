#!/usr/bin/env bash
# ── OntoBricks deployment configuration ─────────────────────────────
#
# SINGLE SOURCE OF TRUTH for everything `make deploy` needs.
# Sourced by `scripts/deploy.sh`. Every variable is env-overridable
# (`FOO=bar make deploy`) so CI can drive deployments without
# committing per-environment changes.
#
# ┌─────────────────────────────────────────────────────────────────┐
# │  TO DEPLOY A NEW INSTANCE (keeps existing apps):                │
# │    1. Set DEFAULT_INSTANCE_ID (e.g. "07x").                     │
# │    2. Set DEFAULT_LAKEBASE_DATABASE (created if missing).       │
# │    3. Optionally set DEFAULT_DATABRICKS_PROFILE if you use a    │
# │       non-default Databricks CLI profile.                       │
# │    4. Optionally set DEFAULT_LAKEBASE_SCHEMA if you want a      │
# │       specific schema name (defaults to app-name slug).         │
# │    5. Optionally set DEFAULT_REGISTRY_SCHEMA if the UC schema   │
# │       differs from the app-name slug.                           │
# │                                                                  │
# │  App name + DAB target are derived from INSTANCE_ID so each     │
# │  instance gets its own Terraform state (no destroy/rename).     │
# │  The Lakebase db-… resource segment is resolved automatically.  │
# └─────────────────────────────────────────────────────────────────┘
#
# Sections:
#   0a. Instance identity  — change these per deployment.
#   0b. Workspace constants — set once per workspace.
#   0c. Derived defaults   — auto-computed; do not edit.
#   1.  Apps               — exports for the app names
#   2.  DAB target         — which `databricks.yml` target to deploy
#   3.  DAB vars           — values for `databricks.yml > variables:`
#   4.  Runtime fallbacks  — values rendered into `app.yaml` at deploy time

# ── 0a. Instance identity ────────────────────────────────────────────
# THE ONLY LINE YOU NEED TO CHANGE to create a new deployment.
# Lowercase alphanumeric + hyphens only (becomes part of the app name
# and the DAB target: ``dev-lakebase-<id>``).
# Env-overridable: ``DEFAULT_INSTANCE_ID=080 make deploy``.
DEFAULT_INSTANCE_ID="${DEFAULT_INSTANCE_ID:-10x}"

# Optional: force a DAB target instead of the auto ``ontobricks-<id>``.
# Use only to keep managing a pre-INSTANCE_ID deploy whose local state
# still lives under the unsuffixed ``ontobricks``.
#DEFAULT_DAB_TARGET="ontobricks"

# ── 0b. Workspace constants ──────────────────────────────────────────
# Set once for your workspace. Shared across all instances deployed here.

# Databricks CLI profile (`databricks auth profiles`). Leave empty to use
# the CLI default profile. Exported as DATABRICKS_CONFIG_PROFILE for all
# `databricks` invocations when this file is sourced (make deploy, bootstrap, …).
DEFAULT_DATABRICKS_PROFILE="${DEFAULT_DATABRICKS_PROFILE-DEFAULT}"

# SQL Warehouse. Leave empty to use the workspace Serverless Starter Warehouse
# (resolved at deploy time). A set id is never replaced.
DEFAULT_WAREHOUSE_ID="d2096aa075ad44a3"
# Bind the warehouse as an Apps `sql-warehouse` resource (needs CAN_MANAGE on
# it). "false" renders the id as a literal env var instead; the app service
# principals then need CAN_USE granted separately (bootstrap tries it).
DEFAULT_BIND_SQL_WAREHOUSE="true"

# Unity Catalog
DEFAULT_REGISTRY_CATALOG="benoit_cayla"
# UC schema for the registry Delta objects (Knowledge Graph builds)
DEFAULT_REGISTRY_SCHEMA="ontobricks_demo_10_repository"

# Lakebase Autoscaling project + branch
DEFAULT_LAKEBASE_PROJECT="ontobricks-demo-10-registry"
DEFAULT_LAKEBASE_BRANCH="production"
# Postgres database (datname) on the shared Lakebase instance — the value of
# status.postgres_database from list-databases (underscores OK). Do NOT copy the
# hyphenated database_id from the resource path name; those differ when the
# datname contains underscores (API uses hyphens only in database_id / RFC-1123).
# Each app gets its own SCHEMA inside this database.
DEFAULT_LAKEBASE_DATABASE="ontobricks_demo_10_registry_db"
# Postgres schema inside the Lakebase database, Each instance should have its own schema for isolation.
DEFAULT_LAKEBASE_SCHEMA="ontobricks_demo_10_registry_sc"
# Example — reuse existing schema: DEFAULT_LAKEBASE_SCHEMA="ontobricks_demo"

# Private Python package repository (Artifactory, Nexus, …) for workspaces
# whose App compute cannot reach public PyPI. Leave empty to use PyPI.
# Give the repository URL; the PEP 503 index (<url>/simple) is derived.
# Both apps install from it at build (PIP_INDEX_URL) and startup
# (UV_INDEX_URL); deploy.sh re-locks uv.lock against it for the upload
# only — the committed lock is restored afterwards.
#   e.g. https://artifactory.example.com/artifactory/api/pypi/pypi-remote
DEFAULT_PYPI_REPOSITORY_URL=""
# "true" when the repository requires credentials. Store the username and
# token once in a Databricks secret scope you own (CAN MANAGE); deploy.sh
# composes the authenticated index URL into <scope>/pypi-index-url and
# binds it to both apps. Only supported on dev-lakebase-<id> targets.
DEFAULT_PYPI_REPOSITORY_AUTH="false"
DEFAULT_PYPI_REPOSITORY_SECRET_SCOPE=""
DEFAULT_PYPI_REPOSITORY_USERNAME_KEY="pypi-username"
DEFAULT_PYPI_REPOSITORY_TOKEN_KEY="pypi-token"

# Deploy as a Databricks service principal (OAuth M2M) instead of the CLI
# profile user. The profile is only used to read the SP's OAuth client id and
# secret from this scope; every later call (bundle deploy, bootstrap, SDK)
# runs as the SP, which then owns the apps. The profile user keeps CAN_MANAGE
# on both apps. Leave the scope empty to deploy as the profile user.
DEFAULT_DEPLOY_SP_SECRET_SCOPE=""
DEFAULT_DEPLOY_SP_CLIENT_ID_KEY="client-id"
DEFAULT_DEPLOY_SP_CLIENT_SECRET_KEY="client-secret"
# Human user granted CAN_MANAGE on both apps (OntoBricks admin) and job failure
# e-mails. Empty → the CLI profile user. Set it when the profile is itself a
# service principal, otherwise no human ends up managing the apps.
DEFAULT_APP_MANAGER_USER=""

# Run both apps as the deploy service principal instead of their auto-created
# app SPs. Use it when that SP already holds the Unity Catalog grants (USE
# CATALOG on the registry catalog + privileges on the registry schema) and
# nobody can grant UC privileges to fresh app SPs. Deploy then performs no UC
# grants at all. Needs DEPLOY_SP_SECRET_SCOPE. deploy.sh copies the SP's OAuth
# secret into DEFAULT_APP_RUN_AS_SP_SECRET_SCOPE (a scope the SP can MANAGE —
# binding a secret to an app requires it) and binds it to both apps.
DEFAULT_APP_RUN_AS_DEPLOY_SP="false"
DEFAULT_APP_RUN_AS_SP_SECRET_SCOPE=""

# ── 0c. Derived defaults (auto-computed — do NOT edit) ────────────────
DEFAULT_APP_NAME="ontobricks-${DEFAULT_INSTANCE_ID}"
DEFAULT_MCP_APP_NAME="mcp-${DEFAULT_APP_NAME}"

# DAB resource keys (static identifiers in databricks.yml). Same keys are
# fine across instances — isolation comes from a distinct DAB *target*
# (and therefore a distinct ``.databricks/bundle/<target>/`` tfstate),
# not from renaming these keys.
DEFAULT_APP_RESOURCE_KEY="ontobricks_dev_app"
DEFAULT_MCP_APP_RESOURCE_KEY="mcp_ontobricks_app"

# Per-instance DAB target → separate local Terraform state.
# Always Lakebase (registry is Postgres). Override with an explicit
# DAB_TARGET=… / DEFAULT_DAB_TARGET=… only when you still manage a
# pre-INSTANCE_ID deploy under unsuffixed ``dev-lakebase``.
DEFAULT_DAB_TARGET="${DEFAULT_DAB_TARGET:-dev-lakebase-${DEFAULT_INSTANCE_ID}}"

# ── 0d. app.yaml runtime fallback literals ───────────────────────────
DEFAULT_APP_TRIPLESTORE_TABLE_NAME="default_triplestore"
DEFAULT_APP_MLFLOW_TRACKING_URI="databricks"

# ── 0e. Databricks CLI profile ───────────────────────────────────────
# Override for one-off runs: DATABRICKS_CONFIG_PROFILE=my-profile make deploy
if [[ -n "${DATABRICKS_CONFIG_PROFILE:-$DEFAULT_DATABRICKS_PROFILE}" ]]; then
    export DATABRICKS_CONFIG_PROFILE="${DATABRICKS_CONFIG_PROFILE:-$DEFAULT_DATABRICKS_PROFILE}"
fi

# ── 1. Apps ─────────────────────────────────────────────────────────
export INSTANCE_ID="${INSTANCE_ID:-$DEFAULT_INSTANCE_ID}"
export APP_NAME="${APP_NAME:-$DEFAULT_APP_NAME}"
export MCP_APP_NAME="${MCP_APP_NAME:-$DEFAULT_MCP_APP_NAME}"
# MCP app service-principal client id for UI identity swap (#208).
# Looked up from the existing MCP app in deploy.sh before yaml render.
export MCP_SP_CLIENT_ID="${MCP_SP_CLIENT_ID:-}"
export APP_RESOURCE_KEY="${APP_RESOURCE_KEY:-$DEFAULT_APP_RESOURCE_KEY}"
export MCP_APP_RESOURCE_KEY="${MCP_APP_RESOURCE_KEY:-$DEFAULT_MCP_APP_RESOURCE_KEY}"

# Legacy MCP connector mode (Unity Catalog HTTP connection with
# is_mcp_connection=true and no Unity Gateway MCP Service registration).
# Enabled by default so `make deploy` creates/updates the Legacy MCP connection
# in Databricks One (/one/tools/connections). Set ONTOBRICKS_MCP_LEGACY=false
# to skip it.
DEFAULT_ONTOBRICKS_MCP_LEGACY="true"
export ONTOBRICKS_MCP_LEGACY="${ONTOBRICKS_MCP_LEGACY:-$DEFAULT_ONTOBRICKS_MCP_LEGACY}"
export MCP_LEGACY_CONNECTION_NAME="${MCP_LEGACY_CONNECTION_NAME:-}"
export MCP_LEGACY_SP_NAME="${MCP_LEGACY_SP_NAME:-}"
export MCP_LEGACY_GRANT_PRINCIPAL="${MCP_LEGACY_GRANT_PRINCIPAL:-account users}"

# ── 2. DAB target ───────────────────────────────────────────────────
# Auto: ``dev-lakebase-<INSTANCE_ID>``. Legacy unsuffixed ``dev-lakebase``
# still works when forced via ``DAB_TARGET=dev-lakebase make deploy``
# (uses the static target in databricks.yml; no generated instance target).
export DAB_TARGET="${DAB_TARGET:-$DEFAULT_DAB_TARGET}"

# ── 3. DAB variable overrides (databricks.yml > variables:) ─────────
# A quoted "#oldid" leftover is not a warehouse id — treat it as unset.
if [[ "${WAREHOUSE_ID:-}" == \#* ]]; then
    unset WAREHOUSE_ID
fi
export WAREHOUSE_ID="${WAREHOUSE_ID:-$DEFAULT_WAREHOUSE_ID}"
export BIND_SQL_WAREHOUSE="${BIND_SQL_WAREHOUSE:-$DEFAULT_BIND_SQL_WAREHOUSE}"

# Unity Catalog registry catalog/schema (Delta objects for KG builds).
export REGISTRY_CATALOG="${REGISTRY_CATALOG:-$DEFAULT_REGISTRY_CATALOG}"
# Env-overridable so `scripts/update-deployed-app.sh` can pin the schema it
# read back from a live app. `make deploy` `unset`s REGISTRY_SCHEMA first, so
# the routine deploy still always uses DEFAULT_REGISTRY_SCHEMA.
export REGISTRY_SCHEMA="${REGISTRY_SCHEMA:-$DEFAULT_REGISTRY_SCHEMA}"

# Lakebase project / branch.
export LAKEBASE_PROJECT="${LAKEBASE_PROJECT:-$DEFAULT_LAKEBASE_PROJECT}"
export LAKEBASE_BRANCH="${LAKEBASE_BRANCH:-$DEFAULT_LAKEBASE_BRANCH}"

# Lakebase Postgres datname and schema — always taken from the file (not
# from the shell environment) so stale exports never bleed through.
export LAKEBASE_DATABASE="${DEFAULT_LAKEBASE_DATABASE}"
export LAKEBASE_SCHEMA="${DEFAULT_LAKEBASE_SCHEMA}"

# db-… resource segment — resolved by deploy.sh from LAKEBASE_DATABASE
# via the Databricks API. Exposed here so it can be overridden in CI
# without re-running the API lookup (e.g. LAKEBASE_DATABASE_RESOURCE_SEGMENT=db-xxx make deploy).
export LAKEBASE_DATABASE_RESOURCE_SEGMENT="${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}"

# Private package repository.
export PYPI_REPOSITORY_URL="${PYPI_REPOSITORY_URL:-$DEFAULT_PYPI_REPOSITORY_URL}"
export PYPI_REPOSITORY_AUTH="${PYPI_REPOSITORY_AUTH:-$DEFAULT_PYPI_REPOSITORY_AUTH}"
export PYPI_REPOSITORY_SECRET_SCOPE="${PYPI_REPOSITORY_SECRET_SCOPE:-$DEFAULT_PYPI_REPOSITORY_SECRET_SCOPE}"
export PYPI_REPOSITORY_USERNAME_KEY="${PYPI_REPOSITORY_USERNAME_KEY:-$DEFAULT_PYPI_REPOSITORY_USERNAME_KEY}"
export PYPI_REPOSITORY_TOKEN_KEY="${PYPI_REPOSITORY_TOKEN_KEY:-$DEFAULT_PYPI_REPOSITORY_TOKEN_KEY}"
# Written by deploy.sh (composed authenticated index URL); not user-edited.
export PYPI_REPOSITORY_INDEX_KEY="pypi-index-url"

# Deploy service principal (see section 0b).
export DEPLOY_SP_SECRET_SCOPE="${DEPLOY_SP_SECRET_SCOPE:-$DEFAULT_DEPLOY_SP_SECRET_SCOPE}"
export DEPLOY_SP_CLIENT_ID_KEY="${DEPLOY_SP_CLIENT_ID_KEY:-$DEFAULT_DEPLOY_SP_CLIENT_ID_KEY}"
export DEPLOY_SP_CLIENT_SECRET_KEY="${DEPLOY_SP_CLIENT_SECRET_KEY:-$DEFAULT_DEPLOY_SP_CLIENT_SECRET_KEY}"
export APP_MANAGER_USER="${APP_MANAGER_USER:-$DEFAULT_APP_MANAGER_USER}"
export APP_RUN_AS_DEPLOY_SP="${APP_RUN_AS_DEPLOY_SP:-$DEFAULT_APP_RUN_AS_DEPLOY_SP}"
export APP_RUN_AS_SP_SECRET_SCOPE="${APP_RUN_AS_SP_SECRET_SCOPE:-$DEFAULT_APP_RUN_AS_SP_SECRET_SCOPE}"
# Written by deploy.sh (copy of the deploy SP's OAuth secret); not user-edited.
export APP_RUN_AS_SP_SECRET_KEY="run-as-sp-secret"
# Set by deploy.sh to the deploy SP's client id when APP_RUN_AS_DEPLOY_SP=true.
export APP_RUN_AS_SP_CLIENT_ID="${APP_RUN_AS_SP_CLIENT_ID:-}"

# ── 4. app.yaml runtime fallbacks ───────────────────────────────────

# MCP companion URL (leave empty for local dev).
export APP_ONTOBRICKS_URL="${APP_ONTOBRICKS_URL:-}"

# DBSQL warehouse fallback.
export APP_SQL_WAREHOUSE_FALLBACK="${APP_SQL_WAREHOUSE_FALLBACK:-$WAREHOUSE_ID}"

# Default triplestore table.
export APP_TRIPLESTORE_TABLE="${APP_TRIPLESTORE_TABLE:-${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}.${DEFAULT_APP_TRIPLESTORE_TABLE_NAME}}"

# Registry catalog/schema runtime fallbacks (local dev / MCP without bound resource).
export APP_REGISTRY_CATALOG="${APP_REGISTRY_CATALOG:-$REGISTRY_CATALOG}"
export APP_REGISTRY_SCHEMA="${APP_REGISTRY_SCHEMA:-$REGISTRY_SCHEMA}"

# Lakebase runtime values rendered into app.yaml — always from file.
export APP_LAKEBASE_SCHEMA="${LAKEBASE_SCHEMA}"
export APP_LAKEBASE_DATABASE="${LAKEBASE_DATABASE}"
export APP_LAKEBASE_PROJECT="${APP_LAKEBASE_PROJECT:-$LAKEBASE_PROJECT}"
export APP_LAKEBASE_BRANCH="${APP_LAKEBASE_BRANCH:-$LAKEBASE_BRANCH}"

# Lakebase managed-synced UC catalog (leave empty to auto-resolve).
# Intentionally NOT using :- so stale exports never bleed through.
export APP_SYNC_UC_CATALOG=""

# Example contexts shipped under examples/ (see examples/README.md).
# EXAMPLE_SEED_ENABLED  - import examples/*/*.obx at app startup and at deploy
#                         when the context does not exist yet (never overwrites).
# EXAMPLE_CATALOG       - Unity Catalog catalog of the example tables
#                         (empty = the registry catalog).
# EXAMPLE_SCHEMA        - schema of the example tables.
# EXAMPLE_LOAD_DATA     - deploy-time only: also create the example Delta tables
#                         (examples/example_customer/install.sh --data-only).
export EXAMPLE_SEED_ENABLED="${EXAMPLE_SEED_ENABLED:-true}"
export EXAMPLE_CATALOG="${EXAMPLE_CATALOG:-}"
export EXAMPLE_SCHEMA="${EXAMPLE_SCHEMA:-example_customer}"
export EXAMPLE_LOAD_DATA="${EXAMPLE_LOAD_DATA:-false}"

# MLflow tracking URI.
export APP_MLFLOW_TRACKING_URI="${APP_MLFLOW_TRACKING_URI:-$DEFAULT_APP_MLFLOW_TRACKING_URI}"

# PEP 503 index for the private repository (empty → public PyPI).
_pypi_index="${PYPI_REPOSITORY_URL%/}"
if [[ -n "$_pypi_index" && "$_pypi_index" != */simple ]]; then
    _pypi_index="${_pypi_index}/simple"
fi
export APP_PYPI_INDEX_URL="$_pypi_index"
unset _pypi_index

# Default UI language (en | ko). Users can switch per browser in the app.
export APP_UI_LANG="${APP_UI_LANG:-en}"
