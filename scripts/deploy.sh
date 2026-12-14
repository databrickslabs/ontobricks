#!/usr/bin/env bash
set -euo pipefail

# ── OntoBricks Deployment Script ────────────────────────────────────
# Single-entry orchestrator for everything `make deploy` does. Every
# step is checked; on failure the script prints the step, the failing
# command, the line, and a targeted hint, then aborts (set -e + ERR trap):
#
#   1. Preflight — assert the required tooling (databricks, python3),
#      files (databricks.yml, app.yaml.template, bootstrap scripts), and
#      non-empty config values are all present before touching the API.
#   2. Verify Databricks authentication (fails fast with a login hint).
#   3. Render `app.yaml` from `app.yaml.template` so the runtime env
#      block matches `scripts/deploy.config.sh` (the single source of truth).
#   4. Validate the bundle (every DAB variable passed as `--var=key=value`
#      so `databricks.yml` stays a pure structural declaration).
#   5. Resource existence checks — confirm the SQL warehouse, registry
#      Volume, and (Lakebase target) Postgres database the bundle binds
#      to actually exist. Read-only; `--dry-run` stops here.
#   6. Deploy the bundle.
#  6b. Verify the synced source actually landed on the workspace —
#      auto-heals a stale DAB sync-snapshot (the local cache that tracks
#      "what's already uploaded"): if a critical file (run.py, pyproject.toml)
#      is missing remotely, it wipes the snapshot and re-deploys once, so the
#      app can never boot with a missing entrypoint / dependencies file.
#  6c. Restore the app SP self-permissions BEFORE the apps start —
#      `bundle deploy` rewrites the app ACL and drops them (step 10 re-checks).
#   7. (Optional, --bind) bind the existing Apps resource to this bundle.
#   8. Start the app (unless `--no-run`).
#   9. Verify the deployed app status + resource bindings.
#  10. Bootstrap the app SP self-permissions and (Lakebase target only)
#      the Postgres schema GRANTs.
#
# The bundle (databricks.yml) only manages the dev sandbox apps:
# `${APP_NAME}` (FastAPI UI) and `${MCP_APP_NAME}` (MCP companion).
# The production `ontobricks` and `mcp-ontobricks` apps were carved
# out on 2026-04-27 and live in a different repo/bundle.
#
# Usage:
#   scripts/deploy.sh                     # deploy + run (uses DAB_TARGET from config)
#   scripts/deploy.sh --dry-run           # run ALL checks (preflight→validate→resources), make NO changes
#   scripts/deploy.sh -t dev              # override target on the fly
#   scripts/deploy.sh --no-run            # deploy artifacts without starting the app
#   scripts/deploy.sh --bind              # also (re)bind the existing app to this bundle
#   scripts/deploy.sh --no-bootstrap      # skip the perm/Lakebase bootstrap steps
#   scripts/deploy.sh --skip-app-yaml     # skip the app.yaml render (use the existing file as-is)
#
# Targets:
#   - `dev-lakebase-<INSTANCE_ID>`  default — separate state per id (Lakebase registry)
#   - `dev` / `dev-lakebase`        legacy unsuffixed (static in databricks.yml)
#
# Prerequisites:
#   - Databricks CLI >= 0.250.0
#   - python3
#   - psql (libpq) — only for the Lakebase GRANT bootstrap (step 11);
#     preflight warns + prompts if it is missing on a Lakebase target.
#   - Authenticated profile (`databricks auth login --host ...`)
#   - `databricks.yml` + `app.yaml.template` + `scripts/deploy.config.sh` at the project root

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR/.."

# ── Output + error helpers ──────────────────────────────────────────
# Colours only when stdout is a TTY (CI logs stay clean).
if [[ -t 1 ]]; then
    _C_RED=$'\033[31m'; _C_GRN=$'\033[32m'; _C_YEL=$'\033[33m'
    _C_BLU=$'\033[36m'; _C_RST=$'\033[0m'
else
    _C_RED=""; _C_GRN=""; _C_YEL=""; _C_BLU=""; _C_RST=""
fi

CURRENT_STEP="startup"
begin_step() { CURRENT_STEP="$1"; echo ""; echo "${_C_BLU}── $1 ──${_C_RST}"; }
info() { echo "  $*"; }
ok()   { echo "  ${_C_GRN}✓${_C_RST} $*"; }
warn() { echo "  ${_C_YEL}⚠${_C_RST}  $*" >&2; }
die()  { echo "" >&2; echo "${_C_RED}✗ ERROR:${_C_RST} $*" >&2; exit 1; }

# shellcheck disable=SC1091
source "${SCRIPT_DIR}/_internal/_deploy-preflight.sh"

# Fired by the ERR trap on any uncaught failure (set -e). Reports which
# step failed, the exact command + line, and a targeted hint.
_on_error() {
    local rc=$1 line=$2
    echo "" >&2
    echo "${_C_RED}✗ Deployment aborted${_C_RST} (exit ${rc})" >&2
    echo "  step    : ${CURRENT_STEP}" >&2
    echo "  command : ${BASH_COMMAND}" >&2
    echo "  line    : scripts/deploy.sh:${line}" >&2
    case "$CURRENT_STEP" in
        *Validate*|*Deploy*|*Start*)
            echo "  hint    : inspect the error above; re-run \`databricks bundle validate -t ${TARGET:-?}\`" >&2
            echo "            and double-check the --var values in ${CONFIG_FILE:-scripts/deploy.config.sh}." >&2 ;;
        *auth*|*Authentication*)
            echo "  hint    : run \`databricks auth login --host https://<workspace>${DATABRICKS_CONFIG_PROFILE:+ --profile $DATABRICKS_CONFIG_PROFILE}\` then retry." >&2 ;;
        *Render*)
            echo "  hint    : check scripts/_internal/_render-app-yaml.py and the APP_* values in ${CONFIG_FILE:-scripts/deploy.config.sh}." >&2 ;;
        *Lakebase*)
            if $IS_LAKEBASE; then
                _lakebase_print_diag_hints "step failed: ${CURRENT_STEP}" \
                    "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
                    "${LAKEBASE_DATABASE}" "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" \
                    "${CONFIG_FILE:-scripts/deploy.config.sh}"
            fi ;;
    esac
    exit "$rc"
}
trap '_on_error $? $LINENO' ERR

# Single EXIT trap for everything this run creates: the committed uv.lock
# backups (step 5b) and the temp CLI config of the deploy-SP switch (step 2).
# Each part only acts on what this run created, so it is safe on any exit.
_LOCK_BACKUP_DIR=".databricks/pypi-relock"
_UV_LOCKS_BACKED_UP=false
DEPLOY_SP_CONFIG_FILE=""
_restore_uv_locks() {
    $_UV_LOCKS_BACKED_UP || return 0
    local f
    for f in uv.lock src/mcp-server/uv.lock; do
        [[ -f "${_LOCK_BACKUP_DIR}/${f//\//_}" ]] && mv -f "${_LOCK_BACKUP_DIR}/${f//\//_}" "$f"
    done
    _UV_LOCKS_BACKED_UP=false
    return 0
}
_cleanup() {
    _restore_uv_locks
    if [[ -n "${DEPLOY_SP_CONFIG_FILE:-}" ]]; then
        rm -f "$DEPLOY_SP_CONFIG_FILE"
    fi
    return 0
}
trap _cleanup EXIT

# ── Preflight assertion helpers ─────────────────────────────────────
require_cmd()  { command -v "$1" >/dev/null 2>&1 || die "Required command not found on PATH: '$1'${2:+ — $2}"; }
require_file() { [[ -f "$1" ]] || die "Required file missing: $1${2:+ — $2}"; }
require_var()  { [[ -n "${!1:-}" ]] || die "Required config variable '$1' is empty — set it in ${CONFIG_FILE} (or pass $1=… on the command line)."; }

# Succeeds when the `databricks secrets list-secrets -o json` payload on stdin
# lists a secret whose key is exactly $1 (no substring matches on other fields).
_secret_scope_has_key() {
    python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except ValueError:
    sys.exit(1)
if isinstance(data, dict):
    data = data.get("secrets") or []
sys.exit(0 if any(isinstance(s, dict) and s.get("key") == sys.argv[1] for s in data) else 1)
' "$1"
}

# ── 0. Load configuration ───────────────────────────────────────────
CONFIG_FILE="scripts/deploy.config.sh"
require_file "$CONFIG_FILE" "the deploy configuration (single source of truth)"
# shellcheck disable=SC1090
. "$CONFIG_FILE"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/_internal/_ensure-instance-target.sh"

# Local CLI flags — override (don't pollute) what the config exported.
TARGET="$DAB_TARGET"
NO_RUN=false
DO_BIND=false
DO_BOOTSTRAP=true
RENDER_APP_YAML=true
DRY_RUN=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        -t|--target)        TARGET="${2:-}"; [[ -n "$TARGET" ]] || die "-t/--target requires a value"; shift 2 ;;
        --no-run)           NO_RUN=true; shift ;;
        --bind)             DO_BIND=true; shift ;;
        --no-bootstrap)     DO_BOOTSTRAP=false; shift ;;
        --skip-app-yaml)    RENDER_APP_YAML=false; shift ;;
        --dry-run|--check)  DRY_RUN=true; shift ;;
        -h|--help)
            sed -n '4,50p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *) die "Unknown option: $1 (run with --help for usage)" ;;
    esac
done

# Per-INSTANCE_ID target (``dev-lakebase-<id>``) → write the
# generated DAB target so Terraform state lives under a fresh directory and
# cannot destroy an app tracked by another instance's target.
ensure_instance_target "$TARGET" \
    || die "failed to materialise DAB target '${TARGET}' (check DEFAULT_INSTANCE_ID)"

IS_LAKEBASE=false
[[ "$TARGET" == *lakebase* ]] && IS_LAKEBASE=true

# ── DAB variable overrides ──────────────────────────────────────────
# Composed from the env exported by `deploy.config.sh`. If you add a
# variable to `databricks.yml > variables:`, also surface it in
# `deploy.config.sh` and add a `--var=` line here.
_dab_var_overrides=(
    "--var=app_name=${APP_NAME}"
    "--var=mcp_app_name=${MCP_APP_NAME}"
    "--var=warehouse_id=${WAREHOUSE_ID}"
    "--var=registry_catalog=${REGISTRY_CATALOG}"
    "--var=registry_schema=${REGISTRY_SCHEMA}"
    "--var=lakebase_project=${LAKEBASE_PROJECT}"
    "--var=lakebase_branch=${LAKEBASE_BRANCH}"
    "--var=lakebase_database_resource_segment=${LAKEBASE_DATABASE_RESOURCE_SEGMENT}"
    "--var=lakebase_registry_schema=${LAKEBASE_SCHEMA}"
)

EXPECTED_PG_BRANCH_PATH="projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}"
EXPECTED_PG_DATABASE_PATH="${EXPECTED_PG_BRANCH_PATH}/databases/${LAKEBASE_DATABASE_RESOURCE_SEGMENT}"

echo "${_C_BLU}=== OntoBricks Deployment (DAB) ===${_C_RST}"
echo "Config  : $CONFIG_FILE"
[[ -n "${DATABRICKS_CONFIG_PROFILE:-}" ]] && echo "Profile : $DATABRICKS_CONFIG_PROFILE"
echo "Instance: ${INSTANCE_ID:-?}"
echo "Target  : $TARGET"
echo "App     : $APP_NAME ($APP_RESOURCE_KEY)"
echo "MCP app : $MCP_APP_NAME ($MCP_APP_RESOURCE_KEY)"
echo "Registry: ${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}"
if $IS_LAKEBASE; then
    echo "Lakebase: projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}/databases/${LAKEBASE_DATABASE_RESOURCE_SEGMENT}"
fi

# ── 1. Preflight checks ─────────────────────────────────────────────
begin_step "Preflight checks"

# 1a. Required tooling.
#   - Hard dependencies (databricks, python3) abort immediately: nothing
#     in this script works without them.
#   - Soft dependencies (psql, only when the run will reach the Lakebase
#     GRANT bootstrap in step 11) are checked here too, up front, so a
#     missing tool surfaces NOW instead of after a full deploy. They are
#     not fatal — we warn, list them, and ask whether to continue.
require_cmd databricks "install the Databricks CLI ≥ 0.250.0 — https://docs.databricks.com/dev-tools/cli/"
require_cmd python3 "needed to render app.yaml and parse CLI JSON output"
_cli_ver="$(databricks version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -n1 || true)"
ok "hard dependencies present (databricks${_cli_ver:+ v$_cli_ver}, python3)"

# Collect every missing optional tool, then warn once and let the user
# decide whether to proceed (the deploy itself succeeds without them —
# only the dependent step is skipped/fails).
_missing_soft=()
check_soft_cmd() { command -v "$1" >/dev/null 2>&1 || _missing_soft+=("$1${2:+ — $2}"); }

if $IS_LAKEBASE && $DO_BOOTSTRAP; then
    check_soft_cmd psql "libpq client — needed by the Lakebase schema GRANT bootstrap (step 11); brew install libpq && brew link --force libpq"
fi

if [[ ${#_missing_soft[@]} -gt 0 ]]; then
    warn "the following optional dependencies are NOT installed:"
    for _m in "${_missing_soft[@]}"; do echo "      • ${_m}" >&2; done
    if $IS_LAKEBASE && $DO_BOOTSTRAP; then
        warn "psql is required for the Lakebase schema GRANT bootstrap (step 11)."
        warn "If you continue, the Lakebase bootstrap step will be skipped for this run."
        warn "Install libpq first: brew install libpq && brew link --force libpq"
    fi
    if [[ -t 0 ]]; then
        printf "\n  %sContinue anyway?%s [y/N] " "$_C_YEL" "$_C_RST" >&2
        read -r _ans
        case "$_ans" in
            y|Y|yes|YES)
                info "continuing — dependent step(s) will be skipped."
                if $IS_LAKEBASE && $DO_BOOTSTRAP && ! command -v psql >/dev/null 2>&1; then
                    DO_BOOTSTRAP=false
                    warn "Lakebase bootstrap disabled for this run (psql missing)."
                fi
                ;;
            *) die "aborted by user — install the missing dependencies and re-run." ;;
        esac
    else
        warn "non-interactive shell — continuing without the optional dependencies."
        if $IS_LAKEBASE && $DO_BOOTSTRAP && ! command -v psql >/dev/null 2>&1; then
            DO_BOOTSTRAP=false
            warn "Lakebase bootstrap auto-disabled (psql missing, non-interactive)."
        fi
    fi
else
    ok "optional dependencies present"
fi

# 1b. Required files (only those the chosen flags will actually use).
require_file "databricks.yml" "the DAB bundle definition"
if $RENDER_APP_YAML; then
    require_file "app.yaml.template" "the app.yaml source template"
    require_file "src/mcp-server/app.yaml.template" "the MCP app.yaml source template"
    require_file "scripts/_internal/_render-app-yaml.py" "the app.yaml renderer"
fi
require_file "scripts/_internal/_init-lakebase-registry.py"
if $IS_LAKEBASE; then
    require_file "scripts/bootstrap/setup-lakebase.sh"
    require_file "scripts/_internal/_lakebase-resolve-db.py"
fi
if $DO_BOOTSTRAP; then
    require_file "scripts/bootstrap/app-permissions.sh"
    if $IS_LAKEBASE; then
        require_file "scripts/bootstrap/lakebase-perms.sh"
        require_file "scripts/_internal/_lakebase_preflight.py"
    fi
fi
ok "required files present"

# 1c. Required config values (fail fast with a precise name).
# WAREHOUSE_ID may be empty — resolved after auth from the workspace
# serverless warehouse. Lakebase db-… segment is resolved after
# create-if-missing (needs auth).
require_var APP_NAME; require_var MCP_APP_NAME
require_var APP_RESOURCE_KEY; require_var MCP_APP_RESOURCE_KEY
require_var TARGET
require_var REGISTRY_CATALOG; require_var REGISTRY_SCHEMA
if $IS_LAKEBASE; then
    require_var LAKEBASE_PROJECT; require_var LAKEBASE_BRANCH
    require_var LAKEBASE_SCHEMA; require_var LAKEBASE_DATABASE
fi
PYPI_AUTH=false
if [[ -n "${PYPI_REPOSITORY_URL:-}" ]]; then
    require_file "scripts/_internal/_pypi-repository.py" "the private package repository helper"
    if [[ "${PYPI_REPOSITORY_AUTH:-false}" == "true" ]]; then
        PYPI_AUTH=true
        require_var PYPI_REPOSITORY_SECRET_SCOPE
        require_var PYPI_REPOSITORY_USERNAME_KEY; require_var PYPI_REPOSITORY_TOKEN_KEY
        # Static targets in databricks.yml do not bind the pypi-index secret.
        [[ "$TARGET" == dev-lakebase-* ]] \
            || die "PYPI_REPOSITORY_AUTH=true needs a dev-lakebase-<id> target (got '${TARGET}')."
    fi
fi
RUN_AS_SP=false
if [[ "${APP_RUN_AS_DEPLOY_SP:-false}" == "true" ]]; then
    RUN_AS_SP=true
    [[ -n "${DEPLOY_SP_SECRET_SCOPE:-}" ]] \
        || die "APP_RUN_AS_DEPLOY_SP=true needs DEPLOY_SP_SECRET_SCOPE (the apps run as the deploy SP)."
    require_var APP_RUN_AS_SP_SECRET_SCOPE
    # Static targets in databricks.yml do not bind the run-as-sp-secret.
    [[ "$TARGET" == dev-lakebase-* ]] \
        || die "APP_RUN_AS_DEPLOY_SP=true needs a dev-lakebase-<id> target (got '${TARGET}')."
fi
ok "deploy.config values present"

# 1d. Target sanity (soft — bundle validate is the source of truth).
case "$TARGET" in
    dev|dev-lakebase|dev-lakebase-*) : ;;
    *) warn "target '${TARGET}' is not one of the documented targets (dev, dev-lakebase, dev-lakebase-<id>) — continuing; bundle validate will confirm it exists." ;;
esac

# ── 2. Verify Databricks authentication ─────────────────────────────
if [[ -n "${DEPLOY_SP_SECRET_SCOPE:-}" ]]; then
    begin_step "Authenticate as deploy service principal"
    # shellcheck disable=SC1091
    source "${SCRIPT_DIR}/_internal/_deploy-sp-auth.sh"
    use_deploy_service_principal "$DEPLOY_SP_SECRET_SCOPE" \
        "$DEPLOY_SP_CLIENT_ID_KEY" "$DEPLOY_SP_CLIENT_SECRET_KEY" \
        || die "could not switch to the deploy service principal (DEPLOY_SP_* in ${CONFIG_FILE})."
    ok "OAuth M2M as ${DATABRICKS_CLIENT_ID}; ${APP_MANAGER_USER} keeps CAN_MANAGE on the apps"
    if $RUN_AS_SP; then
        # The apps run as this SP and rely on its existing UC grants (no UC grants are made).
        # The id is interpolated into JSON payloads and app.yaml, so accept only id characters.
        [[ "$DATABRICKS_CLIENT_ID" =~ ^[A-Za-z0-9._-]+$ ]] \
            || die "the deploy SP client id in '${DEPLOY_SP_SECRET_SCOPE}/${DEPLOY_SP_CLIENT_ID_KEY}' has unexpected characters (expected an application id such as a UUID)."
        export APP_RUN_AS_SP_CLIENT_ID="$DATABRICKS_CLIENT_ID"
        info "apps will run as ${APP_RUN_AS_SP_CLIENT_ID} (APP_RUN_AS_DEPLOY_SP=true)"
    fi
fi
begin_step "Verify Databricks authentication"
if ! databricks current-user me &>/dev/null; then
    die "Not authenticated to Databricks. Run: databricks auth login --host https://<workspace>${DATABRICKS_CONFIG_PROFILE:+ --profile $DATABRICKS_CONFIG_PROFILE} (or export DATABRICKS_HOST/DATABRICKS_TOKEN)."
fi
DATABRICKS_USERNAME="$(databricks current-user me -o json \
    | python3 -c 'import sys,json; print(json.load(sys.stdin).get("userName","<unknown>"))' 2>/dev/null || echo "<unknown>")"
ok "authenticated as ${DATABRICKS_USERNAME}"
_dab_var_overrides+=("--var=app_manager_user=${APP_MANAGER_USER:-$DATABRICKS_USERNAME}")

# ── 2a. SQL warehouse (explicit id, or workspace serverless default) ─
begin_step "Resolve SQL warehouse"
if [[ -n "${WAREHOUSE_ID:-}" ]]; then
    ok "using WAREHOUSE_ID=${WAREHOUSE_ID}"
else
    _wh_json="$(databricks warehouses list -o json 2>/dev/null || true)"
    _wh_hit="$(printf '%s' "$_wh_json" \
        | python3 scripts/_internal/_init-lakebase-registry.py pick-warehouse 2>/dev/null || true)"
    if [[ -z "$_wh_hit" ]]; then
        die "WAREHOUSE_ID is empty and no serverless SQL warehouse was found. Set DEFAULT_WAREHOUSE_ID in ${CONFIG_FILE} or create a Serverless Starter Warehouse."
    fi
    WAREHOUSE_ID="${_wh_hit%%$'\t'*}"
    _wh_name="${_wh_hit#*$'\t'}"
    export WAREHOUSE_ID
    export APP_SQL_WAREHOUSE_FALLBACK="${APP_SQL_WAREHOUSE_FALLBACK:-$WAREHOUSE_ID}"
    ok "SQL warehouse → ${WAREHOUSE_ID} (${_wh_name})"
fi
if [[ "$WAREHOUSE_ID" == \#* || ! "$WAREHOUSE_ID" =~ ^[0-9a-fA-F]+$ ]]; then
    die "WAREHOUSE_ID='${WAREHOUSE_ID}' is not a SQL warehouse id. Leave DEFAULT_WAREHOUSE_ID empty (Serverless Starter) or set a hex id — do not quote a # comment into the value."
fi
for _i in "${!_dab_var_overrides[@]}"; do
    if [[ "${_dab_var_overrides[$_i]}" == --var=warehouse_id=* ]]; then
        _dab_var_overrides[$_i]="--var=warehouse_id=${WAREHOUSE_ID}"
        break
    fi
done

# ── 2a2. Create-if-missing UC + Lakebase (Lakebase target only) ─────
if $IS_LAKEBASE; then
    begin_step "Ensure Unity Catalog catalog/schema"
    if databricks catalogs get "$REGISTRY_CATALOG" >/dev/null 2>&1; then
        ok "UC catalog '${REGISTRY_CATALOG}' already exists"
    else
        if $DRY_RUN; then
            warn "UC catalog '${REGISTRY_CATALOG}' missing (would create on real deploy)"
        else
            databricks catalogs create "$REGISTRY_CATALOG" \
                || die "Failed to create UC catalog '${REGISTRY_CATALOG}'"
            ok "UC catalog '${REGISTRY_CATALOG}' created"
        fi
    fi
    if databricks schemas get "${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}" >/dev/null 2>&1; then
        ok "UC schema '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}' already exists"
    else
        if $DRY_RUN; then
            warn "UC schema '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}' missing (would create on real deploy)"
        else
            databricks schemas create "$REGISTRY_SCHEMA" "$REGISTRY_CATALOG" \
                || die "Failed to create UC schema '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}'"
            ok "UC schema '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}' created"
        fi
    fi

    begin_step "Ensure Lakebase project/database"
    chmod +x scripts/bootstrap/setup-lakebase.sh
    _setup_args=(
        --name "$LAKEBASE_PROJECT"
        --database "$LAKEBASE_DATABASE"
        --branch "$LAKEBASE_BRANCH"
        --profile "${DATABRICKS_CONFIG_PROFILE:-}"
    )
    if $DRY_RUN; then
        scripts/bootstrap/setup-lakebase.sh --dry-run "${_setup_args[@]}" \
            || warn "setup-lakebase dry-run reported an issue"
        info "Lakebase project/database would be created if missing"
    else
        scripts/bootstrap/setup-lakebase.sh "${_setup_args[@]}" \
            || die "Lakebase project/database provision failed (see scripts/bootstrap/setup-lakebase.sh)"
        ok "Lakebase project '${LAKEBASE_PROJECT}' / database '${LAKEBASE_DATABASE}' ready"
    fi

    # Resolve db-… segment now that the database should exist.
    if [[ -z "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" ]]; then
        _branch_path="projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}"
        _resolve_out="$(databricks postgres list-databases "$_branch_path" -o json 2>/dev/null || true)"
        if [[ -n "$_resolve_out" ]]; then
            _resolve_hit="$(printf '%s' "$_resolve_out" \
                | python3 scripts/_internal/_lakebase-resolve-db.py "${LAKEBASE_DATABASE}" 2>/dev/null || true)"
            if [[ -n "$_resolve_hit" ]]; then
                LAKEBASE_DATABASE_RESOURCE_SEGMENT="${_resolve_hit%%$'\t'*}"
                _resolved_datname="${_resolve_hit#*$'\t'}"
                if [[ -n "$_resolved_datname" && "$_resolved_datname" != "$LAKEBASE_DATABASE" ]]; then
                    warn "LAKEBASE_DATABASE='${LAKEBASE_DATABASE}' matched a database whose Postgres datname is '${_resolved_datname}'."
                    warn "Underscores in datnames often appear as hyphens in the resource id — update DEFAULT_LAKEBASE_DATABASE in ${CONFIG_FILE} to '${_resolved_datname}'."
                    LAKEBASE_DATABASE="$_resolved_datname"
                    export APP_LAKEBASE_DATABASE="$_resolved_datname"
                    info "Auto-corrected LAKEBASE_DATABASE → '${_resolved_datname}' for this deploy."
                fi
            fi
        fi
        if [[ -z "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" ]]; then
            if $DRY_RUN; then
                warn "Lakebase database '${LAKEBASE_DATABASE}' missing (would create on real deploy)"
            else
                _lakebase_print_diag_hints \
                    "no db-… segment matches datname '${LAKEBASE_DATABASE}'" \
                    "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
                    "${LAKEBASE_DATABASE}" "" "${CONFIG_FILE}"
                die "Could not resolve db-… resource segment for database '${LAKEBASE_DATABASE}'. Set LAKEBASE_DATABASE_RESOURCE_SEGMENT explicitly or fix LAKEBASE_PROJECT/LAKEBASE_BRANCH/DATABASE in ${CONFIG_FILE}."
            fi
        else
            export LAKEBASE_DATABASE_RESOURCE_SEGMENT
            info "Resolved db-… segment: ${LAKEBASE_DATABASE_RESOURCE_SEGMENT} (from database '${LAKEBASE_DATABASE}')"
        fi
    fi

    if [[ -n "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" ]]; then
        case "$LAKEBASE_DATABASE_RESOURCE_SEGMENT" in
            db-*) : ;;
            *) warn "LAKEBASE_DATABASE_RESOURCE_SEGMENT='${LAKEBASE_DATABASE_RESOURCE_SEGMENT}' does not look like a 'db-…' id." ;;
        esac
        for _i in "${!_dab_var_overrides[@]}"; do
            if [[ "${_dab_var_overrides[$_i]}" == --var=lakebase_database_resource_segment=* ]]; then
                _dab_var_overrides[$_i]="--var=lakebase_database_resource_segment=${LAKEBASE_DATABASE_RESOURCE_SEGMENT}"
                break
            fi
        done
        EXPECTED_PG_DATABASE_PATH="${EXPECTED_PG_BRANCH_PATH}/databases/${LAKEBASE_DATABASE_RESOURCE_SEGMENT}"
    fi
fi

# ── 2b. Resolve ONTOBRICKS_URL for the MCP app.yaml ─────────────────
# Fetch the main app's URL from the platform so the MCP companion yaml
# always points at the correct deployed instance.
# On the very first deploy the app does not exist yet → URL is empty →
# the renderer strips the optional ONTOBRICKS_URL entry → the MCP falls
# back to localhost:8000 until you redeploy (second run auto-fixes it).
if [[ -z "${APP_ONTOBRICKS_URL:-}" ]]; then
    _fetched_url="$(databricks apps get "$APP_NAME" -o json 2>/dev/null \
        | python3 -c "import sys,json; print(json.load(sys.stdin).get('url',''))" \
        2>/dev/null || true)"
    if [[ -n "$_fetched_url" ]]; then
        export APP_ONTOBRICKS_URL="$_fetched_url"
        info "resolved ONTOBRICKS_URL → ${APP_ONTOBRICKS_URL}"
    else
        info "ONTOBRICKS_URL not yet known (first deploy?) — MCP will use localhost fallback until next deploy"
    fi
fi

# ── 2c. Lakebase bootstrap + migration preflight (read-only) ────────
if $IS_LAKEBASE && $DO_BOOTSTRAP; then
    begin_step "Lakebase bootstrap preflight"
    _PREFLIGHT_FAILED=0
    _PREFLIGHT_WARNINGS=0
    if ! _preflight_check_lakebase_bootstrap \
            "$LAKEBASE_PROJECT" \
            "$LAKEBASE_BRANCH" \
            "$LAKEBASE_DATABASE" \
            "$LAKEBASE_SCHEMA" \
            "$APP_NAME" \
            "$MCP_APP_NAME"; then
        if $DRY_RUN; then
            warn "Lakebase bootstrap preflight reported issues — missing registry is OK on dry-run (would initialize on real deploy)."
        else
            warn "Lakebase bootstrap preflight reported blocking issues — deploy will continue but step 11 may fail."
        fi
    else
        if [[ $_PREFLIGHT_WARNINGS -gt 0 ]]; then
            info "preflight passed with ${_PREFLIGHT_WARNINGS} warning(s) — review messages above."
        else
            ok "bootstrap-lakebase-perms.sh and registry migrations ready"
        fi
    fi
fi

# ── 2d. Destructive-change + app secret preflight ────────────────────
# Runs before anything is rendered or uploaded, because both failures it looks
# for are unrecoverable once `terraform apply` starts: renaming an app destroys
# it, and a missing secret scope then blocks the replacement from being created.
begin_step "Destructive-change preflight"
_PREFLIGHT_FAILED=0
_PREFLIGHT_WARNINGS=0

# A dry run should report the replacement, not interrogate the operator about it.
if $DRY_RUN; then
    ALLOW_APP_RENAME=1 _preflight_check_app_rename "$TARGET" "$APP_RESOURCE_KEY" "$APP_NAME" || true
else
    _preflight_check_app_rename "$TARGET" "$APP_RESOURCE_KEY" "$APP_NAME" \
        || die "aborted before any change was made — nothing was destroyed."
fi

# Neo4j Apps secret is no longer bound by DAB (optional engine; Settings
# resolves the password via the Secrets API). No secret-scope preflight.

# ── 3. Render app.yaml from template ────────────────────────────────
begin_step "Render app.yaml"
# MCP SP client id for UI acting-identity trust (#208). The app exists on
# redeploy; first-ever create leaves this empty until the next deploy.
# With APP_RUN_AS_DEPLOY_SP the MCP server calls the main app as the run-as SP.
if $RUN_AS_SP; then
    MCP_SP_CLIENT_ID="$APP_RUN_AS_SP_CLIENT_ID"
fi
if [[ -z "${MCP_SP_CLIENT_ID:-}" ]]; then
    MCP_SP_CLIENT_ID="$(databricks apps get "$MCP_APP_NAME" -o json 2>/dev/null | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(0)
print((d.get('service_principal_client_id') or '').strip())
" 2>/dev/null || true)"
    export MCP_SP_CLIENT_ID
fi
export MCP_SP_CLIENT_ID="${MCP_SP_CLIENT_ID:-}"
if [[ -n "$MCP_SP_CLIENT_ID" ]]; then
    info "MCP_SP_CLIENT_ID=${MCP_SP_CLIENT_ID}"
else
    info "MCP_SP_CLIENT_ID unset (MCP app not found yet) — identity forwarding waits until the next deploy"
fi
if $RENDER_APP_YAML; then
    python3 scripts/_internal/_render-app-yaml.py \
        || die "app.yaml render failed — check scripts/_internal/_render-app-yaml.py and the APP_* values in ${CONFIG_FILE}."
    require_file "app.yaml" "the renderer was expected to produce app.yaml"
    require_file "src/mcp-server/app.yaml" "the renderer was expected to produce src/mcp-server/app.yaml"
    ok "app.yaml and src/mcp-server/app.yaml rendered from templates"
else
    require_file "app.yaml" "needed when --skip-app-yaml is used (nothing to render onto)"
    info "skipped (--skip-app-yaml) — using the existing app.yaml as-is"
fi

# ── 4. Validate bundle ──────────────────────────────────────────────
begin_step "Validate bundle"
# Re-materialise immediately before validate: unit tests may unlink the
# gitignored generated target between the early ensure (step 0) and here.
ensure_instance_target "$TARGET" \
    || die "failed to materialise DAB target '${TARGET}' before validate"
databricks bundle validate -t "$TARGET" "${_dab_var_overrides[@]}" \
    || die "bundle validation failed for target '${TARGET}'. Fix the errors above (commonly a bad --var or a target not declared in databricks.yml)."
ok "bundle valid"

# ── 5. Resource existence checks ────────────────────────────────────
# Confirm the upstream Databricks resources the bundle binds to actually
# exist *before* we mutate anything. These are read-only API calls; a
# failure is a warning (CLI subcommands / permissions vary) but is
# upgraded to a hard error under --dry-run so a check run is decisive.
begin_step "Resource existence checks"
CHECK_FAILED=0

# A soft check: run the command; on failure warn (or die under --dry-run).
check_resource() {
    local label="$1"; shift
    if "$@" >/dev/null 2>&1; then
        ok "$label exists"
    else
        CHECK_FAILED=$((CHECK_FAILED + 1))
        if $DRY_RUN; then
            warn "$label NOT found or not accessible — \`$*\`"
        else
            warn "$label could not be verified (\`$*\`) — continuing; the deploy will fail if it is truly missing."
        fi
    fi
}

check_resource "SQL warehouse '${WAREHOUSE_ID}'" \
    databricks warehouses get "$WAREHOUSE_ID"

if [[ -n "${PYPI_REPOSITORY_URL:-}" ]]; then
    info "private package index: ${APP_PYPI_INDEX_URL}"
fi
if $PYPI_AUTH; then
    # A missing bound secret fails `terraform apply` mid-deploy (GH #136) — catch it here.
    if ! _pypi_keys="$(databricks secrets list-secrets "$PYPI_REPOSITORY_SECRET_SCOPE" -o json 2>/dev/null)"; then
        _msg="${DATABRICKS_USERNAME} cannot read secret scope '${PYPI_REPOSITORY_SECRET_SCOPE}'. Binding its secret to the apps needs MANAGE: databricks secrets put-acl ${PYPI_REPOSITORY_SECRET_SCOPE} ${DATABRICKS_USERNAME} MANAGE (run as a scope manager)."
        $DRY_RUN || die "$_msg"
        CHECK_FAILED=$((CHECK_FAILED + 1))
        warn "$_msg"
        _pypi_keys=""
    elif ! databricks secrets list-acls "$PYPI_REPOSITORY_SECRET_SCOPE" >/dev/null 2>&1; then
        # Listing ACLs requires MANAGE — the same level the Apps API needs to bind the secret.
        _msg="${DATABRICKS_USERNAME} can read but not MANAGE secret scope '${PYPI_REPOSITORY_SECRET_SCOPE}'; binding it to the apps needs MANAGE: databricks secrets put-acl ${PYPI_REPOSITORY_SECRET_SCOPE} ${DATABRICKS_USERNAME} MANAGE (run as a scope manager)."
        $DRY_RUN || die "$_msg"
        CHECK_FAILED=$((CHECK_FAILED + 1))
        warn "$_msg"
    fi
    for _k in "$PYPI_REPOSITORY_USERNAME_KEY" "$PYPI_REPOSITORY_TOKEN_KEY"; do
        [[ -n "$_pypi_keys" ]] || break
        if printf '%s' "$_pypi_keys" | _secret_scope_has_key "$_k"; then
            ok "repository secret '${PYPI_REPOSITORY_SECRET_SCOPE}/${_k}' exists"
        else
            _msg="repository secret '${PYPI_REPOSITORY_SECRET_SCOPE}/${_k}' not found — create it: databricks secrets put-secret ${PYPI_REPOSITORY_SECRET_SCOPE} ${_k}"
            $DRY_RUN || die "$_msg"
            CHECK_FAILED=$((CHECK_FAILED + 1))
            warn "$_msg"
        fi
    done
fi

if $RUN_AS_SP; then
    # The apps run as the deploy SP, so they rely on its existing UC grants and
    # deploy makes none. Advisory only: ownership is not listed by get-effective.
    _uc_privileges() {
        databricks grants get-effective "$1" "$2" --principal "$APP_RUN_AS_SP_CLIENT_ID" -o json 2>/dev/null \
            | python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
except ValueError:
    sys.exit(0)
for a in data.get("privilege_assignments") or []:
    for p in a.get("privileges") or []:
        print(p.get("privilege", ""))
' || true
    }
    _cat_privs="$(_uc_privileges CATALOG "$REGISTRY_CATALOG")"
    _sch_privs="$(_uc_privileges SCHEMA "${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}")"
    if grep -qxE 'USE_CATALOG|ALL_PRIVILEGES' <<<"$_cat_privs"; then
        ok "run-as SP has USE CATALOG on '${REGISTRY_CATALOG}'"
    else
        warn "run-as SP ${APP_RUN_AS_SP_CLIENT_ID} has no USE CATALOG on '${REGISTRY_CATALOG}' — ask a catalog owner to grant it."
    fi
    if grep -qx 'ALL_PRIVILEGES' <<<"$_sch_privs"; then
        ok "run-as SP has ALL PRIVILEGES on '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}'"
    else
        warn "run-as SP ${APP_RUN_AS_SP_CLIENT_ID} lacks ALL PRIVILEGES on '${REGISTRY_CATALOG}.${REGISTRY_SCHEMA}' (has: $(tr '\n' ' ' <<<"$_sch_privs")) — Knowledge Graph builds may fail."
    fi
    if ! databricks secrets list-acls "$APP_RUN_AS_SP_SECRET_SCOPE" >/dev/null 2>&1; then
        _msg="${DATABRICKS_USERNAME} cannot MANAGE secret scope '${APP_RUN_AS_SP_SECRET_SCOPE}' (APP_RUN_AS_SP_SECRET_SCOPE); copying and binding the run-as SP secret needs it."
        $DRY_RUN || die "$_msg"
        CHECK_FAILED=$((CHECK_FAILED + 1))
        warn "$_msg"
    else
        ok "run-as SP secret scope '${APP_RUN_AS_SP_SECRET_SCOPE}' is manageable"
    fi
fi

if $IS_LAKEBASE; then
    # After create-if-missing the database should exist. On --dry-run it
    # may still be absent — that is a planned create, not a check failure.
    if [[ -z "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" ]]; then
        if $DRY_RUN; then
            warn "Lakebase database '${LAKEBASE_DATABASE}' not resolved (would create on real deploy)"
        else
            CHECK_FAILED=$((CHECK_FAILED + 1))
            warn "Lakebase database segment not resolved for '${LAKEBASE_DATABASE}'."
        fi
    elif _pg_dbs="$(databricks postgres list-databases "$EXPECTED_PG_BRANCH_PATH" -o json 2>/dev/null)"; then
        if printf '%s' "$_pg_dbs" | grep -q "$LAKEBASE_DATABASE_RESOURCE_SEGMENT"; then
            ok "Lakebase database '${LAKEBASE_DATABASE_RESOURCE_SEGMENT}' present on ${EXPECTED_PG_BRANCH_PATH}"
            # Auto-derive the PostgreSQL datname from the resource segment when the
            # user left LAKEBASE_DATABASE at the default (app-name slug).
            # This avoids "database does not exist" on first deploy.
            _derived_datname="$(printf '%s' "$_pg_dbs" \
                | python3 -c "
import sys, json
raw = sys.stdin.read()
try:
    data = json.loads(raw)
    dbs = data if isinstance(data, list) else data.get('databases', [])
    for db in dbs:
        seg = db.get('name','').split('/')[-1]
        if seg == '${LAKEBASE_DATABASE_RESOURCE_SEGMENT}':
            print(db.get('status',{}).get('postgres_database',''))
            break
except Exception:
    pass
" 2>/dev/null || true)"
            if [[ -n "$_derived_datname" && "$_derived_datname" != "$LAKEBASE_DATABASE" ]]; then
                warn "LAKEBASE_DATABASE='${LAKEBASE_DATABASE}' but the actual Postgres datname is '${_derived_datname}'."
                warn "Update DEFAULT_LAKEBASE_DATABASE in ${CONFIG_FILE} to '${_derived_datname}' to fix connection errors."
                LAKEBASE_DATABASE="$_derived_datname"
                export APP_LAKEBASE_DATABASE="$_derived_datname"
                info "Auto-corrected LAKEBASE_DATABASE → '${_derived_datname}' for this deploy."
            fi
        else
            if $DRY_RUN; then
                warn "Lakebase database '${LAKEBASE_DATABASE_RESOURCE_SEGMENT}' not found under ${EXPECTED_PG_BRANCH_PATH} (would create on real deploy)."
            else
                CHECK_FAILED=$((CHECK_FAILED + 1))
                warn "Lakebase database '${LAKEBASE_DATABASE_RESOURCE_SEGMENT}' not found under ${EXPECTED_PG_BRANCH_PATH}."
                _lakebase_print_diag_hints \
                    "db-… segment not listed under project/branch" \
                    "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
                    "${LAKEBASE_DATABASE}" "${LAKEBASE_DATABASE_RESOURCE_SEGMENT}" "${CONFIG_FILE}"
            fi
        fi
    else
        if $DRY_RUN; then
            warn "could not list Lakebase databases for ${EXPECTED_PG_BRANCH_PATH} (would create project/database on real deploy)."
        else
            CHECK_FAILED=$((CHECK_FAILED + 1))
            warn "could not list Lakebase databases for ${EXPECTED_PG_BRANCH_PATH} (API error or project/branch not found)."
            _lakebase_print_diag_hints \
                "postgres list-databases call failed" \
                "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
                "${LAKEBASE_DATABASE}" "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" "${CONFIG_FILE}"
        fi
    fi
fi

if [[ $CHECK_FAILED -eq 0 ]]; then
    ok "all referenced resources verified"
fi

# ── Dry run stops here — everything above is read-only ──────────────
if $DRY_RUN; then
    echo ""
    if [[ $CHECK_FAILED -gt 0 ]]; then
        if $IS_LAKEBASE; then
            _lakebase_print_diag_hints \
                "dry-run resource check failed" \
                "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
                "${LAKEBASE_DATABASE}" "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" "${CONFIG_FILE}"
        fi
        die "DRY RUN found ${CHECK_FAILED} resource problem(s) above. Fix them in ${CONFIG_FILE} before deploying."
    fi
    echo "${_C_GRN}=== Dry run OK ===${_C_RST}  preflight + auth + render + validate + resource checks all passed."
    info "no Databricks changes were made (app.yaml was rendered locally, as it always is)."
    info "re-run without --dry-run to deploy."
    exit 0
fi

# ── 5b. Private package repository ─────────────────────────────────────
# `uv run --frozen` downloads the exact URLs in uv.lock, so the uploaded
# locks must point at the repository. The committed locks are backed up
# and restored once the bundle is synced (or on any exit, via _cleanup).
if [[ -n "${PYPI_REPOSITORY_URL:-}" ]]; then
    begin_step "Private package repository"
    if $PYPI_AUTH; then
        PYTHONPATH=src uv run --frozen python scripts/_internal/_pypi-repository.py sync-secret \
            || die "could not write ${PYPI_REPOSITORY_SECRET_SCOPE}/${PYPI_REPOSITORY_INDEX_KEY} (need WRITE/MANAGE on the scope)."
        ok "authenticated index stored in ${PYPI_REPOSITORY_SECRET_SCOPE}/${PYPI_REPOSITORY_INDEX_KEY}"
    fi
    mkdir -p "$_LOCK_BACKUP_DIR"
    cp uv.lock "${_LOCK_BACKUP_DIR}/uv.lock"
    cp src/mcp-server/uv.lock "${_LOCK_BACKUP_DIR}/src_mcp-server_uv.lock"
    _UV_LOCKS_BACKED_UP=true
    PYTHONPATH=src uv run --frozen python scripts/_internal/_pypi-repository.py relock \
        || die "re-locking against ${APP_PYPI_INDEX_URL} failed — check the URL/credentials and that every locked package is available there."
    ok "uv.lock files re-locked against the repository (restored after upload)"
fi

# ── 5c. Run-as service principal secret ────────────────────────────────
# Apps can only bind a secret from a scope the deployer MANAGEs, so copy the
# deploy SP's OAuth secret into APP_RUN_AS_SP_SECRET_SCOPE (stdin keeps it
# out of the process list).
if $RUN_AS_SP; then
    begin_step "Run-as service principal secret"
    printf '%s' "$DATABRICKS_CLIENT_SECRET" \
        | databricks secrets put-secret "$APP_RUN_AS_SP_SECRET_SCOPE" "$APP_RUN_AS_SP_SECRET_KEY" >/dev/null \
        || die "could not write ${APP_RUN_AS_SP_SECRET_SCOPE}/${APP_RUN_AS_SP_SECRET_KEY} (need WRITE/MANAGE on the scope)."
    ok "run-as SP secret stored in ${APP_RUN_AS_SP_SECRET_SCOPE}/${APP_RUN_AS_SP_SECRET_KEY}"
    if $IS_LAKEBASE; then
        # The apps connect to Lakebase as this SP (PGUSER), so it needs its own
        # Postgres role. Created through the API, not SQL, so it works from a
        # machine that cannot reach Postgres directly.
        _branch="projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}"
        if databricks postgres list-roles "$_branch" -o json 2>/dev/null \
                | grep -q "\"postgres_role\": *\"${APP_RUN_AS_SP_CLIENT_ID}\""; then
            ok "Lakebase role for ${APP_RUN_AS_SP_CLIENT_ID} exists"
        else
            databricks postgres create-role "$_branch" --role-id "$APP_RUN_AS_SP_CLIENT_ID" \
                --json "{\"spec\":{\"identity_type\":\"SERVICE_PRINCIPAL\",\"postgres_role\":\"${APP_RUN_AS_SP_CLIENT_ID}\",\"auth_method\":\"LAKEBASE_OAUTH_V1\",\"membership_roles\":[\"DATABRICKS_SUPERUSER\"]}}" \
                >/dev/null \
                || die "could not create the Lakebase role for ${APP_RUN_AS_SP_CLIENT_ID} on ${_branch} (needs CAN_MANAGE on project '${LAKEBASE_PROJECT}')."
            ok "Lakebase role for ${APP_RUN_AS_SP_CLIENT_ID} created (databricks_superuser)"
        fi
    fi
fi

# ── 6. Deploy bundle ────────────────────────────────────────────────
begin_step "Deploy bundle (target: $TARGET)"
databricks bundle deploy -t "$TARGET" "${_dab_var_overrides[@]}" \
    || die "bundle deploy failed. Common causes: insufficient workspace permissions, an app name already owned by another bundle, or a transient API error (safe to retry)."
ok "bundle deployed"

# ── 6b. Verify synced source integrity (auto-heal snapshot drift) ───
# DAB syncs files INCREMENTALLY against a local snapshot under
# `.databricks/bundle/<target>/sync-snapshots/`. If that snapshot drifts
# from the remote `files/` dir — e.g. the remote dir was emptied, or the
# app_name (and thus root_path) was changed and changed back — `bundle
# deploy` trusts the snapshot and uploads ONLY the changed files. The app
# then boots from a near-empty source and crashes with
# "can't open file '…/run.py'" / "No dependencies file found".
#
# We catch that here: confirm the critical boot files exist on the
# workspace; if not, wipe the local snapshot (forcing a full re-upload)
# and re-deploy once, then re-verify.
begin_step "Verify synced source"

# Critical files the apps need to boot. Paths are relative to the synced
# bundle root (source_code_path "." for the UI, "src/mcp-server" for MCP).
# Entry/deps alone are not enough: a stale snapshot can skip an unchanged
# module (identical mtime after a package rename) while run.py is present,
# and the app then dies with ModuleNotFoundError. Probe the packages that
# already burned us that way.
_CRITICAL_SYNCED_FILES=(
    "run.py"
    "pyproject.toml"
    "src/mcp-server/pyproject.toml"
    "src/mcp-server/app.yaml"
    "src/mcp-server/app.yaml.template"
    "src/back/objects/registry/collab/__init__.py"
    "src/back/objects/registry/collab/CommentService.py"
    "src/back/objects/registry/collab/EditLockService.py"
    "src/back/objects/registry/collab/ReviewService.py"
    "src/back/objects/registry/collab/ServePublication.py"
    "src/back/objects/registry/collab/shared_entity_guard.py"
    "src/back/objects/registry/ServeRun.py"
    "src/back/objects/digitaltwin/build/__init__.py"
)

# Authoritative remote files dir from the resolved bundle; fall back to the
# databricks.yml root_path convention if `bundle summary` is unavailable.
REMOTE_FILES_PATH="$(databricks bundle summary -t "$TARGET" "${_dab_var_overrides[@]}" -o json 2>/dev/null \
    | python3 -c 'import sys,json; print((json.load(sys.stdin).get("workspace") or {}).get("file_path",""))' 2>/dev/null || true)"
if [[ -z "$REMOTE_FILES_PATH" ]]; then
    REMOTE_FILES_PATH="/Workspace/Users/${DATABRICKS_USERNAME}/.bundle/${APP_NAME}/${TARGET}/files"
    info "bundle summary unavailable — assuming synced files at ${REMOTE_FILES_PATH}"
fi

# Echoes the missing files (one per line) and returns non-zero if any are absent.
_missing_synced_files() {
    local f missing=()
    for f in "${_CRITICAL_SYNCED_FILES[@]}"; do
        databricks workspace get-status "${REMOTE_FILES_PATH}/${f}" >/dev/null 2>&1 || missing+=("$f")
    done
    [[ ${#missing[@]} -eq 0 ]] && return 0
    printf '%s ' "${missing[@]}"; return 1
}

if _missing="$(_missing_synced_files)"; then
    ok "synced source verified on the workspace"
else
    warn "synced source is INCOMPLETE — missing on the workspace: ${_missing}"
    warn "cause: a stale DAB sync snapshot (local upload cache out of sync with the remote files/ dir)."
    info "auto-healing: clearing the local sync snapshot for '${TARGET}' and re-deploying once…"
    rm -f ".databricks/bundle/${TARGET}/sync-snapshots/"*.json 2>/dev/null || true
    databricks bundle deploy -t "$TARGET" "${_dab_var_overrides[@]}" \
        || die "re-deploy after snapshot reset failed. Inspect: databricks workspace list \"${REMOTE_FILES_PATH}\""
    if _missing="$(_missing_synced_files)"; then
        ok "synced source verified after a clean re-sync"
    else
        die "synced source STILL missing after a full re-sync: ${_missing}. The app would crash on boot. Inspect: databricks workspace list \"${REMOTE_FILES_PATH}\""
    fi
fi
_restore_uv_locks

# Run the idempotent app self-permission bootstrap as its own step.
#   $1  step label        $2  success message        $3  failure warning
# A failure only warns: the grant is retried (step 10 / `make bootstrap-perms`).
grant_app_self_permissions() {
    begin_step "$1"
    chmod +x scripts/bootstrap/app-permissions.sh
    if scripts/bootstrap/app-permissions.sh "$APP_NAME" "$MCP_APP_NAME"; then
        ok "$2"
    else
        warn "$3"
    fi
}

# ── 6c. App self-permissions BEFORE start ───────────────────────────
# `bundle deploy` (and the 6b re-deploy, if it ran) rewrites the app ACL
# from databricks.yml `permissions:`, which drops the app SP's own
# CAN_MANAGE and the MCP SP's CAN_USE on the main app. If the app restarts
# before the grant is restored (step 10), every visitor hits
# /access-denied?reason=bootstrap until it is. Both apps and their SPs
# already exist after `bundle deploy` and the grant only needs `apps get`
# + `update-permissions` (not a RUNNING app), so restore it here, before
# step 8 starts the apps. Step 10 stays as an idempotent backstop.
if $DO_BOOTSTRAP; then
    grant_app_self_permissions "App self-permissions (pre-start)" \
        "app self-permissions restored before start" \
        "pre-start self-permission grant failed — step 10 retries after start."
fi

# ── 7. Bind resources (first-time only) ────────────────────────────
if $DO_BIND; then
    begin_step "Bind existing app"
    if databricks bundle deployment bind "$APP_RESOURCE_KEY" "$APP_NAME" \
            -t "$TARGET" --auto-approve 2>/dev/null; then
        ok "bound $APP_RESOURCE_KEY → $APP_NAME"
    else
        info "$APP_RESOURCE_KEY: new app or already bound — nothing to do"
    fi
fi

# ── 8. Run ──────────────────────────────────────────────────────────
if ! $NO_RUN; then
    # `databricks bundle deploy` can drop the gitignored
    # resources/_generated_instance_target.yml (sync mirrors tracked
    # files). Re-materialise before each run so -t dev-lakebase-<id>
    # remains resolvable.
    begin_step "Start $APP_NAME"
    ensure_instance_target "$TARGET" \
        || die "failed to materialise DAB target '${TARGET}' before app start"
    databricks bundle run "$APP_RESOURCE_KEY" -t "$TARGET" "${_dab_var_overrides[@]}" \
        || die "failed to start app '${APP_NAME}'. Inspect the logs: databricks apps logs ${APP_NAME}"
    ok "app start requested"

    begin_step "Start $MCP_APP_NAME"
    # The MCP companion start step is observed to fail transiently with
    # "App deployment failed unexpectedly" on the very first deploy of a
    # fresh app — likely a race between the Apps platform reconciling
    # the freshly-created `mcp_ontobricks_app` resource and the bundle
    # run call. A second attempt 15 seconds later always succeeds.
    _mcp_attempt=1
    _mcp_max_attempts=2
    while true; do
        ensure_instance_target "$TARGET" \
            || die "failed to materialise DAB target '${TARGET}' before MCP start"
        if databricks bundle run "$MCP_APP_RESOURCE_KEY" -t "$TARGET" "${_dab_var_overrides[@]}"; then
            ok "MCP app start requested"
            break
        fi
        if [ "$_mcp_attempt" -ge "$_mcp_max_attempts" ]; then
            die "failed to start app '${MCP_APP_NAME}' after ${_mcp_max_attempts} attempts. Inspect: databricks apps logs ${MCP_APP_NAME}"
        fi
        info "MCP start failed (attempt $_mcp_attempt) — retrying in 15s (Apps platform race on first-deploy)..."
        sleep 15
        _mcp_attempt=$((_mcp_attempt + 1))
    done
else
    begin_step "Start apps (skipped)"
    info "skipped per --no-run"
fi

# ── 9. Verify deployment ────────────────────────────────────────────
begin_step "Verify deployment"
STATUS=$(databricks apps get "$APP_NAME" -o json 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
state = d.get('app_status',{}).get('state','UNKNOWN')
url   = d.get('url','')
print(f'{state}  {url}')
" 2>/dev/null || echo "NOT DEPLOYED")
printf "  %-20s %s\n" "$APP_NAME" "$STATUS"

MCP_STATUS=$(databricks apps get "$MCP_APP_NAME" -o json 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
state = d.get('app_status',{}).get('state','UNKNOWN')
url   = d.get('url','')
print(f'{state}  {url}')
" 2>/dev/null || echo "NOT DEPLOYED")
printf "  %-20s %s\n" "$MCP_APP_NAME" "$MCP_STATUS"

verify_app_resources() {
    local app_name="$1"
    local expect_lakebase="$2"
    local app_json
    app_json="$(databricks apps get "$app_name" -o json 2>/dev/null || true)"
    if [[ -z "$app_json" ]]; then
        echo "  [$app_name] ✗ could not fetch app details to verify resources"
        return 1
    fi

    if APP_JSON="$app_json" \
        EXPECT_WAREHOUSE="$WAREHOUSE_ID" \
        EXPECT_PG_BRANCH="$EXPECTED_PG_BRANCH_PATH" \
        EXPECT_PG_DATABASE="$EXPECTED_PG_DATABASE_PATH" \
        EXPECT_LAKEBASE="$expect_lakebase" \
        python3 - <<'PY'
import json, os, sys

data = json.loads(os.environ["APP_JSON"])
resources = {r.get("name", ""): r for r in data.get("resources", [])}
errors: list[str] = []

sqlw = ((resources.get("sql-warehouse") or {}).get("sql_warehouse") or {}).get("id")
if os.environ.get("BIND_SQL_WAREHOUSE", "true") != "false" and sqlw != os.environ["EXPECT_WAREHOUSE"]:
    errors.append(
        f"sql-warehouse.id mismatch: got={sqlw!r} expected={os.environ['EXPECT_WAREHOUSE']!r}"
    )

expect_lakebase = os.environ["EXPECT_LAKEBASE"] == "true"
postgres = (resources.get("postgres") or {}).get("postgres") or {}
if expect_lakebase:
    if postgres.get("branch") != os.environ["EXPECT_PG_BRANCH"]:
        errors.append(
            f"postgres.branch mismatch: got={postgres.get('branch')!r} expected={os.environ['EXPECT_PG_BRANCH']!r}"
        )
    if postgres.get("database") != os.environ["EXPECT_PG_DATABASE"]:
        errors.append(
            f"postgres.database mismatch: got={postgres.get('database')!r} expected={os.environ['EXPECT_PG_DATABASE']!r}"
        )

if errors:
    for e in errors:
        print(e)
    sys.exit(1)
print("ok")
PY
    then
        echo "  [$app_name] ✓ resources match configured values"
        return 0
    fi

    echo "  [$app_name] ✗ resource verification failed"
    return 1
}

echo ""
info "Resource binding check:"
VERIFY_FAILED=0
if ! verify_app_resources "$APP_NAME" "$IS_LAKEBASE"; then
    VERIFY_FAILED=$((VERIFY_FAILED + 1))
fi
if ! verify_app_resources "$MCP_APP_NAME" "$IS_LAKEBASE"; then
    VERIFY_FAILED=$((VERIFY_FAILED + 1))
fi
if [[ $VERIFY_FAILED -gt 0 ]]; then
    warn "$VERIFY_FAILED app(s) have resources that do not match deploy.config values — bind them in the Databricks Apps UI (see reminders below)."
fi

if ! $DO_BOOTSTRAP; then
    begin_step "Bootstrap (skipped)"
    info "skipped permission/Lakebase bootstrap per --no-bootstrap"
    echo ""
    echo "${_C_GRN}=== Done ===${_C_RST}"
    exit 0
fi

# ── 10. App self-permissions (idempotent backstop) ─────────────────
# Re-applies the grant step 6c already made before start, in case that
# attempt failed or the ACL changed while the apps were starting.
# The app's service principal needs CAN_MANAGE on its OWN app so the
# middleware can read the ACL to resolve admin/app-user roles.
# The MCP app service principal also needs CAN_USE on the main app so
# MCP tool calls can reach /api/v1/* without 401.
# Both SPs also need CAN_MANAGE_RUN on the graph-analytics job so the
# app can list/trigger it (jobs.list is ACL-filtered; without the grant
# the UI reports a misleading "job not found").
# Idempotent — safe to re-run. The bootstrap script reads APP_NAME /
# MCP_APP_NAME from the env we exported via deploy.config.sh.
grant_app_self_permissions "App self-permissions (backstop)" \
    "app self-permissions applied" \
    "app self-permission bootstrap returned non-zero — the app may not yet be reachable; re-run \`make bootstrap-perms\` once it is RUNNING."

# ── 10b. Initialize Lakebase registry schema (create-if-missing DDL) ─
if $IS_LAKEBASE; then
    begin_step "Initialize Lakebase registry schema"
    export PGUSER="${DATABRICKS_USERNAME}"
    export PGDATABASE="$LAKEBASE_DATABASE"
    export PGPORT="${PGPORT:-5432}"
    export LAKEBASE_PROJECT LAKEBASE_BRANCH LAKEBASE_DATABASE LAKEBASE_SCHEMA
    export REGISTRY_CATALOG REGISTRY_SCHEMA
    if PYTHONPATH=src uv run --frozen python scripts/_internal/_init-lakebase-registry.py initialize; then
        ok "registry schema '${LAKEBASE_SCHEMA}' initialized"
    elif $RUN_AS_SP; then
        # The apps run as this same SP, so the in-app Initialize is equivalent; this
        # local step only fails when this machine cannot reach Lakebase (VPN/Private Link).
        warn "Lakebase registry initialize failed from this machine — open the app → Settings → Registry → Initialize (it runs as the same SP)."
    else
        die "Lakebase registry initialize failed"
    fi
fi

# ── 10c. Example contexts (best effort) ────────────────────────────
# Import examples/*/*.obx (e.g. example_customer) when the context does not
# exist yet. Never overwrites, never fails the deploy: the app runs the same
# seeding at startup and retries on every restart. EXAMPLE_LOAD_DATA=true
# additionally creates the example Delta tables.
if $IS_LAKEBASE && [[ "${EXAMPLE_SEED_ENABLED:-true}" == "true" ]]; then
    begin_step "Example contexts"
    if PYTHONPATH=src uv run --frozen python scripts/_internal/_seed-examples.py; then
        ok "example contexts checked"
    else
        warn "example seeding reported an error — the app retries at its next start (see docs/deployment.md#example-context)"
    fi
    if [[ "${EXAMPLE_LOAD_DATA:-false}" == "true" ]]; then
        if examples/example_customer/install.sh --data-only \
                --catalog "${EXAMPLE_CATALOG:-$REGISTRY_CATALOG}" \
                --schema "${EXAMPLE_SCHEMA:-example_customer}" \
                --warehouse "$WAREHOUSE_ID"; then
            ok "example tables ready"
        else
            warn "example table creation failed — run examples/example_customer/install.sh --data-only"
        fi
    fi
fi

# ── 11. Registry Lakebase schema permissions (dev-lakebase only) ───
# When the postgres resource binding is unbound/rebound — which happens
# every time we redeploy with a different target — Lakebase loses the
# schema-level GRANTs the app SP needs (USAGE on the schema, DML on
# tables, USAGE/SELECT/UPDATE on sequences). The runtime then fails
# with "Role '<sp-id>' lacks USAGE on schema '${LAKEBASE_SCHEMA}'".
#
# This script is registry-scoped: it only grants on the REGISTRY schema.
# The graph DB is configured in-app (Settings → Graph DB) and may live in
# a different Lakebase project, so its grants are handled by the in-app
# "Create graph DB" flow (or a manual bootstrap-lakebase-perms.sh run
# with the explicit graph project/database/schema).
#
# Re-running the bootstrap is idempotent, so we do it on every
# Lakebase-target deploy. The registry schema is created in step 10b.
# Skipped when the apps run as the deploy SP: they connect with its
# databricks_superuser role (created in step 5c), not the app SPs' roles.
if $IS_LAKEBASE && $RUN_AS_SP; then
    begin_step "Lakebase schema permissions"
    info "skipped — apps connect as ${APP_RUN_AS_SP_CLIENT_ID} (APP_RUN_AS_DEPLOY_SP=true)"
elif $IS_LAKEBASE; then
    begin_step "Lakebase schema permissions"
    chmod +x scripts/bootstrap/lakebase-perms.sh
    # Pass the registry catalog so bootstrap also grants UC ALL_PRIVILEGES —
    # required for the SP to read back synced tables via the Lakebase API.
    _UC_CATALOG_ARG=()
    if [[ -n "${REGISTRY_CATALOG:-}" ]]; then
        _UC_CATALOG_ARG=(-c "$REGISTRY_CATALOG")
    fi

    if ! scripts/bootstrap/lakebase-perms.sh \
            -i "$LAKEBASE_PROJECT" \
            -b "$LAKEBASE_BRANCH" \
            -d "$LAKEBASE_DATABASE" \
            -s "$LAKEBASE_SCHEMA" \
            "${_UC_CATALOG_ARG[@]}" \
            -a "$APP_NAME" \
            -a "$MCP_APP_NAME"; then
        echo ""
        echo "  ⚠ Lakebase permission bootstrap did not complete cleanly."
        _lakebase_print_diag_hints \
            "bootstrap-lakebase-perms.sh failed (connection, endpoint, or schema grants)" \
            "${LAKEBASE_PROJECT}" "${LAKEBASE_BRANCH}" \
            "${LAKEBASE_DATABASE}" "${LAKEBASE_DATABASE_RESOURCE_SEGMENT:-}" "${CONFIG_FILE}"
        echo "    Re-run after fixing grants:"
        echo "      scripts/bootstrap/lakebase-perms.sh \\"
        echo "        -i $LAKEBASE_PROJECT \\"
        echo "        -b $LAKEBASE_BRANCH \\"
        echo "        -d $LAKEBASE_DATABASE \\"
        echo "        -s $LAKEBASE_SCHEMA \\"
        echo "        ${_UC_CATALOG_ARG[*]:+-c $REGISTRY_CATALOG \\}"
        echo "        -a $APP_NAME -a $MCP_APP_NAME"
    fi
fi

# ── 12. Legacy MCP connection (Unity Catalog, on by default) ───────
# When ONTOBRICKS_MCP_LEGACY=true (default), create/update a Unity Catalog HTTP
# connection with is_mcp_connection=true (and no Unity Gateway MCP Service),
# so the MCP server appears as a Legacy MCP connector in Databricks One
# (/one/tools/connections). Set ONTOBRICKS_MCP_LEGACY=false to skip.
if [[ "${ONTOBRICKS_MCP_LEGACY:-true}" =~ ^(true|TRUE|1|yes|YES)$ ]]; then
    begin_step "Legacy MCP connection (Unity Catalog)"
    if uv run --frozen python scripts/_internal/_mcp_legacy_connection.py; then
        ok "legacy MCP connection ready"
    else
        warn "legacy MCP connection setup failed — re-run: ONTOBRICKS_MCP_LEGACY=true uv run --frozen python scripts/_internal/_mcp_legacy_connection.py"
    fi
fi

echo ""
echo "${_C_GRN}=== Done ===${_C_RST}"
echo ""
echo "Post-deployment reminders:"
echo "  1. To change ANY deployment value, edit scripts/deploy.config.sh"
echo "     and re-run \`make deploy\` — never edit app.yaml directly"
echo "     (it is generated from app.yaml.template + the config)."
echo "  2. Bind resources in the Databricks Apps UI if this is a fresh app:"
echo "       sql-warehouse (unless BIND_SQL_WAREHOUSE=false), postgres (only on Lakebase targets)"
if [[ "${BIND_SQL_WAREHOUSE:-true}" == "false" ]]; then
    echo "     BIND_SQL_WAREHOUSE=false: if the bootstrap could not grant it, a warehouse admin must"
    echo "     give both app service principals CAN_USE on ${WAREHOUSE_ID}."
fi
echo "  3. Resource bindings carry over between deploys — only needed once"
echo "  4. To switch backends, redeploy with the matching target:"
echo "       scripts/deploy.sh -t dev           # Volume-only"
echo "       scripts/deploy.sh -t dev-lakebase  # Lakebase Postgres"
