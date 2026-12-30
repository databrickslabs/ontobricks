#!/usr/bin/env bash
# ── Install the example_customer example ────────────────────────────
#
# 1. Creates the 10 Customer Journey Delta tables in Unity Catalog
#    (data/generate_data.py).
# 2. Creates the Unity Catalog objects the ontology references: functions
#    `customer_churn_risk` / `customer_data_quality_kpis`, metric views
#    `call_metrics` / `invoice_metrics` / `subscription_metrics` and the view
#    `vw_customer_360` (uc/, data/create_uc_objects.py).
# 3. Imports the `example_customer` context (ontology + mapping, graph not
#    built) into the OntoBricks registry through the app's admin API.
#
# Idempotent: tables that already hold rows are kept, and an existing
# `example_customer` context is never overwritten.
#
# Usage:
#   ./examples/example_customer/install.sh [UI_APP_NAME] [options]
#
# Options:
#   --catalog C        Unity Catalog catalog (default: $EXAMPLE_CATALOG, else the
#                      registry catalog from scripts/deploy.config.sh)
#   --schema S         Unity Catalog schema (default: $EXAMPLE_SCHEMA or example_customer)
#   --warehouse ID     SQL warehouse for the tables (default: WAREHOUSE_ID from the config)
#   --profile P        Databricks CLI profile (default: DATABRICKS_CONFIG_PROFILE)
#   --size SIZE        default (~4,700 rows) | medium (~23,500) | large (~235,000)
#   --drop-existing    Rebuild the tables instead of keeping existing ones
#   --no-uc-objects    Skip the UC functions, metric views and view
#   --no-data          Import the context only (skip tables and UC objects)
#   --data-only        Create tables and UC objects only (skip the context import)
#   --dry-run          Print the resolved plan and exit
#   -h, --help         Show this help
#
# The context import calls POST /settings/registry/import on the app: the
# signed-in Databricks CLI user must be an admin of the app.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONTEXT_NAME="example_customer"
HELPERS=("python3" "$SCRIPT_DIR/_install_helpers.py")

usage() { sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'; }
info() { echo "  $*"; }
ok()   { echo "  ✓ $*"; }
die()  { echo "✗ ERROR: $*" >&2; exit 1; }

# ── Defaults from the deployment config (optional) ──────────────────
CONFIG_FILE="$REPO_ROOT/scripts/deploy.config.sh"
if [[ -f "$CONFIG_FILE" ]]; then
    # shellcheck disable=SC1090
    source "$CONFIG_FILE"
fi

APP_NAME_ARG=""
CATALOG="${EXAMPLE_CATALOG:-${REGISTRY_CATALOG:-}}"
SCHEMA="${EXAMPLE_SCHEMA:-example_customer}"
WAREHOUSE="${WAREHOUSE_ID:-}"
PROFILE="${DATABRICKS_CONFIG_PROFILE:-}"
SIZE="default"
DROP_EXISTING=false
DO_DATA=true
DO_UC_OBJECTS=true
DO_CONTEXT=true
DRY_RUN=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --catalog)       CATALOG="${2:?--catalog needs a value}"; shift 2 ;;
        --schema)        SCHEMA="${2:?--schema needs a value}"; shift 2 ;;
        --warehouse)     WAREHOUSE="${2:?--warehouse needs a value}"; shift 2 ;;
        --profile)       PROFILE="${2:?--profile needs a value}"; shift 2 ;;
        --size)          SIZE="${2:?--size needs a value}"; shift 2 ;;
        --drop-existing) DROP_EXISTING=true; shift ;;
        --no-uc-objects) DO_UC_OBJECTS=false; shift ;;
        --no-data)       DO_DATA=false; shift ;;
        --data-only)     DO_CONTEXT=false; shift ;;
        --dry-run)       DRY_RUN=true; shift ;;
        -h|--help)       usage; exit 0 ;;
        -*)              die "Unknown option: $1 (see --help)" ;;
        *)               [[ -z "$APP_NAME_ARG" ]] || die "Unexpected argument: $1"
                         APP_NAME_ARG="$1"; shift ;;
    esac
done

APP="${APP_NAME_ARG:-${APP_NAME:-}}"

$DO_DATA || $DO_CONTEXT || die "--no-data and --data-only cannot be combined"
[[ -n "$CATALOG" ]] || die "No catalog: pass --catalog or set REGISTRY_CATALOG in scripts/deploy.config.sh"
[[ "$CATALOG" =~ ^[A-Za-z0-9_]+$ ]] || die "Catalog must match [A-Za-z0-9_]+ (got '$CATALOG')"
[[ "$SCHEMA" =~ ^[A-Za-z0-9_]+$ ]] || die "Schema must match [A-Za-z0-9_]+ (got '$SCHEMA')"
if $DO_CONTEXT; then
    [[ -n "$APP" ]] || die "No app name: pass the UI app name or set APP_NAME in scripts/deploy.config.sh"
fi
if $DO_DATA; then
    [[ -n "$WAREHOUSE" ]] || die "No SQL warehouse: pass --warehouse or set WAREHOUSE_ID in scripts/deploy.config.sh"
fi

# ── Size profiles (customers contracts subscriptions meters readings invoices payments calls claims interactions)
case "$SIZE" in
    default) SIZES=(200 300 350 400 1000 800 700 300 150 500) ;;
    medium)  SIZES=(1000 1500 1750 2000 5000 4000 3500 1500 750 2500) ;;
    large)   SIZES=(10000 15000 17500 20000 50000 40000 35000 15000 7500 25000) ;;
    *)       die "Unknown --size '$SIZE' (default | medium | large)" ;;
esac

DBX=(databricks)
[[ -n "$PROFILE" ]] && DBX+=(--profile "$PROFILE")

echo "=== example_customer install ==="
info "Target      : $CATALOG.$SCHEMA"
$DO_DATA    && info "Tables      : create ($SIZE size, warehouse $WAREHOUSE)$($DROP_EXISTING && echo ', drop existing')"
$DO_DATA && $DO_UC_OBJECTS && info "UC objects  : 2 functions, 3 metric views, 1 view"
$DO_CONTEXT && info "Context     : import into app '$APP'"
[[ -n "$PROFILE" ]] && info "CLI profile : $PROFILE"
if $DRY_RUN; then
    echo "(dry run: nothing executed)"
    exit 0
fi

command -v databricks >/dev/null || die "databricks CLI not found (https://docs.databricks.com/dev-tools/cli)"
command -v python3 >/dev/null || die "python3 not found"

TOKEN_JSON="$("${DBX[@]}" auth token -o json 2>/dev/null)" \
    || die "Not authenticated. Run: databricks auth login${PROFILE:+ --profile $PROFILE}"
ACCESS_TOKEN="$("${HELPERS[@]}" json-get access_token <<<"$TOKEN_JSON")"
[[ -n "$ACCESS_TOKEN" ]] || die "Could not read an access token from the Databricks CLI"

# ── 1-2. Tables and UC objects ────────────────────────────────────────────────────────
if $DO_DATA; then
    echo ""
    echo "── Tables ($CATALOG.$SCHEMA) ──"
    DESCRIBE_JSON="$("${DBX[@]}" auth describe -o json 2>/dev/null)" \
        || die "Could not describe the Databricks CLI profile"
    WS_HOST="$("${HELPERS[@]}" json-get details.host <<<"$DESCRIBE_JSON")"
    [[ -n "$WS_HOST" ]] || die "Could not resolve the workspace host from the CLI profile"

    GEN_ARGS=(
        --catalog "$CATALOG" --schema "$SCHEMA" --warehouse "$WAREHOUSE"
        --customers "${SIZES[0]}" --contracts "${SIZES[1]}" --subscriptions "${SIZES[2]}"
        --meters "${SIZES[3]}" --meter-readings "${SIZES[4]}" --invoices "${SIZES[5]}"
        --payments "${SIZES[6]}" --calls "${SIZES[7]}" --claims "${SIZES[8]}"
        --interactions "${SIZES[9]}"
    )
    $DROP_EXISTING && GEN_ARGS+=(--drop-existing)
    if [[ "$SIZE" == "large" ]]; then
        GEN_ARGS+=(--volume "/Volumes/$CATALOG/$SCHEMA/staging")
    fi

    RUNNER=(python3)
    command -v uv >/dev/null && RUNNER=(uv run --frozen python)
    (
        cd "$REPO_ROOT"
        env -u VIRTUAL_ENV DATABRICKS_HOST="$WS_HOST" DATABRICKS_TOKEN="$ACCESS_TOKEN" \
            "${RUNNER[@]}" examples/example_customer/data/generate_data.py "${GEN_ARGS[@]}"
    ) || die "Table creation failed (see the output above). The context was not imported."
    ok "tables ready in $CATALOG.$SCHEMA"

    if $DO_UC_OBJECTS; then
        echo ""
        echo "── UC functions, metric views and view ($CATALOG.$SCHEMA) ──"
        (
            cd "$REPO_ROOT"
            env -u VIRTUAL_ENV DATABRICKS_HOST="$WS_HOST" DATABRICKS_TOKEN="$ACCESS_TOKEN" \
                "${RUNNER[@]}" examples/example_customer/data/create_uc_objects.py \
                --catalog "$CATALOG" --schema "$SCHEMA" --warehouse "$WAREHOUSE"
        ) || die "UC object creation failed (see the output above). The context was not imported."
        ok "UC objects ready in $CATALOG.$SCHEMA"
    fi
fi

# ── 3. Context ───────────────────────────────────────────────────────
if $DO_CONTEXT; then
    echo ""
    echo "── Context ($CONTEXT_NAME) ──"
    command -v curl >/dev/null || die "curl not found"
    APP_JSON="$("${DBX[@]}" apps get "$APP" -o json 2>/dev/null)" \
        || die "App '$APP' not found or not accessible"
    APP_URL="$("${HELPERS[@]}" json-get url <<<"$APP_JSON")"
    [[ -n "$APP_URL" ]] || die "App '$APP' has no URL yet (is it deployed and running?)"
    APP_URL="${APP_URL%/}"

    # The app uses double-submit CSRF protection on writes: the same random
    # value must be sent as the `csrf_token` cookie and the `X-CSRF-Token`
    # header (a browser does exactly this). Any value works, it is never stored.
    CSRF="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
    AUTH=(-H "Authorization: Bearer $ACCESS_TOKEN" -H "X-CSRF-Token: $CSRF" -b "csrf_token=$CSRF")
    BODY="$(mktemp)"
    OBX="$(mktemp -t example_customer.XXXXXX)"
    trap 'rm -f "$BODY" "$OBX"' EXIT

    CODE="$(curl -sS -o "$BODY" -w '%{http_code}' "${AUTH[@]}" "$APP_URL/settings/registry/domains")" \
        || die "Could not reach $APP_URL"
    case "$CODE" in
        200) ;;
        401|403) die "Not allowed to read the registry on '$APP' (HTTP $CODE). Sign in again or ask an app admin." ;;
        *) die "Listing contexts failed (HTTP $CODE): $(head -c 300 "$BODY")" ;;
    esac
    if "${HELPERS[@]}" context-exists "$CONTEXT_NAME" <"$BODY"; then
        ok "context '$CONTEXT_NAME' already exists in '$APP' - left untouched"
    else
        "${HELPERS[@]}" render --catalog "$CATALOG" --schema "$SCHEMA" >"$OBX"
        CODE="$(curl -sS -o "$BODY" -w '%{http_code}' "${AUTH[@]}" \
            -F "file=@$OBX;filename=example_customer.obx" \
            -F "decisions=[{\"name\":\"$CONTEXT_NAME\",\"action\":\"add_missing\"}]" \
            "$APP_URL/settings/registry/import")" || die "Could not reach $APP_URL"
        case "$CODE" in
            200) ;;
            401|403) die "Import refused (HTTP $CODE): the CLI user must be an admin of '$APP' ($(head -c 200 "$BODY"))." ;;
            *) die "Import failed (HTTP $CODE): $(head -c 300 "$BODY")" ;;
        esac
        ok "$("${HELPERS[@]}" json-get message <"$BODY")"
        ERRORS="$("${HELPERS[@]}" json-get errors <"$BODY")"
        [[ -z "$ERRORS" || "$ERRORS" == "[]" ]] || die "Import reported errors: $ERRORS"
    fi
fi

echo ""
echo "=== Done ==="
info "Open the '$CONTEXT_NAME' context in OntoBricks, then build the graph from the UI."
