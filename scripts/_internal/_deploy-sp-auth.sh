#!/usr/bin/env bash
# Switch the calling shell to OAuth M2M as the deploy service principal.
#
# Sourced by scripts/deploy.sh. The current CLI identity (profile user) reads
# the SP's OAuth client id/secret from a Databricks secret scope; the function
# then exports DATABRICKS_HOST / DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET
# so every later databricks CLI, SDK and child-script call runs as the SP.
# APP_MANAGER_USER defaults to the profile user so the apps keep a human manager;
# set it explicitly (DEFAULT_APP_MANAGER_USER) when the profile itself is a service principal.
# The isolated CLI config is a temp file named in DEPLOY_SP_CONFIG_FILE; the caller removes it.
#
# Usage: use_deploy_service_principal <scope> <client-id-key> <client-secret-key>

_deploy_sp_secret() {
    databricks secrets get-secret "$1" "$2" -o json 2>/dev/null | python3 -c '
import base64, json, sys
try:
    print(base64.b64decode(json.load(sys.stdin)["value"]).decode().strip(), end="")
except Exception:
    pass
' || true
}

# `auth env` is deprecated and ignores DATABRICKS_CONFIG_PROFILE; `auth describe` honours it.
_deploy_sp_host() {
    databricks auth describe -o json 2>/dev/null | python3 -c '
import json, sys
try:
    print((json.load(sys.stdin).get("details") or {}).get("host", ""))
except ValueError:
    pass
' || true
}

use_deploy_service_principal() {
    local scope="$1" id_key="$2" secret_key="$3"
    local host user client_id client_secret

    user="$(databricks current-user me -o json 2>/dev/null \
        | python3 -c 'import sys, json; print(json.load(sys.stdin).get("userName", ""))' 2>/dev/null || true)"
    if [[ -z "$user" ]]; then
        echo "deploy SP: CLI profile '${DATABRICKS_CONFIG_PROFILE:-<default>}' is not authenticated (needed to read '${scope}')." >&2
        echo "           run: databricks auth login --profile ${DATABRICKS_CONFIG_PROFILE:-DEFAULT}, or set DEFAULT_DATABRICKS_PROFILE." >&2
        return 1
    fi
    host="$(_deploy_sp_host)"
    client_id="$(_deploy_sp_secret "$scope" "$id_key")"
    client_secret="$(_deploy_sp_secret "$scope" "$secret_key")"
    if [[ -z "$host" ]]; then
        echo "deploy SP: could not resolve the workspace host (databricks auth describe)." >&2
        return 1
    fi
    if [[ -z "$client_id" || -z "$client_secret" ]]; then
        echo "deploy SP: could not read '${scope}/${id_key}' / '${scope}/${secret_key}' as ${user} (need READ on the scope)." >&2
        return 1
    fi

    unset DATABRICKS_CONFIG_PROFILE DATABRICKS_TOKEN
    # Isolate from ~/.databrickscfg so its DEFAULT profile cannot merge in other credentials.
    # DEPLOY_SP_CONFIG_FILE records the temp file so the caller's EXIT trap removes only it.
    DEPLOY_SP_CONFIG_FILE="$(mktemp)"
    export DATABRICKS_CONFIG_FILE="$DEPLOY_SP_CONFIG_FILE"
    export DATABRICKS_HOST="$host"
    export DATABRICKS_CLIENT_ID="$client_id"
    export DATABRICKS_CLIENT_SECRET="$client_secret"
    export DATABRICKS_AUTH_TYPE="oauth-m2m"
    export APP_MANAGER_USER="${APP_MANAGER_USER:-$user}"

    local err
    if ! err="$(databricks current-user me -o json 2>&1 >/dev/null)"; then
        echo "deploy SP: OAuth M2M login as ${client_id} on ${host} failed:" >&2
        echo "$err" | grep -v '^$' | head -5 | sed 's/^/           /' >&2
        echo "           check the SP is added to this workspace and '${scope}/${secret_key}' holds a valid Databricks OAuth secret." >&2
        return 1
    fi
}
