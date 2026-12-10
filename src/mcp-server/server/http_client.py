"""HTTP boundary between the MCP server and the OntoBricks REST surface.

Base-URL resolution, M2M OAuth header minting (with a module-level token
cache), and retrying GET/POST wrappers that ride out Databricks Apps
cold-start transients, plus the mapping of HTTP failures to short,
URL-free tool text. Tests monkeypatch ``_get_auth_headers`` / ``_base_url``
/ ``_get`` / ``_post`` on this module, so call sites resolve them through the
module object (late binding) rather than importing the names directly.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import logging
import os
import time
from collections.abc import Awaitable, Callable
from urllib.parse import quote

import httpx

from server.constants import _USER_AGENT

logger = logging.getLogger(__name__)

# Cached M2M OAuth token (module-level to survive across _get_auth_headers calls)
_oauth_cache: dict = {"token": "", "ts": 0.0}
_OAUTH_TOKEN_TTL = 3000  # refresh well before the typical 3600 s expiry

# ── End-user identity forwarding (OBO) ────────────────────────────────────
# The MCP server authenticates to the main app with its own M2M principal, but
# data-plane (UC / graph) routes must resolve the *end user* so OBO + Team
# gating apply. ``SessionScopeMiddleware`` captures the inbound Apps
# ``x-forwarded-*`` headers per tool call. Outbound calls send them as
# ``x-ontobricks-acting-*`` (not ``x-forwarded-*``): the UI Apps proxy
# overwrites the latter from the M2M bearer (issue #208).
_ACTING_EMAIL = "x-ontobricks-acting-email"
_ACTING_TOKEN = "x-ontobricks-acting-token"
# Legacy connection (``MCP_LEGACY_CONNECTION=true``): forward the user on the
# pre-#208 ``x-forwarded-*`` names instead. The UI Apps proxy overwrites those
# from the M2M bearer, so the main app sees the MCP service principal rather
# than the end user -- kept as an opt-in fallback for existing deployments.
_LEGACY_EMAIL = "x-forwarded-email"
_LEGACY_TOKEN = "x-forwarded-access-token"
_LEGACY_ENV = "MCP_LEGACY_CONNECTION"
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FWD: "contextvars.ContextVar[dict | None]" = contextvars.ContextVar(
    "mcp_fwd_identity", default=None
)

# Server mode (``local`` / ``mounted`` / ``databricks``). Set once by
# ``MCPServerSession.__init__`` so the module-level ``_get`` / ``_post`` know
# which auth strategy to mint without threading ``mode`` through every call.
_current_mode: str = "local"


def set_mode(mode: str) -> None:
    """Record the server mode used to mint outbound auth headers."""
    global _current_mode
    _current_mode = mode


def legacy_connection() -> bool:
    """``True`` when ``MCP_LEGACY_CONNECTION`` selects the legacy connection.

    Accepts ``true`` / ``1`` / ``yes`` / ``on`` (case-insensitive); anything
    else, including unset, keeps the current acting-identity connection.
    Read per call so a restarted app picks up a changed value without a code
    change.
    """
    return (os.getenv(_LEGACY_ENV) or "").strip().lower() in _TRUE_VALUES


def set_forwarded_identity(email: str = "", user_token: str = "") -> None:
    """Bind the end-user identity to forward to the main app (per request).

    Header names depend on :func:`legacy_connection`: ``x-ontobricks-acting-*``
    by default, ``x-forwarded-*`` for the legacy connection.
    """
    email_header, token_header = (
        (_LEGACY_EMAIL, _LEGACY_TOKEN)
        if legacy_connection()
        else (_ACTING_EMAIL, _ACTING_TOKEN)
    )
    fwd: dict = {}
    if email:
        fwd[email_header] = email
    if user_token:
        fwd[token_header] = user_token
    _FWD.set(fwd)


def clear_forwarded_identity() -> None:
    """Drop any bound end-user identity (call in a request ``finally``)."""
    _FWD.set(None)


def _merged_headers(mode: str | None = None) -> dict:
    """M2M auth headers merged with the forwarded end-user identity.

    Resolved through the module object so tests can monkeypatch
    ``_get_auth_headers``. Acting identity headers never override the M2M
    ``Authorization`` (they occupy distinct header names).
    """
    m = mode if mode is not None else _current_mode
    headers = dict(_get_auth_headers(m))
    fwd = _FWD.get()
    if fwd:
        headers.update(fwd)
    return headers


def _base_url(mode: str) -> str:
    """Resolve the OntoBricks REST API base URL for the given mode."""
    if mode == "mounted":
        port = os.getenv("DATABRICKS_APP_PORT", "8000")
        return f"http://localhost:{port}"
    return os.getenv("ONTOBRICKS_URL", "http://localhost:8000")


def _get_auth_headers(mode: str) -> dict:
    """Get authorization headers for the target OntoBricks app.

    In ``databricks`` mode the app's service principal obtains a fresh
    M2M OAuth token.  The token is cached for ``_OAUTH_TOKEN_TTL``
    seconds to avoid hitting the token endpoint on every request.

    Strategy (in order):
    1. Direct OIDC client-credentials grant using ``DATABRICKS_CLIENT_ID``
       / ``DATABRICKS_CLIENT_SECRET`` (most reliable in Apps runtime).
    2. Databricks SDK ``WorkspaceClient().config.authenticate()`` fallback.
    """
    if mode != "databricks":
        logger.debug("Auth: mode=%s, no headers attached", mode)
        return {}

    now = time.time()
    if _oauth_cache["token"] and (now - _oauth_cache["ts"]) < _OAUTH_TOKEN_TTL:
        age = int(now - _oauth_cache["ts"])
        logger.debug(
            "Auth: reusing cached M2M token (age=%ds, ttl=%ds)",
            age,
            _OAUTH_TOKEN_TTL,
        )
        return {"Authorization": f"Bearer {_oauth_cache['token']}"}

    # --- Strategy 1: direct M2M OAuth via OIDC endpoint ---
    client_id = os.getenv("DATABRICKS_CLIENT_ID", "")
    client_secret = os.getenv("DATABRICKS_CLIENT_SECRET", "")
    host = os.getenv("DATABRICKS_HOST", "")

    if client_id and client_secret and host:
        try:
            h = host.strip().rstrip("/")
            if not h.startswith("http"):
                h = f"https://{h}"
            token_url = f"{h}/oidc/v1/token"
            logger.info("Requesting M2M OAuth token from %s", token_url)
            with httpx.Client(timeout=10, headers={"User-Agent": _USER_AGENT}) as c:
                resp = c.post(
                    token_url,
                    data={"grant_type": "client_credentials", "scope": "all-apis"},
                    auth=(client_id, client_secret),
                )
                resp.raise_for_status()
                token = resp.json()["access_token"]
            _oauth_cache["token"] = token
            _oauth_cache["ts"] = time.time()
            logger.info("M2M OAuth token obtained and cached (%d chars)", len(token))
            return {"Authorization": f"Bearer {token}"}
        except Exception as exc:
            logger.warning("M2M OAuth token request failed: %s", exc, exc_info=True)
    else:
        logger.info(
            "M2M OAuth env vars not all set (client_id=%s, client_secret=%s, host=%s)",
            bool(client_id),
            bool(client_secret),
            bool(host),
        )

    # --- Strategy 2: Databricks SDK header factory ---
    try:
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        result = w.config.authenticate()

        headers: dict = {}
        if isinstance(result, dict) and result:
            headers = result
        elif callable(result):
            try:
                out = result()
                if isinstance(out, dict) and out:
                    headers = out
            except TypeError:
                buf: dict = {}
                result(buf)
                if buf:
                    headers = buf

        if headers:
            logger.info("Auth headers obtained via SDK (%s)", ", ".join(headers.keys()))
            auth_val = headers.get("Authorization", "")
            if auth_val.startswith("Bearer "):
                _oauth_cache["token"] = auth_val[7:]
                _oauth_cache["ts"] = time.time()
            return headers
    except Exception as exc:
        logger.warning("SDK auth fallback failed: %s", exc, exc_info=True)

    logger.error("Could not obtain any Databricks auth token (mode=%s)", mode)
    return {}


_RETRYABLE_STATUSES = {502, 503}
_RETRY_DELAYS = (2, 5, 10)  # seconds between successive attempts (3 retries)


def _retryable(status: int) -> bool:
    return status in _RETRYABLE_STATUSES


def _retry_delays_for(client: httpx.AsyncClient) -> list[int]:
    """Retry schedule for *client*.

    502/503 retries exist to ride out Databricks Apps cold-start / proxy
    transients on the *remote* app hop. When we talk to a same-host app
    (``mounted`` mode, ``localhost``) there is no proxy in front, so a
    5xx is a real error — retrying only stacks latency. Disable retries
    there.
    """
    if "localhost" in str(client.base_url) or "127.0.0.1" in str(client.base_url):
        return []
    return list(_RETRY_DELAYS)


async def _get(
    client: httpx.AsyncClient, path: str, params: dict | None = None
) -> dict:
    """GET *path* on *client* and return the JSON body.

    Logs the full effective URL and response status so deployed-app
    debugging surfaces auth failures, registry overrides, and silent
    empty payloads in the Apps log stream. On non-2xx responses we
    log a body excerpt before re-raising so the caller (and the LLM)
    sees an actionable error instead of a bare ``HTTPStatusError``.

    502/503 responses (Databricks Apps cold-start / proxy transient
    errors) are retried up to 3 times with increasing delays before
    the error is propagated.
    """
    delays = _retry_delays_for(client)
    attempt = 0
    while True:
        logger.info(
            "GET %s%s params=%s (attempt %d)", client.base_url, path, params or {}, attempt + 1
        )
        started = time.monotonic()
        resp = await client.get(
            path, params=params, headers=_merged_headers(), timeout=120
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if resp.status_code >= 400:
            body_excerpt = resp.text[:500].replace("\n", " ") if resp.text else ""
            logger.warning(
                "GET %s%s → %s in %dms body=%r",
                client.base_url,
                path,
                resp.status_code,
                elapsed_ms,
                body_excerpt,
            )
            if _retryable(resp.status_code) and delays:
                delay = delays.pop(0)
                logger.info(
                    "Retrying in %ds (status=%s, attempt %d)…",
                    delay,
                    resp.status_code,
                    attempt + 1,
                )
                await asyncio.sleep(delay)
                attempt += 1
                continue
        else:
            logger.info("GET %s%s → %s in %dms", client.base_url, path, resp.status_code, elapsed_ms)
        resp.raise_for_status()
        return resp.json()


async def _post(
    client: httpx.AsyncClient,
    path: str,
    json: dict | None = None,
    params: dict | None = None,
) -> dict:
    """POST *path* on *client* with optional JSON body and return the JSON response.

    502/503 responses are retried up to 3 times with increasing delays.
    """
    delays = _retry_delays_for(client)
    attempt = 0
    while True:
        logger.info("POST %s%s (attempt %d)", client.base_url, path, attempt + 1)
        started = time.monotonic()
        resp = await client.post(
            path,
            json=json or {},
            params=params,
            headers=_merged_headers(),
            timeout=120,
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if resp.status_code >= 400:
            body_excerpt = resp.text[:500].replace("\n", " ") if resp.text else ""
            logger.warning(
                "POST %s%s → %s in %dms body=%r",
                client.base_url,
                path,
                resp.status_code,
                elapsed_ms,
                body_excerpt,
            )
            if _retryable(resp.status_code) and delays:
                delay = delays.pop(0)
                logger.info(
                    "Retrying in %ds (status=%s, attempt %d)…",
                    delay,
                    resp.status_code,
                    attempt + 1,
                )
                await asyncio.sleep(delay)
                attempt += 1
                continue
        else:
            logger.info("POST %s%s → %s in %dms", client.base_url, path, resp.status_code, elapsed_ms)
        resp.raise_for_status()
        return resp.json()


def _graphql_path(domain_name: str, suffix: str = "") -> str:
    """In-app GraphQL route for *domain_name*, encoded as one path segment."""
    return f"/graphql/{quote(domain_name, safe='')}{suffix}"


def _json_body(resp: httpx.Response) -> dict:
    """*resp*'s JSON object body, or ``{}`` when it is not a JSON object."""
    try:
        body = resp.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _http_error_message(exc: httpx.HTTPError, what: str) -> str:
    """Short text for the LLM naming *what* failed.

    Only the backend's own safe ``message`` / ``error`` field is passed on —
    never ``str(exc)`` or a raw body, which carry the full URL (registry query
    params included) and internal details.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        body = _json_body(exc.response)
        message = body.get("message") or body.get("error")
        if isinstance(message, str) and message:
            return message
        return f"Could not {what} (HTTP {exc.response.status_code})."
    return f"Could not {what}: the OntoBricks API is unreachable."


def http_errors_as_text(what: str) -> Callable:
    """Decorate an async tool so an escaping ``httpx.HTTPError`` becomes text.

    Without it FastMCP surfaces the exception string, i.e. the full request
    URL, to the model.
    """

    def decorate(fn: Callable[..., Awaitable[str]]) -> Callable[..., Awaitable[str]]:
        @functools.wraps(fn)
        async def wrapper(*args, **kwargs) -> str:
            try:
                return await fn(*args, **kwargs)
            except httpx.HTTPError as exc:
                logger.warning("Tool %s could not %s: %s", fn.__name__, what, exc)
                return _http_error_message(exc, what)

        return wrapper

    return decorate
