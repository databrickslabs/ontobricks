"""Per-server session state for the OntoBricks MCP server.

``create_mcp_server`` builds one :class:`MCPServerSession` per process. It owns
the mutable state the tools thread through — selected domain, per-domain MCP
policy, ontology labels, class Actions metadata, resolved registry config and
the pooled HTTP client — plus the registry-resolution and policy-gating helpers
that operate on that state.

HTTP calls go through :mod:`server.http_client` resolved via the module object
(late binding) so tests can monkeypatch ``_get`` / ``_get_auth_headers`` there.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from typing import Optional

import httpx

from server import http_client as _http
from server.constants import (
    API_V1_DOMAIN_CLASSES,
    API_V1_DOMAINS,
    API_V1_DT_REGISTRY,
    GRAPH_TOOLS,
    PUBLISHED_BLOCKED_TOOLS,
    REGISTRY_TOOLS,
    _USER_AGENT,
)
from server.session_scope import CURRENT_SESSION_ID
from server.uri_helpers import _local_name

logger = logging.getLogger(__name__)

# Hard cap on tracked connections so an abusive or long-lived process cannot
# grow the per-session store without bound. Oldest sessions are evicted first;
# a returning client simply re-selects its domain.
_MAX_TRACKED_SESSIONS = 512

# How long the published-context listing is trusted before it is re-read. A
# publish or unpublish takes effect on the MCP surface within this window.
_DOMAINS_TTL_SECONDS = 30.0
_now = time.monotonic  # module-level clock, so tests can advance it


def unpublished_message(name: Optional[str]) -> str:
    """Refusal for a context that has no PUBLISHED version."""
    return (
        f"Context '{name}' has no published version. The MCP server serves "
        "published contexts only: publish a version of it first."
    )


class _DomainState:
    """Per-connection mutable state, isolated by MCP session id.

    These three fields are what leaks across concurrent clients when shared:
    the selected domain and the label / class-Action caches populated for it.
    Everything else on :class:`MCPServerSession` (registry config, per-domain
    policy, the pooled HTTP client) is server-wide and safely shared.
    """

    __slots__ = (
        "selected_domain_name",
        "ontology_labels",
        "class_actions",
        "class_actions_loaded",
        "simulation_id",
        "include_inferred",
    )

    def __init__(self) -> None:
        self.selected_domain_name: Optional[str] = None
        self.ontology_labels: dict[str, str] = {}  # uri/name (lower) → label
        self.class_actions: dict[str, dict] = {}   # class URI → {dataset, …}
        self.class_actions_loaded: bool = False
        self.simulation_id: str = ""
        self.include_inferred: bool = True


class MCPServerSession:
    """Mutable state + registry/policy helpers for one MCP server instance."""

    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.base = _http._base_url(mode)
        # Let the module-level ``_get`` / ``_post`` mint the right auth headers
        # (and merge the forwarded end-user identity) without threading ``mode``.
        _http.set_mode(mode)

        # Per-connection state (selected domain + label/action caches) lives in
        # ``_domain_states`` keyed by MCP session id, so concurrent clients
        # sharing this one process do not clobber each other. Access goes
        # through the ``selected_domain_name`` / ``ontology_labels`` /
        # ``class_actions`` properties, which resolve the current session's
        # state via ``CURRENT_SESSION_ID`` (set per call by
        # ``SessionScopeMiddleware``). LRU-bounded by ``_MAX_TRACKED_SESSIONS``.
        self._domain_states: "OrderedDict[str, _DomainState]" = OrderedDict()

        # Per-domain MCP policy, keyed by domain name, as published by
        # ``GET /api/v1/domains``. Filled by ``list_domains`` and lazily by
        # ``ensure_domain_policies``. Server-wide facts — safely shared.
        self.domain_policy: dict[str, dict] = {}
        # Per-domain "has a built graph" flag, same provenance as
        # ``domain_policy``. A domain absent from this map (or mapped True)
        # keeps the full surface; a False value hides every ``GRAPH_TOOLS``
        # entry for that domain.
        self.domain_has_graph: dict[str, bool] = {}
        # Per-domain PUBLISHED version, the only version the MCP surface reads.
        # A context absent from this map is not served. Same provenance.
        self.domain_published: dict[str, str] = {}
        self._domains_loaded_at: float = float("-inf")
        self.registry: dict = {
            "catalog": "",
            "schema": "",
            "volume": "OntoBricksRegistry",
            "_loaded": False,
        }

        # Single shared client per server so HTTP keep-alive / the connection
        # pool are reused across tool calls instead of paying a fresh
        # handshake (and, in databricks mode, a fresh MCP-App → OntoBricks-App
        # network hop) on every request.
        self._http_client_obj: Optional[httpx.AsyncClient] = None

    @asynccontextmanager
    async def client(self):
        """Yield the shared httpx client with fresh auth headers.

        Intentionally does **not** close the client on exit — it is
        pooled for the lifetime of the process. Auth headers are
        refreshed per call (the underlying M2M token is itself cached).
        """
        c = self._http_client_obj
        if c is None or c.is_closed:
            c = httpx.AsyncClient(
                base_url=self.base,
                headers={"User-Agent": _USER_AGENT},
                timeout=120,
                limits=httpx.Limits(
                    max_keepalive_connections=10, max_connections=20
                ),
            )
            self._http_client_obj = c
        auth = _http._get_auth_headers(self.mode)
        if auth:
            c.headers.update(auth)
        yield c

    # ── Per-connection state (isolated by MCP session id) ─────────────

    def _state(self) -> _DomainState:
        """Return the current MCP connection's :class:`_DomainState`.

        The session id is read from ``CURRENT_SESSION_ID`` (set per tool call
        by ``SessionScopeMiddleware``); calls with no session in scope share
        the default bucket. LRU-bounded so the store cannot grow without limit.
        """
        sid = CURRENT_SESSION_ID.get()
        st = self._domain_states.get(sid)
        if st is None:
            st = _DomainState()
            self._domain_states[sid] = st
            while len(self._domain_states) > _MAX_TRACKED_SESSIONS:
                evicted, _ = self._domain_states.popitem(last=False)
                logger.info("Evicted per-session MCP state for %s (LRU cap)", evicted)
        else:
            self._domain_states.move_to_end(sid)
        return st

    @property
    def selected_domain_name(self) -> Optional[str]:
        return self._state().selected_domain_name

    @selected_domain_name.setter
    def selected_domain_name(self, value: Optional[str]) -> None:
        st = self._state()
        if st.selected_domain_name != value:
            st.simulation_id = ""
            st.include_inferred = True
        st.selected_domain_name = value

    @property
    def simulation_id(self) -> str:
        return self._state().simulation_id

    @simulation_id.setter
    def simulation_id(self, value: str) -> None:
        self._state().simulation_id = str(value or "").strip()

    @property
    def include_inferred(self) -> bool:
        return self._state().include_inferred

    @include_inferred.setter
    def include_inferred(self, value: bool) -> None:
        self._state().include_inferred = bool(value)

    @property
    def ontology_labels(self) -> dict[str, str]:
        """This connection's uri/name → label cache (mutated in place)."""
        return self._state().ontology_labels

    @property
    def class_actions(self) -> dict[str, dict]:
        """This connection's class-URI → Action metadata cache (mutated in place)."""
        return self._state().class_actions

    async def ensure_registry(self) -> dict:
        """Resolve registry config: env vars → main app API."""
        if self.registry["_loaded"]:
            return self.registry

        env_cat = os.getenv("REGISTRY_CATALOG", "")
        env_sch = os.getenv("REGISTRY_SCHEMA", "")

        if env_cat and env_sch:
            self.registry["catalog"] = env_cat
            self.registry["schema"] = env_sch
            self.registry["volume"] = "OntoBricksRegistry"
            self.registry["_loaded"] = True
            logger.info(
                "Registry from env vars: %s.%s",
                self.registry["catalog"],
                self.registry["schema"],
            )
            return self.registry

        try:
            async with self.client() as client:
                data = await _http._get(client, API_V1_DT_REGISTRY)
            self.registry["catalog"] = data.get("catalog", "")
            self.registry["schema"] = data.get("schema", "")
            self.registry["volume"] = data.get("volume", "OntoBricksRegistry")
            self.registry["_loaded"] = True
            logger.info(
                "Registry from main app: %s.%s.%s",
                self.registry["catalog"],
                self.registry["schema"],
                self.registry["volume"],
            )
        except Exception as exc:
            logger.warning("Could not fetch registry config: %s", exc)
        return self.registry

    def registry_params(self) -> dict:
        """Build registry query params from cached registry config."""
        params: dict = {}
        if self.registry["catalog"]:
            params["registry_catalog"] = self.registry["catalog"]
        if self.registry["schema"]:
            params["registry_schema"] = self.registry["schema"]
        if self.registry["volume"] and self.registry["volume"] != "OntoBricksRegistry":
            params["registry_volume"] = self.registry["volume"]
        return params

    def pin_version(self, params: dict, name: Optional[str] = None) -> dict:
        """Pin *params* (query or JSON body) to the PUBLISHED version of *name*.

        *name* defaults to the selected domain. Every MCP read goes through
        this, so the backend never falls back to the latest draft.
        """
        version = self.domain_published.get(name or self.selected_domain_name or "")
        if version:
            params["domain_version"] = version
        return params

    def domain_params(self, extra: dict | None = None) -> dict:
        """Build query params, injecting domain registry name and registry when set."""
        params = self.registry_params()
        if extra:
            params.update(extra)
        if self.selected_domain_name:
            params["domain_name"] = self.selected_domain_name
            self.pin_version(params)
        if self.simulation_id:
            params["simulation_id"] = self.simulation_id
        if not self.include_inferred:
            params["include_inferred"] = "false"
        return params

    def graph_query_body(self, query: str, variables: str | None = None):
        """GraphQL POST body, including the current sandbox overlay when set."""
        body: dict = {"query": query}
        if not self.include_inferred:
            body["include_inferred"] = False
        if self.simulation_id:
            body["simulation_id"] = self.simulation_id
        if not variables:
            return body
        try:
            body["variables"] = json.loads(variables)
        except json.JSONDecodeError:
            return "Invalid JSON in 'variables' parameter."
        return body

    def label_or_local(self, uri: str) -> str:
        """Return the ontology label for a URI, falling back to its local name."""
        key = _local_name(uri).lower()
        return self.ontology_labels.get(
            uri, self.ontology_labels.get(key, _local_name(uri))
        )

    def ingest_domains(self, domains: list) -> None:
        """Replace the server-wide domain facts from a published-context listing."""
        self.domain_policy.clear()
        self.domain_has_graph.clear()
        self.domain_published.clear()
        for d in domains:
            name = d.get("name")
            if not name:
                continue
            self.domain_policy[name] = d.get("mcp_policy") or {}
            self.domain_has_graph[name] = bool(d.get("has_graph", True))
            if d.get("published_version"):
                self.domain_published[name] = str(d["published_version"])
        self._domains_loaded_at = _now()

    def _domains_stale(self) -> bool:
        return _now() - self._domains_loaded_at > _DOMAINS_TTL_SECONDS

    async def refresh_domains(self) -> None:
        """Re-read the PUBLISHED contexts from the registry (server-wide).

        Fails closed: when the registry cannot be read, no context is served
        until the next successful read.
        """
        try:
            await self.ensure_registry()
            async with self.client() as client:
                data = await _http._get(
                    client,
                    API_V1_DOMAINS,
                    params={**self.registry_params(), "published_only": "true"},
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("could not load the published contexts: %s", exc)
            self.domain_published.clear()
            return
        if not data.get("success"):
            logger.warning("could not load the published contexts: %s", data.get("message"))
            self.domain_published.clear()
            return
        self.ingest_domains(data.get("domains", []) or [])

    async def ensure_domain_policies(self) -> dict[str, dict]:
        """Populate the policy cache if a tool ran before ``list_domains``.

        Well-behaved clients call ``list_domains`` first, but nothing forces
        them to, and ``select_domain`` must know the policy to compute the
        tool set. Failures are swallowed: an empty policy means "everything
        exposed", which is the safe pre-policy behaviour.
        """
        if self.domain_policy and not self._domains_stale():
            return self.domain_policy
        await self.refresh_domains()
        return self.domain_policy

    async def published_version_of(self, name: Optional[str]) -> Optional[str]:
        """The PUBLISHED version the MCP surface reads for *name*, or None.

        None means the context is not served (no published version, or unknown).
        The listing is re-read once it is older than ``_DOMAINS_TTL_SECONDS``.
        """
        if not name:
            return None
        if self._domains_stale():
            await self.refresh_domains()
        return self.domain_published.get(name)

    def active_policy(self) -> dict:
        """Policy of the currently selected domain (empty when none)."""
        name = self.selected_domain_name
        return self.domain_policy.get(name, {}) if name else {}

    def active_context_policy(self) -> dict:
        """``{feature: mode}`` mapping for the selected domain."""
        return self.active_policy().get("context") or {}

    def disabled_tools(self, policy: dict) -> set[str]:
        """Configurable tools the policy hides, registry tools excluded."""
        raw = policy.get("disabled_tools")
        if not isinstance(raw, list):
            return set()
        return {t for t in raw if isinstance(t, str)} - REGISTRY_TOOLS

    def has_graph(self, name: Optional[str]) -> bool:
        """Whether *name* serves a built graph (default True when unknown)."""
        return self.domain_has_graph.get(name, True) if name else True

    def graph_hidden_for(self, name: Optional[str]) -> set[str]:
        """Graph tools to hide for *name* — all of them when it has no graph."""
        return set(GRAPH_TOOLS) if not self.has_graph(name) else set()

    def hidden_for(self, name: Optional[str]) -> set[str]:
        """Full hidden set for *name*: policy-disabled tools, graph tools when
        the domain is ontology-only, and the prepared-graph tools when published."""
        hidden = self.disabled_tools(
            self.domain_policy.get(name, {})
        ) | self.graph_hidden_for(name)
        if name in self.domain_published:
            hidden |= PUBLISHED_BLOCKED_TOOLS
        return hidden

    def resolve_domain_name(self, domain_name: Optional[str] = None) -> Optional[str]:
        """Pick the domain for this call without requiring a sticky MCP session.

        Order: explicit ``domain_name`` → this connection's ``select_domain``
        → ``MCP_DEFAULT_DOMAIN`` → the only name in the policy cache.
        Clients that open a new StreamableHTTP session per tool call
        (Databricks Playground) never reuse ``select_domain``; they must
        pass ``domain_name`` or rely on the env / single-domain fallback.
        """
        explicit = (domain_name or "").strip()
        if explicit:
            return explicit
        if self.selected_domain_name:
            return self.selected_domain_name
        env = (os.getenv("MCP_DEFAULT_DOMAIN") or "").strip()
        if env:
            return env
        names = [n for n in self.domain_policy if n]
        if len(names) == 1:
            return names[0]
        return None

    def _bind_domain(self, name: str) -> None:
        """Point this connection at *name*, dropping caches when it changes."""
        if self.selected_domain_name == name:
            return
        self.selected_domain_name = name
        self.ontology_labels.clear()
        self.class_actions.clear()
        self._state().class_actions_loaded = False

    def _ingest_class_actions(self, classes: list) -> None:
        """Fill ``class_actions`` from a ``GET /api/v1/domain/classes`` payload."""
        shacl_on = self.ensure_tool_allowed("check_entity_shacl_facets") is None
        for cls in classes:
            uri = cls.get("uri", "")
            if not uri:
                continue
            datasets = cls.get("datasets") or (
                [cls["dataset"]] if cls.get("dataset") else []
            )
            self.class_actions[uri] = {
                "name": cls.get("name", ""),
                "datasets": datasets,
                "dataset": datasets[0] if datasets else None,
                "bridges": cls.get("bridges") or [],
                "actions": cls.get("actions") or [],
                "business_rules": cls.get("business_rules") or [],
                "virtualAttributes": cls.get("virtualAttributes") or [],
                "shacl_shape_count": (
                    (cls.get("shacl_shape_count") or 0) if shacl_on else 0
                ),
                "reference": bool(cls.get("reference")),
                "importedFrom": cls.get("importedFrom") or None,
            }
        self._state().class_actions_loaded = True

    async def ensure_class_actions(self) -> None:
        """Load class attachments when this session skipped ``select_domain``."""
        st = self._state()
        if st.class_actions_loaded or not st.selected_domain_name:
            return
        try:
            async with self.client() as client:
                cls_data = await _http._get(
                    client,
                    API_V1_DOMAIN_CLASSES,
                    params=self.pin_version(
                        {
                            **self.registry_params(),
                            "domain_name": st.selected_domain_name,
                        },
                        st.selected_domain_name,
                    ),
                )
            self._ingest_class_actions(cls_data.get("classes") or [])
        except Exception as exc:
            logger.warning("could not load class Actions: %s", exc)
        st.class_actions_loaded = True

    def ensure_tool_allowed(self, tool_name: str) -> Optional[str]:
        """Return a refusal message when *tool_name* is disabled, else None.

        Hiding a tool from ``tools/list`` is only a hint: a client that
        ignores ``ToolListChangedNotification`` (or cached an older list) can
        still call it. The policy is therefore re-checked on every call.
        """
        name = self.selected_domain_name
        if tool_name in self.disabled_tools(self.active_policy()):
            return (
                f"The tool '{tool_name}' is not available for domain "
                f"'{name}' — its MCP policy does not expose it."
            )
        if tool_name in self.graph_hidden_for(name):
            return (
                f"The tool '{tool_name}' is not available for domain "
                f"'{name}' — it is published with an ontology only (no graph). "
                "Use describe_ontology to read its structure."
            )
        if tool_name in PUBLISHED_BLOCKED_TOOLS and name in self.domain_published:
            return (
                f"The tool '{tool_name}' is not available for domain "
                f"'{name}' — it is published, and data quality and business rules "
                "run on the prepared graph, which a published context does not expose."
            )
        return None

    async def require_domain(
        self, tool_name: str, domain_name: Optional[str] = None
    ) -> Optional[str]:
        """Single entry guard for every domain-scoped tool.

        Returns the message to hand back to the model, or None to proceed.
        Resolves the domain from the argument, this MCP session, env, or a
        unique published domain — so clients that do not reuse a session
        (Databricks Playground) can still query.
        """
        name = self.resolve_domain_name(domain_name)
        if not name:
            await self.ensure_domain_policies()
            name = self.resolve_domain_name(domain_name)
        if not name:
            return (
                "No domain selected. Pass domain_name, call list_domains "
                "then select_domain, or set MCP_DEFAULT_DOMAIN."
            )
        if not await self.published_version_of(name):
            return unpublished_message(name)
        self._bind_domain(name)
        blocked = self.ensure_tool_allowed(tool_name)
        if blocked:
            return blocked
        return None

    def ensure_context_allowed(self, feature: str, label: str) -> Optional[str]:
        """Return a refusal message when *feature* is disabled, else None."""
        if self.active_context_policy().get(feature) != "disabled":
            return None
        return (
            f"{label} are disabled for domain '{self.selected_domain_name}' "
            "by its MCP policy."
        )
