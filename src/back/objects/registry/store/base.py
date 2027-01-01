"""Abstract registry data-store.

The :class:`RegistryStore` ABC sits in front of the Lakebase registry
implementation. A single concrete subclass
(:class:`LakebaseRegistryStore`) exists today — the ABC is retained to
keep the seam in place for future stores (Neo4j, Cosmos, …) and to
make tests easy to fake.

Contracts:

- All methods are synchronous and return ``(ok, payload, message)`` or
  ``(ok, message)`` tuples — matching the existing service signatures.
- Unknown domains / versions return ``(False, …)`` with a non-empty
  ``message``; they must NOT raise.
- ``initialize`` is idempotent.
- ``cache_key`` is used by the registry-level TTL cache to bind cached
  results to *this* store's identity. Two stores pointing at the same
  Lakebase database + schema must return the same key.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Sequence, Tuple, TypedDict

from .EvolutionStoreDefaults import EvolutionStoreDefaults
from .VersionPublishing import VersionPublishing


_SCHEDULE_KEY_SEP = "::"


def schedule_key(task_type: str, domain_name: str, target_key: str = "") -> str:
    """Build the flat key a schedule is stored and looked up under."""
    return _SCHEDULE_KEY_SEP.join(
        [task_type or "build", domain_name or "", target_key or ""]
    )


def parse_schedule_key(key: str) -> Tuple[str, str, str]:
    """Inverse of :func:`schedule_key`, tolerant of malformed input.

    Returns ``(task_type, domain_name, target_key)``. A key without
    separators is read as a bare domain name on the ``build`` type,
    which is what pre-generic deployments wrote.
    """
    parts = (key or "").split(_SCHEDULE_KEY_SEP, 2)
    if len(parts) == 1:
        return "build", parts[0], ""
    if len(parts) == 2:
        return parts[0], parts[1], ""
    return parts[0], parts[1], parts[2]


class StoreError(RuntimeError):
    """Raised when a backend hits a non-recoverable error.

    Most store methods return ``(ok, …, msg)`` tuples and never raise.
    :class:`StoreError` is reserved for true infrastructure failures
    (connection loss, schema corruption) where the caller cannot
    meaningfully continue.
    """


class DomainSummary(TypedDict, total=False):
    """Per-domain metadata returned by :meth:`RegistryStore.list_domains_with_metadata`.

    Mirrors the dict shape produced today by
    ``RegistryService.list_domain_details``.
    """

    name: str
    base_uri: str
    description: str
    graph_backend: str       # none | lakebase | databricks | neo4j
    neo4j_connection: str    # Settings Neo4j connection name (when backend is neo4j)
    review_quorum: int       # per-domain sign-off quorum (>= 1)
    mcp_policy: Dict[str, Any]  # per-domain MCP tool + context policy
    versions: List[Dict[str, Any]]


class ScheduleHistoryEntry(TypedDict, total=False):
    """One row in a schedule's run history.

    ``triple_count`` is the generic "how much did this run write"
    counter shown in the history table for every task type. Anything
    type-specific (UC rows written, inferred triples, node counts)
    goes in ``detail`` so new task types need no new columns.
    """

    timestamp: str
    status: str
    message: str
    duration_s: float
    triple_count: int
    detail: Dict[str, Any]


class BuildRunEntry(TypedDict, total=False):
    """One row in a domain's build-run trace (``build_runs`` table).

    Captures the full statistics of a single Knowledge Graph build,
    regardless of which path triggered it (``session`` / ``api`` /
    ``scheduled``). The grain is the tuple ``(folder, version)``; many
    entries per tuple are expected and the most recent successful one
    is considered the "active" build (derived at read time).
    """

    id: int                  # row id (0 for stores without a serial PK)
    domain: str              # folder — only set by cross-domain reads
    version: str
    build_kind: str          # 'session' | 'api' | 'scheduled'
    status: str              # 'success' | 'error' | 'cancelled'
    message: str
    error: str
    started_at: str          # ISO timestamp
    finished_at: str         # ISO timestamp
    duration_s: float
    triple_count: int
    entity_count: int
    relationship_count: int
    sql_chars: int
    graph_engine: str
    sync_mode: str
    view_table: str
    graph_name: str
    task_id: str
    phase_times: Dict[str, Any]
    stats: Dict[str, Any]


class GraphAnalyticsResult(TypedDict, total=False):
    """The LAST computed knowledge-graph metrics for ``(folder, version)``.

    Unlike :class:`BuildRunEntry` this is a *cache*, not a trace: exactly
    one row per tuple, replaced on every successful recompute (UPSERT).
    ``result`` carries the full ``DigitalTwin.compute_graph_metrics``
    payload (nodes, entity_type_profiles, node_types/labels) so the
    Analytics page and the AI Interpret agent can rebuild every tab from
    storage. ``stats`` / ``top_pagerank`` are denormalised for the cheap
    Domain Validation cockpit summary read.
    """

    version: str
    status: str                  # 'completed' | 'failed'
    graph_name: str
    class_filter: List[str]      # entity-type URIs used ([] = all)
    stats: Dict[str, Any]
    top_pagerank: List[Any]
    result: Dict[str, Any]       # full compute payload
    error: str
    task_id: str
    duration_ms: int
    computed_at: str             # ISO timestamp


class GraphAnalyticsRun(TypedDict, total=False):
    """One row in the analytics run history (``graph_analytics_runs``).

    Lightweight metadata captured for *every* analysis launched (success
    or failure) on ``(folder, version)`` — unlike
    :class:`GraphAnalyticsResult`, which caches only the last full result.
    Backs the analytics table on the Runs page (Knowledge Graph →
    Management → Runs). Append-only; capped per tuple.
    """

    id: int                      # row id (0 for stores without a serial PK)
    domain: str                  # folder — only set by cross-domain reads
    version: str
    status: str                  # 'completed' | 'failed'
    class_filter: List[str]      # entity-type URIs used ([] = all)
    node_count: int
    edge_count: int
    connected_components: int
    avg_degree: float
    density: float
    duration_ms: int
    task_id: str
    error: str
    computed_at: str             # ISO timestamp


# Detect run history (community / pattern). Plain-dict aliases rather than
# TypedDict classes: this module is held to one public class per file by the
# architecture ratchet. Field sets are documented here.
#
# CommunityRun: id, domain, version, status ('completed' | 'failed'),
#   class_filter (list of entity-type URIs), node_count, cluster_count,
#   converged, duration_ms, task_id, error, run_page_url, computed_at (ISO).
# PatternRun: id, domain, version, status, anchor_type (anchor type URI),
#   hop_count, min_support, detail_level, anchor_count, pattern_count,
#   duration_ms, task_id, error, run_page_url, computed_at (ISO).
#
# ``id`` is 0 for stores without a serial PK; ``domain`` is only set by
# cross-domain reads.
CommunityRun = Dict[str, Any]
PatternRun = Dict[str, Any]


class ReviewEvent(TypedDict, total=False):
    """One row in the domain-version review / validation audit log.

    Captures a single workflow decision or lifecycle change for the
    tuple ``(folder, version)``. ``from_status`` / ``to_status``
    snapshot the lifecycle transition the event drove (empty on pure
    sign-off / comment rows). Rows are append-only and ordered by
    ``created_at``.
    """

    id: str                  # row id (UUID string; "" for stores without one)
    folder: str              # domain folder (populated by registry-wide reads)
    version: str
    actor: str               # acting user email
    action: str              # submitted|approved|changes_requested|published|reopened|commented
    from_status: str
    to_status: str
    comment: str
    meta: Dict[str, Any]
    created_at: str          # ISO timestamp


class ChangeEvent(TypedDict, total=False):
    """One row in the ontology / mapping change audit log.

    Captures a single fine-grained design edit for the tuple
    ``(folder, version)`` — a class/property/mapping added, updated or
    removed, an import, a reset, etc. ``source`` distinguishes human
    (``user``) from AI-assistant (``agent``) edits. ``occurred_at`` is
    the real edit time (buffered in the session); ``created_at`` is the
    flush/save-to-registry time. Rows are append-only and ordered by
    ``occurred_at``.
    """

    id: str                  # row id (UUID string; "" for stores without one)
    folder: str              # domain folder (populated by reads)
    version: str
    actor: str               # acting user email
    source: str              # 'user' | 'agent'
    action: str              # class_added|class_updated|mapping_entity_removed|...
    entity_type: str         # class | property | shacl | if_then | mapping | ...
    entity_ref: str          # uri or name of the affected entity
    summary: str
    meta: Dict[str, Any]
    occurred_at: str         # ISO timestamp (real edit time)
    created_at: str          # ISO timestamp (flush/save time)


class DomainComment(TypedDict, total=False):
    """One threaded comment on a DRAFT domain's discussion.

    Discussions are domain-wide: every comment belongs to the single
    per-(domain, version) thread. A non-empty ``parent_id`` makes the row a
    reply in a thread. Rows are append-only and ordered by ``created_at``;
    ``resolved`` flips a thread closed without deleting the history.
    """

    id: str                  # row id (UUID string; "" for stores without one)
    folder: str              # domain folder (populated by reads)
    version: str
    parent_id: str           # thread parent comment id ("" for a root comment)
    author: str              # acting user email
    body: str
    resolved: bool
    created_at: str          # ISO timestamp


class DomainTask(TypedDict, total=False):
    """A personalised work item assigned to a teammate on a DRAFT domain.

    Usually born from a comment (``comment_id``) turned into actionable
    work, surfaced in the assignee's "My Tasks" worklist. ``status``
    walks ``open -> in_progress -> done`` (or ``cancelled``).
    """

    id: str                  # row id (UUID string; "" for stores without one)
    folder: str              # domain folder (populated by reads)
    version: str
    assignee: str            # email the work is assigned to
    created_by: str          # email that created the task
    title: str
    description: str
    status: str              # open|in_progress|done|cancelled
    due_date: str            # ISO date ("" when unset)
    comment_id: str          # originating comment id ("" when standalone)
    created_at: str          # ISO timestamp
    updated_at: str          # ISO timestamp


class DocumentRow(TypedDict, total=False):
    """One row of the Knowledge Store ``domain_documents`` table.

    Metadata-only projection returned by :meth:`RegistryStore.list_documents`
    / :meth:`RegistryStore.get_document` — the heavy ``parsed_text`` and the
    transient ``source_bytes`` are never included in a listing.
    """

    filename: str
    source_hash: str         # sha256 hex of the uploaded bytes (Generate key)
    parser: str              # 'ai_parse_document' | 'plaintext' | 'unsupported'
    status: str              # 'pending' | 'ready' | 'failed'
    size_bytes: int
    output_schema: str       # '2.0' for parsed binaries, '' otherwise
    error: str
    parsed_at: str           # ISO timestamp ('' until terminal)


class RegistryStore(VersionPublishing, EvolutionStoreDefaults, ABC):
    """Single seam in front of all registry-shaped JSON storage."""

    # ------------------------------------------------------------------
    # Identity / lifecycle
    # ------------------------------------------------------------------

    @property
    @abstractmethod
    def backend(self) -> str:
        """Backend tag — always ``"lakebase"`` for now."""

    @property
    @abstractmethod
    def cache_key(self) -> str:
        """Stable identity used by the registry-level TTL cache."""

    @abstractmethod
    def is_initialized(self) -> bool:
        """Return ``True`` when the backing store is ready for use."""

    @abstractmethod
    def initialize(self, *, client: Any = None) -> Tuple[bool, str]:
        """Bring the backend up to a usable state (idempotent).

        For :class:`LakebaseRegistryStore` this applies the DDL in
        ``store/lakebase_schema.sql`` and verifies connectivity with a
        ``SELECT 1`` wake probe.
        """

    # ------------------------------------------------------------------
    # Domain folder listing
    # ------------------------------------------------------------------

    @abstractmethod
    def list_domain_folders(self) -> Tuple[bool, List[str], str]:
        """Sorted domain folder names; hidden entries excluded."""

    @abstractmethod
    def list_domains_with_metadata(self) -> Tuple[bool, List[DomainSummary], str]:
        """Like :meth:`list_domain_folders` but enriched with per-version
        ``active``/``last_update``/``last_build`` and the latest version's
        ``description`` + ``base_uri``.
        """

    @abstractmethod
    def list_latest_ontologies(
        self, folders: Optional[Sequence[str]] = None
    ) -> Tuple[bool, List[Dict[str, Any]], str]:
        """``{name, graph_backend, ontology: {base_uri, classes}}`` of every
        domain's latest PUBLISHED version, in one read (Home "Context
        ecosystem", cross-context bridges). A domain that was never published
        falls back to its numeric-latest version. Domains without versions
        are omitted. *folders* restricts the read to those domains (callers
        that only need a few must not pull every ontology of the registry).
        """

    def list_ontologies(
        self,
        version_mode: str = "published",
        folders: Optional[Sequence[str]] = None,
    ) -> Tuple[bool, List[Dict[str, Any]], str]:
        """List ontologies filtered by *version_mode*: ``published`` (latest
        published per domain), ``latest`` (numeric-latest per domain), or
        ``all`` (every version of every domain).
        """
        return self.list_latest_ontologies(folders=folders)

    @abstractmethod
    def domain_exists(self, folder: str) -> bool: ...

    @abstractmethod
    def get_domain_quorum(self, folder: str) -> int:
        """Return the per-domain review sign-off quorum (always >= 1).

        Defaults to ``1`` for domains that predate the setting or when the
        backend cannot resolve it. Must NOT raise.
        """

    @abstractmethod
    def delete_domain(self, folder: str) -> List[str]:
        """Delete a domain (versions + permissions + history). Returns
        a list of error messages — empty on success.
        """

    # ------------------------------------------------------------------
    # Version CRUD
    # ------------------------------------------------------------------

    @abstractmethod
    def list_versions(self, folder: str) -> Tuple[bool, List[str], str]: ...

    @abstractmethod
    def read_version(
        self,
        folder: str,
        version: str,
        include_simulations: bool = True,
    ) -> Tuple[bool, Dict[str, Any], str]:
        """Return the parsed domain document (``info``/``versions``/…).

        ``include_simulations`` attaches scenario specs and run history when
        True (export / sync paths). Context open should pass False — the
        session never imports those blobs and the attach is expensive.
        """

    @abstractmethod
    def write_version(
        self, folder: str, version: str, data: Dict[str, Any]
    ) -> Tuple[bool, str]:
        """Persist the parsed document. Implementations may serialise
        to JSON (Volume) or normalise into typed columns (Lakebase).
        """

    @abstractmethod
    def delete_version(self, folder: str, version: str) -> Tuple[bool, str]: ...

    @abstractmethod
    def update_version_status(
        self, folder: str, version: str, status: str
    ) -> Tuple[bool, str]:
        """Set the lifecycle ``status`` (DRAFT / IN-REVIEW / PUBLISHED) of
        a single (domain, version) without rewriting the full document.
        """

    def get_version_status(
        self, folder: str, version: str
    ) -> Optional[str]:
        """Return the lifecycle status of one version, or ``None`` if absent.

        Default derives it from the full document; stores with a
        denormalised ``status`` column should override with a cheap query.
        Must NOT raise on missing domain/version.
        """
        ok, data, _ = self.read_version(
            folder, version, include_simulations=False
        )
        if not ok:
            return None
        return (data.get("info", {}) or {}).get("status")

    # ------------------------------------------------------------------
    # Domain-level permissions
    # ------------------------------------------------------------------

    @abstractmethod
    def load_domain_permissions(self, folder: str) -> Dict[str, Any]:
        """Return ``{"version": 1, "permissions": [...]}`` (empty when
        unset). Must NOT raise on missing-file / missing-row.
        """

    @abstractmethod
    def save_domain_permissions(
        self, folder: str, data: Dict[str, Any]
    ) -> Tuple[bool, str]: ...

    # ------------------------------------------------------------------
    # Scheduled tasks + history
    #
    # One flat namespace covers every task type the scheduler runs
    # (builds, cohort materialisations, graph analytics, inference).
    # Schedules are keyed by ``schedule_key(task_type, domain, target)``
    # so a domain can host several independent schedules, and the
    # type-specific options live in the entry's ``config`` dict rather
    # than in dedicated columns.
    # ------------------------------------------------------------------

    @abstractmethod
    def load_schedules(self) -> Dict[str, Dict[str, Any]]:
        """Return ``{ schedule_key: schedule_dict }`` (may be empty)."""

    @abstractmethod
    def save_schedules(
        self, schedules: Dict[str, Dict[str, Any]]
    ) -> Tuple[bool, str]: ...

    @abstractmethod
    def load_schedule_history(self, key: str) -> List[ScheduleHistoryEntry]:
        """Oldest-first run history for the schedule *key* (capped)."""

    @abstractmethod
    def append_schedule_history(
        self, key: str, entry: ScheduleHistoryEntry, *, max_entries: int = 50
    ) -> None:
        """Append *entry* and trim to the last *max_entries* rows."""

    # ------------------------------------------------------------------
    # Build-run trace (analytics)
    #
    # One immutable row per Knowledge Graph build — across every path
    # (UI session / external API / scheduler). Linked to the domain
    # row; grain is the tuple ``(folder, version)``. Unlike
    # ``schedule_runs`` this is *not* capped — the whole point is a
    # full history for analytics. All methods are best-effort: a build
    # must never fail because tracing could not be written.
    # ------------------------------------------------------------------

    @abstractmethod
    def record_build_run(self, folder: str, entry: BuildRunEntry) -> None:
        """Append a build-run trace row for *folder*. Best-effort; must
        NOT raise (log + swallow on failure).
        """

    def stamp_last_build(
        self, folder: str, version: str, ts: str
    ) -> Tuple[bool, str]:
        """Lightweight update: write *ts* into ``domain_versions.last_build``
        for ``(folder, version)`` without touching any other column.

        Default implementation falls back to a full ``read_version`` +
        ``write_version`` round-trip so that stores which do not override
        this method still work correctly (at higher cost).

        Returns ``(ok, message)``.
        """
        ok, data, msg = self.read_version(folder, version)
        if not ok:
            return False, f"stamp_last_build read failed: {msg}"
        info = data.setdefault("info", {})
        info["last_build"] = ts
        return self.write_version(folder, version, data)

    def stamp_serve_state(
        self,
        folder: str,
        version: str,
        *,
        serve_status: str,
        serve_backend: Optional[str] = None,
        last_served: Optional[str] = None,
        serve_error: Optional[str] = None,
    ) -> Tuple[bool, str]:
        """Targeted update of the operational serve state of a version.

        Stores without serve-state columns report the capability as missing
        rather than rewriting the whole document. Returns ``(ok, message)``.
        """
        return False, "serve state is not supported by this registry store"

    @abstractmethod
    def load_build_runs(
        self,
        folder: str,
        *,
        version: Optional[str] = None,
        limit: int = 100,
    ) -> List[BuildRunEntry]:
        """Newest-first build runs for *folder* (optionally a single
        *version*), capped at *limit* rows. Empty list on any error.
        """

    @abstractmethod
    def build_analytics(
        self, folder: str, *, version: Optional[str] = None
    ) -> Dict[str, Any]:
        """Aggregate build statistics for *folder* (optionally scoped to
        a single *version*).

        Returns a dict with at least::

            {
              "total_runs": int,
              "success_runs": int,
              "failed_runs": int,
              "success_rate": float,        # 0..1
              "avg_duration_s": float,
              "min_duration_s": float,
              "max_duration_s": float,
              "last_triple_count": int,
              "active_build": BuildRunEntry | None,  # latest success
              "per_version": [               # newest version first
                {"version": str, "total_runs": int,
                 "success_runs": int, "last_status": str,
                 "last_triple_count": int, "last_run": str}
              ],
            }

        Empty/zeroed dict on any error.
        """

    def load_all_build_runs(
        self,
        *,
        folder: Optional[str] = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Tuple[List[BuildRunEntry], int]:
        """One newest-first page of build runs across the whole registry.

        Returns ``(page_rows, total_matching_rows)`` — the total is the
        full match count, so a caller can render page numbers without
        reading every row. ``folder=None`` spans every domain, which is
        what the admin Runs page (Settings → Automation → Runs) asks for;
        pass a folder to scope to one. Each row carries a ``domain`` key.

        Default is ``([], 0)`` for stores without a build-run trace.
        """
        return [], 0

    # ------------------------------------------------------------------
    # Simulations (what-if sandboxes)
    #
    # Named scenario definitions per (folder, version) plus an
    # append-only run trace. Reads default to empty; writes default to
    # raising so stores without simulation support fail loudly instead
    # of silently dropping a user's scenario.
    # ------------------------------------------------------------------

    def list_simulations(self, folder: str, version: str) -> List[Dict[str, Any]]:
        """Summaries (no diff payload) of every simulation, newest first."""
        return []

    def load_simulation(
        self, folder: str, version: str, sim_id: str
    ) -> Optional[Dict[str, Any]]:
        """Full simulation row including the capped ``diff`` payload."""
        return None

    def save_simulation(self, folder: str, version: str, entry: Dict[str, Any]) -> None:
        """UPSERT one simulation (keyed by ``entry['id']``)."""
        from back.core.errors import InfrastructureError

        raise InfrastructureError("This registry store does not support simulations")

    def delete_simulation(self, folder: str, version: str, sim_id: str) -> bool:
        """Delete one simulation row; ``True`` when a row was removed."""
        return False

    def record_simulation_run(
        self, folder: str, version: str, entry: Dict[str, Any]
    ) -> None:
        """Append a run-history row. Best-effort; must NOT raise."""

    def load_simulation_runs(
        self,
        folder: str,
        version: str,
        *,
        sim_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Newest-first simulation runs, optionally for one simulation."""
        return []

    def load_all_simulation_runs(
        self,
        *,
        folder: Optional[str] = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Tuple[List[Dict[str, Any]], int]:
        """One newest-first page of simulation runs across the registry.

        The cross-domain counterpart of :meth:`load_simulation_runs`, with
        the same ``(page_rows, total_matching_rows)`` contract as
        :meth:`load_all_build_runs`. Spans every version; each row carries
        ``domain``, ``version``, and a ``label`` when the scenario still
        exists. Default is ``([], 0)`` for stores without simulation tables.
        """
        return [], 0

    def copy_simulations_to_version(
        self, folder: str, from_version: str, to_version: str
    ) -> Tuple[bool, str]:
        """Copy scenario specs and run history to a new version. Default: no-op."""
        return True, ""

    def delete_simulations_for_version(self, folder: str, version: str) -> Tuple[bool, str]:
        """Drop every simulation row and run for ``(folder, version)``. Default: no-op."""
        return True, ""

    def persist_version_simulations(
        self, folder: str, version: str, data: Dict[str, Any]
    ) -> None:
        """Replace scenarios/runs when the version payload carries them. Default: no-op."""

    def attach_simulations_to_doc(
        self, doc: Dict[str, Any], folder: str, version: str
    ) -> None:
        """Attach scenario specs and run history onto a version document. Default: no-op."""

    # ------------------------------------------------------------------
    # Graph analytics cache
    #
    # The LAST computed knowledge-graph metrics per (folder, version) —
    # a single row replaced on every successful recompute (UPSERT), not
    # an append-only trace. Powers the asynchronous KG Analytics page
    # and the Domain Validation cockpit, which render from this row
    # instead of recomputing NetworkX metrics on request. Best-effort:
    # a failed write must never break the background analytics task.
    # Default implementations are no-ops so stores that do not support
    # the cache degrade gracefully (the page simply shows "no result").
    # ------------------------------------------------------------------

    def save_graph_analytics(
        self, folder: str, version: str, entry: GraphAnalyticsResult
    ) -> None:
        """UPSERT the latest analytics result for ``(folder, version)``.

        Best-effort; must NOT raise (log + swallow on failure). Default
        is a no-op for stores without a graph-analytics cache.
        """

    def load_graph_analytics(
        self, folder: str, version: str
    ) -> Optional[GraphAnalyticsResult]:
        """Return the stored analytics result for ``(folder, version)``,
        or ``None`` when none exists. Never raises (returns ``None`` on
        any error). Default is ``None`` for stores without a cache.
        """
        return None

    def record_graph_analytics_run(
        self, folder: str, version: str, entry: GraphAnalyticsRun
    ) -> None:
        """Append a run-history row for ``(folder, version)``.

        Best-effort; must NOT raise. Default is a no-op for stores without
        a run-history table.
        """

    def load_graph_analytics_runs(
        self, folder: str, version: Optional[str] = None, *, limit: int = 100
    ) -> List[GraphAnalyticsRun]:
        """Newest-first analytics run history for *folder*, capped at *limit*.

        ``version=None`` spans every version of the folder, which is what
        the Runs page asks for; pass a version to scope to one. Empty list
        on any error. Default is an empty list for stores without a
        run-history table.
        """
        return []

    def load_all_graph_analytics_runs(
        self,
        *,
        folder: Optional[str] = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Tuple[List[GraphAnalyticsRun], int]:
        """One newest-first page of analytics runs across the registry.

        The cross-domain counterpart of :meth:`load_graph_analytics_runs`,
        with the same ``(page_rows, total_matching_rows)`` contract as
        :meth:`load_all_build_runs`. Spans every version regardless of
        folder scoping, and each row carries a ``domain`` key.

        Default is ``([], 0)`` for stores without a run-history table.
        """
        return [], 0

    def record_community_run(
        self, folder: str, version: str, entry: CommunityRun
    ) -> None:
        """Append a community-detection run row. Best-effort; must NOT raise.
        Default is a no-op for stores without a run-history table.
        """

    def record_pattern_run(
        self, folder: str, version: str, entry: PatternRun
    ) -> None:
        """Append a pattern-detection run row. Best-effort; must NOT raise.
        Default is a no-op for stores without a run-history table.
        """

    def load_all_community_runs(
        self,
        *,
        folder: Optional[str] = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Tuple[List[CommunityRun], int]:
        """One newest-first page of community runs across the registry, with
        the ``(page_rows, total_matching_rows)`` contract of
        :meth:`load_all_graph_analytics_runs`. Default is ``([], 0)``.
        """
        return [], 0

    def load_all_pattern_runs(
        self,
        *,
        folder: Optional[str] = None,
        limit: int = 25,
        offset: int = 0,
    ) -> Tuple[List[PatternRun], int]:
        """One newest-first page of pattern runs across the registry, with
        the ``(page_rows, total_matching_rows)`` contract of
        :meth:`load_all_graph_analytics_runs`. Default is ``([], 0)``.
        """
        return [], 0

    # ------------------------------------------------------------------
    # Review / validation audit log
    #
    # Append-only history of workflow decisions and lifecycle changes
    # per (folder, version): submit-for-review, sign-off (approve),
    # request changes, publish, reopen, comment. Best-effort writes —
    # a transition must never fail because the audit row could not be
    # written (the lifecycle ``status`` on ``domain_versions`` stays
    # the source of truth). Reads return oldest-first.
    # ------------------------------------------------------------------

    @abstractmethod
    def record_review_event(
        self,
        folder: str,
        version: str,
        actor: str,
        action: str,
        *,
        from_status: str = "",
        to_status: str = "",
        comment: str = "",
        meta: Optional[Dict[str, Any]] = None,
    ) -> Tuple[bool, str]:
        """Append a review-audit row for ``(folder, version)``.

        Best-effort: returns ``(False, msg)`` instead of raising so a
        lifecycle transition is never rolled back by a failed audit
        write.
        """

    @abstractmethod
    def list_review_events(
        self, folder: str, version: Optional[str] = None
    ) -> List[ReviewEvent]:
        """Oldest-first review events for *folder* (optionally a single
        *version*). Empty list on any error.
        """

    @abstractmethod
    def list_all_review_events(self) -> List[ReviewEvent]:
        """All review events across the registry, each enriched with its
        ``folder``. Oldest-first. Backs the cross-domain "My Tasks"
        worklist. Empty list on any error.
        """

    # ------------------------------------------------------------------
    # Ontology / mapping change audit (append-only)
    #
    # Fine-grained design edits are buffered in the working session and
    # flushed here in one batch when a domain version is saved to the
    # registry. Keyed by ``(folder, version)``; reads return
    # oldest-first (by ``occurred_at``).
    # ------------------------------------------------------------------

    @abstractmethod
    def record_change_events(
        self,
        folder: str,
        version: str,
        actor: str,
        events: List[Dict[str, Any]],
    ) -> Tuple[bool, str]:
        """Append a batch of change-audit rows for ``(folder, version)``.

        Each entry in *events* is a buffered edit
        (``action``/``entity_type``/``entity_ref``/``summary``/``source``/
        ``meta``/``occurred_at``). ``actor`` is the acting user stamped on
        every row. Best-effort: returns ``(False, msg)`` instead of
        raising so a save is never rolled back by a failed audit write.
        """

    @abstractmethod
    def list_change_events(
        self, folder: str, version: Optional[str] = None, limit: int = 500
    ) -> List[ChangeEvent]:
        """Oldest-first change events for *folder* (optionally a single
        *version*), capped at *limit*. Empty list on any error.
        """

    # ------------------------------------------------------------------
    # Collaborative comments + tasks
    #
    # Contextual threaded comments anchored to a DRAFT domain (ontology
    # class/property, mapping, graph node/edge, or the whole domain) and
    # the personalised tasks they can spawn. Both are keyed by
    # ``(folder, version)``. Writes return the created row (or ``None``
    # on failure) so a comment can be turned into a task in one round
    # trip; reads return oldest-first. All methods are best-effort and
    # must NOT raise (log + swallow) — a UI surface should degrade
    # gracefully when the backend is mid-migration.
    # ------------------------------------------------------------------

    @abstractmethod
    def insert_comment(
        self,
        folder: str,
        version: str,
        *,
        author: str,
        body: str,
        parent_id: Optional[str] = None,
    ) -> Optional[DomainComment]:
        """Append a comment for ``(folder, version)``; return the created
        row (with its id + timestamp) or ``None`` on failure.
        """

    @abstractmethod
    def list_comments(
        self,
        folder: str,
        version: Optional[str] = None,
        *,
        include_resolved: bool = True,
    ) -> List[DomainComment]:
        """Oldest-first comments for *folder*, optionally scoped to a
        version. Empty list on any error.
        """

    @abstractmethod
    def resolve_comment(
        self, folder: str, comment_id: str, *, resolved: bool = True
    ) -> Tuple[bool, str]:
        """Flip a comment's ``resolved`` flag. ``(False, msg)`` when the
        comment does not exist or on error.
        """

    @abstractmethod
    def insert_task(
        self,
        folder: str,
        version: str,
        *,
        assignee: str,
        created_by: str,
        title: str,
        description: str = "",
        due_date: Optional[str] = None,
        comment_id: Optional[str] = None,
    ) -> Optional[DomainTask]:
        """Create a task for ``(folder, version)``; return the created row
        or ``None`` on failure.
        """

    @abstractmethod
    def list_tasks(
        self, folder: str, version: Optional[str] = None
    ) -> List[DomainTask]:
        """Newest-first tasks for *folder* (optionally one *version*)."""

    @abstractmethod
    def list_tasks_for_assignee(self, assignee: str) -> List[DomainTask]:
        """All tasks across the registry assigned to *assignee* (case-
        insensitive), each enriched with its ``folder``. Newest-first.
        Backs the assignee's "My Tasks" worklist.
        """

    @abstractmethod
    def update_task_status(
        self, folder: str, task_id: str, status: str
    ) -> Tuple[bool, str]:
        """Set a task's ``status``. ``(False, msg)`` when the task does
        not exist or on error.
        """

    # ------------------------------------------------------------------
    # Global config
    # ------------------------------------------------------------------

    @abstractmethod
    def load_global_config(self) -> Dict[str, Any]:
        """Return the merged global-config blob. Empty dict when unset; raises on read errors."""

    @abstractmethod
    def save_global_config(self, updates: Dict[str, Any]) -> Tuple[bool, str]:
        """Merge *updates* into the persisted blob (last-write-wins)."""

    # ------------------------------------------------------------------
    # Knowledge Store documents (parse-only corpus; no UC Volume)
    #
    # One row per uploaded domain document, keyed by (folder, version,
    # filename). ``parsed_text`` is the extracted corpus consumed by
    # Generate / Mapping / the OWL-generator agent; ``source_bytes`` is
    # the transient original, retained only while pending/failed and
    # NULLed on ``ready``. Default implementations degrade gracefully so
    # stores without the table (or test fakes) never break; the Lakebase
    # store overrides them all.
    # ------------------------------------------------------------------

    def upsert_document(
        self,
        folder: str,
        version: str,
        *,
        filename: str,
        source_hash: str,
        parser: str,
        status: str,
        size_bytes: int,
        output_schema: str = "",
        source_bytes: Optional[bytes] = None,
        parsed_text: str = "",
        error: str = "",
    ) -> Tuple[bool, str]:
        """Insert/replace one document row. Default: unsupported."""
        return False, "document store not supported"

    def list_documents(
        self, folder: str, version: str, *, strict: bool = False
    ) -> List[DocumentRow]:
        """Metadata rows (no text/bytes).

        Unsupported stores remain tolerant by default.  Destructive callers
        can request ``strict`` handling so absence of a document store is not
        mistaken for an empty corpus.
        """
        if strict:
            raise StoreError("document store not supported")
        return []

    def get_document(
        self, folder: str, version: str, filename: str
    ) -> Optional[DocumentRow]:
        """Single metadata row, or ``None``. Default: ``None``."""
        return None

    def read_document_text(
        self, folder: str, version: str, filename: str
    ) -> Optional[Tuple[str, str, str]]:
        """``(parsed_text, parser, status)`` or ``None``. Default: ``None``."""
        return None

    def read_document_bytes(
        self, folder: str, version: str, filename: str
    ) -> Optional[bytes]:
        """Transient original bytes, or ``None``. Default: ``None``."""
        return None

    def set_document_ready(
        self, folder: str, version: str, filename: str, *, parsed_text: str
    ) -> Tuple[bool, str]:
        """Mark ready + persist text + NULL bytes. Default: unsupported."""
        return False, "document store not supported"

    def set_document_failed(
        self, folder: str, version: str, filename: str, *, error: str
    ) -> Tuple[bool, str]:
        """Mark failed (bytes retained). Default: unsupported."""
        return False, "document store not supported"

    def set_document_pending(
        self, folder: str, version: str, filename: str
    ) -> Tuple[bool, str]:
        """Return a row to pending for retry. Default: unsupported."""
        return False, "document store not supported"

    def delete_documents(
        self, folder: str, version: str, filenames: List[str]
    ) -> List[str]:
        """Delete 1..N rows; return error messages. Default: no-op."""
        return []

    def copy_documents_to_version(
        self, folder: str, from_version: str, to_version: str
    ) -> Tuple[bool, str]:
        """Copy parsed docs forward (text, not bytes). Default: no-op."""
        return True, ""

    def copy_documents_to_domain(
        self,
        src_folder: str,
        src_version: str,
        dst_folder: str,
        dst_version: str,
    ) -> Tuple[bool, str]:
        """Copy parsed docs into another domain (text, not bytes). Default: no-op."""
        return True, ""

    def count_documents(self, folder: str, version: str) -> int:
        """Number of document rows. Default: ``0``."""
        return 0

    # ------------------------------------------------------------------
    # Optional helpers
    # ------------------------------------------------------------------

    def describe(self) -> Dict[str, Any]:
        """Return a JSON-serialisable description of the backend.

        Used by ``GET /settings/registry`` to render the read-only
        connection block in the admin UI.
        """
        return {"backend": self.backend, "cache_key": self.cache_key}

    def table_row_counts(self, tables: Tuple[str, ...]) -> Dict[str, int]:
        """Return ``{table_name: row_count}`` for *tables*.

        Default implementation returns ``0`` for every table — used by
        the admin Registry Location panel for an at-a-glance inventory.
        """
        return {t: 0 for t in tables}

    # ------------------------------------------------------------------
    # Default no-op cleanup hooks
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Release any held resources. Default: nothing to do."""
