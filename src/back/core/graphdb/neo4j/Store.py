"""Neo4j graph database backend — thin façade over three composed services.

Bolt-based (Cypher) **typed property-graph** store (Strategy A, confirmed with
Benoit 2026-07-28). Each subject/object URI becomes a node MERGE-keyed on its
full URI, ``rdf:type`` becomes a Neo4j label, ``rdfs:label`` becomes the
``name`` property, literal-object predicates become node properties, and
URI-object predicates become real relationships ``(s)-[:reltype]->(o)``. Every
node also carries a per-graph **marker label** (the sanitised table name) so a
whole domain graph is one ``MATCH (n:<marker>)`` away for counting, dropping,
and isolation — Neo4j 5+ ``CREATE CONSTRAINT`` enforces ``uri`` uniqueness on
that marker.

**Contract preservation:** reads still return the flat
``{subject, predicate, object}`` shapes the SQL backends return — triples are
*reconstructed* from the graph using reverse maps persisted by
:class:`SchemaMap` (label→class URI, reltype→predicate URI,
prop-key→predicate URI). So the KG view / GraphQL / reasoning layers see no
behavioural change, while traversal/reasoning now run as native relationship
patterns. The forward transform lives in the driver-free
:mod:`back.core.graphdb.neo4j.graph_model`.

Implementation is split across three services (extracted during the PR
#47 review — Benoit 2026-06-18 "la classe est trop grosse"):

- :class:`Connection` — driver lifecycle, auth resolution (username
  always explicit; password resolved live from a Databricks secret
  scope/key via the Secrets REST API, with a legacy env-var/local-dev
  path kept for pre-existing Apps-resource deployments), and the single
  :meth:`Connection.run` execution path that emits one INFO log line
  per Cypher statement.
- :class:`WriteOps` — schema (constraint create/drop), typed bulk writes
  (``UNWIND`` + ``MERGE`` nodes/labels/props then batched relationship MERGE),
  deletes, cohort wipes, and reverse-schema-map persistence.
- :class:`ReadOps` — the 16+ named-query methods of the
  ``TripleStoreBackend`` contract: SPO reconstruction, statistics, entity
  lookup, pagination, KG-filter primitives (``find_seed_subjects`` /
  ``bfs_traversal`` / ``expand_entity_neighbors``), reasoning helpers
  (``transitive_closure``, ``symmetric_expand``, ``shortest_path``), and the
  admin inventory used by the Settings → Neo4j tabs (``list_labels`` /
  ``list_databases``).

``execute_query`` deliberately raises ``NotImplementedError`` — no raw
Cypher entry point. All writes go through ``insert_triples`` after
ontology validation in the build pipeline (Benoit's C2 safeguard:
"l'entrée se fait par l'ontologie").

Reasoning translation (``get_query_translator``) returns a
:class:`ShaclFlatCypherBackend` that is currently scaffolded only —
full rule → Cypher translation lands in a follow-up PR.
"""

from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from back.core.graphdb.interfaces.MaterializedGraphBackend import MaterializedGraphBackend
from back.core.graphdb.neo4j.Connection import (
    DEFAULT_AUTH_METHOD,
    DEFAULT_DATABASE,
    NEO4J_PASSWORD_ENV,
    Connection,
    SUPPORTED_AUTH_METHODS,
    _normalise_cypher_for_log,  # noqa: F401  — re-exported for legacy callers/tests
    is_neo4j_password_from_secret,
    resolve_neo4j_database,
)
from back.core.graphdb.neo4j.OverrideJournal import OverrideJournal
from back.core.graphdb.neo4j.ReadOps import ReadOps
from back.core.graphdb.neo4j.WriteOps import WriteOps, sanitise_label
from back.core.graphdb.overrides import (
    OP_ADD,
    OP_DEL,
    ORIGIN_USER,
    unique_triples,
    validate_hide_origin,
)
from back.core.logging import get_logger
from shared.config.constants import DEFAULT_GRAPH_NAME

logger = get_logger(__name__)

# Re-exported so callers that did ``from Store import is_neo4j_password_from_secret``
# (SettingsService, home.py) keep working without churn.
__all__ = [
    "DEFAULT_AUTH_METHOD",
    "DEFAULT_DATABASE",
    "NEO4J_PASSWORD_ENV",
    "Store",
    "SUPPORTED_AUTH_METHODS",
    "is_neo4j_password_from_secret",
]


class Store(MaterializedGraphBackend):
    """Neo4j (Bolt / Cypher) graph database backend — typed property-graph model.

    Public façade composing :class:`Connection`, :class:`WriteOps`,
    and :class:`ReadOps`. Implements both the ``TripleStoreBackend``
    and ``MaterializedGraphBackend`` contracts.

    Parameters
    ----------
    db_name:
        Logical name for the graph, used as the per-graph **marker label**
        (every node of this graph carries ``:<sanitised_db_name>``) so the
        whole domain graph is one ``MATCH`` away for counting/dropping.
    engine_config:
        JSON dict from Settings > Graph DB > Engine Configuration. Keys:

        ``uri`` (required)
            Bolt URI, e.g. ``neo4j+s://b4810af7.databases.neo4j.io``.
        ``database`` (default ``"neo4j"``)
            Logical Neo4j database name on the target instance.
        ``auth_method`` (default ``"databricks_secret"``)
            ``"databricks_secret"`` → the only method the Settings UI
            offers: username + password resolved live from a Databricks
            secret scope/key via the Secrets REST API (see
            ``docs/pr47-neo4j-demo/secret-configuration.md``).
            ``"basic"`` → username + password/env-var — legacy, kept only
            for deployments still bound to the ``neo4j-password`` Apps
            secret resource; no longer exposed in the UI.
        ``username``
            Always required, regardless of ``auth_method``.
        ``secret_scope``, ``secret_key``
            Required when ``auth_method == "databricks_secret"``. Never
            persisted alongside a clear-text ``password``.
        ``password``
            Legacy local-dev fallback, only read when
            ``auth_method == "basic"``. **In the deployed app** (when
            ``DATABRICKS_APP_PORT`` is set) the password MUST come from the
            ``NEO4J_PASSWORD`` env var instead, populated via a Databricks
            Apps secret resource bound in ``app.yaml``. The persisted JSON
            ``password`` is stripped at save-time whenever a live source
            (secret scope/key or env var) is in play, so no clear-text
            credential lands in ``global_config``.
        ``encrypted`` (default ``True``)
            Bolt-level encryption flag (ignored when URI is ``neo4j+s://``).
    """

    supports_overrides = True

    def __init__(
        self,
        db_name: str = DEFAULT_GRAPH_NAME,
        engine_config: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.db_name = db_name
        self.engine_config: Dict[str, Any] = engine_config or {}
        cfg = self.engine_config

        uri = str(cfg.get("uri") or "").strip()
        if not uri:
            raise ValueError(
                "Store: engine_config['uri'] is required "
                "(e.g. 'neo4j+s://<aura-id>.databases.neo4j.io')"
            )
        database = resolve_neo4j_database(cfg)
        auth_method = str(cfg.get("auth_method") or DEFAULT_AUTH_METHOD).strip()
        if auth_method not in SUPPORTED_AUTH_METHODS:
            raise ValueError(
                "Store: unsupported auth_method %r (allowed: %s)"
                % (auth_method, ", ".join(SUPPORTED_AUTH_METHODS))
            )
        encrypted = bool(cfg.get("encrypted", True))

        # Cache constructor-derived fields so the existing test suite (which
        # reads them directly) keeps passing.
        self._uri = uri
        self._database = database
        self._auth_method = auth_method
        self._encrypted = encrypted

        self._connection = Connection(
            uri=uri,
            database=database,
            auth_method=auth_method,
            engine_config=self.engine_config,
            encrypted=encrypted,
        )
        self._writes = WriteOps(self._connection)
        self._journal = OverrideJournal(self._connection)
        self._reads = ReadOps(self._connection)

    # ======================================================================
    #  GraphBackend — capability flags
    # ======================================================================

    @property
    def supports_cypher(self) -> bool:
        return True

    @property
    def supports_graph_model(self) -> bool:
        # Typed property-graph model: nodes keyed on full URI (Strategy A),
        # rdf:type → labels, rdfs:label → name, literal predicates → node
        # properties, URI-object predicates → real relationships. Reads
        # reconstruct SPO from the graph (ReadOps + SchemaMap).
        return True

    @property
    def query_dialect(self) -> str:
        return "cypher"

    # ======================================================================
    #  Connection — delegates to Connection
    # ======================================================================

    def get_connection(self) -> Any:
        return self._connection.get_driver()

    def close(self) -> None:
        self._connection.close()

    @property
    def _driver(self) -> Any:
        # Back-compat: some tests patch `store._driver` directly. Surface
        # the connection's driver attribute through this property so the
        # old patching pattern keeps working.
        return self._connection._driver

    @_driver.setter
    def _driver(self, value: Any) -> None:
        self._connection._driver = value

    def _run(self, cypher: str, **params: Any) -> List[Dict[str, Any]]:
        """Back-compat passthrough — tests mock ``store._run``.

        The split moved actual execution to :meth:`Connection.run`.
        New code in this module calls ``self._connection.run`` directly
        (via the WriteOps / ReadOps helpers) so mocking happens at the
        connection layer. This passthrough preserves the public API
        surface for the few external callers that still drive Cypher
        through the store.
        """
        return self._connection.run(cypher, **params)

    @staticmethod
    def _is_deployed_app() -> bool:
        """Back-compat delegate to :meth:`Connection._is_deployed_app`."""
        return Connection._is_deployed_app()

    def _resolve_auth(self) -> Tuple[str, str]:
        """Back-compat delegate to :meth:`Connection._resolve_auth`."""
        return self._connection._resolve_auth()

    # ======================================================================
    #  GraphBackend — schema helpers
    # ======================================================================

    def get_node_table(self, table_name: str) -> str:
        return sanitise_label(table_name)

    def get_graph_schema(self) -> Optional[Any]:
        # Flat model — no schema object.
        return None

    # ======================================================================
    #  MaterializedGraphBackend — sync to/from UC Volume (Aura is remote; no-ops)
    # ======================================================================

    def sync_to_remote(self, uc_path: str, volume_service: Any) -> Tuple[bool, str]:
        return False, "Neo4j is remote-only; no UC Volume sync"

    def sync_from_remote(self, uc_path: str, volume_service: Any) -> Tuple[bool, str]:
        return False, "Neo4j is remote-only; no UC Volume sync"

    def local_path(self) -> Optional[str]:
        return None

    def remote_archive_path(self, uc_domain_path: str) -> Optional[str]:
        return None

    # ======================================================================
    #  GraphBackend — reasoning support
    # ======================================================================

    def get_query_translator(self, table_name: str = "") -> Any:
        """Return the rule translator for this engine.

        Returns a :class:`ShaclFlatCypherBackend` — currently scaffolded
        (every translation returns ``None``), so reasoning on Neo4j
        reports zero violations / zero inferences instead of crashing.
        Full rule → Cypher translation is a follow-up PR.
        """
        from back.core.reasoning.shacl_rules.ShaclFlatCypherBackend import (
            ShaclFlatCypherBackend,
        )

        return ShaclFlatCypherBackend(node_label=self.get_node_table(table_name))

    # ======================================================================
    #  TripleStoreBackend — write delegators (→ WriteOps)
    # ======================================================================

    def create_table(self, table_name: str) -> None:
        return self._writes.create_table(table_name)

    def drop_table(self, table_name: str) -> None:
        self._writes.drop_table(table_name)
        self._journal.drop(sanitise_label(table_name))

    def reset_for_rebuild(self, table_name: str) -> None:
        """Recreate the graph for a full Build; the override journal is kept."""
        self._writes.drop_table(table_name)
        self._writes.create_table(table_name)

    def insert_triples(
        self,
        table_name: str,
        triples: List[Dict[str, str]],
        batch_size: int = 2000,
        on_progress: Optional[Callable[[int, int], None]] = None,
        origin: str = "reasoning",
        *,
        derived: Optional[bool] = None,
    ) -> int:
        # *origin* is ignored. *derived* is only set by the Serve pipeline: it
        # stamps ``_derived`` on the relationships it writes so asserted-only
        # reads can filter them. ``None`` writes no provenance at all.
        return self._writes.insert_triples(
            table_name, triples, batch_size, on_progress, derived=derived
        )

    # -- User overrides: applied at once, journaled to survive a Build ----

    @staticmethod
    def _is_live_graph(table_name: str) -> bool:
        """Simulation sandboxes share the store but never journal their edits."""
        return "__sim_" not in table_name

    def add_triples(
        self,
        table_name: str,
        triples: List[Dict[str, str]],
        batch_size: int = 2000,
        on_progress: Optional[Callable[[int, int], None]] = None,
        *,
        author: str = "",
        change_id: str = "",
    ) -> int:
        """Add triples as user overrides: journal first, then apply to the graph.

        The journal is written first so an interrupted call is repaired by the next
        replay. The two writes are separate Bolt calls, not one transaction.
        """
        unique = unique_triples(triples)
        self._journal.record(
            sanitise_label(table_name),
            unique,
            OP_ADD,
            author=author,
            change_id=change_id,
        )
        return self._writes.insert_triples(table_name, unique, batch_size, on_progress)

    def delete_triples(
        self,
        table_name: str,
        triples: List[Dict[str, str]],
        batch_size: int = 2000,
        on_progress: Optional[Callable[[int, int], None]] = None,
        *,
        author: str = "",
        change_id: str = "",
        origin: str = ORIGIN_USER,
    ) -> int:
        """Remove triples from the graph.

        On an Original Graph a manual deletion (``user``) is journaled so that it is
        replayed after a Build. A removal rule (``reasoning``) is not journaled (D5):
        the reasoning phase recomputes it after each Build, and it skips triples that
        a user added by hand (D2).
        """
        validate_hide_origin(origin)
        todo = triples
        if self._is_live_graph(table_name):
            if origin == ORIGIN_USER:
                self._journal.record(
                    sanitise_label(table_name),
                    unique_triples(triples),
                    OP_DEL,
                    author=author,
                    change_id=change_id,
                )
            else:
                todo = self._without_journaled_adds(table_name, triples)
        return self._writes.delete_triples(table_name, todo, batch_size, on_progress)

    def _without_journaled_adds(
        self, table_name: str, triples: List[Dict[str, str]]
    ) -> List[Dict[str, str]]:
        """Drop the triples that a user added by hand (journaled ``add`` rows)."""
        added = {
            (e.get("subject"), e.get("predicate"), e.get("object"))
            for e in self._journal.entries(sanitise_label(table_name))
            if e.get("op") == OP_ADD
        }
        return [
            t
            for t in triples
            if (t.get("subject"), t.get("predicate"), t.get("object")) not in added
        ]

    def replay_overrides(self, table_name: str) -> int:
        """Re-apply the journaled user edits after a Build; returns how many."""
        entries = self._journal.entries(sanitise_label(table_name))
        adds = [e for e in entries if e.get("op") == OP_ADD]
        dels = [e for e in entries if e.get("op") == OP_DEL]
        if adds:
            self._writes.insert_triples(table_name, adds)
        if dels:
            self._writes.delete_triples(table_name, dels)
        if entries:
            logger.info(
                "Replayed %d journaled overrides on %s (%d add, %d del)",
                len(entries),
                table_name,
                len(adds),
                len(dels),
            )
        return len(entries)

    def get_override_stats(self, table_name: str) -> Dict[str, int]:
        """Journaled user edits: ``user_adds``, ``user_dels`` (no dormant tracking)."""
        counts = self._journal.counts(sanitise_label(table_name))
        return {
            "user_adds": counts[OP_ADD],
            "user_dels": counts[OP_DEL],
            "dormant_dels": 0,
        }

    def optimize_table(self, table_name: str) -> None:
        return self._writes.optimize_table(table_name)

    def delete_cohort_triples(
        self,
        table_name: str,
        cohort_uri_prefix: str,
        in_cohort_predicate: str,
    ) -> int:
        return self._writes.delete_cohort_triples(
            table_name, cohort_uri_prefix, in_cohort_predicate
        )

    def delete_community_triples(
        self,
        table_name: str,
        cluster_uri_prefix: str,
        in_cluster_predicate: str,
    ) -> int:
        return self.delete_cohort_triples(
            table_name, cluster_uri_prefix, in_cluster_predicate
        )

    def execute_query(self, query: str) -> List[Dict[str, Any]]:
        # Deliberate: no raw Cypher entry point. All writes go through
        # the build pipeline after ontology validation (C2 safeguard).
        raise NotImplementedError(
            "Store does not expose raw Cypher execution. "
            "Use the named query methods on TripleStoreBackend instead."
        )

    def execute_reasoning_query(self, query: str) -> List[Dict[str, Any]]:
        """Run a translator-produced read-only Cypher query.

        This intentionally remains separate from ``execute_query``: callers
        cannot use it for graph mutations and the IF-THEN translator is the only
        producer of these MATCH/RETURN statements.
        """
        normalized = " ".join((query or "").upper().split())
        if not normalized.startswith("MATCH ") or " RETURN " not in normalized:
            raise ValueError("Neo4j reasoning queries must be read-only MATCH/RETURN")
        forbidden = (" CREATE ", " MERGE ", " DELETE ", " SET ", " REMOVE ", " CALL ")
        if any(token in f" {normalized} " for token in forbidden):
            raise ValueError("Neo4j reasoning query contains a mutation")
        return [dict(record) for record in self._conn.run(query)]

    # ======================================================================
    #  TripleStoreBackend — read delegators (→ ReadOps)
    # ======================================================================

    def query_triples(self, table_name: str) -> List[Dict[str, str]]:
        return self._reads.query_triples(table_name)

    def count_triples(self, table_name: str) -> int:
        return self._reads.count_triples(table_name)

    def table_exists(self, table_name: str) -> bool:
        return self._reads.table_exists(table_name)

    def get_status(self, table_name: str) -> Dict[str, Any]:
        return self._reads.get_status(table_name)

    def get_aggregate_stats(self, table_name: str) -> Dict[str, int]:
        return self._reads.get_aggregate_stats(table_name)

    def get_type_distribution(self, table_name: str) -> List[Dict[str, Any]]:
        return self._reads.get_type_distribution(table_name)

    def get_predicate_distribution(self, table_name: str) -> List[Dict[str, Any]]:
        return self._reads.get_predicate_distribution(table_name)

    def find_subjects_by_type(
        self,
        table_name: str,
        type_uri: str,
        limit: int = 50,
        offset: int = 0,
        search: Optional[str] = None,
    ) -> List[str]:
        return self._reads.find_subjects_by_type(
            table_name, type_uri, limit=limit, offset=offset, search=search
        )

    def resolve_subject_by_id(
        self, table_name: str, type_uri: str, id_fragment: str
    ) -> Optional[str]:
        return self._reads.resolve_subject_by_id(table_name, type_uri, id_fragment)

    def get_entity_metadata(
        self, table_name: str, subjects: List[str]
    ) -> List[Dict[str, str]]:
        return self._reads.get_entity_metadata(table_name, subjects)

    def get_triples_for_subjects(
        self, table_name: str, subjects: List[str]
    ) -> List[Dict[str, str]]:
        return self._reads.get_triples_for_subjects(table_name, subjects)

    def get_triples_page_for_subjects(
        self,
        table_name: str,
        subjects: List[str],
        *,
        limit: int,
        offset: int = 0,
    ) -> Dict[str, Any]:
        return self._reads.get_triples_page_for_subjects(
            table_name,
            subjects,
            limit=limit,
            offset=offset,
        )

    def get_predicates_for_type(self, table_name: str, type_uri: str) -> List[str]:
        return self._reads.get_predicates_for_type(table_name, type_uri)

    def paginated_triples(
        self,
        table_name: str,
        conditions: List[str],
        limit: int,
        offset: int,
    ) -> List[Dict[str, str]]:
        return self._reads.paginated_triples(table_name, conditions, limit, offset)

    def paginated_count(self, table_name: str, conditions: List[str]) -> int:
        return self._reads.paginated_count(table_name, conditions)

    def bfs_traversal(
        self,
        table_name: str,
        seed_where: str,
        depth: int,
        search: str = "",
        entity_type: str = "",
    ) -> List[Dict[str, Any]]:
        return self._reads.bfs_traversal(
            table_name, seed_where, depth, search=search, entity_type=entity_type
        )

    def find_triples_bfs_page(
        self,
        table_name: str,
        seed_where: str,
        depth: int,
        *,
        limit: int,
        offset: int = 0,
        search: str = "",
        entity_type: str = "",
    ) -> Dict[str, Any]:
        return self._reads.find_triples_bfs_page(
            table_name,
            seed_where,
            depth,
            limit=limit,
            offset=offset,
            search=search,
            entity_type=entity_type,
        )

    def find_seed_subjects(
        self,
        table_name: str,
        entity_type: str = "",
        field: str = "any",
        match_type: str = "contains",
        value: str = "",
        limit: int = 0,
    ) -> Set[str]:
        return self._reads.find_seed_subjects(
            table_name,
            entity_type=entity_type,
            field=field,
            match_type=match_type,
            value=value,
            limit=limit,
        )

    def find_subjects_by_patterns(
        self, table_name: str, like_patterns: List[str]
    ) -> Set[str]:
        return self._reads.find_subjects_by_patterns(table_name, like_patterns)

    def expand_entity_neighbors(
        self, table_name: str, entity_uris: Set[str]
    ) -> Set[str]:
        return self._reads.expand_entity_neighbors(table_name, entity_uris)

    def transitive_closure(
        self,
        table_name: str,
        predicate_uri: str,
        start_uri: Optional[str] = None,
        max_depth: int = 20,
    ) -> List[Dict[str, Any]]:
        return self._reads.transitive_closure(
            table_name, predicate_uri, start_uri=start_uri, max_depth=max_depth
        )

    def symmetric_expand(
        self, table_name: str, predicate_uri: str
    ) -> List[Dict[str, Any]]:
        return self._reads.symmetric_expand(table_name, predicate_uri)

    def inverse_expand(
        self, table_name: str, predicate_uri: str, inverse_predicate_uri: str
    ) -> List[Dict[str, Any]]:
        # Native Cypher inverse expansion is a follow-up; no-op for now (the
        # SQL default on TraversalMixin is not valid against Neo4j).
        logger.warning(
            "owl:inverseOf expansion (%s -> %s) is not supported on the Neo4j "
            "backend yet; no inverse triples were materialised",
            predicate_uri,
            inverse_predicate_uri,
        )
        return []

    def shortest_path(
        self,
        table_name: str,
        source_uri: str,
        target_uri: str,
        max_depth: int = 10,
    ) -> List[Dict[str, Any]]:
        return self._reads.shortest_path(
            table_name, source_uri, target_uri, max_depth=max_depth
        )
