"""Factory for creating graph database backends from domain session configuration.

A single entry point (:meth:`GraphDBFactory.create` / :func:`get_graphdb`)
constructs the graph DB backend for a domain:

* ``engine=None`` — auto-resolve the engine from global/registry config
  (``lakebase`` by default, ``delta`` when ``triple_store_backend`` is
  ``databricks``).  This is the common path callers use.
* ``engine="lakebase"`` — flat triple tables on Lakebase Postgres.
* ``engine="delta"`` — materialized Delta triple tables in Unity Catalog.
* ``engine="view"`` — a raw, read-only Delta store bound to the **Build**
  SQL warehouse (health probes and quality SQL against a UC view/table;
  never the Lakehouse//RT query warehouse).

New engines are pluggable — implement the contracts in
``back.core.graphdb.interfaces`` under ``back/core/graphdb/<engine>/`` and
register a ``_create_<engine>`` branch.
The *engine_config* JSON is engine-specific (admin: Settings → Graph DB).
"""

from typing import Any, Dict, Optional, Tuple

from back.core.graphdb.engine_config import (
    apply_serve_overrides,
    resolve_lakebase_branch_path,
)
from back.core.graphdb.serve_config import (
    normalize_domain_backend_info,
    serve_materialization,
)
from back.core.logging import get_logger
from back.core.graphdb.serve_state import (
    SERVE_ONLINE,
    serve_state_from_row,
)

logger = get_logger(__name__)

# Unified per-domain graph backend vocabulary.  A domain stores exactly one of
# these in ``DomainSession.info['graph_backend']`` (mandatory).  Each value maps
# to a ``triple_store_backend`` + ``graph_engine`` pair used internally by the
# factory:
#   ``lakebase``   -> triple_store_backend=lakebase,  graph_engine=lakebase
#   ``databricks`` -> triple_store_backend=databricks (Delta)
#   ``neo4j``      -> triple_store_backend=lakebase,  graph_engine=neo4j
#   ``none``       -> ontology-only domain: no graph is ever built, no store is
#                     created, and the graph-dependent features are disabled.
GRAPHLESS_BACKEND = "none"
GRAPH_BACKENDS: Tuple[str, ...] = ("lakebase", "databricks", "neo4j", GRAPHLESS_BACKEND)
DEFAULT_GRAPH_BACKEND = "lakebase"

# How the ``…_data`` relation is shaped:
#   ``view``  -> a pass-through VIEW over the gateway VIEW (no copy)
#   ``table`` -> CTAS the gateway VIEW into a clustered Delta TABLE (a copy)
# The Prepare (build) phase is always ``view``; ``table`` only appears when the
# Lakehouse *serve* backend materializes a PUBLISHED version
# (``serve_config.overrides.materialization``). The legacy
# ``info['lakehouse_materialization']`` key mirrors that serve choice.
LAKEHOUSE_MATERIALIZATIONS: Tuple[str, ...] = ("table", "view")
DEFAULT_LAKEHOUSE_MATERIALIZATION = "view"


def normalize_graph_backend(value: Optional[str]) -> str:
    """Return a valid per-domain graph backend, defaulting to ``lakebase``."""
    v = (value or "").strip().lower()
    return v if v in GRAPH_BACKENDS else DEFAULT_GRAPH_BACKEND


def is_graphless_backend(value: Optional[str]) -> bool:
    """True when the (normalized) backend is the ontology-only ``none`` type."""
    return normalize_graph_backend(value) == GRAPHLESS_BACKEND


def normalize_lakehouse_materialization(value: Optional[str]) -> str:
    """Return a valid Lakehouse materialization mode, defaulting to ``view``."""
    v = (value or "").strip().lower()
    return v if v in LAKEHOUSE_MATERIALIZATIONS else DEFAULT_LAKEHOUSE_MATERIALIZATION


class GraphDBFactory:
    """Construct graph DB backend instances from domain session configuration."""

    LAKEBASE_AVAILABLE = False
    NEO4J_AVAILABLE = False

    def create(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        engine: Optional[str] = None,
        engine_config: Optional[Dict[str, Any]] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """Create a graph DB backend.

        Args:
            domain: Domain session with info and databricks config.
            settings: Optional application settings.
            engine: One of ``None`` (auto-resolve from config), ``"lakebase"``,
                    ``"delta"``, or ``"view"`` (raw read-only Delta store).
            engine_config: Engine-specific JSON configuration set by the
                           admin in Settings > Graph DB.
            for_write: Use the build SQL warehouse for Delta DDL and writes.

        Returns:
            GraphBackend instance or *None* if configuration is incomplete.
        """
        if engine is None:
            return self._create_auto(domain, settings, for_write=for_write)

        if engine == "view":
            return self._create_delta_view(domain, settings)

        if engine_config is None:
            engine_config = {}

        from back.core.graphdb.engine_config import lakebase_section, neo4j_section

        if engine == "lakebase":
            return self._create_lakebase(
                domain, settings, engine_config=lakebase_section(engine_config)
            )

        if engine == "neo4j":
            return self._create_neo4j(
                domain, settings, engine_config=neo4j_section(engine_config)
            )

        if engine == "delta":
            return self._create_delta(domain, settings, for_write=for_write)

        logger.warning("Unknown graph DB engine: %s", engine)
        return None

    def _create_neo4j(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        engine_config: Optional[Dict[str, Any]] = None,
        connection_name: str = "",
        database_override: str = "",
    ) -> Optional[Any]:
        """Instantiate :class:`Store` against a named Settings connection.

        Resolves ``domain.info.neo4j_connection`` against
        ``engine_config.connections`` (or a nested graph_engine_config root).
        The matched profile supplies URI / database / auth fields.

        Authorization note (2026-09-26-domain-obo-graph-access-design): Neo4j
        connects with the stored Bolt profile — there is no user OBO. Team
        membership (Viewer+) is enforced at the read endpoint via
        ``assert_domain_graph_read`` and queries are pinned to the domain's
        database; this is intentional, not a missing OBO.
        """
        try:
            from back.core.graphdb.engine_config import (
                resolve_neo4j_connection,
            )
            from back.core.graphdb.neo4j import NEO4J_AVAILABLE
            from back.core.graphdb.neo4j.Store import Store
            from shared.config.constants import DEFAULT_GRAPH_NAME
        except ImportError as e:
            logger.warning("Neo4j graph engine requires the 'neo4j' driver: %s", e)
            return None

        if not NEO4J_AVAILABLE:
            logger.warning(
                "Neo4j graph backend unavailable (neo4j driver not installed)"
            )
            return None

        info = domain.info or {}
        conn_name = (
            str(connection_name or "").strip()
            or str(info.get("neo4j_connection") or "").strip()
        )
        if not conn_name:
            logger.warning(
                "Store: domain has no neo4j_connection — pick one in "
                "Configuration → Backend"
            )
            return None

        # engine_config may be the neo4j section or the nested root.
        root_or_section = engine_config if isinstance(engine_config, dict) else {}
        profile = resolve_neo4j_connection(root_or_section, conn_name)
        if not profile and (
            "lakebase" in root_or_section
            or "neo4j" in root_or_section
            or "connections" not in root_or_section
        ):
            # When create() already passed neo4j_section(...), wrap it so
            # resolve_neo4j_connection can still see connections[].
            profile = resolve_neo4j_connection({"neo4j": root_or_section}, conn_name)
        if not profile:
            logger.warning(
                "Store: connection %r not found in Settings → Neo4j",
                conn_name,
            )
            return None

        cfg = dict(profile)
        if str(database_override or "").strip():
            cfg["database"] = str(database_override).strip()
        base_name = info.get("name", DEFAULT_GRAPH_NAME)
        version = getattr(domain, "current_version", "1") or "1"
        db_name = "%s_V%s" % (base_name, version)
        try:
            return Store(db_name=db_name, engine_config=cfg)
        except (ValueError, NotImplementedError) as exc:
            logger.warning("Store configuration error: %s", exc)
            return None
        except Exception as e:  # noqa: BLE001
            logger.exception("Failed to create Store: %s", e)
            return None

    def _create_auto(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """Pick the plane for *domain* and vend its store.

        Authoring and compute (``for_write``, DRAFT / IN-REVIEW, simulations)
        always run on the Lakehouse build store. A PUBLISHED version served from
        Lakebase or Neo4j reads **only** from its serve store: when that store
        cannot be opened the read fails (``None``) instead of silently falling
        back to the prepared Lakehouse graph.
        """
        if is_graphless_backend(self._resolve_graph_backend(domain)):
            # Ontology-only domain: there is no graph store to build or query.
            logger.debug("Build mode is 'none'; no store is created.")
            return None
        if not for_write and self.serves_from_external_store(domain):
            store = self.get_serve_store(domain, settings)
            if store is None:
                logger.error(
                    "Serve store unavailable for a published version; the "
                    "prepared Lakehouse graph is not used as a fallback"
                )
            return store
        return self.get_build_store(domain, settings, for_write=for_write)

    # ------------------------------------------------------------------
    # Build plane / serve plane
    # ------------------------------------------------------------------

    @staticmethod
    def _domain_info(domain: Any) -> Dict[str, Any]:
        info = getattr(domain, "info", None)
        return info if isinstance(info, dict) else {}

    @classmethod
    def resolve_build_mode(cls, domain: Any) -> str:
        """``table`` | ``view`` | ``none`` — how the Lakehouse graph is built."""
        return normalize_domain_backend_info(cls._domain_info(domain))["build_mode"]

    @classmethod
    def resolve_serve_target(cls, domain: Any) -> Tuple[str, Dict[str, Any]]:
        """``(backend, overrides)`` a PUBLISHED version is served from."""
        cfg = normalize_domain_backend_info(cls._domain_info(domain))["serve_config"]
        return cfg["backend"], dict(cfg.get("overrides") or {})

    @classmethod
    def is_published(cls, domain: Any) -> bool:
        """True when the loaded version is in the governance status ``PUBLISHED``."""
        return str(cls._domain_info(domain).get("status") or "DRAFT") == "PUBLISHED"

    @classmethod
    def serves_from_external_store(cls, domain: Any) -> bool:
        """True when reads must use the Lakebase / Neo4j serve store.

        Any PUBLISHED version whose serve target is an external backend reads
        from it, whatever the transient ``serve_status`` (a refresh that is
        running or failed leaves the previous served snapshot in place, and the
        session copy of the serve state can lag the registry). The prepared
        Lakehouse graph is never read for a published version. The ``lakehouse``
        backend is served in place by the build store.
        """
        if not cls.is_published(domain):
            return False
        backend, _ = cls.resolve_serve_target(domain)
        return backend in ("lakebase", "neo4j")

    @classmethod
    def resolve_read_backend(cls, domain: Any) -> str:
        """Backend the domain's *reads* currently hit.

        ``none`` (ontology-only), ``lakebase`` / ``neo4j`` (an online serve
        store) or ``databricks`` (the Lakehouse build store).
        """
        if cls.resolve_build_mode(domain) == "none":
            return GRAPHLESS_BACKEND
        if cls.serves_from_external_store(domain):
            return cls.resolve_serve_target(domain)[0]
        return "databricks"

    def get_build_store(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """The Lakehouse (Delta) store: authoring, compute and in-place serving."""
        return self.create(
            domain, settings, engine="delta", engine_config={}, for_write=for_write
        )

    def get_serve_store(
        self, domain: Any, settings: Optional[Any] = None
    ) -> Optional[Any]:
        """The read-only store of the version's serve target (or ``None``).

        Non-secret overrides are merged over the global ``Settings → Back end``
        config; ``lakehouse`` is served in place by the build store.
        """
        backend, overrides = self.resolve_serve_target(domain)
        if backend == "lakehouse":
            return self.get_build_store(domain, settings)
        if backend not in ("lakebase", "neo4j"):
            return None
        global_cfg = self._resolve_graph_engine_config(domain, settings) or {}
        section = apply_serve_overrides(backend, global_cfg, overrides)
        if backend == "lakebase":
            return self._create_lakebase(domain, settings, engine_config=section)
        return self._create_neo4j(
            domain,
            settings,
            engine_config=section,
            connection_name=str(overrides.get("connection") or ""),
            database_override=str(overrides.get("database") or ""),
        )

    # ------------------------------------------------------------------
    # Config resolution (formerly on TripleStoreFactory)
    # ------------------------------------------------------------------

    @staticmethod
    def _read_global_config(
        domain: Any, settings: Optional[Any], accessor, *, force: bool = False
    ):
        """Call *accessor(global_config_service, host, token, registry_cfg)*.

        Returns ``None`` on any error (registry not configured, etc.).

        When *force* is ``True`` the ``GlobalConfigService`` in-memory cache is
        bypassed and a fresh read is performed against the backing store.  This
        is important for build-time resolution: the cache may hold the empty
        template (``_empty()``) from a cold-start race where Lakebase was
        briefly unavailable, while the Settings UI correctly shows the saved
        value because it always uses ``force=True``.  Without bypassing the
        cache the build would silently fall back to ``app_managed`` even though
        ``managed_synced`` is configured.
        """
        try:
            from back.objects.session.GlobalConfigService import global_config_service
            from back.core.helpers import get_databricks_host_and_token

            if settings is not None:
                host, token = get_databricks_host_and_token(domain, settings)
            else:
                db = getattr(domain, "databricks", None) or {}
                host = db.get("host", "")
                token = db.get("token", "")
            from back.objects.registry import RegistryCfg

            registry_cfg = RegistryCfg.from_domain(domain, settings).as_dict()
            if force:
                global_config_service.load(host, token, registry_cfg, force=True)
            return accessor(global_config_service, host, token, registry_cfg)
        except Exception as exc:
            logger.debug("Could not read global config: %s", exc)
            return None

    @staticmethod
    def _resolve_graph_backend(domain: Any) -> str:
        """Backend of the *build plane*: ``databricks`` or ``none``.

        Authoring and compute always run on the Lakehouse, whatever the serve
        target is, so the only per-version distinction left is ontology-only
        (``build_mode == 'none'``). The serve target lives in
        :meth:`resolve_serve_target`.
        """
        try:
            mode = GraphDBFactory.resolve_build_mode(domain)
        except Exception as exc:  # noqa: BLE001
            logger.debug("Could not read per-domain build mode: %s", exc)
            mode = "table"
        return GRAPHLESS_BACKEND if mode == "none" else "databricks"

    @staticmethod
    def _resolve_graph_engine(
        domain: Any, settings: Optional[Any] = None, *, force: bool = False
    ) -> Optional[str]:
        """Engine of the build plane (always the Lakehouse ``delta`` engine).

        ``settings``/``force`` are accepted for call-site compatibility.
        """
        return "delta"

    @staticmethod
    def _resolve_triple_store_backend(
        domain: Any, settings: Optional[Any] = None, *, force: bool = False
    ) -> str:
        """Triple-store backend of the build plane (always ``databricks``)."""
        return "databricks"

    @classmethod
    def resolve_lakehouse_materialization(
        cls, domain: Any, settings: Optional[Any] = None
    ) -> str:
        """Effective shape of ``…_data``: ``view`` unless served as a Delta table.

        Prepare always leaves the graph virtual. ``table`` only once a PUBLISHED
        version has been served online by the Lakehouse backend with the
        ``table`` materialization (see :meth:`resolve_serve_materialization`).
        """
        info = cls._domain_info(domain)
        status = str(info.get("status") or "DRAFT")
        if (
            status == "PUBLISHED"
            and serve_state_from_row(info, status)["serve_status"] == SERVE_ONLINE
            and cls.resolve_serve_target(domain)[0] == "lakehouse"
            and cls.resolve_serve_materialization(domain) == "table"
        ):
            return "table"
        return DEFAULT_LAKEHOUSE_MATERIALIZATION

    @classmethod
    def resolve_serve_materialization(cls, domain: Any) -> str:
        """``view`` | ``table`` — shape the Lakehouse serve gives a published graph."""
        cfg = normalize_domain_backend_info(cls._domain_info(domain))["serve_config"]
        return serve_materialization(cfg)

    @staticmethod
    def _resolve_graph_engine_config(
        domain: Any, settings: Optional[Any] = None, *, force: bool = False
    ) -> Optional[dict]:
        """Read the engine-specific connection JSON config from ``GlobalConfigService``.

        Engine *connection* configuration (Neo4j Bolt creds, Lakebase schema /
        sync options) remains workspace-global — only the backend *selection*
        moved per-domain.  Pass *force=True* to bypass the in-memory cache.
        """
        raw = GraphDBFactory._read_global_config(
            domain,
            settings,
            lambda gcs, h, t, r: gcs.get_graph_engine_config(h, t, r),
            force=force,
        )
        return raw if isinstance(raw, dict) else {}

    # ------------------------------------------------------------------
    # Engine constructors
    # ------------------------------------------------------------------

    def _create_delta_view(
        self, domain: Any, settings: Optional[Any] = None
    ) -> Optional[Any]:
        """Instantiate a raw, read-only :class:`ViewStore` on a SQL warehouse.

        The no-copy virtual backend: operates directly on the FQNs passed in
        (health probes against a UC view/table, SHACL/DQ SQL). Uses the Build
        SQL Warehouse — never the Lakehouse//RT query warehouse.
        """
        try:
            from back.core.databricks import DatabricksClient, is_databricks_app
            from back.core.helpers import (
                get_databricks_host_and_token,
                resolve_build_warehouse_id,
                resolve_use_cloud_fetch,
            )
            from back.core.graphdb.delta.ViewStore import ViewStore

            if settings is not None:
                host, token = get_databricks_host_and_token(domain, settings)
                # Quality SQL and UC-view health probes always hit the Build
                # SQL Warehouse over Thrift. The Lakehouse query warehouse may
                # be Lakehouse//RT (read-only Kernel/SEA) and is wrong for
                # Lakebase domains that still compile DQ against the UC view.
                warehouse_id = resolve_build_warehouse_id(domain, settings)
                use_cloud_fetch = resolve_use_cloud_fetch(domain, settings)
            else:
                db = domain.databricks or {}
                host = db.get("host", "")
                token = db.get("token", "")
                warehouse_id = ""
                use_cloud_fetch = True
            if not host and not is_databricks_app():
                logger.warning("Delta view store: missing host")
                return None
            if not token and not is_databricks_app():
                logger.warning("Delta view store: missing token")
                return None
            if not warehouse_id:
                logger.warning("Delta view store: missing sql_warehouse_id")
                return None
            client = DatabricksClient(
                host=host,
                token=token,
                warehouse_id=warehouse_id,
                use_sea=False,
                use_cloud_fetch=use_cloud_fetch,
            )
            return ViewStore(client)
        except Exception as e:
            logger.exception("Failed to create Delta view store: %s", e)
            return None

    def _create_lakebase(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        engine_config: Optional[Dict[str, Any]] = None,
    ) -> Optional[Any]:
        """Instantiate :class:`FlatStore` on the bound Lakebase instance.

        Authorization note (2026-09-26-domain-obo-graph-access-design): Lakebase
        connects as the app service principal (``PGUSER``) — there is no user
        OBO on Postgres. Team membership (Viewer+) is enforced at the read
        endpoint via ``assert_domain_graph_read`` and the query is pinned to the
        loaded domain's graph table; this is intentional, not a missing OBO.
        """
        try:
            from back.core.graphdb.lakebase import LAKEBASE_AVAILABLE
            from back.core.graphdb.lakebase.Base import (
                normalize_sync_table_mode,
                resolve_postgres_database_override,
            )
            from back.core.graphdb.lakebase.FlatStore import (
                FlatStore,
                SYNC_MODE_APP,
                SYNC_MODE_MANAGED,
                resolve_lakebase_graph_schema,
            )
            from back.core.graphdb.lakebase.SyncedTableManager import (
                DEFAULT_TIMEOUT_S as _SYNC_DEFAULT_TIMEOUT_S,
            )
            from back.core.databricks import get_lakebase_auth
        except ImportError as e:
            logger.warning("Lakebase graph engine requires psycopg: %s", e)
            return None

        if not LAKEBASE_AVAILABLE:
            logger.warning("Lakebase graph backend unavailable (psycopg not installed)")
            return None

        cfg = engine_config or {}
        schema_raw = (cfg.get("schema") or "").strip()
        database_override = resolve_postgres_database_override(cfg)
        sync_mode = str(cfg.get("sync_mode") or SYNC_MODE_APP).strip() or SYNC_MODE_APP
        if sync_mode not in (SYNC_MODE_APP, SYNC_MODE_MANAGED):
            logger.warning(
                "Unknown sync_mode %r in graph_engine_config — falling back to %s",
                sync_mode,
                SYNC_MODE_APP,
            )
            sync_mode = SYNC_MODE_APP
        try:
            sync_table_mode = normalize_sync_table_mode(cfg.get("sync_table_mode"))
        except ValueError:
            logger.warning(
                "Unknown sync_table_mode %r in graph_engine_config — using snapshot",
                cfg.get("sync_table_mode"),
            )
            sync_table_mode = "snapshot"
        sync_timeout_s = int(cfg.get("sync_timeout_s") or _SYNC_DEFAULT_TIMEOUT_S)
        sync_uc_catalog = str(cfg.get("sync_uc_catalog") or "").strip()
        sync_uc_schema_override = str(cfg.get("sync_uc_schema") or "").strip()

        try:
            schema = resolve_lakebase_graph_schema(domain, settings, str(schema_raw))
        except ValueError as exc:
            logger.warning("Invalid lakebase graph schema: %s", exc)
            return None

        # UC schema segment for the synced-table FQN.
        # Priority:
        #   1. Explicit graph_engine_config.sync_uc_schema (user override via Settings UI)
        #   2. Postgres graph schema — Lakebase places the _sync foreign table in the
        #      Postgres schema that matches this UC segment, so it must equal the graph
        #      schema where all other graph tables live.
        sync_uc_schema = sync_uc_schema_override or schema

        branch_path = resolve_lakebase_branch_path(cfg)
        try:
            if branch_path:
                from back.core.databricks.lakebase import BranchLakebaseAuth

                auth = BranchLakebaseAuth(branch_path, database_override)
                logger.info(
                    "Graph engine using explicit branch %r (database=%r)",
                    branch_path,
                    database_override,
                )
            else:
                auth = get_lakebase_auth()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Lakebase auth unavailable for graph engine: %s", exc)
            return None

        if not getattr(auth, "is_available", False):
            logger.warning(
                "Lakebase graph engine selected but PGHOST/PGUSER are not configured"
                " (branch=%r)",
                branch_path or "<bound>",
            )
            return None

        synced_manager = None
        if sync_mode == SYNC_MODE_MANAGED:
            synced_manager = self._build_synced_manager(auth, database_override)
            if synced_manager is None:
                logger.warning(
                    "managed_synced requested but SyncedTableManager could not be built — "
                    "falling back to app_managed for this store"
                )
                sync_mode = SYNC_MODE_APP

        try:
            store = FlatStore(
                auth,
                schema=schema,
                database_override=database_override,
                sync_mode=sync_mode,
                sync_table_mode=sync_table_mode,
                sync_timeout_s=sync_timeout_s,
                sync_uc_catalog=sync_uc_catalog,
                sync_uc_schema=sync_uc_schema,
                synced_manager=synced_manager,
            )
            store._domain = domain
            return store
        except Exception as e:
            logger.exception("Failed to create Lakebase graph store: %s", e)
            return None

    def _create_delta(
        self,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """Instantiate :class:`MaterializedStore` on SQL Warehouse."""
        try:
            from back.core.graphdb.delta.Base import create_databricks_client
            from back.core.graphdb.delta.MaterializedStore import (
                MaterializedStore,
            )
        except ImportError as exc:
            logger.warning("Delta graph engine unavailable: %s", exc)
            return None

        client = create_databricks_client(domain, settings, for_write=for_write)
        if client is None:
            return None
        try:
            return MaterializedStore(client, domain=domain, settings=settings)
        except Exception as exc:  # noqa: BLE001
            logger.exception("Failed to create MaterializedStore: %s", exc)
            return None

    @staticmethod
    def _build_synced_manager(auth: Any, database_override: str) -> Optional[Any]:
        """Build a SyncedTableManager with Autoscaling project + branch targeting.

        Passes ``database_project`` + ``database_branch`` (not
        ``database_instance_name``) so the Lakebase control-plane creates the
        synced table in the exact branch the catalog is connected to (e.g.
        ``demo``) rather than the project's default/production branch.
        """
        try:
            from back.core.graphdb.lakebase.SyncedTableManager import (
                SyncedTableManager,
            )

            project_name = auth.instance_name  # e.g. "ontobricks-app"
            branch_name = auth.branch_name  # e.g. "demo"
            logical_db = (database_override or auth.database or "").strip()
            logger.info(
                "Building SyncedTableManager for project=%r branch=%r logical_db=%r",
                project_name,
                branch_name,
                logical_db,
            )
            return SyncedTableManager(
                project_name=project_name,
                branch_name=branch_name,
                logical_db=logical_db,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Could not build SyncedTableManager (%s) — managed_synced disabled "
                "for this store",
                exc,
            )
            return None

    @classmethod
    def get_builder(
        cls,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        engine: Optional[str] = None,
        client: Any = None,
    ) -> Optional[Any]:
        """Vend the :class:`GraphBuilder` for a domain (or ``None``).

        ``engine="delta"`` forces the Delta/Databricks builder regardless of the
        domain's triple-store backend — Graph Analytics materializes a Delta
        snapshot for every backend, so analytics callers request it explicitly.
        """
        resolved = engine or cls._builder_engine(domain, settings)
        if resolved == "delta":
            from back.core.graphdb.delta.Builder import Builder

            return Builder(domain, settings, client=client)
        if resolved == "lakebase":
            from back.core.graphdb.lakebase.Builder import (
                Builder,
            )

            return Builder(domain, settings)
        if resolved == "neo4j":
            from back.core.graphdb.neo4j.Builder import Builder

            return Builder()
        return None

    @classmethod
    def _builder_engine(cls, domain: Any, settings: Optional[Any]) -> Optional[str]:
        """Map a domain's graph backend to its builder engine key."""
        backend = cls._resolve_graph_backend(domain)
        return "delta" if backend == "databricks" else None

    @classmethod
    def get_health_probe(
        cls,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        engine: Optional[str] = None,
    ) -> Optional[Any]:
        """Vend the :class:`GraphHealthProbe` for a domain (or ``None``).

        ``engine="delta"`` / ``engine="lakebase"`` force a specific backend's
        probe; otherwise the domain's configured graph backend decides.
        """
        resolved = engine or cls._builder_engine(domain, settings)
        if resolved == "delta":
            from back.core.graphdb.delta.HealthProbe import HealthProbe

            return HealthProbe(domain, settings)
        if resolved == "lakebase":
            from back.core.graphdb.lakebase.HealthProbe import (
                HealthProbe,
            )

            return HealthProbe()
        if resolved == "neo4j":
            from back.core.graphdb.neo4j.HealthProbe import HealthProbe

            return HealthProbe()
        return None

    @classmethod
    def get_provisioner(
        cls,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        engine: Optional[str] = None,
    ) -> Optional[Any]:
        """Vend the :class:`GraphProvisioner` for a domain (or ``None``)."""
        resolved = engine or cls.resolve_serve_target(domain)[0]
        if resolved == "lakebase":
            from back.core.graphdb.lakebase.Provisioner import (
                Provisioner,
            )

            return Provisioner()
        if resolved == "neo4j":
            from back.core.graphdb.neo4j.Provisioner import Provisioner

            return Provisioner()
        return None

    @classmethod
    def classify_store(cls, store: Any) -> str:
        """Map an Original Graph store instance to its backend kind.

        Returns ``"lakebase"`` / ``"delta"`` / ``"neo4j"`` or ``""`` — used by the
        simulation layer to pick the sandbox implementation without importing a
        backend package.
        """
        from back.core.graphdb.lakebase import FlatStore

        if FlatStore is not None and isinstance(store, FlatStore):
            return "lakebase"
        from back.core.graphdb.delta.ReadStore import ReadStore

        if isinstance(store, ReadStore):
            return "delta"
        from back.core.graphdb.neo4j.Store import Store

        if isinstance(store, Store):
            return "neo4j"
        return ""

    @classmethod
    def get_simulation(cls, kind: str) -> Optional[Any]:
        """Vend the :class:`GraphSimulation` for a backend kind (or ``None``).

        Simulations run on the Lakehouse build only, so the sole supported
        kinds are ``delta`` and the domain graph-backend key ``databricks``.
        """
        if kind in ("delta", "databricks"):
            from back.core.graphdb.delta.Simulation import Simulation

            return Simulation()
        return None

    @classmethod
    def get_graphdb(
        cls,
        domain: Any,
        settings: Optional[Any] = None,
        engine: Optional[str] = None,
        engine_config: Optional[Dict[str, Any]] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """Convenience wrapper using the package singleton factory instance."""
        return _get_factory_singleton().create(
            domain,
            settings=settings,
            engine=engine,
            engine_config=engine_config,
            for_write=for_write,
        )

    @classmethod
    def get_build_graphdb(
        cls,
        domain: Any,
        settings: Optional[Any] = None,
        *,
        for_write: bool = False,
    ) -> Optional[Any]:
        """The Lakehouse build-plane store, whatever the version is served from.

        Simulations and every other compute step read and write the Lakehouse
        graph, so they must not follow a PUBLISHED version to its serve store.
        Returns ``None`` for an ontology-only version.
        """
        if is_graphless_backend(cls._resolve_graph_backend(domain)):
            return None
        return _get_factory_singleton().get_build_store(
            domain, settings, for_write=for_write
        )


_factory_singleton: Optional[GraphDBFactory] = None


def _get_factory_singleton() -> GraphDBFactory:
    global _factory_singleton
    if _factory_singleton is None:
        _factory_singleton = GraphDBFactory()
    return _factory_singleton


try:
    from back.core.graphdb.lakebase import LAKEBASE_AVAILABLE as _LB_AVAIL  # noqa: F401

    GraphDBFactory.LAKEBASE_AVAILABLE = bool(_LB_AVAIL)
except ImportError:
    logger.debug("Lakebase graph backends not available (optional dependency)")

try:
    from back.core.graphdb.neo4j import NEO4J_AVAILABLE as _NEO4J_AVAIL  # noqa: F401

    GraphDBFactory.NEO4J_AVAILABLE = bool(_NEO4J_AVAIL)
except ImportError:
    logger.debug("Neo4j graph backend not available (optional dependency)")
