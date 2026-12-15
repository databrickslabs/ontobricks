"""Delta (Unity Catalog) implementation of the :class:`GraphBuilder` capability.

Thin facade over the Delta build internals (``_table_naming``, ``materialize``,
``Base.create_databricks_client``, ``MaterializedStore`` and
``BuildPipeline``). All backend logic stays in those modules;
this class only groups them behind the engine-agnostic builder contract so no
caller outside ``back/core/graphdb/`` imports ``delta.*`` directly.

Writes run on the **Build** SQL warehouse (``for_write=True``). A client can be
injected (build pipelines that already hold one) or is lazily created on first
use.
"""

from __future__ import annotations

from typing import Any, Dict, List

from back.core.graphdb.interfaces.GraphBuilder import GraphBuilder
from back.core.logging import get_logger

logger = get_logger(__name__)


class Builder(GraphBuilder):
    """Build / materialize the Delta graph for a domain on the Build warehouse."""

    def __init__(
        self, domain: Any, settings: Any = None, *, client: Any = None
    ) -> None:
        self._domain = domain
        self._settings = settings
        self._client = client
        self._client_resolved = client is not None

    # -- Build warehouse client (lazy, for_write) -----------------------
    def _get_client(self) -> Any:
        if not self._client_resolved:
            from back.core.graphdb.delta.Base import create_databricks_client

            self._client = create_databricks_client(
                self._domain, self._settings, for_write=True
            )
            self._client_resolved = True
        return self._client

    def has_client(self) -> bool:
        return self._get_client() is not None

    # -- Relation naming ------------------------------------------------
    def data_table_fqn(self) -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.data_table_fqn(self._domain, self._settings)

    def graph_view_fqn(self) -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.graph_view_fqn(self._domain, self._settings)

    def inferred_table_fqn(self) -> str:
        """Legacy ``…_inferred`` companion (superseded by ``…_overrides``)."""
        from back.core.graphdb.delta import _table_naming

        return _table_naming.inferred_table_fqn(self._domain, self._settings)

    def overrides_fqn(self) -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.overrides_fqn(self._domain, self._settings)

    def asserted_view_fqn(self) -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.asserted_view_fqn(self._domain, self._settings)

    def virtual_view_fqn(self) -> str:
        """``…_virtual``: triples of the entities referenced from other contexts."""
        from back.core.graphdb.delta import _table_naming

        return _table_naming.virtual_view_fqn(self._domain, self._settings)

    def served_table_fqn(self) -> str:
        """The ``…_served`` pivot a PUBLISHED version projects to its target."""
        from back.core.graphdb.delta import _table_naming

        return _table_naming.served_table_fqn(self._domain, self._settings)

    def materialize_served(self, *, merge: bool = False) -> str:
        """Refresh the ``…_served`` pivot from this context's mapped data only.

        Overrides and virtual entities' attributes/relations are not copied
        (see :func:`materialize.build_served_ctas_sql`). ``merge=True`` updates
        the pivot in place for an incremental Lakeflow sync.

        Returns the pivot FQN. Raises ``ValidationError`` when the relation
        names cannot be resolved (no Unity Catalog target configured).
        """
        from back.core.errors import ValidationError
        from back.core.graphdb.delta.materialize import materialize_served

        served = self.served_table_fqn()
        data = self.data_table_fqn()
        if not (served and data):
            raise ValidationError(
                "Cannot resolve the Lakehouse graph relations — configure the "
                "Unity Catalog target first"
            )
        materialize_served(self._get_client(), data, served, merge=merge)
        return served

    def clear_overrides(self) -> None:
        """Truncate ``…_overrides`` (best-effort) so a Lakehouse serve starts clean."""
        from back.core.graphdb.delta.materialize import truncate_table

        overrides = self.overrides_fqn()
        if overrides:
            truncate_table(self._get_client(), overrides)

    def managed_relation_fqns(self) -> set:
        """Lower-cased FQNs of every table / view the app owns for this domain."""
        from back.core.graphdb.delta import _table_naming

        return _table_naming.managed_relation_fqns(self._domain, self._settings)

    def has_user_overrides(self) -> bool:
        """``True`` when at least one durable override row exists.

        Graph Analytics reads the ``…_data`` snapshot directly while nobody has
        edited the graph, so the common case keeps its cost; the asserted view is
        only worth scanning once there is something to apply.
        """
        from back.core.graphdb.delta import _table_naming
        from back.core.graphdb.entity_search import is_missing_relation_error
        from back.core.graphdb.overrides import DURABLE_ORIGINS

        overrides = _table_naming.overrides_fqn(self._domain, self._settings)
        if not overrides:
            return False
        durable_sql = ", ".join(f"'{o}'" for o in DURABLE_ORIGINS)
        try:
            rows = self._get_client().execute_query(
                f"SELECT 1 AS ok FROM {overrides} WHERE origin IN ({durable_sql}) LIMIT 1"
            )
        except Exception as exc:  # noqa: BLE001
            if is_missing_relation_error(exc):
                return False
            raise
        return bool(rows)

    def dq_snapshot_fqn(self, task_id: str = "") -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.dq_snapshot_fqn(self._domain, self._settings, task_id)

    def analytics_snapshot_fqn(self) -> str:
        from back.core.graphdb.delta import _table_naming

        return _table_naming.analytics_snapshot_fqn(self._domain, self._settings)

    # -- Materialize / write -------------------------------------------
    def materialize_triples(
        self, table_name: str, triples: List[Dict[str, str]]
    ) -> int:
        from back.core.graphdb.delta.MaterializedStore import (
            MaterializedStore,
        )

        client = self._get_client()
        store = MaterializedStore(client)
        store.create_table(table_name)
        client.execute_statement(f"DELETE FROM {table_name}")
        return store.insert_triples(table_name, triples)

    def materialize_from_view(self, view_fqn: str, table_fqn: str) -> None:
        from back.core.graphdb.delta import materialize

        materialize.materialize_from_view(self._get_client(), view_fqn, table_fqn)

    def apply_data_relation(self, view_fqn: str, table_fqn: str, *, mode: str) -> None:
        from back.core.graphdb.delta import materialize

        materialize.apply_data_relation(
            self._get_client(), view_fqn, table_fqn, mode=mode
        )

    def shape_data_relation(self, mode: str) -> None:
        """Serve-time shape of ``…_data``: virtual view, or a Delta table copy.

        Re-derives the relation from the gateway VIEW; a table is compacted
        (``OPTIMIZE``) once copied.
        """
        from back.core.graphdb.delta import _table_naming, materialize

        data_fqn = self.data_table_fqn()
        self.apply_data_relation(
            _table_naming.view_fqn(self._domain, self._settings), data_fqn, mode=mode
        )
        if mode == "table":
            materialize.optimize_table(self._get_client(), data_fqn)

    def drop_relation(
        self, fqn: str, *, kind: str = "table", strict: bool = False
    ) -> None:
        from back.core.graphdb.delta import materialize

        if strict:
            materialize.drop_relation(self._get_client(), fqn, kind=kind, strict=True)
        else:
            materialize.drop_relation(self._get_client(), fqn, kind=kind)

    def count_triples(self, relation_fqn: str) -> int:
        from back.core.graphdb.delta import materialize

        return materialize.count_triples(self._get_client(), relation_fqn)

    # -- Raw SQL on the Build warehouse --------------------------------
    def execute_query(self, sql: str) -> Any:
        return self._get_client().execute_query(sql)

    def execute_statement(self, sql: str) -> Any:
        return self._get_client().execute_statement(sql)

    # -- Triple-store build pipeline -----------------------------------
    def build_steps(self, materialization: str) -> List[str]:
        from back.core.graphdb.delta.BuildPipeline import (
            lakehouse_build_steps,
        )

        return lakehouse_build_steps(materialization)

    def run_triplestore_build(
        self,
        *,
        tm: Any,
        task_id: str,
        domain_snap: Any,
        host: str,
        token: str,
        warehouse_id: str,
        view_table: str,
        data_table: str,
        r2rml_content: str,
        mapping_config: Any,
        ontology_config: Any,
        base_uri: str,
        build_kind: str = "ui",
        record_history: bool = True,
        virtual_sources: Any = None,
    ) -> None:
        from back.core.graphdb.delta.BuildPipeline import (
            BuildPipeline,
        )

        BuildPipeline(
            tm=tm,
            task_id=task_id,
            domain=self._domain,
            domain_snap=domain_snap,
            settings=self._settings,
            host=host,
            token=token,
            warehouse_id=warehouse_id,
            view_table=view_table,
            data_table=data_table,
            r2rml_content=r2rml_content,
            mapping_config=mapping_config,
            ontology_config=ontology_config,
            base_uri=base_uri,
            build_kind=build_kind,
            record_history=record_history,
            virtual_sources=virtual_sources,
        ).run()
