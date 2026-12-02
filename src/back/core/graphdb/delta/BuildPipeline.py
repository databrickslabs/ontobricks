"""Narrow build pipeline: R2RML VIEW → ``…_data`` relation (no Lakebase)."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict

from back.core.errors import OntoBricksError, OperationCancelledError
from back.core.graphdb.GraphDBFactory import GraphDBFactory
from back.core.graphdb.delta.MaterializedStore import MaterializedStore
from back.core.graphdb.delta import _table_naming, materialize
from back.core.graphdb.inferred_breakdown import legacy_origin_expr
from back.core.helpers import sql_escape
from back.core.logging import get_logger
from back.objects.digitaltwin.build._build_pipeline import collect_domain_stats
from back.objects.digitaltwin.models import DomainSnapshot

logger = get_logger(__name__)


def lakehouse_build_steps(materialization: str) -> list[dict[str, str]]:
    materialize_description = (
        "Exposing pass-through data view"
        if materialization == "view"
        else "Materializing Delta table in Unity Catalog"
    )
    return [
        {"name": "prepare", "description": "Preparing mappings and generating queries"},
        {"name": "view", "description": "Creating the R2RML SQL view"},
        {"name": "materialize", "description": materialize_description},
        {"name": "inferred", "description": "Preparing inferred-triples table"},
        {"name": "graph_view", "description": "Creating knowledge graph view"},
        {"name": "optimize", "description": "Optimizing Delta table"},
        {"name": "adjacency", "description": "Building adjacency indexes"},
    ]


class BuildPipeline:
    """Build the UC Delta triple store from R2RML mappings only.

    ``…_data`` is either materialized (CTAS) or exposed as a pass-through view
    over the gateway VIEW, depending on the domain's Lakehouse materialization
    setting. Everything downstream — the inferred companion, the union graph
    view — is identical either way.
    """

    def __init__(
        self,
        *,
        tm: Any,
        task_id: str,
        domain: Any,
        domain_snap: DomainSnapshot,
        settings: Any,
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
    ) -> None:
        self.tm = tm
        self.task_id = task_id
        self.domain = domain
        self.domain_snap = domain_snap
        self.settings = settings
        self.host = host
        self.token = token
        self.warehouse_id = warehouse_id
        self.view_table = view_table
        self.data_table = data_table
        self.r2rml_content = r2rml_content
        self.mapping_config = mapping_config
        self.ontology_config = ontology_config
        self.base_uri = base_uri
        self.build_kind = build_kind
        # ``False`` for throwaway builds (Ontology Evolve arms) whose relation
        # names are not the domain's own, so no build history is recorded
        # against the registry version they were derived from.
        self.record_history = record_history
        self.is_api = build_kind == "api"
        self.start_time = time.time()
        self.phase_times: Dict[str, float] = {}
        self.parts = view_table.split(".")
        self._build_recorded = False
        self.domain_name = (domain.info or {}).get("name", "<unknown>")
        self.source_client = None
        self.entity_mappings: list = []
        self.relationship_mappings: list = []
        self.spark_sql: str = ""
        self.triple_count: int = 0
        self.overrides_table = _table_naming.overrides_fqn(domain, settings)
        self.legacy_inferred_table = _table_naming.inferred_table_fqn(domain, settings)
        self.graph_view = _table_naming.graph_view_fqn(domain, settings)
        self.asserted_view = _table_naming.asserted_view_fqn(domain, settings)
        self.materialization = GraphDBFactory.resolve_lakehouse_materialization(
            domain, settings
        )

    def _log_phase(self, name: str, t0_phase: float) -> None:
        elapsed = time.time() - t0_phase
        self.phase_times[name] = elapsed
        logger.info(
            "[DT-DELTA-BUILD %s] phase [%s]: %.2fs", self.task_id, name, elapsed
        )

    def _is_cancelled(self) -> bool:
        try:
            return self.tm.is_cancelled(self.task_id)
        except Exception:  # noqa: BLE001
            return False

    def run(self) -> None:
        logger.info(
            "[DT-DELTA-BUILD %s] START domain=%s view=%s data=%s materialization=%s",
            self.task_id,
            self.domain_name,
            self.view_table,
            self.data_table,
            self.materialization,
        )
        try:
            t_phase = time.time()
            if not self._prepare_translation():
                return
            self._log_phase("prepare", t_phase)
            self.tm.update_progress(self.task_id, 15, "SQL generated")

            t_phase = time.time()
            if not self._create_view():
                return
            self._log_phase("create_view", t_phase)
            self.tm.update_progress(self.task_id, 40, "VIEW created")

            t_phase = time.time()
            if not self._materialize_data_table():
                return
            self._log_phase("materialize", t_phase)

            t_phase = time.time()
            self.tm.advance_step(self.task_id, "Preparing inferred-triples table...")
            self._ensure_overrides_companion()
            self._log_phase("ensure_overrides", t_phase)

            t_phase = time.time()
            self._clear_derived_overrides()
            self._log_phase("clear_derived_overrides", t_phase)

            t_phase = time.time()
            self.tm.advance_step(self.task_id, "Creating knowledge graph view...")
            self._ensure_graph_view()
            self._log_phase("ensure_graph_view", t_phase)

            # Move from graph_view to optimize for both materialization modes.
            self.tm.advance_step(self.task_id, "Optimizing Delta table...")

            # Nothing to compact when ``…_data`` is a view — OPTIMIZE only
            # applies to a Delta table.
            if not self._is_view_mode:
                t_phase = time.time()
                materialize.optimize_table(self.source_client, self.data_table)
                self._log_phase("optimize", t_phase)
                self.tm.advance_step(self.task_id, "Building adjacency indexes...")
            else:
                self.tm.skip_step(
                    self.task_id,
                    "Optimization not needed for pass-through view",
                )

            t_phase = time.time()
            self._rebuild_adjacency_index()
            self._log_phase("rebuild_adjacency", t_phase)

            self._complete_task()
        except OperationCancelledError as exc:
            logger.info("[DT-DELTA-BUILD %s] cancelled: %s", self.task_id, exc)
            self._record_build_run("cancelled", message=str(exc))
        except Exception as exc:  # noqa: BLE001
            logger.exception("[DT-DELTA-BUILD %s] failed: %s", self.task_id, exc)
            self.tm.fail_task(self.task_id, str(exc))
            self._record_build_run("error", error=str(exc))
        finally:
            if not self._build_recorded:
                status = "cancelled" if self._is_cancelled() else "error"
                self._record_build_run(status)

    def _prepare_translation(self) -> bool:
        from back.core.databricks import DatabricksClient
        from back.core.helpers import resolve_build_use_sea
        from back.core.w3c import sparql
        from back.objects.digitaltwin.DigitalTwin import DigitalTwin

        self.tm.start_task(self.task_id, "Preparing mappings...")
        self.source_client = DatabricksClient(
            host=self.host,
            token=self.token,
            warehouse_id=self.warehouse_id,
            use_sea=resolve_build_use_sea(self.domain, self.settings),
        )
        entity_mappings, relationship_mappings = sparql.extract_r2rml_mappings(
            self.r2rml_content
        )
        entity_mappings = DigitalTwin.augment_mappings_from_config(
            entity_mappings, self.mapping_config, self.base_uri, self.ontology_config
        )
        relationship_mappings = DigitalTwin.augment_relationships_from_config(
            relationship_mappings,
            self.mapping_config,
            self.base_uri,
            self.ontology_config,
        )
        self.entity_mappings = entity_mappings
        self.relationship_mappings = relationship_mappings
        if not entity_mappings and not relationship_mappings:
            self.tm.fail_task(self.task_id, "No valid mappings found")
            return False

        all_data_sparql = (
            f"PREFIX : <{self.base_uri}>\n"
            "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n"
            "PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n\n"
            "SELECT DISTINCT ?subject ?predicate ?object\n"
            "WHERE {\n"
            "    ?subject ?predicate ?object .\n"
            "}"
        )
        try:
            result = sparql.translate_sparql_to_spark(
                all_data_sparql,
                entity_mappings,
                None,
                relationship_mappings,
                dialect="spark",
            )
        except OntoBricksError as exc:
            self.tm.fail_task(self.task_id, exc.message)
            return False

        if self.is_api and not result.get("success"):
            self.tm.fail_task(
                self.task_id, result.get("message", "Translation failed")
            )
            return False

        self.spark_sql = result["sql"]
        return True

    def _create_view(self) -> bool:
        from back.objects.digitaltwin.DigitalTwin import DigitalTwin

        self.tm.advance_step(self.task_id, f"Creating VIEW {self.view_table}...")
        try:
            catalog, schema, vname = self.parts
            view_ok, view_msg = self.source_client.create_or_replace_view(
                catalog, schema, vname, self.spark_sql
            )
            if not view_ok:
                detail = (
                    view_msg
                    if self.is_api
                    else DigitalTwin.diagnose_view_error(
                        view_msg, self.entity_mappings, self.relationship_mappings
                    )
                )
                self.tm.fail_task(self.task_id, f"Failed to create VIEW: {detail}")
                return False
            return True
        except Exception as exc:  # noqa: BLE001
            if self.is_api:
                self.tm.fail_task(self.task_id, str(exc))
                return False
            detail = DigitalTwin.diagnose_view_error(
                str(exc), self.entity_mappings, self.relationship_mappings
            )
            self.tm.fail_task(self.task_id, f"Failed to create VIEW: {detail}")
            return False

    @property
    def _is_view_mode(self) -> bool:
        return self.materialization == "view"

    @property
    def build_mode(self) -> str:
        return "delta_view" if self._is_view_mode else "delta_full"

    def _materialize_data_table(self) -> bool:
        """Build ``…_data`` and count its triples.

        A count that cannot run raises :class:`InfrastructureError`, which
        ``run()`` turns into a failed build rather than an empty one.
        """
        step = (
            f"Creating pass-through VIEW {self.data_table}..."
            if self._is_view_mode
            else f"Materializing Delta table {self.data_table}..."
        )
        self.tm.advance_step(self.task_id, step)
        if self._is_view_mode:
            # Nothing is copied, so the gateway VIEW is what gets counted, and
            # an empty mapping stops the build before ``…_data`` points at it.
            self.triple_count = materialize.count_triples(
                self.source_client, self.view_table
            )
            if self.triple_count == 0:
                self._finish_without_triples()
                return False
            if not self._build_data_relation():
                return False
        else:
            # Count the table once it is built. Counting the gateway VIEW
            # first re-ran every mapped source query: two full scans per build.
            if not self._build_data_relation():
                return False
            self.triple_count = materialize.count_triples(
                self.source_client, self.data_table
            )
            if self.triple_count == 0:
                self._finish_without_triples()
                return False

        self.tm.update_progress(
            self.task_id,
            85,
            (
                f"Exposed {self.triple_count} triples through a view"
                if self._is_view_mode
                else f"Materialized {self.triple_count} triples"
            ),
        )
        return True

    def _build_data_relation(self) -> bool:
        """Create ``…_data``; on failure, fail the task and return ``False``."""
        # This pipeline is a separate entry point from _BuildPipeline — the
        # /dtwin/databricks-build/start endpoint reaches only this one — so the
        # snapshot has to be taken here too. The two never run in the same
        # build, so this is not a second materialisation of the same table.
        try:
            materialize.apply_data_relation(
                self.source_client,
                self.view_table,
                self.data_table,
                mode=self.materialization,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            what = "pass-through view" if self._is_view_mode else "Delta table"
            self.tm.fail_task(self.task_id, f"Failed to create the {what}: {exc}")
            return False

    def _finish_without_triples(self) -> None:
        """Complete the build with the "mappings produced nothing" warning."""
        msg = "VIEW created but no triples generated (check your mappings)"
        self.tm.complete_task(
            self.task_id,
            result={
                "triple_count": 0,
                "view_table": self.view_table,
                "data_table": self.data_table,
                "build_mode": self.build_mode,
                "materialization": self.materialization,
                "duration_seconds": time.time() - self.start_time,
            },
            message=msg,
        )
        self._record_build_run("success", message=msg)

    def _ensure_overrides_companion(self) -> None:
        """Create ``…_overrides``; seed a new one from the legacy ``…_inferred``."""
        if not self.overrides_table:
            return
        created = materialize.ensure_overrides_table(
            self.source_client, self.overrides_table
        )
        if created:
            origin_expr = legacy_origin_expr(self.base_uri, sql_escape)
            materialize.migrate_inferred(
                self.source_client,
                self.overrides_table,
                self.legacy_inferred_table,
                origin_expr,
            )

    def _clear_derived_overrides(self) -> None:
        """Drop reasoning / cohort / community rows; user overrides survive a Build."""
        if not self.overrides_table:
            return
        materialize.clear_derived(self.source_client, self.overrides_table)

    def _ensure_graph_view(self) -> None:
        if not self.graph_view or not self.data_table or not self.overrides_table:
            return
        materialize.ensure_graph_view(
            self.source_client,
            self.graph_view,
            self.data_table,
            self.overrides_table,
        )
        if self.asserted_view:
            materialize.ensure_asserted_view(
                self.source_client,
                self.asserted_view,
                self.data_table,
                self.overrides_table,
            )

    def _rebuild_adjacency_index(self) -> None:
        source = getattr(self, "graph_view", "") or self.data_table
        if not source:
            return
        from back.core.graphdb.search_cache import rebuild_graph_cache_if_enabled

        store = MaterializedStore(
            self.source_client, domain=self.domain, settings=self.settings
        )
        rebuild_graph_cache_if_enabled(store, source, self.domain)

    def _complete_task(self) -> None:
        duration = time.time() - self.start_time
        msg = f"Triple store built ({self.triple_count} triples)"
        self.tm.complete_task(
            self.task_id,
            result={
                "triple_count": self.triple_count,
                "view_table": self.view_table,
                "data_table": self.data_table,
                "build_mode": self.build_mode,
                "materialization": self.materialization,
                "duration_seconds": duration,
            },
            message=msg,
        )
        self._record_build_run("success", message=msg)

    def _record_build_run(self, status: str, *, message: str = "", error: str = "") -> None:
        if self._build_recorded:
            return
        self._build_recorded = True
        if not getattr(self, "record_history", True):
            return
        try:
            from back.objects.registry.RegistryService import RegistryService
            from back.objects.session import sanitize_domain_folder

            folder = getattr(self.domain, "uc_domain_folder", "") or (
                sanitize_domain_folder(self.domain_name)
            )
            version = (
                getattr(self.domain_snap, "current_version", None)
                or getattr(self.domain, "current_version", None)
                or ""
            )
            now = datetime.now(timezone.utc)
            started = datetime.fromtimestamp(self.start_time, tz=timezone.utc)
            entry = {
                "version": str(version),
                "build_kind": self.build_kind,
                "status": status,
                "message": message,
                "error": error,
                "started_at": started.isoformat(),
                "finished_at": now.isoformat(),
                "duration_s": time.time() - self.start_time,
                "triple_count": int(self.triple_count or 0),
                "entity_count": len(self.entity_mappings or []),
                "relationship_count": len(self.relationship_mappings or []),
                "sql_chars": len(self.spark_sql or ""),
                "triple_store_backend": "databricks",
                "materialization": self.materialization,
                "view_table": self.view_table,
                "data_table": self.data_table,
                "task_id": self.task_id,
                "phase_times": dict(self.phase_times),
                "stats": collect_domain_stats(
                    getattr(self.domain_snap, "ontology", {}),
                    getattr(self.domain_snap, "assignment", {}),
                    constraints=getattr(self.domain_snap, "constraints", None),
                    if_then_rules=getattr(self.domain_snap, "if_then_rules", None),
                    axioms=getattr(self.domain_snap, "axioms", None),
                    shacl_shapes=getattr(self.domain_snap, "shacl_shapes", None),
                ),
            }
            svc = RegistryService.from_context(self.domain, self.settings)
            svc.record_build_run(folder, entry)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[DT-DELTA-BUILD %s] could not record build run: %s",
                self.task_id,
                exc,
            )
