"""Narrow build pipeline: R2RML VIEW → ``…_data`` relation (no Lakebase)."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict

from back.core.errors import OntoBricksError, OperationCancelledError
from back.core.graphdb.delta import _table_naming, materialize
from back.core.graphdb.inferred_breakdown import legacy_origin_expr
from back.core.helpers import sql_escape
from back.core.logging import get_logger
from back.objects.digitaltwin.build.domain_stats import collect_domain_stats
from back.objects.digitaltwin.models import DomainSnapshot

logger = get_logger(__name__)


def lakehouse_build_steps(materialization: str = "view") -> list[dict[str, str]]:
    """Steps of a Prepare run (the graph stays virtual; *materialization* is ignored)."""
    return [
        {"name": "prepare", "description": "Preparing mappings and generating queries"},
        {"name": "view", "description": "Creating the R2RML SQL view"},
        {"name": "materialize", "description": "Exposing pass-through data view"},
        {"name": "inferred", "description": "Preparing overrides-triples table"},
        {"name": "virtual", "description": "Linking virtual entities"},
        {"name": "graph_view", "description": "Creating knowledge graph view"},
    ]


class BuildPipeline:
    """Build the UC Delta triple store from R2RML mappings only.

    Preparing is always virtual: ``…_data`` is a pass-through view over the
    gateway VIEW (nothing is copied, no search-cache companions are built).
    Copying to a Delta table and the search cache belong to the Serve step.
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
        virtual_sources: Any = None,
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
        # ``[{"graph_fqn", "class_uris"}]`` resolved by the caller (it has the
        # registry and the user's roles); empty when the context references none.
        self.virtual_sources = list(virtual_sources or [])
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
        self.virtual_view = _table_naming.virtual_view_fqn(domain, settings)
        # Prepare is always virtual (see class docstring).
        self.materialization = "view"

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
            self.tm.advance_step(self.task_id, "Preparing overrides-triples table...")
            self._ensure_overrides_companion()
            self._log_phase("ensure_overrides", t_phase)

            t_phase = time.time()
            self._clear_derived_overrides()
            self._log_phase("clear_derived_overrides", t_phase)

            t_phase = time.time()
            self._link_virtual_entities()
            self._log_phase("link_virtual", t_phase)

            t_phase = time.time()
            self.tm.advance_step(self.task_id, "Creating knowledge graph view...")
            self._ensure_graph_view()
            self._log_phase("ensure_graph_view", t_phase)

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
    def build_mode(self) -> str:
        return "delta_view"

    def _materialize_data_table(self) -> bool:
        """Expose ``…_data`` as a pass-through view and count its triples.

        Nothing is copied, so the gateway VIEW is what gets counted, and an
        empty mapping stops the build before ``…_data`` points at it. A count
        that cannot run raises :class:`InfrastructureError`, which ``run()``
        turns into a failed build rather than an empty one.
        """
        self.tm.advance_step(
            self.task_id, f"Creating pass-through VIEW {self.data_table}..."
        )
        self.triple_count = materialize.count_triples(
            self.source_client, self.view_table
        )
        if self.triple_count == 0:
            self._finish_without_triples()
            return False
        if not self._build_data_relation():
            return False
        self.tm.update_progress(
            self.task_id, 85, f"Exposed {self.triple_count} triples through a view"
        )
        return True

    def _build_data_relation(self) -> bool:
        """Create ``…_data``; on failure, fail the task and return ``False``."""
        try:
            materialize.apply_data_relation(
                self.source_client,
                self.view_table,
                self.data_table,
                mode="view",
            )
            return True
        except Exception as exc:  # noqa: BLE001
            self.tm.fail_task(
                self.task_id, f"Failed to create the pass-through view: {exc}"
            )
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

    def _link_virtual_entities(self) -> None:
        """Create ``…_virtual`` over the referenced contexts (empty when none).

        ``…_graph`` and ``…_asserted`` read this view, so it always exists. A
        source that was never prepared is left out. A failure here never fails
        the Prepare run: the view stays empty and the attributes are simply absent.
        """
        if not self.virtual_view:
            return
        self.tm.advance_step(self.task_id, "Linking virtual entities...")
        try:
            sources = [s for s in self.virtual_sources if self._source_ready(s)]
            if not sources:
                self.tm.skip_step(self.task_id, "No virtual entities to link")
            materialize.ensure_virtual_view(self.source_client, self.virtual_view, sources)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[DT-DELTA-BUILD %s] virtual view not linked: %s", self.task_id, exc
            )
            materialize.ensure_virtual_placeholder(self.source_client, self.virtual_view)

    def _source_ready(self, source: dict) -> bool:
        """True when both physical relations of a referenced context exist."""
        return materialize.relation_exists(
            self.source_client, source["data_fqn"]
        ) and materialize.relation_exists(self.source_client, source["overrides_fqn"])

    def _ensure_graph_view(self) -> None:
        if not self.graph_view or not self.data_table or not self.overrides_table:
            return
        materialize.ensure_virtual_placeholder(self.source_client, self.virtual_view)
        materialize.ensure_graph_view(
            self.source_client,
            self.graph_view,
            self.data_table,
            self.overrides_table,
            self.virtual_view,
        )
        if self.asserted_view:
            materialize.ensure_asserted_view(
                self.source_client,
                self.asserted_view,
                self.data_table,
                self.overrides_table,
                self.virtual_view,
            )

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
            if status == "success" and folder and version:
                svc._store.stamp_last_build(folder, str(version), now.isoformat())
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[DT-DELTA-BUILD %s] could not record build run: %s",
                self.task_id,
                exc,
            )
