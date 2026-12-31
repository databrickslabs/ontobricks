"""Build the parent and candidate arms of one Evolve run into run-owned graphs.

Each arm is a session-free ``DomainSession`` made from a deep copy of the
parent version document (the candidate arm with the run's candidate
ontology and assignment swapped in). Its display name is rewritten to
``<name>__evo<run8><p|c>`` so every relation the Delta build derives from
the name (``triplestore_<safe>_V<n>``, ``…_data``, ``…_inferred``,
``…_graph``, search companions) and the process-wide GraphQL schema cache
key belong to the run, never to the parent domain.

Builds run on the Build warehouse in materialized mode with build history
switched off, so the parent version's ``build_runs`` and ``last_build`` are
never written. Nothing here calls ``DomainSession.save`` against a real
session or writes a registry version.
"""

from __future__ import annotations

import copy
import re
from typing import Any, Callable, Dict, List, Optional

from back.core.errors import InfrastructureError, ValidationError
from back.core.logging import get_logger
from back.objects.ontology.evolution.CandidateFactory import CandidateFactory

logger = get_logger(__name__)

ARMS = ("parent", "candidate")
_OWNED_LEAF = re.compile(
    r"triplestore_[a-z0-9_]+__evo[0-9a-f]{8}[pc]_v[0-9]+"
    r"(?:_(?:data|inferred|overrides|asserted|graph))?"
)
_BUILD_KEYS = (
    "graph_view",
    "asserted_view",
    "view_table",
    "overrides_table",
    "inferred_table",
    "data_table",
)
_TABLE_SUFFIXES = ("_data", "_inferred", "_overrides")


class CandidateBuilder:
    """Create, build and drop the two run-owned arm graphs."""

    def __init__(
        self,
        settings: Any,
        session_settings: Dict[str, Any],
        *,
        task_manager: Any = None,
        builder_factory: Optional[Callable[[Any], Any]] = None,
    ):
        self._settings = settings
        self._session_settings = copy.deepcopy(session_settings or {})
        self._tm = task_manager
        self._builder_factory = builder_factory

    # -- arm domains ----------------------------------------------------

    @staticmethod
    def arm_name(name: str, run_id: str, arm: str) -> str:
        if arm not in ARMS:
            raise ValidationError(f"Unknown arm '{arm}'")
        return f"{name}__evo{run_id[:8]}{arm[0]}"

    def arm_domain(
        self, document: Dict[str, Any], run: Dict[str, Any], arm: str, folder: str
    ):
        """A fresh, isolated domain for *arm*; the parent document is not mutated."""
        domain = CandidateFactory.session_for(document, run["parent_version"])
        if arm == "candidate":
            candidate = run.get("candidate") or {}
            if not candidate.get("ontology"):
                raise ValidationError("The run has no candidate to build")
            domain._data["ontology"] = copy.deepcopy(candidate["ontology"])
            domain._data["assignment"] = copy.deepcopy(candidate["assignment"])
        name = domain.info.get("name") or folder
        domain.info["name"] = self.arm_name(name, run["id"], arm)
        domain.info["lakehouse_materialization"] = "table"
        # Arms are read through the plain graph view; search companions would
        # be extra run-owned tables to build and drop for no benefit.
        domain.info["graph_cache_enabled"] = False
        domain._data["settings"] = copy.deepcopy(self._session_settings)
        domain.domain_folder = folder
        domain.clear_generated_content()
        domain.ensure_generated_content()
        return domain

    @staticmethod
    def require_delta_backend(domain: Any) -> None:
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        # Every version builds on the Lakehouse; only an ontology-only one
        # (build mode ``none``) has no graph to evaluate against.
        if GraphDBFactory.resolve_build_mode(domain) == "none":
            raise ValidationError(
                "Ontology Evaluate needs a Lakehouse graph; this version is "
                "ontology-only (build mode 'none')",
                detail="none",
            )

    # -- build ----------------------------------------------------------

    def _builder(self, domain: Any):
        if self._builder_factory is not None:
            return self._builder_factory(domain)
        from back.core.graphdb.GraphDBFactory import GraphDBFactory

        return GraphDBFactory.get_builder(domain, self._settings, engine="delta")

    def _task_manager(self):
        if self._tm is None:
            from back.core.task_manager import get_task_manager

            self._tm = get_task_manager()
        return self._tm

    def relations(self, domain: Any, arm: str) -> Dict[str, Any]:
        """The run-owned relations an arm build creates, known before it starts."""
        self.require_delta_backend(domain)
        builder = self._builder(domain)
        data_table = builder.data_table_fqn()
        view_table = data_table[: -len("_data")] if data_table else ""
        if len(view_table.split(".")) != 3 or not self.is_owned(data_table):
            raise ValidationError(
                "Could not derive a run-owned graph location", detail=data_table
            )
        planned = {
            "arm": arm,
            "view_table": view_table,
            "data_table": data_table,
            "inferred_table": builder.inferred_table_fqn(),
            "graph_view": builder.graph_view_fqn(),
        }
        if hasattr(builder, "overrides_fqn"):
            planned["overrides_table"] = builder.overrides_fqn()
        if hasattr(builder, "asserted_view_fqn"):
            planned["asserted_view"] = builder.asserted_view_fqn()
        return planned

    def build(self, domain: Any, run_id: str, arm: str) -> Dict[str, Any]:
        """Materialize *domain*'s graph; returns relation names and triple count."""
        from back.core.helpers.DatabricksHelpers import DatabricksHelpers
        from back.objects.digitaltwin.models import DomainSnapshot
        from shared.config.constants import DEFAULT_BASE_URI

        planned = self.relations(domain, arm)
        builder = self._builder(domain)
        view_table, data_table = planned["view_table"], planned["data_table"]
        r2rml = domain.get_r2rml()
        if not r2rml:
            raise ValidationError("The arm has no R2RML mapping to build")
        host, token, warehouse_id = DatabricksHelpers.get_triplestore_sql_credentials(
            domain, self._settings
        )
        tm = self._task_manager()
        task = tm.create_task(
            name=f"Evolve {run_id}: {arm} graph",
            task_type="evolution_arm_build",
            steps=builder.build_steps("table"),
        )
        builder.run_triplestore_build(
            tm=tm,
            task_id=task.id,
            domain_snap=DomainSnapshot(domain),
            host=host,
            token=token,
            warehouse_id=warehouse_id,
            view_table=view_table,
            data_table=data_table,
            r2rml_content=r2rml,
            mapping_config=domain.assignment,
            ontology_config=domain.ontology,
            base_uri=domain.ontology.get("base_uri", DEFAULT_BASE_URI),
            build_kind="evolution",
            record_history=False,
        )
        done = tm.get_task(task.id)
        status = getattr(getattr(done, "status", None), "value", "")
        result = getattr(done, "result", None) or {}
        if status != "completed" or not int(result.get("triple_count") or 0):
            raise InfrastructureError(
                f"The {arm} graph build did not produce triples",
                detail=getattr(done, "error", "") or getattr(done, "message", ""),
            )
        return {
            **planned,
            "task_id": task.id,
            "triple_count": int(result["triple_count"]),
        }

    # -- cleanup --------------------------------------------------------

    @staticmethod
    def _split_fqn(fqn: str) -> Optional[tuple[str, str, str]]:
        parts = [p.strip("`").strip() for p in str(fqn or "").split(".")]
        if len(parts) != 3 or not all(parts):
            return None
        return parts[0].lower(), parts[1].lower(), parts[2].lower()

    @staticmethod
    def is_owned(
        fqn: str, *, expected_namespace: Optional[tuple[str, str]] = None
    ) -> bool:
        """True only for relations named by an Evolve arm in *expected_namespace*."""
        parts = CandidateBuilder._split_fqn(fqn)
        if parts is None:
            return False
        cat, sch, leaf = parts
        if expected_namespace is not None:
            exp_cat = str(expected_namespace[0]).strip("`").strip().lower()
            exp_sch = str(expected_namespace[1]).strip("`").strip().lower()
            if (cat, sch) != (exp_cat, exp_sch):
                return False
        return bool(_OWNED_LEAF.fullmatch(leaf))

    @staticmethod
    def owned_relations(
        manifest_builds: List[Dict[str, Any]],
        *,
        expected_namespace: Optional[tuple[str, str]] = None,
    ) -> List[str]:
        names = []
        for build in manifest_builds or []:
            candidates = [build.get(key) or "" for key in _BUILD_KEYS]
            # Recover 0.10.0 companions for older manifests that only stored view_table.
            view_table = build.get("view_table") or ""
            if view_table and CandidateBuilder.is_owned(
                view_table, expected_namespace=expected_namespace
            ):
                if not build.get("asserted_view"):
                    candidates.append(f"{view_table}_asserted")
                if not build.get("overrides_table"):
                    candidates.append(f"{view_table}_overrides")
            for fqn in candidates:
                if (
                    fqn
                    and CandidateBuilder.is_owned(
                        fqn, expected_namespace=expected_namespace
                    )
                    and fqn not in names
                ):
                    names.append(fqn)
        return names

    def _expected_namespace(
        self, domain: Any, builder: Any
    ) -> Optional[tuple[str, str]]:
        """Derive ``(catalog, schema)`` where this domain's arm graphs live."""
        try:
            ref = builder.data_table_fqn()
        except Exception:  # noqa: BLE001
            ref = ""
        parts = self._split_fqn(ref)
        if parts is not None:
            return parts[0], parts[1]
        delta = getattr(domain, "delta", None) or {}
        reg = self._session_settings.get("registry") or {}
        cat = (
            delta.get("catalog")
            or reg.get("catalog")
            or getattr(self._settings, "registry_catalog", "")
            or ""
        )
        sch = (
            delta.get("schema")
            or reg.get("schema")
            or getattr(self._settings, "registry_schema", "")
            or ""
        )
        return (str(cat), str(sch)) if (cat and sch) else None

    def drop_manifest(
        self, domain: Any, manifest_builds: List[Dict[str, Any]]
    ) -> tuple[List[str], List[str]]:
        """Drop run-owned relations matching this domain's catalog/schema.

        Returns ``(dropped, remaining)``; ``remaining`` is non-empty when any
        owned relation could not be dropped or the namespace could not be verified.
        """
        any_owned = self.owned_relations(manifest_builds)
        if not any_owned:
            return [], []
        builder = self._builder(domain)
        ns = self._expected_namespace(domain, builder)
        if ns is None:
            logger.warning(
                "Evolve cleanup refused: could not verify catalog/schema for %d relation(s)",
                len(any_owned),
            )
            return [], any_owned
        targets = self.owned_relations(manifest_builds, expected_namespace=ns)
        skipped = [fqn for fqn in any_owned if fqn not in targets]
        if skipped:
            logger.warning(
                "Evolve cleanup skipped %d relation(s) outside %s.%s: %s",
                len(skipped),
                ns[0],
                ns[1],
                ", ".join(skipped[:5]),
            )
        dropped: List[str] = []
        remaining: List[str] = list(skipped)
        for fqn in targets:
            kind = "table" if fqn.lower().endswith(_TABLE_SUFFIXES) else "view"
            try:
                builder.drop_relation(fqn, kind=kind, strict=True)
                dropped.append(fqn)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Evolve cleanup could not drop %s: %s", fqn, exc)
                remaining.append(fqn)
        return dropped, remaining

    def drop(self, domain: Any, manifest_builds: List[Dict[str, Any]]) -> List[str]:
        """Drop the run-owned relations recorded in the manifest; returns what was dropped."""
        dropped, _remaining = self.drop_manifest(domain, manifest_builds)
        return dropped
