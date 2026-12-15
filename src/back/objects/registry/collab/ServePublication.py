"""The *Serve* half of Publish: persist the target, serve, then flip to PUBLISHED.

:class:`ReviewService` keeps the governance rules (roles, quorum, audit);
this class owns what happens once a version is allowed to go live:

* the chosen serve target (backend + non-secret overrides) is validated and
  persisted with the version;
* ontology-only versions and the in-place Lakehouse backend publish at once;
* Lakebase / Neo4j start an asynchronous Serve and the version only becomes
  PUBLISHED when it succeeds (a failure leaves it IN-REVIEW, sign-offs kept);
* a PUBLISHED version can be re-served from its current Lakehouse graph;
* a context has at most one PUBLISHED version: publishing a new one sends the
  previous one back to DRAFT (done atomically by the registry store).
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

from back.core.errors import (
    AuthorizationError,
    ConflictError,
    InfrastructureError,
    OntoBricksError,
    ValidationError,
)
from back.core.graphdb.engine_config import normalize_sync_refresh
from back.core.graphdb.serve_config import (
    apply_backend_update,
    has_serve_business_rules,
    normalize_domain_backend_info,
    serve_business_rules,
    serve_materialization,
    validate_serve_business_rules,
    validate_serve_config,
)
from back.core.graphdb.serve_state import (
    SERVE_NOT_SERVED,
    SERVE_ONLINE,
    SERVE_SERVING,
    serve_state_from_row,
)
from back.core.graphdb.SearchCachePolicy import SearchCachePolicy
from back.core.logging import get_logger
from back.objects.registry.PublishExclusivity import PublishExclusivity
from back.objects.registry.RegistryService import RegistryService
from back.objects.registry.registry_cache import invalidate_registry_cache
from back.objects.registry.version_lifecycle import (
    STATUS_DRAFT,
    STATUS_IN_REVIEW,
    STATUS_PUBLISHED,
)
from back.objects.session import SessionManager, get_domain

logger = get_logger(__name__)

# ``domain.info`` keys that describe where the graph is built / served from.
_BACKEND_INFO_KEYS = (
    "graph_backend",
    "build_mode",
    "serve_config",
    "neo4j_connection",
    "lakehouse_materialization",
)


class ServePublication:
    """Stateless helpers for the serve step of the review workflow."""

    # ------------------------------------------------------------------
    # Review-detail fields
    # ------------------------------------------------------------------

    @staticmethod
    def _available_business_rules(
        data: Optional[Dict[str, Any]],
        *,
        session_mgr: Optional[SessionManager] = None,
        folder: str = "",
        version: str = "",
        status: str = "",
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Extract Simple (IF-THEN) and Complex (SPARQL) business rules.

        Handles both versioned registry documents (``data["versions"][version]["ontology"]``)
        and flat documents (``data["ontology"]``). For a loaded DRAFT version,
        reads from the active session when it holds *folder*/*version* so unsaved
        local rule edits appear immediately.
        """
        from back.objects.domain.payload import (
            read_if_then_rules,
            version_document_slice,
        )

        doc = data or {}
        versions = doc.get("versions")
        vd = (
            version_document_slice(versions, version)
            if isinstance(versions, dict) and versions
            else {}
        )
        ontology = vd.get("ontology") or doc.get("ontology") or {}
        raw_if_then = read_if_then_rules(ontology, None)
        if not raw_if_then:
            raw_if_then = read_if_then_rules(vd, None) or read_if_then_rules(doc, [])
        raw_sparql = (
            ontology.get("sparql_rules")
            or vd.get("sparql_rules")
            or doc.get("sparql_rules")
            or []
        )

        if session_mgr is not None and str(status or STATUS_DRAFT).upper() == STATUS_DRAFT:
            try:
                domain = get_domain(session_mgr)
                if domain.domain_folder == folder and str(domain.current_version) == str(version):
                    raw_if_then = list(getattr(domain, "if_then_rules", None) or [])
                    sess_ont = getattr(domain, "ontology", None) or {}
                    raw_sparql = list(
                        getattr(domain, "sparql_rules", None)
                        or (sess_ont.get("sparql_rules") if isinstance(sess_ont, dict) else [])
                        or []
                    )
            except Exception as exc:  # noqa: BLE001
                logger.debug("session business rules read skipped: %s", exc)

        if_then: List[Dict[str, Any]] = []
        for rule in raw_if_then or []:
            if not isinstance(rule, dict):
                continue
            name = str(rule.get("name") or "").strip()
            if not name:
                continue
            if_then.append(
                {
                    "name": name,
                    "description": str(rule.get("description") or "").strip(),
                    "enabled": bool(rule.get("enabled", True)),
                }
            )
        sparql: List[Dict[str, Any]] = []
        for rule in raw_sparql or []:
            if not isinstance(rule, dict):
                continue
            name = str(rule.get("name") or "").strip()
            if not name:
                continue
            sparql.append(
                {
                    "name": name,
                    "description": str(rule.get("description") or "").strip(),
                    "enabled": bool(rule.get("enabled", True)),
                }
            )
        try:
            import owlrl as _owlrl  # noqa: F401
            owlrl_available = True
        except (ImportError, ModuleNotFoundError):
            owlrl_available = False
        obj_props = (
            (ontology.get("object_properties") or [])
            if isinstance(ontology, dict)
            else []
        )
        return {
            "if_then": if_then,
            "sparql": sparql,
            "owlrl_available": owlrl_available,
            "object_properties_count": len(obj_props) if isinstance(obj_props, list) else 0,
        }

    @staticmethod
    def detail_fields(
        info: Dict[str, Any],
        status: str,
        folder: str,
        version: str,
        is_builder: bool,
        data: Optional[Dict[str, Any]] = None,
        session_mgr: Optional[SessionManager] = None,
    ) -> Dict[str, Any]:
        """Build mode, serve target, available rules and serve state for the review page."""
        from back.objects.registry.ServeRun import ServeRun

        norm = normalize_domain_backend_info(info)
        state = serve_state_from_row(info, status)
        active = ServeRun.is_active(folder, version)
        serve = {
            "status": state["serve_status"],
            "backend": state["serve_backend"],
            "last_served": state["last_served"],
            "error": state["serve_error"],
            "active": active,
            # TaskManager id of the running Serve: the page reads its progress.
            "task_id": ServeRun.active_task_id(folder, version) if active else "",
            # ``serving`` with no worker means the app restarted mid-Serve.
            "stale": state["serve_status"] == SERVE_SERVING and not active,
        }
        target = norm["serve_config"]["backend"]
        has_graph = norm["build_mode"] != "none" and target != "none"
        return {
            "build_mode": norm["build_mode"],
            "serve_config": norm["serve_config"],
            "serve": serve,
            "available_business_rules": ServePublication._available_business_rules(
                data,
                session_mgr=session_mgr,
                folder=folder,
                version=version,
                status=status,
            ),
            "can_edit_serve_rules": (
                is_builder
                and has_graph
                and serve["status"] != SERVE_SERVING
            ),
            "can_serve_refresh": (
                status == STATUS_PUBLISHED
                and is_builder
                and has_graph
                and serve["status"] != SERVE_SERVING
            ),
        }

    # ------------------------------------------------------------------
    # Publish
    # ------------------------------------------------------------------

    @staticmethod
    def publish(
        request,
        session_mgr: SessionManager,
        settings,
        svc: RegistryService,
        data: Dict[str, Any],
        folder: str,
        version: str,
        *,
        comment: str,
        meta: Dict[str, Any],
        serve_config: Optional[Dict[str, Any]],
        user_role: str,
        user_domain_role: str,
    ) -> Dict[str, Any]:
        """Persist the target, then publish now or after an asynchronous Serve.

        Publishing replaces the context's current PUBLISHED version (it goes
        back to DRAFT), so it is refused while that version is being served.
        """
        from back.objects.registry.ServeRun import ServeRun
        from back.objects.registry.collab.ReviewService import (
            ACTION_COMMENTED,
            ReviewService,
        )

        for other in PublishExclusivity.others(svc, folder, version):
            if ServeRun.is_active(folder, other):
                raise ConflictError(
                    f"A Serve is running for the published version {other}; "
                    "wait for it to finish before publishing this one"
                )

        build_mode, backend, overrides = ServePublication.persist_target(
            svc, session_mgr, folder, version, data, serve_config
        )
        info_cfg = data.get("info") or {}
        business_rules = serve_business_rules(
            normalize_domain_backend_info(info_cfg)["serve_config"]
        )
        meta = {**meta, "serve_backend": backend}
        email = ReviewService._email(request)

        stamped_backend = "none" if build_mode == "none" else backend

        def _finish(result: Optional[Dict[str, Any]] = None) -> None:
            ServePublication.complete_publish(
                svc, session_mgr, folder, version, email, comment, stamped_backend,
                {**meta, **({"serve": result} if result else {})},
                stamp_online=result is None,
            )

        def _detail() -> Dict[str, Any]:
            return ReviewService.review_detail(
                request, session_mgr, settings, folder, version,
                user_role=user_role, user_domain_role=user_domain_role,
            )

        if not ServePublication.needs_serve_run(
            info_cfg, build_mode, backend, overrides, business_rules=business_rules
        ):
            _finish()
            return _detail()

        def _failed(exc: Exception) -> None:
            # The version stays IN-REVIEW and no PUBLISHED event is written, so the
            # publisher's comment would be lost: keep it, then record the failure.
            if comment:
                svc.record_review_event(
                    folder, version, email, ACTION_COMMENTED, comment=comment
                )
            svc.record_review_event(
                folder, version, email, ACTION_COMMENTED,
                comment=f"Serve to {backend} failed: {exc}",
            )

        task_id = ServePublication.start(
            svc, session_mgr, settings, folder, version, backend, overrides,
            business_rules=business_rules,
            on_success=_finish,
            on_failure=_failed,
        )
        detail = _detail()
        detail["serve_task_id"] = task_id
        return detail

    @staticmethod
    def needs_serve_run(
        info: Dict[str, Any],
        build_mode: str,
        backend: str,
        overrides: Dict[str, Any],
        business_rules: Optional[Dict[str, List[str]]] = None,
    ) -> bool:
        """Whether publishing must run an asynchronous Serve first.

        Lakebase / Neo4j always project the graph. The in-place Lakehouse
        backend needs a run to copy the graph into a Delta table, apply
        selected business rules, or build the search-cache companions; a
        virtual, rule-less, cache-less Lakehouse serve is just a status flip.
        """
        if build_mode == "none" or backend == "none":
            return False
        if backend != "lakehouse":
            return True
        if serve_materialization({"overrides": overrides}) == "table":
            return True
        if has_serve_business_rules({"business_rules": business_rules}):
            return True
        raw = (overrides or {}).get("search_cache")
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            raw = info.get("graph_cache_enabled")
        return SearchCachePolicy.normalize_graph_cache_enabled(raw)

    @staticmethod
    def update_serve_rules_action(
        request,
        session_mgr: SessionManager,
        settings,
        folder: str,
        version: str,
        *,
        business_rules: Dict[str, Any],
        user_role: str,
        user_domain_role: str,
    ) -> Dict[str, Any]:
        """Persist the selected serve business rules on DRAFT / IN-REVIEW / PUBLISHED."""
        from back.objects.registry.collab.ReviewService import ReviewService

        if not ReviewService._is_builder(user_role, user_domain_role):
            raise AuthorizationError(
                "Only an administrator or builder can configure serve business rules"
            )
        svc, _, data = ReviewService._load(session_mgr, settings, folder, version)
        cleaned = ServePublication.update_serve_rules(
            svc, session_mgr, folder, version, data, business_rules
        )
        return {"success": True, "business_rules": cleaned}

    @staticmethod
    def update_serve_rules(
        svc: RegistryService,
        session_mgr: SessionManager,
        folder: str,
        version: str,
        data: Dict[str, Any],
        business_rules: Dict[str, Any],
    ) -> Dict[str, List[str]]:
        """Validate and persist ``serve_config.business_rules`` on *version*."""
        from back.objects.registry.ServeRun import ServeRun

        if ServeRun.is_active(folder, version):
            raise ConflictError(
                "A Serve is running for this version; wait for it to finish"
            )
        info = data.setdefault("info", {})
        norm = normalize_domain_backend_info(info)
        if norm["build_mode"] == "none" or norm["serve_config"]["backend"] == "none":
            raise ValidationError("An ontology-only version has no graph to serve")
        cleaned = validate_serve_business_rules(business_rules)
        updated_cfg = {
            "backend": norm["serve_config"]["backend"],
            "overrides": dict(norm["serve_config"].get("overrides") or {}),
            "business_rules": cleaned,
        }
        ServePublication.persist_target(
            svc, session_mgr, folder, version, data, updated_cfg
        )
        return cleaned

    @staticmethod
    def refresh(
        request,
        session_mgr: SessionManager,
        settings,
        svc: RegistryService,
        info: Dict[str, Any],
        folder: str,
        version: str,
        *,
        user_role: str,
        user_domain_role: str,
        data: Optional[Dict[str, Any]] = None,
        business_rules: Optional[Dict[str, Any]] = None,
        sync_refresh: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Re-serve a PUBLISHED version; a failure keeps the old data online.

        *sync_refresh* (``auto`` / ``incremental`` / ``full``) applies to this
        Serve only and matters only for an incremental Lakebase synced table.
        """
        from back.objects.registry.collab.ReviewService import ReviewService

        status = (info.get("status") or STATUS_DRAFT).upper()
        if not ReviewService._is_builder(user_role, user_domain_role):
            raise AuthorizationError("Only an administrator or builder can refresh a serve")
        if status != STATUS_PUBLISHED:
            raise ConflictError(f"Version is {status}, expected PUBLISHED")
        if business_rules is not None and data is not None:
            ServePublication.update_serve_rules(
                svc, session_mgr, folder, version, data, business_rules
            )
            info = data.get("info") or info
        norm = normalize_domain_backend_info(info)
        cfg = norm["serve_config"]
        if norm["build_mode"] == "none" or cfg["backend"] == "none":
            raise ValidationError("This version has no graph to serve")

        email = ReviewService._email(request)

        def _on_refresh_success(result: Dict[str, Any]) -> None:
            from back.objects.registry.collab.ReviewService import ACTION_COMMENTED

            rules = (result or {}).get("rules") or {}
            inferred = int(rules.get("inferred_count") or 0)
            removed = int(rules.get("removed_count") or 0)
            selected = int(rules.get("rules_selected") or 0)
            summary = f"Serve refreshed on {cfg['backend']}"
            if selected:
                summary += f" ({selected} rule(s): +{inferred} inferred, -{removed} removed)"
            svc.record_review_event(
                folder,
                version,
                email,
                ACTION_COMMENTED,
                comment=summary,
                meta={"serve_backend": cfg["backend"], "serve": result},
            )

        overrides = dict(cfg.get("overrides") or {})
        if sync_refresh is not None:
            overrides["sync_refresh"] = normalize_sync_refresh(sync_refresh)
        task_id = ServePublication.start(
            svc, session_mgr, settings, folder, version, cfg["backend"],
            overrides,
            business_rules=serve_business_rules(cfg),
            on_success=_on_refresh_success,
            refresh=True,
        )
        detail = ReviewService.review_detail(
            request, session_mgr, settings, folder, version,
            user_role=user_role, user_domain_role=user_domain_role,
        )
        detail["serve_task_id"] = task_id
        return detail

    @staticmethod
    def refresh_plan(
        session_mgr: SessionManager,
        settings,
        folder: str,
        version: str,
        *,
        user_role: str,
        user_domain_role: str,
    ) -> Dict[str, Any]:
        """What a Refresh serve of the loaded version would sync.

        ``incremental`` is True only for a Lakebase target synced in
        ``triggered`` mode; the UI then offers the refresh choice. Another
        version than the loaded one reports ``incremental: False`` (the Serve
        page only refreshes the loaded version).
        """
        from back.core.graphdb.serve import ServePipeline
        from back.core.helpers import get_databricks_host_and_token
        from back.objects.digitaltwin.models import DomainSnapshot
        from back.objects.registry.collab.ReviewService import ReviewService

        if not ReviewService._is_builder(user_role, user_domain_role):
            raise AuthorizationError("Only an administrator or builder can refresh a serve")
        _, info, _ = ReviewService._load(session_mgr, settings, folder, version)
        cfg = normalize_domain_backend_info(info)["serve_config"]
        domain = get_domain(session_mgr)
        loaded = (
            (getattr(domain, "domain_folder", "") or "") == folder
            and str(getattr(domain, "current_version", "") or "") == str(version)
        )
        if cfg["backend"] != "lakebase" or not loaded:
            return {"success": True, "incremental": False}
        host, token = get_databricks_host_and_token(domain, settings)
        snapshot = DomainSnapshot(domain, host=host, token=token)
        plan = ServePipeline(
            snapshot,
            settings,
            backend="lakebase",
            overrides=dict(cfg.get("overrides") or {}),
        ).refresh_plan()
        return {"success": True, **plan}

    @staticmethod
    def save_unsaved_session(
        actor_email: str, session_mgr: SessionManager, settings, folder: str, version: str
    ) -> bool:
        """Save the loaded session's unsaved ontology / mapping edits of *version*.

        Submitting freezes the registry copy (IN-REVIEW is read-only) and the
        next reload replaces the session with it, so edits that only exist in
        the session (bridges, class changes, ...) would silently be lost.
        Returns ``True`` when the session was saved, in which case the caller
        must re-read the version.
        """
        domain = get_domain(session_mgr)
        if (domain.domain_folder or "") != folder or str(domain.current_version) != str(version):
            return False
        if not (domain.ontology_changed or domain.assignment_changed):
            return False
        from back.objects.domain.Domain import Domain

        Domain(domain, settings).save_domain_to_uc(
            RegistryService.from_context(domain, settings), actor_email=actor_email
        )
        return True

    @staticmethod
    def overlay_session(
        session_mgr: SessionManager, folder: str, version: str, info: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Overlay the loaded session's backend settings on a DRAFT version's *info*.

        The Context Backend page's **Apply** updates the session only; the
        registry copy changes at the next Save. Without this overlay the
        review page would keep showing the previously saved backend. Only the
        loaded DRAFT version is overlaid: IN-REVIEW / PUBLISHED versions are
        not editable, so the registry stays the source of truth for them.
        """
        if str(info.get("status") or STATUS_DRAFT).upper() != STATUS_DRAFT:
            return info
        merged = {**info, **ServePublication._session_backend(session_mgr, folder, version)}
        if not merged.get("last_build"):
            try:
                domain = get_domain(session_mgr)
                if (
                    domain.domain_folder == folder
                    and str(domain.current_version) == str(version)
                    and isinstance(domain.last_build, str)
                    and domain.last_build
                ):
                    merged["last_build"] = domain.last_build
            except Exception as exc:  # noqa: BLE001
                logger.debug("session last_build read skipped: %s", exc)
        return merged

    @staticmethod
    def _session_backend(
        session_mgr: SessionManager, folder: str, version: str
    ) -> Dict[str, Any]:
        """Backend keys of the loaded session when it holds *folder*/*version*."""
        try:
            domain = get_domain(session_mgr)
            if domain.domain_folder != folder or str(domain.current_version) != str(version):
                return {}
            session_info = domain.info or {}
        except Exception as exc:  # noqa: BLE001
            logger.debug("session backend read skipped: %s", exc)
            return {}
        return {
            key: session_info[key]
            for key in _BACKEND_INFO_KEYS
            if key in session_info
        }

    @staticmethod
    def persist_session(
        svc: RegistryService,
        session_mgr: SessionManager,
        folder: str,
        version: str,
        data: Dict[str, Any],
    ) -> None:
        """Write the applied-but-unsaved backend of a DRAFT into the registry.

        Submitting freezes the version, so the backend the author configured
        (and the review page showed) must be what the registry stores, never
        the older saved one. Only the backend keys are written; the rest of
        the version document is left as read.
        """
        overlay = ServePublication._session_backend(session_mgr, folder, version)
        info = data.setdefault("info", {})
        if not overlay or all(info.get(k) == v for k, v in overlay.items()):
            return
        info.update(overlay)
        ok, msg = svc.write_version(folder, version, data)
        if not ok:
            raise InfrastructureError(
                "Failed to persist the context backend", detail=msg
            )

    @staticmethod
    def persist_target(
        svc: RegistryService,
        session_mgr: SessionManager,
        folder: str,
        version: str,
        data: Dict[str, Any],
        serve_config: Optional[Dict[str, Any]],
    ) -> Tuple[str, str, Dict[str, Any]]:
        """Validate + persist the chosen serve target; return what to serve.

        Returns ``(build_mode, backend, overrides)``. Without *serve_config*
        the version's stored target is used unchanged.
        """
        info = data.setdefault("info", {})
        if serve_config is not None:
            apply_backend_update(info, {"serve_config": serve_config})
            ok, msg = svc._store.write_version(folder, version, data)
            if not ok:
                raise InfrastructureError(
                    "Failed to persist the serve target", detail=msg
                )
            invalidate_registry_cache()
            try:
                domain = get_domain(session_mgr)
                if domain.domain_folder == folder and str(domain.current_version) == str(version):
                    apply_backend_update(domain.info, {"serve_config": serve_config})
                    domain.save()
            except Exception as exc:  # noqa: BLE001
                logger.debug("session serve-target sync skipped: %s", exc)
        norm = normalize_domain_backend_info(info)
        cfg = norm["serve_config"]
        return norm["build_mode"], cfg["backend"], dict(cfg.get("overrides") or {})

    @staticmethod
    def complete_publish(
        svc: RegistryService,
        session_mgr: SessionManager,
        folder: str,
        version: str,
        email: str,
        comment: str,
        backend: str,
        meta: Dict[str, Any],
        *,
        stamp_online: bool,
    ) -> None:
        """Flip to PUBLISHED, record the audit event (and stamp in-place serves)."""
        from back.objects.registry.ServeRun import ServeRun
        from back.objects.registry.collab.ReviewService import (
            ACTION_PUBLISHED,
            ReviewService,
        )

        if stamp_online and backend != "none":
            ServeRun.stamp(
                svc, folder, version, SERVE_ONLINE, backend=backend,
                last_served=datetime.now(timezone.utc).isoformat(), error="",
            )
        # Publishing is exclusive: the registry demotes the previous PUBLISHED
        # version(s) to DRAFT; mirror that on the loaded session domain.
        superseded = PublishExclusivity.others(svc, folder, version)
        ReviewService._set_status(svc, session_mgr, folder, version, STATUS_PUBLISHED)
        for old in superseded:
            ReviewService._sync_session_status(session_mgr, folder, old, STATUS_DRAFT)
        svc.record_review_event(
            folder,
            version,
            email,
            ACTION_PUBLISHED,
            from_status=STATUS_IN_REVIEW,
            to_status=STATUS_PUBLISHED,
            comment=comment,
            meta={**meta, "superseded": superseded} if superseded else meta,
        )

    @staticmethod
    def start(
        svc: RegistryService,
        session_mgr: SessionManager,
        settings,
        folder: str,
        version: str,
        backend: str,
        overrides: Dict[str, Any],
        *,
        business_rules: Optional[Dict[str, List[str]]] = None,
        on_success=None,
        on_failure=None,
        refresh: bool = False,
    ) -> str:
        """Kick off the asynchronous Serve; returns the TaskManager task id."""
        from back.core.helpers import get_databricks_host_and_token
        from back.objects.registry.ServeRun import ServeRun

        host, token = get_databricks_host_and_token(get_domain(session_mgr), settings)
        if not host or not token:
            raise InfrastructureError("Databricks host/token not available")
        return ServeRun.start_async(
            folder=folder,
            version=version,
            settings=settings,
            registry_cfg=svc.cfg.as_dict(),
            host=host,
            token=token,
            backend=backend,
            overrides=overrides,
            business_rules=business_rules,
            refresh=refresh,
            on_success=on_success,
            on_failure=on_failure,
        )

    # ------------------------------------------------------------------
    # Reopen
    # ------------------------------------------------------------------

    @staticmethod
    def on_reopen(
        svc: RegistryService,
        session_mgr: SessionManager,
        settings,
        folder: str,
        version: str,
        info: Dict[str, Any],
        drop_served: bool,
    ) -> None:
        """Reset the serve state when a version goes back to DRAFT.

        With *drop_served* the version's graph is also removed from its
        external serve store (best effort). A running Serve blocks the reopen.
        """
        from back.objects.registry.ServeRun import ServeRun

        if ServeRun.is_active(folder, version):
            raise ConflictError("A Serve is running for this version; wait for it to finish")
        if drop_served:
            ServePublication._drop_served(svc, session_mgr, settings, folder, version, info)
        state = serve_state_from_row(info, STATUS_PUBLISHED)
        if state["serve_status"] != SERVE_NOT_SERVED:
            ServeRun.stamp(svc, folder, version, SERVE_NOT_SERVED, error="")

    @staticmethod
    def _drop_served(
        svc: RegistryService,
        session_mgr: SessionManager,
        settings,
        folder: str,
        version: str,
        info: Dict[str, Any],
    ) -> None:
        """Remove the version's graph from its Lakebase / Neo4j serve store."""
        from back.core.graphdb.GraphDBFactory import GraphDBFactory
        from back.core.helpers import effective_graph_name, get_databricks_host_and_token
        from back.objects.digitaltwin.models import DomainSnapshot
        from back.objects.registry.schedule.TaskContext import load_domain_headless

        backend = normalize_domain_backend_info(info)["serve_config"]["backend"]
        if backend not in ("lakebase", "neo4j"):
            return
        try:
            host, token = get_databricks_host_and_token(get_domain(session_mgr), settings)
            domain, _ = load_domain_headless(svc, folder, version, host, svc.cfg.as_dict())
            snap = DomainSnapshot(domain, host=host, token=token)
            store = GraphDBFactory().get_serve_store(snap, settings)
            if store is not None:
                store.drop_table(effective_graph_name(snap))
        except Exception as exc:  # noqa: BLE001
            logger.warning("Dropping served %s graph of %s/%s failed: %s", backend, folder, version, exc)

    # ------------------------------------------------------------------
    # Test target
    # ------------------------------------------------------------------

    @staticmethod
    def test_target(
        session_mgr: SessionManager, settings, serve_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Check that a serve target (with its overrides) is reachable.

        Validates the config (secrets, unknown keys, Neo4j connection) and,
        for Lakebase / Neo4j, opens a short connection. An unreachable target
        returns ``{ok: False, error}`` for the UI instead of raising.
        """
        cfg = validate_serve_config(serve_config or {})
        backend, overrides = cfg["backend"], cfg["overrides"]
        if backend in ("lakehouse", "none"):
            note = (
                "Served in place from the Lakehouse graph."
                if backend == "lakehouse"
                else "Nothing to serve (ontology-only)."
            )
            return {"success": True, "ok": True, "backend": backend, "message": note}
        try:
            if backend == "neo4j":
                ServePublication._probe_neo4j(session_mgr, settings, overrides)
            else:
                ServePublication._probe_lakebase(session_mgr, settings, overrides)
        except OntoBricksError as exc:
            return {"success": True, "ok": False, "backend": backend, "error": str(exc)}
        except Exception as exc:  # noqa: BLE001
            logger.warning("test_target(%s) failed: %s", backend, exc)
            return {"success": True, "ok": False, "backend": backend, "error": str(exc)}
        return {"success": True, "ok": True, "backend": backend, "message": "Reachable."}

    @staticmethod
    def _probe_neo4j(session_mgr, settings, overrides: Dict[str, Any]) -> None:
        from back.objects.domain.settings.SettingsService import SettingsService

        conn, _ = SettingsService._neo4j_connection_from_config(
            session_mgr, settings, connection_name=str(overrides.get("connection") or "")
        )
        try:
            conn.get_driver().verify_connectivity()
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    @staticmethod
    def _probe_lakebase(session_mgr, settings, overrides: Dict[str, Any]) -> None:
        from back.core.graphdb.GraphDBFactory import GraphDBFactory
        from back.core.graphdb.engine_config import apply_serve_overrides

        domain = get_domain(session_mgr)
        factory = GraphDBFactory()
        section = apply_serve_overrides(
            "lakebase",
            factory._resolve_graph_engine_config(domain, settings) or {},
            overrides,
        )
        store = factory._create_lakebase(
            SimpleNamespace(info=dict(getattr(domain, "info", {}) or {})),
            settings,
            engine_config=section,
        )
        if store is None:
            raise InfrastructureError("Lakebase is not configured (Settings → Back end)")
        store.execute_query("SELECT 1 AS ok")
