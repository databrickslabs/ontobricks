"""Registry domain listing, version lifecycle, and per-domain role.

Extracted from :class:`SettingsService` (Fowler Extract Class).
``SettingsService`` keeps one-line delegators for callers.
"""

from __future__ import annotations

import copy
import importlib
import re
from contextlib import nullcontext
from typing import Any, Dict

from back.core.databricks.request_identity import get_request_identity
from back.core.errors import (
    ConflictError,
    InfrastructureError,
    NotFoundError,
    OntoBricksError,
    ValidationError,
)
from shared.config.settings import Settings
from back.core.logging import get_logger
from back.objects.registry.PublishExclusivity import PublishExclusivity
from back.objects.registry.gitsync.GitHubConfig import GitHubConfig
from back.objects.registry.gitsync.GitHubMirror import github_mirror
from back.objects.session import SessionManager

# Package ``__init__`` binds ``SettingsService`` as the class, which shadows
# the submodule. Tests patch that module's globals (``get_domain``,
# ``RegistryService``, cache helpers).
_ss = importlib.import_module("back.objects.domain.settings.SettingsService")

logger = get_logger(__name__)


class RegistryDomainSettings:
    """Settings → Registry: domains, versions, bridges, and target-domain role."""

    @staticmethod
    def _github_enabled(svc) -> bool:
        return GitHubConfig.ready_for(svc.store)

    @staticmethod
    def _delete_github_mirror(
        folder: str,
        session_mgr: SessionManager,
        settings: Settings,
        *,
        delete_github: bool,
    ) -> None:
        if not delete_github:
            return
        from back.objects.domain.settings.GitHubSettings import GitHubSettings

        GitHubSettings.delete_mirrored_domain(
            folder,
            session_mgr,
            settings,
            actor=get_request_identity().email,
        )

    @staticmethod
    def list_registry_domains_result(
        session_mgr: SessionManager,
        settings: Settings,
        *,
        user_role: str = "",
    ) -> Dict[str, Any]:
        try:
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            ok, result, msg = svc.list_domain_details_cached()
            if not ok:
                raise InfrastructureError("Failed to list registry contexts", detail=msg)
            result = copy.deepcopy(result)
            loaded_folder = str(domain.domain_folder or "")
            loaded_version = str(domain.current_version or "")
            for item in result:
                versions = item.get("versions", []) or []
                latest = str(versions[0].get("version", "")) if versions else ""
                for version_data in versions:
                    version = str(version_data.get("version", ""))
                    deletion = _ss.version_deletion_capability(
                        user_role=user_role,
                        status=version_data.get("status", "DRAFT"),
                        is_loaded=(
                            loaded_folder == item.get("name")
                            and loaded_version == version
                        ),
                        is_latest=version == latest,
                        version_count=len(versions),
                    )
                    version_data.update(deletion)
            return {
                "success": True,
                "domains": result,
                "github_enabled": RegistryDomainSettings._github_enabled(svc),
            }
        except OntoBricksError:
            raise
        except Exception as e:
            logger.exception("List registry domains failed: %s", e)
            raise InfrastructureError(
                "Failed to list registry contexts", detail=str(e)
            ) from e

    @staticmethod
    def list_registry_bridges_result(
        session_mgr: SessionManager,
        settings: Settings,
        *,
        published_only: bool = False,
    ) -> Dict[str, Any]:
        """Return all bridges across every domain in the registry."""
        try:
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            ok, result, msg = (
                svc.list_all_bridges(published_only=True)
                if published_only
                else svc.list_all_bridges()
            )
            if not ok:
                raise InfrastructureError("Failed to list registry bridges", detail=msg)
            return {"success": True, "domains": result}
        except OntoBricksError:
            raise
        except Exception as e:
            logger.exception("List registry bridges failed: %s", e)
            raise InfrastructureError(
                "Failed to list registry bridges", detail=str(e)
            ) from e

    @staticmethod
    def list_domain_graph_objects_result(
        domain_name: str,
        session_mgr: SessionManager,
        settings: Settings,
        *,
        version: str = "",
    ) -> Dict[str, Any]:
        """List Unity Catalog graph objects (triplestore + analytics) for a context or version."""
        from back.objects.domain.settings.graphengine.GraphEngineSettings import (
            GraphEngineSettings,
            _delta_health_probe,
        )

        domain_obj, _host, _token, registry_cfg = _ss.SettingsService._resolve_context(
            session_mgr, settings
        )
        reg = registry_cfg if isinstance(registry_cfg, dict) else {}
        catalog = (reg.get("catalog") or "").strip()
        schema = (reg.get("schema") or "").strip()
        if not catalog or not schema:
            return {"success": True, "objects": []}

        probe = _delta_health_probe(settings)
        # Object keys are ``<folder>_<version>``. Match the whole key: a prefix
        # test would also select contexts whose name starts the same way.
        folder = _ss.sanitize_domain_folder(domain_name)
        version_clean = str(version or "").strip()
        key_pattern = re.compile(
            rf"{re.escape(folder)}_"
            + (re.escape(version_clean) if version_clean else r"\d+(?:\.\d+)*"),
            re.IGNORECASE,
        )

        def _matches(key: str) -> bool:
            return bool(key and key_pattern.fullmatch(key))

        raw_tables = probe.fetch_schema_tables(catalog, schema)
        objects: list[Dict[str, Any]] = []
        seen: set[str] = set()

        groups = probe.group_triplestore_objects(raw_tables, catalog, schema)
        for grp in sorted(groups.values(), key=lambda g: g["base"]):
            if not _matches(probe.domain_match_key(grp["base"])):
                continue
            for item in grp["sorted_items"]:
                fn = item["full_name"]
                if fn not in seen:
                    seen.add(fn)
                    objects.append(
                        {
                            "kind": item["kind"],
                            "name": item["name"],
                            "full_name": fn,
                        }
                    )

        _loc, analytics, _msg = GraphEngineSettings._analytics_objects(
            settings, catalog, schema, raw_tables
        )
        for grp in analytics:
            if not _matches(grp.get("key", "")):
                continue
            for item in grp.get("items", []):
                fn = item.get("full_name", "")
                if fn and fn not in seen:
                    seen.add(fn)
                    objects.append(
                        {
                            "kind": item.get("kind", "analytics"),
                            "name": item.get("name", fn.rsplit(".", 1)[-1]),
                            "full_name": fn,
                        }
                    )

        return {"success": True, "objects": objects}

    @staticmethod
    def _drop_domain_graph_objects(
        domain_name: str,
        session_mgr: SessionManager,
        settings: Settings,
        *,
        version: str = "",
    ) -> tuple[list[str], list[str]]:
        """Drop UC graph objects for *domain_name* (or a single *version*).

        Reuses :meth:`GraphEngineSettings.graph_engine_drop_uc_object_result`
        and collects failures instead of aborting on the first error.
        """
        from back.objects.domain.settings.graphengine.GraphEngineSettings import (
            GraphEngineSettings,
        )

        dropped: list[str] = []
        errors: list[str] = []
        try:
            listing = RegistryDomainSettings.list_domain_graph_objects_result(
                domain_name, session_mgr, settings, version=version
            )
            objects = listing.get("objects") or []
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Could not list UC graph objects for %s (version=%s): %s",
                domain_name,
                version or "all",
                exc,
            )
            return dropped, [f"Failed to list graph objects: {exc}"]

        for obj in objects:
            full_name = obj.get("full_name", "")
            if not full_name:
                continue
            try:
                GraphEngineSettings.graph_engine_drop_uc_object_result(
                    full_name, False, session_mgr, settings
                )
                dropped.append(full_name)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed to drop UC graph object %s: %s", full_name, exc)
                errors.append(f"{full_name}: {exc}")

        return dropped, errors

    @staticmethod
    def _apply_graph_cleanup(
        payload: Dict[str, Any],
        domain_name: str,
        session_mgr: SessionManager,
        settings: Settings,
        *,
        delete_graph_objects: bool,
        version: str = "",
    ) -> Dict[str, Any]:
        if not delete_graph_objects:
            return payload
        dropped, errors = RegistryDomainSettings._drop_domain_graph_objects(
            domain_name, session_mgr, settings, version=version
        )
        if dropped:
            payload["message"] += f" ({len(dropped)} graph object(s) dropped)"
        if errors:
            payload["message"] += f"; failed to drop {len(errors)} graph object(s)"
        payload["graph_objects_dropped"] = dropped
        payload["graph_objects_errors"] = errors
        return payload

    @staticmethod
    def delete_registry_domain_result(
        domain_name: str,
        session_mgr: SessionManager,
        settings: Settings,
        *,
        delete_github: bool = False,
        delete_graph_objects: bool = False,
    ) -> Dict[str, Any]:
        try:
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            with github_mirror.paused():
                errors = svc.delete_domain(domain_name)

            if errors:
                joined = "; ".join(errors)
                raise InfrastructureError(
                    "Registry context was only partially deleted",
                    detail=joined,
                )
            RegistryDomainSettings._delete_github_mirror(
                domain_name,
                session_mgr,
                settings,
                delete_github=delete_github,
            )

            return RegistryDomainSettings._apply_graph_cleanup(
                {
                    "success": True,
                    "message": f'Context "{domain_name}" deleted from registry',
                },
                domain_name,
                session_mgr,
                settings,
                delete_graph_objects=delete_graph_objects,
            )
        except OntoBricksError:
            raise
        except Exception as e:
            logger.exception("Delete registry domain failed: %s", e)
            raise InfrastructureError(
                "Delete registry context failed", detail=str(e)
            ) from e

    @staticmethod
    def clone_registry_domain_result(
        domain_name: str,
        version: str,
        new_name: str,
        base_uri: str,
        base_uri_auto: bool,
        session_mgr: SessionManager,
        settings: Settings,
    ) -> Dict[str, Any]:
        """Clone one version of a registry context into a new context (V1, DRAFT)."""
        from back.objects.registry.DomainCloner import DomainCloner

        try:
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            source_version = (version or "").strip() or svc.get_latest_version(
                domain_name
            )
            if not source_version:
                raise NotFoundError(f'Context "{domain_name}" has no version')
            name = DomainCloner.validate_name(new_name)
            uri = (base_uri or "").strip() or _ss.build_auto_base_uri(
                name, _ss.resolve_default_base_uri(domain, settings)
            )

            result = DomainCloner(svc).clone(
                domain_name,
                source_version,
                name,
                uri,
                base_uri_auto=bool(base_uri_auto),
            )
            return {
                "success": True,
                "message": f'Context "{domain_name}" cloned as "{result["name"]}"',
                **result,
            }
        except OntoBricksError:
            raise
        except Exception as e:
            logger.exception("Clone registry domain failed: %s", e)
            raise InfrastructureError(
                "Clone registry context failed", detail=str(e)
            ) from e

    @staticmethod
    def delete_registry_version_result(
        domain_name: str,
        version: str,
        *,
        user_role: str,
        session_mgr: SessionManager,
        settings: Settings,
        delete_github: bool = False,
        delete_graph_objects: bool = False,
    ) -> Dict[str, Any]:
        try:
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            listed, versions, list_message = svc.list_versions(domain_name)
            if not listed:
                raise InfrastructureError(
                    "Failed to list registry versions", detail=list_message
                )
            versions = sorted(
                versions,
                key=_ss.RegistryService._version_sort_key,
                reverse=True,
            )
            if version not in versions:
                raise NotFoundError(
                    f'Version {version} not found in "{domain_name}"'
                )
            ok, data, message = svc.read_version(domain_name, version)
            if not ok:
                raise InfrastructureError(
                    "Failed to read registry version", detail=message
                )
            status = (data.get("info", {}).get("status") or "DRAFT").upper()
            _ss.check_version_deletion(
                user_role=user_role,
                status=status,
                is_loaded=(
                    domain.domain_folder == domain_name
                    and domain.current_version == version
                ),
                version_count=len(versions),
            )

            last_version = len(versions) == 1
            pause = github_mirror.paused() if last_version else nullcontext()
            try:
                with pause:
                    deleted, delete_message = svc.delete_version(domain_name, version)
                    domain_deleted = False
                    if last_version:
                        domain_errors = svc.delete_domain(domain_name)
                        if domain_errors:
                            raise InfrastructureError(
                                "Version was deleted but the empty context could not be removed",
                                detail="; ".join(domain_errors),
                            )
                        domain_deleted = True
            except InfrastructureError:
                # The registry row may already be gone when post-delete
                # Knowledge Store cleanup fails. Do not leave version-status
                # caches claiming that the deleted row still exists.
                _ss.clear_version_status_cache()
                raise
            if not deleted:
                raise InfrastructureError(
                    "Failed to delete registry version", detail=delete_message
                )
            if domain_deleted:
                RegistryDomainSettings._delete_github_mirror(
                    domain_name,
                    session_mgr,
                    settings,
                    delete_github=delete_github,
                )
            _ss.clear_version_status_cache()
            message = (
                f'Version {version} was the last version; context "{domain_name}" deleted'
                if domain_deleted
                else f'Version {version} deleted from "{domain_name}"'
            )
            return RegistryDomainSettings._apply_graph_cleanup(
                {"success": True, "message": message, "domain_deleted": domain_deleted},
                domain_name, session_mgr, settings,
                delete_graph_objects=delete_graph_objects,
                version="" if domain_deleted else version,
            )
        except OntoBricksError:
            raise
        except Exception as exc:
            logger.exception("Delete registry version failed: %s", exc)
            raise InfrastructureError(
                "Delete registry version failed", detail=str(exc)
            ) from exc

    @staticmethod
    def resolve_domain_role(
        request,
        domain_folder: str,
        settings: Settings,
        *,
        app_role: str = "",
    ) -> str:
        """Resolve the caller's effective role on *domain_folder*.

        Unlike the session-scoped role on ``request.state.user_domain_role``
        (which is for the *loaded* domain), this resolves the role for an
        arbitrary target domain — needed when a Builder manages version
        status from Registry Browse for a domain they have not loaded.
        """
        try:
            from back.core.helpers import get_databricks_host_and_token

            email = getattr(request.state, "user_email", "") or request.headers.get(
                "x-forwarded-email", ""
            )
            domain = _ss.get_domain(_ss.SessionManager(request))
            host, token = get_databricks_host_and_token(domain, settings)
            user_token = (
                getattr(request.state, "user_token", "")
                or request.headers.get("x-forwarded-access-token", "")
            )
            registry_cfg = _ss.RegistryCfg.from_domain(domain, settings).as_dict()
            return _ss.permission_service.get_domain_role(
                email,
                host,
                token,
                registry_cfg,
                settings.ontobricks_app_name,
                domain_folder,
                user_token=user_token,
                app_role=app_role,
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug(
                "resolve_domain_role(%s) failed: %s", domain_folder, exc
            )
            return ""

    @staticmethod
    def _superseded_by(svc, domain_name: str, version: str, new_status: str) -> list:
        """Versions sent back to DRAFT when *version* becomes PUBLISHED (exclusive publish)."""
        if new_status != _ss.STATUS_PUBLISHED:
            return []
        return PublishExclusivity.others(svc, domain_name, version)

    @staticmethod
    def _sync_loaded_status(
        domain, domain_name: str, version: str, new_status: str, superseded: list
    ) -> None:
        """Mirror the change on the loaded domain: the new status, or DRAFT if superseded."""
        if domain.domain_folder != domain_name:
            return
        if domain.current_version == version:
            domain.info["status"] = new_status
        elif domain.current_version in superseded:
            domain.info["status"] = "DRAFT"
        else:
            return
        domain.save()

    @staticmethod
    def set_registry_version_status_result(
        domain_name: str,
        version: str,
        new_status: str,
        *,
        user_role: str,
        user_domain_role: str,
        actor_email: str = "",
        session_mgr: SessionManager,
        settings: Settings,
    ) -> Dict[str, Any]:
        """Transition a version's lifecycle ``status``.

        Works on any domain in the registry — the domain does not need to
        be loaded in the current session. Enforces the lifecycle state
        machine (allowed transitions), per-transition role requirements,
        and the DRAFT→IN-REVIEW precondition (the version must have been
        built at least once, i.e. ``last_build`` is set).

        The change is recorded in the ``domain_review_events`` audit log
        (attributed to ``actor_email``) so direct lifecycle transitions are
        tracked alongside the review-workflow ones.
        """
        try:
            new_status = (new_status or "").strip().upper()
            domain = _ss.get_domain(session_mgr)
            svc = _ss.RegistryService.from_context(domain, settings)
            if not svc.cfg.is_configured:
                raise ValidationError("Registry not configured")

            sorted_versions = svc.list_versions_sorted(domain_name)
            if version not in sorted_versions:
                raise NotFoundError(f'Version {version} not found in "{domain_name}"')

            ok, data, msg = svc.read_version(domain_name, version)
            if not ok:
                raise InfrastructureError("Failed to read registry version", detail=msg)

            info = data.get("info", {})
            current_status = (info.get("status") or "DRAFT").upper()
            last_build = info.get("last_build", "") or ""
            has_ontology = _ss.RegistryService.version_document_has_ontology(
                data, version
            )

            _ss.check_status_transition(
                current_status, new_status, user_role=user_role,
                user_domain_role=user_domain_role, last_build=last_build, has_ontology=has_ontology,
            )
            if new_status == _ss.STATUS_DRAFT and current_status != _ss.STATUS_DRAFT:
                from back.objects.registry.collab.shared_entity_guard import assert_reopen_allowed
                assert_reopen_allowed(svc, domain_name, version)

            superseded = RegistryDomainSettings._superseded_by(
                svc, domain_name, version, new_status
            )
            ok, set_msg = svc.set_version_status(domain_name, version, new_status)
            if not ok:
                raise InfrastructureError(
                    "Failed to update version status", detail=set_msg
                )

            # Attribute the change in the audit log. Best-effort: never let a
            # failed audit write roll back the transition itself.
            try:
                action = {
                    _ss.STATUS_IN_REVIEW: "submitted",
                    _ss.STATUS_PUBLISHED: "published",
                    _ss.STATUS_DRAFT: "reopened",
                }.get(new_status, "commented")
                svc.record_review_event(
                    domain_name,
                    version,
                    actor_email or "",
                    action,
                    from_status=current_status,
                    to_status=new_status,
                    comment="",
                    meta={"source": "lifecycle"},
                )
            except Exception as audit_exc:  # noqa: BLE001
                logger.warning(
                    "audit write skipped for %s/%s status change: %s",
                    domain_name,
                    version,
                    audit_exc,
                )

            _ss.invalidate_registry_cache()
            _ss.clear_version_status_cache()

            RegistryDomainSettings._sync_loaded_status(
                domain, domain_name, version, new_status, superseded
            )

            return {
                "success": True,
                "version": version,
                "status": new_status,
                "previous_status": current_status,
            }
        except OntoBricksError:
            raise
        except Exception as e:
            logger.exception("Set registry version status failed: %s", e)
            raise InfrastructureError(
                "Set registry version status failed", detail=str(e)
            ) from e
