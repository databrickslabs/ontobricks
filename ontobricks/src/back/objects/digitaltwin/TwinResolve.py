"""Registry/session resolve, snapshots, and small DigitalTwin helpers.

Extracted from :class:`DigitalTwin` (Fowler Extract Class).
``DigitalTwin`` keeps one-line delegators for callers.
"""

from __future__ import annotations

import importlib
import time

from back.core.errors import InfrastructureError, NotFoundError, ValidationError
from back.core.helpers import extract_local_name
from back.core.logging import get_logger

logger = get_logger(__name__)


def _dt():
    from back.objects.digitaltwin.DigitalTwin import DigitalTwin

    return DigitalTwin


def _dt_mod():
    return importlib.import_module("back.objects.digitaltwin.DigitalTwin")


class _DetachedSession:
    """In-memory stand-in for the request session.

    Gives a :class:`DomainSession` that no user session owns, so a read of
    another context never replaces the context the user has loaded.
    """

    def __init__(self) -> None:
        self._values: dict = {}

    def get(self, key, default=None):
        return self._values.get(key, default)

    def set(self, key, value):
        self._values[key] = value


class TwinResolve:
    """Resolve registry location and named domains; small URI/range helpers."""

    def __init__(self, domain) -> None:
        self._domain = domain

    # ------------------------------------------------------------------
    # Backend label (instance method)
    # ------------------------------------------------------------------

    def effective_backend_label(self) -> str:
        """Derive a human-readable backend label from the domain configuration."""
        domain = self._domain
        ts = getattr(domain, "triplestore", None) or {}
        backend = ts.get("backend", "")
        if backend:
            return backend
        delta = getattr(domain, "delta", None) or {}
        if delta.get("catalog"):
            return "Delta (SQL Warehouse)"
        return "Lakebase"

    # ------------------------------------------------------------------
    # Registry / domain resolution (static -- API helpers)
    # ------------------------------------------------------------------

    @staticmethod
    def resolve_registry(
        session_mgr,
        settings,
        registry_catalog=None,
        registry_schema=None,
        registry_volume=None,
    ):
        """Resolve registry location: explicit query params -> session -> env.

        Always carries ``lakebase_schema`` / ``lakebase_database`` from the
        session/env so callers that pass the dict straight to
        ``RegistryCfg.from_dict`` get the correct Lakebase schema rather than
        the hardcoded ``"ontobricks_registry"`` default.
        """
        from back.objects.registry import RegistryCfg

        base = RegistryCfg.from_session(session_mgr, settings)
        return {
            "catalog": registry_catalog or base.catalog,
            "schema": registry_schema or base.schema,
            "volume": registry_volume or base.volume,
            "lakebase_schema": base.lakebase_schema,
            "lakebase_database": base.lakebase_database,
        }

    @staticmethod
    def _load_registry_data(
        domain,
        session_mgr,
        settings,
        domain_name,
        registry_catalog=None,
        registry_schema=None,
        registry_volume=None,
        domain_version=None,
        *,
        published_first=False,
    ):
        """Fetch ``(data, version)`` of a named context from the registry.

        An explicit ``domain_version`` is read as-is. Otherwise the latest
        numeric version (any lifecycle status) is loaded, or, with
        ``published_first``, the highest PUBLISHED version falling back to
        the latest draft (see ``read_version_selection.load_read_domain_data``).
        """
        from back.objects.registry import RegistryCfg, RegistryService

        reg = _dt().resolve_registry(
            session_mgr, settings, registry_catalog, registry_schema, registry_volume
        )
        cfg = RegistryCfg.from_dict(reg)
        if not cfg.is_configured:
            raise ValidationError(
                "Registry not configured — cannot resolve domain_name"
            )
        svc = RegistryService(cfg, _dt().uc_from_domain(domain, settings))
        if domain_version:
            ok, data, msg = svc.read_version(domain_name, domain_version)
            if not ok:
                if "not found" in msg.lower():
                    raise NotFoundError(msg)
                raise InfrastructureError(msg)
            return data, domain_version
        if published_first:
            from back.objects.registry.read_version_selection import (
                load_read_domain_data,
            )

            ok, data, version, err = load_read_domain_data(svc, domain_name)
        else:
            ok, data, version, err = svc.load_latest_domain_data(domain_name)
        if not ok:
            raise NotFoundError(err)
        return data, version

    @staticmethod
    def load_detached_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog=None,
        registry_schema=None,
        registry_volume=None,
        domain_version=None,
    ):
        """Load another context read-only, without touching the user's session.

        Cross-context reads (virtual-entity attributes, bridge targets) must
        not use :meth:`resolve_domain`: that call replaces the context loaded
        in the session, so the user was silently moved to the other context.
        Without an explicit ``domain_version`` the highest PUBLISHED version
        is read, falling back to the latest draft.
        The returned :class:`DomainSession` is backed by an in-memory store,
        is never saved, and is not cached on the request.
        """
        from back.objects.session.DomainSession import DomainSession

        active = _dt_mod().get_domain(session_mgr)
        t0 = time.perf_counter()
        data, version = TwinResolve._load_registry_data(
            active,
            session_mgr,
            settings,
            domain_name,
            registry_catalog,
            registry_schema,
            registry_volume,
            domain_version,
            published_first=True,
        )
        detached = DomainSession(_DetachedSession())
        detached.import_from_file(data, version=version)
        detached.domain_folder = domain_name
        logger.info(
            "DigitalTwin: loaded detached context '%s' version %s "
            "[total=%.0fms]",
            domain_name,
            version,
            (time.perf_counter() - t0) * 1000,
        )
        return detached

    @staticmethod
    def detach_from_service(svc, domain_name):
        """Load another context read-only through an existing ``RegistryService``.

        For callers with no request session (scheduled tasks): same selection as
        :meth:`load_detached_domain` (highest PUBLISHED version, else latest draft).
        """
        from back.objects.registry.read_version_selection import load_read_domain_data
        from back.objects.session.DomainSession import DomainSession

        ok, data, version, err = load_read_domain_data(svc, domain_name)
        if not ok:
            raise NotFoundError(err)
        detached = DomainSession(_DetachedSession())
        detached.import_from_file(data, version=version)
        detached.domain_folder = domain_name
        return detached

    @staticmethod
    def resolve_domain(
        domain_name,
        session_mgr,
        settings,
        registry_catalog=None,
        registry_schema=None,
        registry_volume=None,
        domain_version=None,
        *,
        read_only=False,
    ):
        """Return the session to operate on; optionally load from registry by name/version.

        ``read_only`` (default ``False``) tunes the resolve for read-only
        query paths (status / stats / triples-find / GraphQL reads):

        * the numeric-latest version (any lifecycle status) is loaded via
          :meth:`RegistryService.load_latest_domain_data` when
          ``domain_version`` is omitted;
        * OWL/R2RML are **not** regenerated (read paths never consume
          generated content); and
        * the session is **not** persisted (``save()`` skipped).

        Write/generation paths (build, ontology/R2RML export,
        design-status) must keep the default ``read_only=False``.
        An explicit ``domain_version`` is loaded regardless of DRAFT /
        IN-REVIEW / PUBLISHED.
        """
        domain = _dt_mod().get_domain(session_mgr)
        if not domain_name:
            return domain

        t0 = time.perf_counter()
        data, version = TwinResolve._load_registry_data(
            domain,
            session_mgr,
            settings,
            domain_name,
            registry_catalog,
            registry_schema,
            registry_volume,
            domain_version,
        )
        t_registry = time.perf_counter()

        domain.clear_generated_content()
        domain.import_from_file(data, version=version)
        domain.domain_folder = domain_name
        t_import = time.perf_counter()

        t_gen = t_import
        if not read_only:
            domain.ensure_generated_content()
            t_gen = time.perf_counter()
            domain.save()
        t_end = time.perf_counter()

        logger.info(
            "DigitalTwin: loaded context '%s' version %s from registry "
            "[read_only=%s registry=%.0fms import=%.0fms gen=%.0fms save=%.0fms total=%.0fms]",
            domain_name,
            version,
            read_only,
            (t_registry - t0) * 1000,
            (t_import - t_registry) * 1000,
            (t_gen - t_import) * 1000,
            (t_end - t_gen) * 1000,
            (t_end - t0) * 1000,
        )
        return domain

    @staticmethod
    def uc_from_domain(domain, settings):
        """Build a VolumeFileService from domain session credentials."""
        from back.core.databricks import VolumeFileService
        from back.core.helpers import get_databricks_host_and_token

        host, token = get_databricks_host_and_token(domain, settings)
        return VolumeFileService(host=host, token=token)

    # ------------------------------------------------------------------
    # Misc utilities (static)
    # ------------------------------------------------------------------

    @staticmethod
    def is_datatype_range(range_val: str) -> bool:
        """Return True if a property range looks like a datatype (not an object property)."""
        low = range_val.lower()
        return any(
            kw in low
            for kw in (
                "xsd:",
                "string",
                "integer",
                "decimal",
                "date",
                "boolean",
                "float",
                "double",
                "time",
                "long",
                "int",
                "short",
                "byte",
            )
        )

    @staticmethod
    def make_snapshot(domain):
        """Create a lightweight snapshot of domain session state for background threads."""
        from back.objects.digitaltwin.models import DomainSnapshot

        return DomainSnapshot(domain)

    @staticmethod
    def extract_local_id(uri: str) -> str:
        """Extract the local entity identifier from a URI.

        Entity subjects are minted by R2RML as ``{base_uri}{Class}/{id}``, and
        ``base_uri`` normally ends in ``#``. The fragment is therefore
        ``Class/id``, not the bare id, so the class segment is stripped here.
        Class URIs such as ``{base}#Customer`` have no slash and are returned
        unchanged.
        """
        local = extract_local_name(uri)
        if "/" in local:
            local = local.rsplit("/", 1)[-1]
        return local or uri

    @staticmethod
    def is_owlrl_available() -> bool:
        """Check whether the ``owlrl`` reasoning library is importable."""
        try:
            import owlrl as _owlrl  # noqa: F401

            return True
        except ImportError:
            return False

