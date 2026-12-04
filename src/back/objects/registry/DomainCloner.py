"""Clone a registry context (domain) into a new, independent context.

One chosen version of the source becomes **V1 (DRAFT)** of the clone. The
ontology, mapping, settings and Knowledge Store documents are carried over; the
built graph, build / analytics history, comments, tasks, schedules, role
assignments and what-if scenarios are not (a clone is a new context).
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

from back.core.errors import (
    ConflictError,
    InfrastructureError,
    NotFoundError,
    ValidationError,
)
from back.core.logging import get_logger
from back.objects.ontology.IriAlignment import IriAlignment
from back.objects.registry.DomainRename import DomainRename
from back.objects.registry.RegistryService import RegistryService
from back.objects.session.DomainSession import sanitize_domain_folder

logger = get_logger(__name__)

CLONE_NAME_PATTERN = re.compile(r"[A-Z][A-Za-z0-9]{0,63}")
_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:\S+$")
CLONE_VERSION = "1"


class DomainCloner:
    """Copy one version of a context into a brand-new context."""

    def __init__(self, registry: RegistryService):
        self._registry = registry

    # -- validation ------------------------------------------------------

    @staticmethod
    def validate_name(new_name: str) -> str:
        """Return the stripped name or raise when it is not CamelCase alphanumeric."""
        name = (new_name or "").strip()
        if not CLONE_NAME_PATTERN.fullmatch(name):
            raise ValidationError(
                "Context name must be CamelCase alphanumeric "
                "(start with a capital letter, max 64 characters)"
            )
        return name

    @staticmethod
    def validate_base_uri(base_uri: str) -> str:
        """Return the stripped Base URI or raise when it is not an absolute URI."""
        uri = (base_uri or "").strip()
        if not _URI_SCHEME.match(uri):
            raise ValidationError(
                "Base URI must be an absolute URI (e.g. https://example.org/MyContext#)"
            )
        return uri

    # -- helpers ---------------------------------------------------------

    @staticmethod
    def _source_base_uri(doc: Dict[str, Any], version: str) -> str:
        nested = (doc.get("versions") or {}).get(version) or {}
        ontology = nested.get("ontology") if isinstance(nested, dict) else None
        if not isinstance(ontology, dict):
            ontology = doc.get("ontology") if isinstance(doc.get("ontology"), dict) else {}
        return str(ontology.get("base_uri") or "")

    @staticmethod
    def _finalize_doc(doc: Dict[str, Any], source_version: str) -> Dict[str, Any]:
        """Re-key the version to V1, mark DRAFT, drop graph-cache runtime state."""
        versions = doc.get("versions")
        body: Any = None
        if isinstance(versions, dict):
            body = versions.get(source_version)
            if body is None and len(versions) == 1:
                body = next(iter(versions.values()))
        doc["versions"] = {CLONE_VERSION: body if isinstance(body, dict) else {}}
        info = doc.setdefault("info", {})
        info["status"] = "DRAFT"
        info["last_update"] = datetime.now(timezone.utc).isoformat()
        info.pop("graph_cache_state", None)
        info.pop("graph_cache_refreshed_at", None)
        return doc

    def _copy_documents(
        self, source_folder: str, source_version: str, target_folder: str
    ) -> Tuple[int, List[str]]:
        """Copy the Knowledge Store corpus; returns ``(copied, error_messages)``."""
        store = self._registry.store
        before = store.count_documents(target_folder, CLONE_VERSION)
        ok, msg = store.copy_documents_to_domain(
            source_folder, source_version, target_folder, CLONE_VERSION
        )
        if not ok:
            return 0, [msg or "Document copy failed"]
        after = store.count_documents(target_folder, CLONE_VERSION)
        return max(after - before, 0), []

    # -- public ----------------------------------------------------------

    def clone(
        self,
        source_folder: str,
        source_version: str,
        new_name: str,
        base_uri: str,
        *,
        base_uri_auto: bool = False,
    ) -> Dict[str, Any]:
        """Clone ``source_folder`` @ ``source_version`` into context ``new_name``.

        Returns ``{"folder", "name", "version", "documents_copied", "iris_aligned",
        "warnings"}``.
        """
        name = self.validate_name(new_name)
        uri = self.validate_base_uri(base_uri)
        target_folder = sanitize_domain_folder(name)
        source_version = str(source_version)

        if not self._registry.domain_exists(source_folder):
            raise NotFoundError(f'Context "{source_folder}" not found')
        if self._registry.domain_exists(target_folder):
            raise ConflictError(f'A context named "{name}" already exists')

        # Scenario specs/runs are deliberately not attached: a clone starts clean.
        ok, doc, msg = self._registry.read_version(
            source_folder, source_version, include_simulations=False
        )
        if not ok:
            raise NotFoundError(
                f'Version {source_version} of "{source_folder}" not found',
                detail=msg,
            )

        old_base = self._source_base_uri(doc, source_version)
        if old_base and DomainRename.normalize_base_prefix(
            old_base
        ) == DomainRename.normalize_base_prefix(uri):
            raise ValidationError(
                "Base URI must differ from the source context's Base URI "
                "(entity URIs would collide)"
            )

        prepared = DomainRename.prepare_renamed_version_doc(
            doc, source_version, name, uri, base_uri_auto=base_uri_auto
        )
        self._finalize_doc(prepared, source_version)
        # Prefix rewriting only moves IRIs under the source base; re-home the
        # ones minted elsewhere (legacy defaults, older bases) under the new one.
        aligned = IriAlignment.align_version_doc(
            prepared, CLONE_VERSION, uri, old_base=old_base
        )

        w_ok, w_msg = self._registry.write_version(
            target_folder, CLONE_VERSION, prepared
        )
        if not w_ok:
            raise InfrastructureError(
                f'Could not create context "{name}"', detail=w_msg
            )

        copied, doc_errors = self._copy_documents(
            source_folder, source_version, target_folder
        )
        warnings: List[str] = list(doc_errors)
        if doc_errors:
            logger.warning(
                "Clone %s -> %s: document copy failed: %s",
                source_folder,
                target_folder,
                doc_errors,
            )

        logger.info(
            "Cloned context %s v%s -> %s v%s (%d documents)",
            source_folder,
            source_version,
            target_folder,
            CLONE_VERSION,
            copied,
        )
        return {
            "folder": target_folder,
            "name": name,
            "version": CLONE_VERSION,
            "documents_copied": copied,
            "iris_aligned": len(aligned),
            "warnings": warnings,
        }
