"""Registry-backed bridge helpers for reference (virtual) classes.

A reference class is bound to the context that owns the entity; the bridges
that context declared on it apply to the entity everywhere it is referenced
(``MasterOntology.Customer`` bridges are also visible on the ``Customer`` a
Finance context references). Nothing is stored: the bridges are derived on
read from the source context's registry document.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from back.core.logging import get_logger
from back.objects.digitaltwin.DigitalTwin import DigitalTwin

logger = get_logger(__name__)


class NodeBridgeRegistry:
    """Derive the bridges a reference class inherits from its source context."""

    @staticmethod
    def registry_service(
        session_mgr: Any,
        settings: Any,
        registry_catalog: Optional[str] = None,
        registry_schema: Optional[str] = None,
        registry_volume: Optional[str] = None,
    ) -> Optional[Any]:
        """``RegistryService`` for the session's registry, or ``None`` without a session."""
        from back.objects.registry import RegistryCfg, RegistryService
        from back.objects.session import get_domain

        if session_mgr is None:
            return None
        base_cfg = RegistryCfg.from_session(session_mgr, settings)
        cfg = RegistryCfg(
            catalog=registry_catalog or base_cfg.catalog,
            schema=registry_schema or base_cfg.schema,
            volume=registry_volume or base_cfg.volume,
            lakebase_schema=base_cfg.lakebase_schema,
            lakebase_database=base_cfg.lakebase_database,
        )
        domain = get_domain(session_mgr)
        return RegistryService(cfg, DigitalTwin.uc_from_domain(domain, settings))

    @staticmethod
    def source_index(
        classes: List[Dict[str, Any]],
        *,
        session_mgr: Any,
        settings: Any,
        registry_catalog: Optional[str] = None,
        registry_schema: Optional[str] = None,
        registry_volume: Optional[str] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """``{source_domain: [bridges]}`` needed by the reference classes in *classes*.

        The registry is only read when *classes* holds at least one reference
        class, and soft-fails to ``{}`` like the rest of the node services.
        """
        sources = {
            (c.get("importedFrom") or {}).get("domain")
            for c in classes
            if c.get("reference")
        } - {None, ""}
        if not sources:
            return {}
        try:
            svc = NodeBridgeRegistry.registry_service(
                session_mgr, settings, registry_catalog, registry_schema, registry_volume
            )
            if svc is None:
                return {}
            ok, domains, _ = svc.list_all_bridges()
            if not ok:
                return {}
            return {d["name"]: d.get("bridges") or [] for d in domains if d["name"] in sources}
        except Exception as exc:  # noqa: BLE001 — soft-fail is the contract
            logger.debug("source_index: registry lookup failed — %s", exc)
            return {}

    @staticmethod
    def inherited(
        cls: Dict[str, Any],
        *,
        current_domain: str,
        index: Optional[Dict[str, List[Dict[str, Any]]]],
    ) -> List[Dict[str, Any]]:
        """Bridges the source context declared on the entity a reference class mirrors.

        Bridges back to *current_domain* are skipped (the entity already lives
        there through the reference), as are bridges from other classes of the
        source context.
        """
        if not cls.get("reference") or not index:
            return []
        snapshot = cls.get("importedFrom") or {}
        source = snapshot.get("domain") or ""
        source_uri = snapshot.get("uri") or ""
        name = cls.get("name", "")
        found: List[Dict[str, Any]] = []
        for b in index.get(source, []):
            same_class = (
                b.get("source_class_uri") == source_uri
                if source_uri
                else b.get("source_class") == name
            )
            target = b.get("target_domain") or ""
            if not same_class or not target or target == current_domain:
                continue
            found.append(
                {
                    "target_domain": target,
                    "target_class_name": b.get("target_class_name", ""),
                    "target_class_uri": b.get("target_class_uri", ""),
                    "label": b.get("label") or f"Via {source}",
                    "inherited": True,
                    "inherited_from": source,
                }
            )
        return found

    @staticmethod
    def for_classes(
        classes: List[Dict[str, Any]], current_domain: str, **registry: Any
    ) -> Dict[str, List[Dict[str, Any]]]:
        """``{class_name: inherited bridges}`` for the reference classes in *classes*.

        *registry* carries ``session_mgr`` / ``settings`` and the optional
        ``registry_catalog`` / ``registry_schema`` / ``registry_volume``.
        """
        index = NodeBridgeRegistry.source_index(classes, **registry)
        return {
            c.get("name", ""): NodeBridgeRegistry.inherited(
                c, current_domain=current_domain, index=index
            )
            for c in classes
            if c.get("reference")
        }

    @staticmethod
    def merge(
        bridges: List[Dict[str, Any]], extra: Optional[List[Dict[str, Any]]]
    ) -> List[Dict[str, Any]]:
        """*bridges* plus the *extra* ones that do not duplicate a (domain, class) target."""
        if not extra:
            return bridges

        def _key(b: Dict[str, Any]) -> tuple:
            return (
                b.get("target_domain") or b.get("target_project") or "",
                b.get("target_class_name", ""),
            )

        seen = {_key(b) for b in bridges if isinstance(b, dict)}
        return bridges + [b for b in extra if _key(b) not in seen]
