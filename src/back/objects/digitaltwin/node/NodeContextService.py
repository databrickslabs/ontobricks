"""Resolve ontology class context and invoke UC function actions for a node.

Extracted from the external digitaltwin router so routes stay thin
(``.cursor/05``, ``src/.coding_rules.md §1``). Hard failures raise
``OntoBricksError`` subclasses; soft dataset/bridge fetch failures stay on
the success payload as ``message``.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence

from back.core.errors import InfrastructureError, NotFoundError, ValidationError
from back.core.graphdb import get_graphdb
from back.core.helpers import (
    SAFE_COL_IDENT as _SAFE_COL_IDENT,
    SAFE_SQL_IDENT as _SAFE_SQL_IDENT,
    effective_graph_query_table,
    extract_local_name,
    get_data_plane_client,
    run_blocking,
    sql_escape,
)
from back.core.logging import get_logger
from back.core.mcp_tools import MCP_CONTEXT_MODE_DEFAULT, coerce_mcp_policy
from back.objects.digitaltwin.DigitalTwin import DigitalTwin
from back.objects.digitaltwin.node.NodeBridgeRegistry import NodeBridgeRegistry
from back.objects.digitaltwin.node.NodeBusinessRuleService import (
    BUSINESS_RULES_FEATURE,
    NodeBusinessRuleService,
)
from back.objects.digitaltwin.node.NodeDatasetService import NodeDatasetService
from back.objects.digitaltwin.node.NodeShaclService import NodeShaclService
from back.objects.digitaltwin.node.VirtualAttributeService import (
    VIRTUAL_ATTRIBUTES_FEATURE,
    VirtualAttributeService,
)
from back.objects.ontology.ClassModel import ClassModel

logger = get_logger(__name__)

_RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"


async def _dispatch_action(
    domain: Any,
    settings: Any,
    *,
    entity_uri: str,
    local_id: str,
    class_name: str,
    dname: str,
    requested: str,
    matched_cls: Dict[str, Any],
    action: Dict[str, Any],
    guard_service: Any = None,
    guard_conn: Any = None,
    action_spec: Any = None,
    action_request: Any = None,
    extra_pre_shapes: Sequence[Dict[str, Any]] = (),
    entity_triples: Optional[List[Dict[str, str]]] = None,
) -> Dict[str, Any]:
    """Run optional SHACL/transactional guard then dispatch UC Function or Job."""
    from back.core.databricks.jobs import JOB_KIND
    from back.objects.digitaltwin.node.GuardedActionService import GuardedActionService
    from back.objects.digitaltwin.node.JobActionService import JobActionService

    guard_receipt = await run_blocking(
        GuardedActionService.enforce_node_action_guard,
        domain, settings, entity_uri=entity_uri, matched_cls=matched_cls,
        action=action, guard_service=guard_service, guard_conn=guard_conn,
        action_spec=action_spec, action_request=action_request,
        extra_pre_shapes=extra_pre_shapes, entity_triples=entity_triples,
    )
    if (
        guard_receipt is not None
        and guard_receipt.get("idempotent_replay") is True
        and guard_service is not None
        and action_request is not None
        and await run_blocking(
            guard_service.is_outbox_delivered, guard_conn, action_request.action_id
        )
    ):
        return {
            "status": "idempotent_replay",
            "action": requested,
            "entity": entity_uri,
            "guard_receipt": guard_receipt,
        }
    if action.get("kind") == JOB_KIND:
        res = await JobActionService.invoke(
            domain, settings, entity_uri=entity_uri, action=action, matched_cls=matched_cls
        )
    else:
        res = await _invoke_uc_function(
            domain, settings, entity_uri=entity_uri, local_id=local_id,
            class_name=class_name, dname=dname, action=action,
        )
    outbox_mark_warning: Optional[str] = None
    if guard_service is not None and action_request is not None:
        try:
            await run_blocking(
                guard_service.mark_outbox_delivered, guard_conn, action_request.action_id
            )
        except Exception as exc:  # noqa: BLE001
            outbox_mark_warning = str(exc)
            logger.warning(
                "External action %s succeeded for %s, but mark_outbox_delivered failed (%s); "
                "do not blind-retry without verifying downstream idempotency",
                action_request.action_id,
                entity_uri,
                exc,
            )
    if guard_receipt is not None and isinstance(res, dict):
        res["guard_receipt"] = guard_receipt
    if outbox_mark_warning and isinstance(res, dict):
        res["outbox_mark_warning"] = outbox_mark_warning
    return res


async def _invoke_uc_function(
    domain: Any,
    settings: Any,
    *,
    entity_uri: str,
    local_id: str,
    class_name: str,
    dname: str,
    action: Dict[str, Any],
) -> Dict[str, Any]:
    """Execute an allow-listed Unity Catalog function as the caller (OBO)."""
    full_name = action["fullName"]
    returns_table = action["returns_table"]
    client_db = get_data_plane_client(domain, settings)
    if client_db is None:
        raise InfrastructureError("Databricks client is not configured")
    arg = f"'{sql_escape(local_id)}'"
    sql = (
        f"SELECT * FROM {full_name}({arg})"
        if returns_table
        else f"SELECT {full_name}({arg}) AS result"
    )
    try:
        result = await run_blocking(client_db.execute_query, sql)
        rows = result if isinstance(result, list) else []
    except Exception as exc:
        logger.warning("nodes/action: %s failed for %s: %s", full_name, entity_uri, exc)
        raise InfrastructureError(
            str(exc) or "Action invocation failed", detail=str(exc)
        ) from exc
    logger.info(
        "nodes/action: entity=%s class=%s domain=%s action=%s rows=%d",
        local_id,
        class_name,
        dname,
        full_name,
        len(rows),
    )
    return {
        "success": True,
        "entity_uri": entity_uri,
        "entity_local_id": local_id,
        "class_name": class_name,
        "action": full_name,
        "returns_table": returns_table,
        "rows": rows,
    }


class NodeContextService:
    """Ontology-backed node context resolution and UC action invocation."""

    SAFE_SQL_IDENT = _SAFE_SQL_IDENT
    SAFE_COL_IDENT = _SAFE_COL_IDENT
    RDF_TYPE = _RDF_TYPE

    @staticmethod
    def resolve_context_policy(domain: Any) -> Dict[str, str]:
        """Return the domain's ``{feature: mode}`` context policy.

        Reads the per-domain MCP policy the ontology designer edited in
        Domain → General → MCP. Missing or malformed policies yield an
        empty mapping, which every consumer reads as "all normal".
        """
        info = getattr(domain, "info", None) or {}
        if not isinstance(info, dict):
            return {}
        return coerce_mcp_policy(info.get("mcp_policy")).get("context", {})

    @staticmethod
    def context_feature_disabled(
        context_policy: Optional[Dict[str, str]], feature: str
    ) -> bool:
        """True when *feature* must be withheld from external consumers."""
        if not context_policy:
            return False
        return context_policy.get(feature, MCP_CONTEXT_MODE_DEFAULT) == "disabled"

    @staticmethod
    def match_ontology_class(
        entity_uri: str, classes: List[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Resolve an entity instance URI to its ontology class definition.

        Prefers exact class-URI prefix match (``classUri/instance``), then falls
        back to matching the class local name / display name as a path or hash
        segment. Needed because R2RML often mints path-based instance URIs while
        OWL classes use ``base#ClassName``.
        """
        if not entity_uri or not classes:
            return None

        for cls in classes:
            cls_uri = (cls.get("uri") or "").rstrip("/")
            if not cls_uri:
                continue
            if entity_uri.startswith(cls_uri + "/") or entity_uri.startswith(
                cls_uri + "#"
            ):
                return cls

        for cls in classes:
            imp = cls.get("importedFrom") if isinstance(cls.get("importedFrom"), dict) else {}
            seg, base = (imp.get("segment") or "").strip(), (imp.get("instance_base") or "").rstrip("/")
            if seg and base and entity_uri.startswith(f"{base}/{seg}/"):
                return cls
            tokens = {
                t for t in (extract_local_name(cls.get("uri") or ""), (cls.get("name") or "").strip(), "" if base else seg)
                if t
            }
            if any(f"/{t}/" in entity_uri or f"#{t}/" in entity_uri or f"#{t}_" in entity_uri for t in tokens):
                return cls
        return None

    @staticmethod
    def class_action_entries(cls: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Return the class's UC function actions, keeping only usable entries.

        Each UC function takes exactly one parameter (entity ID). Job entries
        (``kind=job``) bind a workspace Job id. Bad entries are skipped so one
        broken declaration never hides the rest of the class.
        """
        from back.core.databricks.jobs import class_job_entry

        entries: List[Dict[str, Any]] = []
        for action in cls.get("actions") or []:
            if not isinstance(action, dict):
                continue
            job = class_job_entry(action)
            if job is not None:
                if action.get("pre_shapes") is not None:
                    raw_ps = action["pre_shapes"]
                    job["pre_shapes"] = list(raw_ps) if isinstance(raw_ps, list) else raw_ps
                entries.append(job)
                continue
            full_name = str(action.get("fullName") or "").strip()
            if not full_name or not _SAFE_SQL_IDENT.match(full_name):
                logger.warning("Skipping action with invalid fullName: %r", full_name)
                continue
            entry = {
                "kind": "uc_function",
                "fullName": full_name,
                "function": str(
                    action.get("function") or extract_local_name(full_name) or ""
                ),
                "description": (
                    str(action.get("description") or "").strip() or None
                ),
                "returns_table": bool(action.get("returns_table")),
            }
            if action.get("pre_shapes") is not None:
                raw_ps = action["pre_shapes"]
                entry["pre_shapes"] = list(raw_ps) if isinstance(raw_ps, list) else raw_ps
            entries.append(entry)
        return entries

    @staticmethod
    def class_bridge_entries(
        cls: Dict[str, Any], inherited: Optional[List[Dict[str, Any]]] = None
    ) -> List[Dict[str, Any]]:
        """Return the class's bridges with ``target_domain`` normalized.

        Ontology authoring historically used ``target_project``; downstream
        formatters (``agents/tools/graph_formatting.py``, the MCP server) and
        the front-end all read ``target_domain``. This mirrors the alias
        resolution :meth:`_resolve_bridges` already does so a shallow, static
        listing (no traversal) stays consistent with the traversal path.

        Description enrichment / MCP-visibility filtering are opt-in via
        :meth:`enrich_bridge_targets` — the raw shape here stays authoring-
        friendly (UI callers keep seeing every bridge).

        *inherited* are the bridges of the source context's entity (see
        :meth:`NodeBridgeRegistry.inherited`); they never duplicate an
        authored or derived bridge to the same target.
        """
        entries: List[Dict[str, Any]] = []
        for b in cls.get("bridges") or []:
            if not isinstance(b, dict):
                continue
            entries.append(
                {
                    "target_domain": b.get("target_domain") or b.get("target_project", ""),
                    "target_class_name": b.get("target_class_name", ""),
                    "target_class_uri": b.get("target_class_uri", ""),
                    "label": b.get("label", ""),
                }
            )
        derived = NodeContextService.reference_bridge(cls)
        if derived:
            entries.append(derived)
        return NodeBridgeRegistry.merge(entries, inherited)

    @staticmethod
    def reference_bridge(cls: Dict[str, Any], local_id: str = "") -> Optional[Dict[str, Any]]:
        """Bridge from a reference class to the context that maps it (derived, never stored).

        ``instance_iri`` is the entity's exact IRI in the source graph, so the
        traversal seeds on equality instead of a substring match. A manual
        bridge to the same (domain, class) wins and suppresses the derived one.
        """
        if not cls.get("reference"):
            return None
        snapshot = cls.get("importedFrom") or {}
        domain_name = snapshot.get("domain") or ""
        if not domain_name:
            return None
        class_uri = snapshot.get("uri") or ""
        name = cls.get("name", "")
        for b in cls.get("bridges") or []:
            if not isinstance(b, dict):
                continue
            target = b.get("target_domain") or b.get("target_project") or ""
            same_class = b.get("target_class_uri") == class_uri or b.get("target_class_name") == name
            if target == domain_name and same_class:
                return None
        instance_base = snapshot.get("instance_base") or ""
        segment = snapshot.get("segment") or ""
        bridge: Dict[str, Any] = {
            "target_domain": domain_name,
            "target_class_name": name,
            "target_class_uri": class_uri,
            "label": f"Mapped in {domain_name}",
            "auto": True,
            "instance_iri": "",
        }
        if local_id and instance_base and segment:
            bridge["instance_iri"] = f"{instance_base}{segment}/{local_id}"
        return bridge

    @staticmethod
    def bridges_for_entity(
        cls: Dict[str, Any],
        local_id: str,
        inherited: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Any]:
        """Manual bridges of *cls*, its derived reference bridge and the inherited ones."""
        bridges = list(cls.get("bridges") or [])
        derived = NodeContextService.reference_bridge(cls, local_id)
        if derived:
            bridges.append(derived)
        return NodeBridgeRegistry.merge(bridges, inherited)

    @staticmethod
    def enrich_bridge_targets(
        bridges: List[Dict[str, Any]],
        *,
        session_mgr: Any,
        settings: Any,
        registry_catalog: Optional[str] = None,
        registry_schema: Optional[str] = None,
        registry_volume: Optional[str] = None,
        drop_unavailable: bool = True,
    ) -> List[Dict[str, Any]]:
        """Attach ``target_domain_description`` to each bridge.

        Fetches the MCP-visible domain map from
        :meth:`RegistryService.list_mcp_domains` once and looks each bridge's
        ``target_domain`` up (accepts the historical ``target_project`` alias).

        When *drop_unavailable* is True (default — the MCP / external REST
        contract), bridges whose target is not MCP-visible are omitted so an
        interrogating agent can only see targets it can actually hop to via
        ``select_domain``. Internal UI callers (``/dtwin/classes``) pass
        ``drop_unavailable=False`` so the ontology designer keeps seeing every
        authored bridge.

        Registry lookup errors soft-fail: the input bridges pass through
        with an empty description and without filtering. This matches the
        soft-fail contract of the rest of ``NodeContextService`` — a broken
        registry never breaks a node-context response.
        """
        normalized: List[Dict[str, Any]] = []
        for b in bridges:
            if not isinstance(b, dict):
                continue
            entry = dict(b)
            entry["target_domain"] = b.get("target_domain") or b.get("target_project", "")
            normalized.append(entry)
        if not normalized:
            return []

        descriptions = NodeContextService._load_mcp_target_descriptions(
            session_mgr=session_mgr,
            settings=settings,
            registry_catalog=registry_catalog,
            registry_schema=registry_schema,
            registry_volume=registry_volume,
        )
        if descriptions is None:
            for entry in normalized:
                entry.setdefault("target_domain_description", "")
            return normalized

        enriched: List[Dict[str, Any]] = []
        for entry in normalized:
            target = entry["target_domain"]
            if target in descriptions:
                entry["target_domain_description"] = descriptions[target] or ""
                enriched.append(entry)
            elif not drop_unavailable:
                entry["target_domain_description"] = ""
                enriched.append(entry)
        return enriched

    @staticmethod
    def _load_mcp_target_descriptions(
        *,
        session_mgr: Any,
        settings: Any,
        registry_catalog: Optional[str],
        registry_schema: Optional[str],
        registry_volume: Optional[str],
    ) -> Optional[Dict[str, str]]:
        """Return ``{domain_name: description}`` for MCP-visible domains.

        Returns ``None`` on any failure so :meth:`enrich_bridge_targets` can
        soft-fail. Kept private because the exact registry wiring may evolve
        (e.g. request-scoped caching) without affecting the enricher contract.
        """
        try:
            svc = NodeBridgeRegistry.registry_service(
                session_mgr, settings, registry_catalog, registry_schema, registry_volume
            )
            if svc is None:
                return None
            ok, items, _ = svc.list_mcp_domains()
            if not ok:
                return None
            return {p["name"]: (p.get("description") or "") for p in items}
        except Exception as exc:  # noqa: BLE001 — soft-fail is the contract
            logger.debug(
                "enrich_bridge_targets: registry lookup failed — %s", exc
            )
            return None

    @staticmethod
    def _entity_bridges(
        cls: Dict[str, Any],
        local_id: str,
        dname: str,
        context_policy: Optional[Dict[str, str]],
        **registry: Any,
    ) -> List[Any]:
        """Bridges of *cls* for the node context, inherited ones included.

        Inherited bridges need a registry read, skipped when the context
        policy withholds bridges anyway.
        """
        inherited = (
            {}
            if NodeContextService.context_feature_disabled(context_policy, "bridges")
            else NodeBridgeRegistry.for_classes([cls], dname, **registry)
        )
        return NodeContextService.bridges_for_entity(cls, local_id, inherited.get(cls.get("name", "")))

    @staticmethod
    def _unmatched_payload(
        entity_uri: str, local_id: str, dname: str, class_count: int
    ) -> Dict[str, Any]:
        """Success payload for an entity whose class is not in the ontology."""
        logger.info(
            "nodes/context: no class match for entity=%s domain=%s classes=%d",
            local_id,
            dname,
            class_count,
        )
        return {"success": True, "entity_uri": entity_uri, "entity_local_id": local_id}

    @staticmethod
    async def resolve_context(
        domain: Any,
        settings: Any,
        *,
        entity_uri: str,
        session_mgr: Any = None,
        fetch_dataset_rows: bool = False,
        dataset_row_limit: int = 5,
        follow_bridges: bool = False,
        bridge_depth: int = 1,
        compute_virtual_attributes: bool = False,
        registry_catalog: Optional[str] = None,
        registry_schema: Optional[str] = None,
        registry_volume: Optional[str] = None,
        context_policy: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Build the node-context payload for *entity_uri*.

        *context_policy* is the domain's ``{feature: mode}`` MCP context
        policy (see :meth:`resolve_context_policy`). Disabled features are
        withheld from the payload and the work needed to produce them is
        skipped entirely. ``None`` — the default, used by the internal
        authoring routes — surfaces everything, mirroring
        ``enrich_bridge_targets(drop_unavailable=False)``.

        Virtual attribute *declarations* always ride along; their *values*
        only when *compute_virtual_attributes* is set, since each function
        costs a warehouse round-trip.

        Raises:
            ValidationError: invalid dataset identifiers or bridge_depth.
        """
        if bridge_depth < 1:
            raise ValidationError("bridge_depth must be >= 1")

        local_id = DigitalTwin.extract_local_id(entity_uri)
        dname = domain.domain_folder or (domain.info or {}).get("name", "")

        raw_classes = domain.get_classes() or []
        matched_cls = NodeContextService.match_ontology_class(entity_uri, raw_classes)

        if matched_cls is None:
            return NodeContextService._unmatched_payload(
                entity_uri, local_id, dname, len(raw_classes)
            )

        disabled = NodeContextService.context_feature_disabled
        class_name = matched_cls.get("name", "")
        raw_datasets = ClassModel.normalize_datasets(matched_cls)
        raw_bridges = NodeContextService._entity_bridges(
            matched_cls, local_id, dname, context_policy,
            session_mgr=session_mgr,
            settings=settings,
            registry_catalog=registry_catalog,
            registry_schema=registry_schema,
            registry_volume=registry_volume,
        )
        actions_out = (
            []
            if disabled(context_policy, "actions")
            else NodeContextService.class_action_entries(matched_cls)
        )
        business_rules_out = (
            []
            if disabled(context_policy, BUSINESS_RULES_FEATURE)
            else NodeBusinessRuleService.class_entries(
                matched_cls, NodeBusinessRuleService.domain_if_then_rules(domain)
            )
        )

        # Declarations are cheap (a read of the class dict); the values cost a
        # warehouse round-trip per function, so they only come when asked for.
        virtual_out: List[Dict[str, Any]] = []
        if not disabled(context_policy, VIRTUAL_ATTRIBUTES_FEATURE):
            if compute_virtual_attributes:
                virtual_out = await VirtualAttributeService.compute(
                    domain,
                    settings,
                    entity_uri=entity_uri,
                    matched_cls=matched_cls,
                )
            else:
                virtual_out = VirtualAttributeService.class_entries(matched_cls)

        datasets_out: List[Dict[str, Any]] = []
        fetch_error: Optional[str] = None
        if not disabled(context_policy, "dataset"):
            datasets_out, fetch_error = await NodeDatasetService.resolve_datasets(
                domain,
                settings,
                raw_datasets=raw_datasets,
                local_id=local_id,
                entity_uri=entity_uri,
                fetch_dataset_rows=fetch_dataset_rows,
                dataset_row_limit=dataset_row_limit,
            )

        bridges_out: List[Dict[str, Any]] = []
        if not disabled(context_policy, "bridges"):
            bridges_out = await NodeContextService._resolve_bridges(
                matched_cls=matched_cls,
                raw_bridges=raw_bridges,
                local_id=local_id,
                follow_bridges=follow_bridges,
                bridge_depth=bridge_depth,
                session_mgr=session_mgr,
                settings=settings,
                registry_catalog=registry_catalog,
                registry_schema=registry_schema,
                registry_volume=registry_volume,
            )

        logger.info(
            "nodes/context: entity=%s class=%s domain=%s datasets=%d bridges=%d "
            "actions=%d business_rules=%d virtual=%d computed=%s",
            local_id, class_name, dname, len(datasets_out), len(bridges_out),
            len(actions_out), len(business_rules_out), len(virtual_out),
            compute_virtual_attributes,
        )
        return {
            "success": True,
            "entity_uri": entity_uri,
            "entity_local_id": local_id,
            "class_name": class_name,
            "datasets": datasets_out or None,
            "dataset": datasets_out[0] if datasets_out else None,  # back-compat
            "bridges": bridges_out or None,
            "actions": actions_out or None,
            "business_rules": business_rules_out or None,
            "virtual_attributes": virtual_out or None,
            "shacl_shape_count": NodeShaclService.count_applicable(domain, class_name),
            "message": fetch_error,
        }

    @staticmethod
    async def compute_virtual_attributes(
        domain: Any,
        settings: Any,
        *,
        entity_uri: str,
        function_full_name: Optional[str] = None,
        context_policy: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Compute the virtual attributes of the class matching *entity_uri*.

        Standalone counterpart of the ``compute_virtual_attributes`` flag on
        :meth:`resolve_context`, for callers that only want the values and not
        a fresh dataset/bridge resolution — the Graph Explorer's Compute
        button. Class matching lives here so it stays in one place; the
        computation itself is :class:`VirtualAttributeService`.

        Raises:
            NotFoundError: no ontology class matches the entity.
            ValidationError: virtual attributes disabled for the domain, or the
                requested function is not declared on the class.
            InfrastructureError: Databricks client missing.
        """
        if NodeContextService.context_feature_disabled(
            context_policy, VIRTUAL_ATTRIBUTES_FEATURE
        ):
            raise ValidationError(
                "Virtual attributes are disabled for this context by its MCP policy"
            )

        local_id = DigitalTwin.extract_local_id(entity_uri)
        raw_classes = domain.get_classes() or []
        matched_cls = NodeContextService.match_ontology_class(entity_uri, raw_classes)
        if matched_cls is None:
            raise NotFoundError("No ontology class matches this entity URI")

        groups = await VirtualAttributeService.compute(
            domain,
            settings,
            entity_uri=entity_uri,
            matched_cls=matched_cls,
            function_full_name=function_full_name,
        )
        return {
            "success": True,
            "entity_uri": entity_uri,
            "entity_local_id": local_id,
            "class_name": matched_cls.get("name", ""),
            "virtual_attributes": groups,
        }

    @staticmethod
    async def invoke_action(
        domain: Any,
        settings: Any,
        *,
        entity_uri: str,
        action_full_name: str,
        context_policy: Optional[Dict[str, str]] = None,
        guard_service: Any = None,
        guard_conn: Any = None,
        action_spec: Any = None,
        action_request: Any = None,
        extra_pre_shapes: Sequence[Dict[str, Any]] = (),
        entity_triples: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        """Invoke a class-declared UC function or Databricks Job for *entity_uri*.

        A domain that disabled the ``actions`` context element refuses every
        invocation, independently of whether the ``invoke_entity_action`` MCP
        tool is still exposed: hiding the actions must also stop them being
        run by a caller that already knows their names.

        Raises:
            NotFoundError: no ontology class matches the entity.
            ValidationError: actions disabled for the domain, action not on
                the class allow-list, or SHACL precondition / guard failed.
            AuthorizationError: transactional action guard denied actor or
                confirmation token.
            InfrastructureError: Databricks client missing or SQL execution failed.
        """
        if NodeContextService.context_feature_disabled(context_policy, "actions"):
            raise ValidationError(
                "Actions are disabled for this context by its MCP policy"
            )

        local_id = DigitalTwin.extract_local_id(entity_uri)
        dname = domain.domain_folder or (domain.info or {}).get("name", "")

        raw_classes = domain.get_classes() or []
        matched_cls = NodeContextService.match_ontology_class(entity_uri, raw_classes)
        if matched_cls is None:
            raise NotFoundError("No ontology class matches this entity URI")

        class_name = matched_cls.get("name", "")
        requested = (action_full_name or "").strip()
        action = next(
            (
                a
                for a in NodeContextService.class_action_entries(matched_cls)
                if a["fullName"] == requested
            ),
            None,
        )
        if action is None:
            logger.warning(
                "nodes/action: %r is not declared on class %s — rejected",
                requested,
                class_name,
            )
            raise ValidationError(
                f"Action {requested!r} is not configured on class {class_name!r}"
            )

        return await _dispatch_action(
            domain, settings, entity_uri=entity_uri, local_id=local_id,
            class_name=class_name, dname=dname, requested=requested,
            matched_cls=matched_cls, action=action, guard_service=guard_service,
            guard_conn=guard_conn, action_spec=action_spec,
            action_request=action_request, extra_pre_shapes=extra_pre_shapes,
            entity_triples=entity_triples,
        )

    @staticmethod
    def resolve_business_rule(
        domain: Any,
        *,
        entity_uri: str,
        rule_name: str,
        context_policy: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Check that *rule_name* is a runnable business rule of *entity_uri*'s class.

        Returns ``{"matched_cls", "rule"}`` where ``rule`` is the class entry.

        Raises:
            NotFoundError: no ontology class matches the entity.
            ValidationError: business rules disabled for the domain, or rule
                not declared (or not enabled) on the class.
        """
        if NodeContextService.context_feature_disabled(
            context_policy, BUSINESS_RULES_FEATURE
        ):
            raise ValidationError(
                "Business rules are disabled for this context by its MCP policy"
            )
        matched_cls = NodeContextService.match_ontology_class(
            entity_uri, domain.get_classes() or []
        )
        if matched_cls is None:
            raise NotFoundError("No ontology class matches this entity URI")
        requested = (rule_name or "").strip()
        rule = next(
            (
                e
                for e in NodeBusinessRuleService.class_entries(
                    matched_cls, NodeBusinessRuleService.domain_if_then_rules(domain)
                )
                if e["name"] == requested
            ),
            None,
        )
        if rule is None:
            raise ValidationError(
                f"Business rule {requested!r} is not configured on class "
                f"{matched_cls.get('name', '')!r}"
            )
        return {"matched_cls": matched_cls, "rule": rule}

    @staticmethod
    async def run_business_rule(
        domain: Any,
        settings: Any,
        *,
        entity_uri: str,
        rule_name: str,
        context_policy: Optional[Dict[str, str]] = None,
        simulation_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Trigger a class-declared IF-THEN business rule on *entity_uri*.

        A domain that disabled the ``business_rules`` context element refuses
        every execution, independently of whether the
        ``run_entity_business_rule`` MCP tool is still exposed.

        When *simulation_id* is set, inference reads and writes that
        simulation's sandbox (the Original Graph is left untouched).
        """
        resolved = NodeContextService.resolve_business_rule(
            domain,
            entity_uri=entity_uri,
            rule_name=rule_name,
            context_policy=context_policy,
        )
        return await NodeBusinessRuleService.execute(
            domain,
            settings,
            entity_uri=entity_uri,
            matched_cls=resolved["matched_cls"],
            rule_name=resolved["rule"]["name"],
            simulation_id=simulation_id,
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _bridge_seed_where(
        bridge: Dict[str, Any], target_table: str, target_class_name: str, local_id: str
    ) -> str:
        """WHERE clause picking the target-context seed entity of one bridge.

        A derived reference bridge seeds on its exact source IRI. A manual
        bridge matches the class's typed subjects whose IRI contains the id.
        """
        if bridge.get("auto") and bridge.get("instance_iri"):
            return f" WHERE subject = '{sql_escape(bridge['instance_iri'])}'"
        esc_type = sql_escape(target_class_name).lower()
        esc_id = sql_escape(local_id).lower()
        return (
            f" WHERE subject IN ("
            f"SELECT subject FROM {target_table} "
            f"WHERE predicate = '{_RDF_TYPE}' "
            f"AND (LOWER(object) LIKE '%#{esc_type}' "
            f"OR LOWER(object) LIKE '%/{esc_type}'))"
            f" AND (LOWER(subject) LIKE '%/{esc_id}%' "
            f"OR LOWER(subject) LIKE '%#{esc_id}%')"
        )

    @staticmethod
    async def _resolve_bridges(
        *,
        matched_cls: Dict[str, Any],
        raw_bridges: List[Dict[str, Any]],
        local_id: str,
        follow_bridges: bool,
        bridge_depth: int,
        session_mgr: Any,
        settings: Any,
        registry_catalog: Optional[str],
        registry_schema: Optional[str],
        registry_volume: Optional[str],
    ) -> List[Dict[str, Any]]:
        del matched_cls  # reserved for future class-scoped bridge filters
        enriched = NodeContextService.enrich_bridge_targets(
            raw_bridges,
            session_mgr=session_mgr,
            settings=settings,
            registry_catalog=registry_catalog,
            registry_schema=registry_schema,
            registry_volume=registry_volume,
        )
        bridges_out: List[Dict[str, Any]] = []
        for b in enriched:
            target_domain = b.get("target_domain", "")
            target_class_name = b.get("target_class_name", "")
            target_class_uri = b.get("target_class_uri", "")
            label = b.get("label", "")
            target_domain_description = b.get("target_domain_description", "")

            bridge_entry: Dict[str, Any] = {
                "target_domain": target_domain,
                "target_domain_description": target_domain_description,
                "target_class_name": target_class_name,
                "target_class_uri": target_class_uri,
                "label": label,
                "entities": None,
            }

            if follow_bridges and target_domain and target_class_name:
                try:
                    # Detached: following a bridge must not switch the loaded context.
                    target_dom = DigitalTwin.load_detached_domain(
                        target_domain,
                        session_mgr,
                        settings,
                        registry_catalog,
                        registry_schema,
                        registry_volume,
                    )
                    target_store = get_graphdb(target_dom, settings)
                    if target_store:
                        target_table = effective_graph_query_table(
                            target_dom, settings, store=target_store
                        )
                        if target_table:
                            if not _SAFE_SQL_IDENT.match(target_table):
                                logger.warning(
                                    "nodes/context: invalid target_table %r for bridge %s — skipping",
                                    target_table,
                                    target_class_name,
                                )
                                continue
                            seed_where = NodeContextService._bridge_seed_where(
                                b, target_table, target_class_name, local_id
                            )
                            rows_bridge = target_store.bfs_traversal(
                                target_table,
                                seed_where,
                                depth=bridge_depth,
                                search=local_id,
                                entity_type=target_class_name,
                            )
                            entities = [
                                {
                                    "uri": r.get("subject", ""),
                                    "predicate": r.get("predicate", ""),
                                    "object": r.get("object", ""),
                                }
                                for r in (rows_bridge or [])
                            ]
                            bridge_entry = {
                                "target_domain": target_domain,
                                "target_domain_description": target_domain_description,
                                "target_class_name": target_class_name,
                                "target_class_uri": target_class_uri,
                                "label": label,
                                "entities": entities,
                            }
                    bridges_out.append(bridge_entry)
                except Exception as exc:
                    logger.warning(
                        "nodes/context: bridge traversal to %s/%s failed — skipping: %s",
                        target_domain,
                        target_class_name,
                        exc,
                    )
            else:
                bridges_out.append(bridge_entry)
        return bridges_out
