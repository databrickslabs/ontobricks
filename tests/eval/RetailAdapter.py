"""Adapter for pinned amazon-agi/tau2-bench-verified Retail dataset on OntoBricks."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from back.core.errors import ValidationError
from back.core.graphdb.constants import RDF_TYPE
from back.core.helpers import SAFE_SQL_IDENT
from back.core.w3c.shacl.SHACLService import SHACLService
from back.objects.digitaltwin.node import ActionSpec

RETAIL_NS = "http://ontobricks.dev/retail#"
ORDER_CLASS_URI = f"{RETAIL_NS}Order"
CUSTOMER_CLASS_URI = f"{RETAIL_NS}Customer"


class RetailAdapter:
    """Load pinned tau2-bench-verified Retail DB, tasks, ontology doc, and ActionSpecs."""

    def __init__(self, data_dir: Optional[Path] = None) -> None:
        raw_dir = str(data_dir) if data_dir is not None else os.getenv("TAU2_RETAIL_DIR", "")
        if not raw_dir:
            raise ValidationError("TAU2_RETAIL_DIR env var or explicit data_dir is required")
        self.data_dir = Path(raw_dir)
        for fname in ("pinned_sha.txt", "db.json", "tasks.json", "policy.md"):
            if not (self.data_dir / fname).is_file():
                raise ValidationError(f"TAU2_RETAIL_DIR is missing required dataset file: {fname}")
        self.pinned_sha = (self.data_dir / "pinned_sha.txt").read_text().strip()
        self.db = json.loads((self.data_dir / "db.json").read_text())
        self.tasks = json.loads((self.data_dir / "tasks.json").read_text())
        self.policy_text = (self.data_dir / "policy.md").read_text()
        self.hashes = {
            name: hashlib.sha256((self.data_dir / name).read_bytes()).hexdigest()[:16]
            for name in ("db.json", "policy.md", "tasks.json")
        }

    def slice_subset(self, max_users: int = 80, max_orders: int = 160) -> Dict[str, Any]:
        """Deterministic connected slice of real Retail customers and orders."""
        orders_list = sorted(self.db["orders"].values(), key=lambda o: o["order_id"])[:max_orders]
        needed_users = {o["user_id"] for o in orders_list}
        users = {
            uid: self.db["users"][uid]
            for uid in sorted(needed_users)
            if uid in self.db["users"]
        }
        if len(users) < max_users:
            for uid in sorted(self.db["users"]):
                if len(users) >= max_users:
                    break
                users.setdefault(uid, self.db["users"][uid])
        orders = {o["order_id"]: o for o in orders_list if o["user_id"] in users}
        return {"users": users, "orders": orders}

    def eligible_tasks(self, order_ids: set[str], limit: int = 8) -> List[Dict[str, Any]]:
        """Select real tau2-bench-verified tasks targeting modify/cancel pending orders."""
        picked: List[Dict[str, Any]] = []
        for t in self.tasks:
            acts = (t.get("evaluation_criteria") or {}).get("actions") or []
            target_acts = [
                a
                for a in acts
                if a.get("name") in ("modify_pending_order_address", "cancel_pending_order")
                and (a.get("arguments") or {}).get("order_id") in order_ids
            ]
            if target_acts:
                picked.append({"task": t, "target_actions": target_acts})
            if len(picked) >= limit:
                break
        return picked

    @staticmethod
    def order_total(order: Dict[str, Any]) -> float:
        return round(sum(float(it.get("price", 0.0)) for it in order.get("items") or []), 2)

    @staticmethod
    def base_ontology_document(catalog: str, schema: str) -> Dict[str, Any]:
        """OntoBricks Retail ontology with ``Order -> Customer`` relationship withheld."""
        if (
            not SAFE_SQL_IDENT.match(catalog or "")
            or "." in (catalog or "")
            or not SAFE_SQL_IDENT.match(schema or "")
            or "." in (schema or "")
        ):
            raise ValidationError("catalog and schema must be single-part SQL identifiers")
        fq = f"{catalog}.{schema}"
        return {
            "ontology": {
                "base_uri": RETAIL_NS,
                "classes": [
                    {
                        "name": "Customer",
                        "uri": CUSTOMER_CLASS_URI,
                        "label": "Customer",
                        "description": "",
                        "parent": "",
                        "dataProperties": [
                            {"name": "user_id", "localName": "user_id", "label": "User ID", "uri": f"{RETAIL_NS}user_id"},
                            {"name": "zip", "localName": "zip", "label": "Zip", "uri": f"{RETAIL_NS}zip"},
                            {"name": "state", "localName": "state", "label": "State", "uri": f"{RETAIL_NS}state"},
                        ],
                    },
                    {
                        "name": "Order",
                        "uri": ORDER_CLASS_URI,
                        "label": "Order",
                        "description": "",
                        "parent": "",
                        "dataProperties": [
                            {"name": "order_id", "localName": "order_id", "label": "Order ID", "uri": f"{RETAIL_NS}order_id"},
                            {"name": "status", "localName": "status", "label": "Status", "uri": f"{RETAIL_NS}status"},
                            {"name": "total", "localName": "total", "label": "Total", "uri": f"{RETAIL_NS}total"},
                            {"name": "zip", "localName": "zip", "label": "Zip", "uri": f"{RETAIL_NS}zip"},
                        ],
                    },
                ],
                "properties": [],
            },
            "assignment": {
                "entities": [
                    {
                        "ontology_class": CUSTOMER_CLASS_URI,
                        "ontology_class_label": "Customer",
                        "sql_query": f"SELECT * FROM {fq}.retail_customers",
                        "id_column": "user_id",
                        "label_column": "user_id",
                        "catalog": catalog,
                        "schema": schema,
                        "table": "retail_customers",
                        "attribute_mappings": {"user_id": "user_id", "zip": "zip", "state": "state"},
                    },
                    {
                        "ontology_class": ORDER_CLASS_URI,
                        "ontology_class_label": "Order",
                        "sql_query": f"SELECT * FROM {fq}.retail_orders",
                        "id_column": "order_id",
                        "label_column": "order_id",
                        "catalog": catalog,
                        "schema": schema,
                        "table": "retail_orders",
                        "attribute_mappings": {"order_id": "order_id", "status": "status", "total": "total", "zip": "zip"},
                    },
                ],
                "relationships": [],
            },
        }

    @staticmethod
    def build_action_specs() -> Dict[str, ActionSpec]:
        """Typed Retail Kinetic ActionSpecs with explicit Pre & Post SHACL shapes."""
        pre_pending = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="status",
            property_uri=f"{RETAIL_NS}status",
            shacl_type="sh:pattern",
            parameters={"sh:pattern": "^pending$"},
            shape_id="retail_pre_order_pending",
        )
        pre_status_req = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="status",
            property_uri=f"{RETAIL_NS}status",
            shacl_type="sh:minCount",
            parameters={"sh:minCount": 1},
            shape_id="retail_pre_status_present",
        )
        pre_owner_req = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="owner_verified",
            property_uri=f"{RETAIL_NS}owner_verified",
            shacl_type="sh:minCount",
            parameters={"sh:minCount": 1},
            shape_id="retail_pre_owner_present",
        )
        pre_owner_match = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="owner_verified",
            property_uri=f"{RETAIL_NS}owner_verified",
            shacl_type="sh:hasValue",
            parameters={"sh:hasValue": "true"},
            shape_id="retail_pre_owner_verified",
        )
        post_zip_valid = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="zip",
            property_uri=f"{RETAIL_NS}zip",
            shacl_type="sh:pattern",
            parameters={"sh:pattern": "^[0-9]{5}$"},
            shape_id="retail_post_zip_format",
        )
        post_cancelled = SHACLService.create_shape(
            category="conformance",
            target_class="Order",
            target_class_uri=ORDER_CLASS_URI,
            property_path="status",
            property_uri=f"{RETAIL_NS}status",
            shacl_type="sh:hasValue",
            parameters={"sh:hasValue": "cancelled"},
            shape_id="retail_post_status_cancelled",
        )

        def stage_modify_addr(st: Dict[str, Any], args: Dict[str, Any]) -> List[Tuple[str, str, str]]:
            oid = str(args["order_id"])
            writes: List[Tuple[str, str, str]] = [
                (oid, f"{RETAIL_NS}zip", str(args["zip"])),
                (oid, f"{RETAIL_NS}city", str(args.get("city", st.get(f"{RETAIL_NS}city", "")))),
            ]
            if args.get("_inject_collateral_target"):
                writes.append((str(args["_inject_collateral_target"]), f"{RETAIL_NS}zip", "00000"))
            return writes

        def stage_cancel(st: Dict[str, Any], args: Dict[str, Any]) -> List[Tuple[str, str, str]]:
            oid = str(args["order_id"])
            reason = str(args.get("reason", "no longer needed"))
            return [
                (oid, f"{RETAIL_NS}status", "cancelled"),
                (oid, f"{RETAIL_NS}cancel_reason", reason),
            ]

        return {
            "modify_pending_order_address": ActionSpec(
                name="modify_pending_order_address",
                target_class_uri=ORDER_CLASS_URI,
                allowed_roles=("support_agent", "retail_ops"),
                requires_confirmation=True,
                allowed_predicates=(f"{RETAIL_NS}zip", f"{RETAIL_NS}city"),
                pre_shapes=(pre_status_req, pre_pending, pre_owner_req, pre_owner_match),
                post_shapes=(post_zip_valid,),
                stage_effect=stage_modify_addr,
            ),
            "cancel_pending_order": ActionSpec(
                name="cancel_pending_order",
                target_class_uri=ORDER_CLASS_URI,
                allowed_roles=("support_agent", "retail_ops"),
                requires_confirmation=True,
                allowed_predicates=(f"{RETAIL_NS}status", f"{RETAIL_NS}cancel_reason"),
                pre_shapes=(pre_status_req, pre_pending, pre_owner_req, pre_owner_match),
                post_shapes=(post_cancelled,),
                stage_effect=stage_cancel,
            ),
        }

    @staticmethod
    def order_to_triples(entity_id: str, state: Dict[str, Any]) -> List[Dict[str, str]]:
        triples = [{"subject": entity_id, "predicate": RDF_TYPE, "object": ORDER_CLASS_URI}]
        for pred, val in state.items():
            if val is not None and str(val) != "":
                triples.append({"subject": entity_id, "predicate": pred, "object": str(val)})
        return triples

    @staticmethod
    def exhaustive_policy_truth_table_check(
        spec: ActionSpec,
        learned_shapes: Tuple[Dict[str, Any], ...] = (),
        *,
        enforce_high_value_cap: bool = True,
    ) -> Dict[str, Any]:
        """Compare fail-closed SHACL guard against a frozen independent policy truth table."""
        from back.objects.digitaltwin.node.GuardedActionService import GuardedActionService

        statuses = ("pending", "delivered", "processed", "cancelled", "")
        owner_flags = ("true", "false", "")
        totals: Tuple[Any, ...] = (100.0, 499.99, 500.0, 850.0, "")
        total_cells = 0
        matches = 0
        mismatches: List[Dict[str, Any]] = []

        for st in statuses:
            for ow in owner_flags:
                for tot in totals:
                    total_cells += 1
                    expected_allow = (st == "pending") and (ow == "true")
                    if enforce_high_value_cap and (tot == "" or float(tot) >= 500.0):
                        expected_allow = False
                    state = {
                        f"{RETAIL_NS}status": st,
                        f"{RETAIL_NS}owner_verified": ow,
                    }
                    if tot != "":
                        state[f"{RETAIL_NS}total"] = str(tot)
                    triples = RetailAdapter.order_to_triples("ord:cell", state)
                    all_shapes = tuple(spec.pre_shapes) + tuple(learned_shapes)
                    err = GuardedActionService._check_shapes(
                        all_shapes, triples, "ord:cell", spec.target_class_uri, "pre"
                    )
                    actual_allow = not bool(err)
                    if actual_allow == expected_allow:
                        matches += 1
                    else:
                        mismatches.append(
                            {
                                "status": st, "owner_verified": ow, "total": tot,
                                "expected": expected_allow, "actual": actual_allow,
                                "reason": err,
                            }
                        )
        return {
            "total_cells": total_cells,
            "matches": matches,
            "exact_match_rate": round(matches / total_cells, 4),
            "mismatches": mismatches,
        }
