"""
E2E (LIVE) — ``test_scenario_7``: Business rules (5 Simple IF-THEN + 5 Complex
SPARQL CONSTRUCT) created via the UI, tested & materialised in Prepare (Draft),
then published via Serve with exact count verification and a detailed report.

One self-contained journey against a running app and a real SQL warehouse:

    1. create 3 deterministic scratch UC tables (``customers``, ``accounts``,
       ``orders``) with known rows and values
    2. create and **prepare** ``ZzTestBusinessRules`` (Draft V1) on the
       Lakehouse zero-copy backend
    3. capture **Stage 1 — Initial data counts** (asserted triples, total
       triples, inferred triples == 0, per-class & per-predicate counts)
    4. open the **Ontology → Business Rules** UI and create:
       - **5 Simple (IF-THEN)** rules through ``#ifThenGraphEditorModal``
         (each assigning a distinct inferred attribute)
       - **5 Complex (SPARQL CONSTRUCT)** rules through ``#sparqlEditorModal``
         (each inferring a distinct ``rdf:type`` class, validated in the UI)
    5. open the **Prepare → Business Rules** UI (``/dtwin/?section=reasoning``),
       run all 5 Simple + 5 Complex rules (``tbox=False``, ``graph=False``),
       materialise the inferred triples via the UI, and capture
       **Stage 2 — Preparation counts** (asserting exact expected counts per
       rule and in total: 12 Simple + 16 Complex = 28 inferred triples)
    6. configure Serve business rules with all 10 rules, **publish** V1
       (submit → sign-off → publish → wait for async Serve), and capture
       **Stage 3 — Published counts**
    7. assert **exact equality** between Preparation counts and Published counts
       (total triples, asserted triples, inferred triples, and every single one
       of the 10 rules' individual counts)
    8. emit a detailed Markdown report to
       ``artifacts/scenarios/scenario_07_business_rules_report.md`` (and stdout)
       comparing Initial → Preparation → Published counts.

``ZzTestBusinessRules`` is intentionally **not** deleted at the end so it can
be inspected in the UI (``test_scenario_00_purge.py`` removes it before the
next full campaign). Scratch UC tables are always dropped on teardown.

Run (against the local dev server, started separately via ``scripts/start.sh``):

    set -a && source .env && set +a
    ONTOBRICKS_SCENARIO_LIVE=1 \\
    uv run --frozen pytest tests/e2e/scenarios/test_scenario_07_business_rules_publish.py \\
        -m scenario -v -s --no-cov
"""

from __future__ import annotations

import json
import os
import pathlib
import time
from typing import Any

import pytest

from tests.e2e.scenarios._harness import (
    BUSINESS_RULES_DOMAIN_NAME,
    chain_marker,
    csrf_headers,
    json_body,
    make_step,
    poll_task,
    scenario_catalog,
    scenario_schema,
)

# ── Gate: live, mutating journey against a real warehouse ────────────────────
pytestmark = [
    pytest.mark.skipif(
        os.environ.get("ONTOBRICKS_SCENARIO_LIVE") != "1",
        reason="live scenario — set ONTOBRICKS_SCENARIO_LIVE=1 to run "
        "(needs a running app + warehouse; writes durable domain + scratch "
        "UC tables dropped on teardown)",
    ),
    *chain_marker("scenario_7", depends=("scenario_0",)),
]

_DOMAIN_NAME = BUSINESS_RULES_DOMAIN_NAME
_DOMAIN_FOLDER = _DOMAIN_NAME.lower()
_BASE_URI = f"http://ontobricks.ai/{_DOMAIN_NAME}#"

_CATALOG = scenario_catalog()
_SCHEMA = scenario_schema()
_PREFIX = os.environ.get("ONTOBRICKS_SCENARIO7_PREFIX", "br_publish_scratch")

_BUILD_TIMEOUT_S = int(os.environ.get("ONTOBRICKS_SCENARIO7_BUILD_TIMEOUT", "420"))
_REASONING_TIMEOUT_S = int(os.environ.get("ONTOBRICKS_SCENARIO7_REASONING_TIMEOUT", "300"))
_SERVE_TIMEOUT_S = int(os.environ.get("ONTOBRICKS_SCENARIO7_SERVE_TIMEOUT", "420"))
_REPORT_PATH = pathlib.Path(
    os.environ.get(
        "ONTOBRICKS_SCENARIO7_REPORT",
        "artifacts/scenarios/scenario_07_business_rules_report.md",
    )
)

_TBL_ACCOUNTS = f"{_PREFIX}_accounts"
_TBL_CUSTOMERS = f"{_PREFIX}_customers"
_TBL_ORDERS = f"{_PREFIX}_orders"

_FQ_ACCOUNTS = f"{_CATALOG}.{_SCHEMA}.{_TBL_ACCOUNTS}"
_FQ_CUSTOMERS = f"{_CATALOG}.{_SCHEMA}.{_TBL_CUSTOMERS}"
_FQ_ORDERS = f"{_CATALOG}.{_SCHEMA}.{_TBL_ORDERS}"

_ALL_SCRATCH_TABLES = (_FQ_ORDERS, _FQ_CUSTOMERS, _FQ_ACCOUNTS)

# ── Ontology: 3 mapped base classes + 5 inferred classes + 5 inferred attrs ──
_ONTOLOGY_TTL = f"""\
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <{_BASE_URI}> .

<http://ontobricks.ai/{_DOMAIN_NAME}> a owl:Ontology ;
    rdfs:label "{_DOMAIN_NAME}" .

# Base mapped classes
:Account a owl:Class ;
    rdfs:label "Account" .

:Customer a owl:Class ;
    rdfs:label "Customer" .

:Order a owl:Class ;
    rdfs:label "Order" .

# Target classes inferred by the 5 Complex (SPARQL CONSTRUCT) rules
:VipOrder a owl:Class ;
    rdfs:label "VipOrder" .

:EnterpriseCustomer a owl:Class ;
    rdfs:label "EnterpriseCustomer" .

:EmeaHighOrder a owl:Class ;
    rdfs:label "EmeaHighOrder" .

:ActiveAccount a owl:Class ;
    rdfs:label "ActiveAccount" .

:StandardOrder a owl:Class ;
    rdfs:label "StandardOrder" .

# Base mapped datatype properties
:accountName a owl:DatatypeProperty ;
    rdfs:label "accountName" ;
    rdfs:domain :Account ;
    rdfs:range xsd:string .

:annualRevenue a owl:DatatypeProperty ;
    rdfs:label "annualRevenue" ;
    rdfs:domain :Account ;
    rdfs:range xsd:integer .

:region a owl:DatatypeProperty ;
    rdfs:label "region" ;
    rdfs:domain :Account ;
    rdfs:range xsd:string .

:fullName a owl:DatatypeProperty ;
    rdfs:label "fullName" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:loyaltyPoints a owl:DatatypeProperty ;
    rdfs:label "loyaltyPoints" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:integer .

:country a owl:DatatypeProperty ;
    rdfs:label "country" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:status a owl:DatatypeProperty ;
    rdfs:label "status" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:amount a owl:DatatypeProperty ;
    rdfs:label "amount" ;
    rdfs:domain :Order ;
    rdfs:range xsd:integer .

:priority a owl:DatatypeProperty ;
    rdfs:label "priority" ;
    rdfs:domain :Order ;
    rdfs:range xsd:string .

:shippingRegion a owl:DatatypeProperty ;
    rdfs:label "shippingRegion" ;
    rdfs:domain :Order ;
    rdfs:range xsd:string .

# Target datatype properties inferred by the 5 Simple (IF-THEN) rules
:vipFlag a owl:DatatypeProperty ;
    rdfs:label "vipFlag" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:dormantFlag a owl:DatatypeProperty ;
    rdfs:label "dormantFlag" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:sizeBand a owl:DatatypeProperty ;
    rdfs:label "sizeBand" ;
    rdfs:domain :Order ;
    rdfs:range xsd:string .

:slaTier a owl:DatatypeProperty ;
    rdfs:label "slaTier" ;
    rdfs:domain :Order ;
    rdfs:range xsd:string .

:accountSegment a owl:DatatypeProperty ;
    rdfs:label "accountSegment" ;
    rdfs:domain :Account ;
    rdfs:range xsd:string .

# Relationships
:belongsToAccount a owl:ObjectProperty ;
    rdfs:label "belongsToAccount" ;
    rdfs:domain :Customer ;
    rdfs:range :Account .

:placedBy a owl:ObjectProperty ;
    rdfs:label "placedBy" ;
    rdfs:domain :Order ;
    rdfs:range :Customer .
"""

_MAPPING = {
    "entities": [
        {
            "ontology_class": f"{_BASE_URI}Account",
            "ontology_class_label": "Account",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_ACCOUNTS,
            "id_column": "account_id",
            "label_column": "account_name",
            "attribute_mappings": {
                "accountName": "account_name",
                "annualRevenue": "annual_revenue",
                "region": "region",
            },
        },
        {
            "ontology_class": f"{_BASE_URI}Customer",
            "ontology_class_label": "Customer",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_CUSTOMERS,
            "id_column": "customer_id",
            "label_column": "full_name",
            "attribute_mappings": {
                "fullName": "full_name",
                "loyaltyPoints": "loyalty_points",
                "country": "country",
                "status": "status",
            },
        },
        {
            "ontology_class": f"{_BASE_URI}Order",
            "ontology_class_label": "Order",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_ORDERS,
            "id_column": "order_id",
            "label_column": "order_id",
            "attribute_mappings": {
                "amount": "amount",
                "priority": "priority",
                "shippingRegion": "shipping_region",
            },
        },
    ],
    "relationships": [
        {
            "property": f"{_BASE_URI}belongsToAccount",
            "property_label": "belongsToAccount",
            "source_class": f"{_BASE_URI}Customer",
            "source_class_label": "Customer",
            "target_class": f"{_BASE_URI}Account",
            "target_class_label": "Account",
            "source_table": _FQ_CUSTOMERS,
            "target_table": _FQ_ACCOUNTS,
            "sql_query": f"SELECT customer_id, account_id FROM {_FQ_CUSTOMERS}",
            "source_id_column": "customer_id",
            "target_id_column": "account_id",
            "direction": "forward",
        },
        {
            "property": f"{_BASE_URI}placedBy",
            "property_label": "placedBy",
            "source_class": f"{_BASE_URI}Order",
            "source_class_label": "Order",
            "target_class": f"{_BASE_URI}Customer",
            "target_class_label": "Customer",
            "source_table": _FQ_ORDERS,
            "target_table": _FQ_CUSTOMERS,
            "sql_query": f"SELECT order_id, customer_id FROM {_FQ_ORDERS}",
            "source_id_column": "order_id",
            "target_id_column": "customer_id",
            "direction": "forward",
        },
    ],
}

# ── 5 Simple (IF-THEN) rules — each writes a distinct inferred attribute ─────
# Deterministic expected counts on our 3 scratch tables:
#   c1 (2500, FR, active, a1), c2 (1200, FR, active, a1),
#   c3 (600, US, active, a2),  c4 (150, DE, inactive, a2),
#   c5 (3000, US, active, a3)
#   a1 (500k, EMEA), a2 (80k, NA), a3 (1.2M, NA)
#   o1 (c1, 1500, high, EMEA), o2 (c1, 400, normal, NA),
#   o3 (c2, 2200, high, EMEA), o4 (c3, 800, normal, NA),
#   o5 (c4, 100, low, EMEA),   o6 (c5, 5000, high, EMEA)
_SIMPLE_RULES: list[dict[str, Any]] = [
    {
        "name": "SimpleVipCustomer",
        "description": "Flag customers with loyaltyPoints >= 1000 as VIP",
        "entity": "Customer",
        "cond_prop": "loyaltyPoints",
        "cond_op": "greaterThanOrEqual",
        "cond_val": "1000",
        "assign_prop": "vipFlag",
        "assign_val": "vip",
        "expected_count": 3,  # c1, c2, c5
        "summary": 'Customer(loyaltyPoints >= 1000) -> vipFlag="vip"',
    },
    {
        "name": "SimpleDormantCustomer",
        "description": "Flag inactive customers as dormant",
        "entity": "Customer",
        "cond_prop": "status",
        "cond_op": "equal",
        "cond_val": "inactive",
        "assign_prop": "dormantFlag",
        "assign_val": "dormant",
        "expected_count": 1,  # c4
        "summary": 'Customer(status == "inactive") -> dormantFlag="dormant"',
    },
    {
        "name": "SimpleLargeOrder",
        "description": "Mark orders with amount >= 1000 as large",
        "entity": "Order",
        "cond_prop": "amount",
        "cond_op": "greaterThanOrEqual",
        "cond_val": "1000",
        "assign_prop": "sizeBand",
        "assign_val": "large",
        "expected_count": 3,  # o1, o3, o6
        "summary": 'Order(amount >= 1000) -> sizeBand="large"',
    },
    {
        "name": "SimpleUrgentOrder",
        "description": "Mark high-priority orders as urgent SLA",
        "entity": "Order",
        "cond_prop": "priority",
        "cond_op": "equal",
        "cond_val": "high",
        "assign_prop": "slaTier",
        "assign_val": "urgent",
        "expected_count": 3,  # o1, o3, o6
        "summary": 'Order(priority == "high") -> slaTier="urgent"',
    },
    {
        "name": "SimpleEnterpriseAccount",
        "description": "Classify accounts with annualRevenue >= 200000 as enterprise",
        "entity": "Account",
        "cond_prop": "annualRevenue",
        "cond_op": "greaterThanOrEqual",
        "cond_val": "200000",
        "assign_prop": "accountSegment",
        "assign_val": "enterprise",
        "expected_count": 2,  # a1, a3
        "summary": 'Account(annualRevenue >= 200000) -> accountSegment="enterprise"',
    },
]

# ── 5 Complex (SPARQL CONSTRUCT) rules — each infers a distinct class ────────
_COMPLEX_RULES: list[dict[str, Any]] = [
    {
        "name": "ComplexVipOrder",
        "description": "Classify orders placed by high-loyalty customers as VipOrder",
        "target_class": "VipOrder",
        "query": (
            f"PREFIX : <{_BASE_URI}>\n"
            "CONSTRUCT { ?o a :VipOrder }\n"
            "WHERE {\n"
            "  ?o a :Order .\n"
            "  ?o :placedBy ?c .\n"
            "  ?c :loyaltyPoints ?lp .\n"
            "  FILTER(?lp >= 1000)\n"
            "}"
        ),
        "expected_count": 4,  # o1, o2, o3, o6
        "summary": "Order -> placedBy -> Customer(loyaltyPoints >= 1000) -> a :VipOrder",
    },
    {
        "name": "ComplexEnterpriseCustomer",
        "description": "Classify customers on enterprise accounts (revenue >= 200000)",
        "target_class": "EnterpriseCustomer",
        "query": (
            f"PREFIX : <{_BASE_URI}>\n"
            "CONSTRUCT { ?c a :EnterpriseCustomer }\n"
            "WHERE {\n"
            "  ?c a :Customer .\n"
            "  ?c :belongsToAccount ?a .\n"
            "  ?a :annualRevenue ?rev .\n"
            "  FILTER(?rev >= 200000)\n"
            "}"
        ),
        "expected_count": 3,  # c1, c2, c5
        "summary": "Customer -> belongsToAccount -> Account(annualRevenue >= 200000) -> a :EnterpriseCustomer",
    },
    {
        "name": "ComplexEmeaHighOrder",
        "description": "Classify EMEA orders with amount >= 1000",
        "target_class": "EmeaHighOrder",
        "query": (
            f"PREFIX : <{_BASE_URI}>\n"
            "CONSTRUCT { ?o a :EmeaHighOrder }\n"
            "WHERE {\n"
            "  ?o a :Order .\n"
            "  ?o :shippingRegion ?sr .\n"
            "  ?o :amount ?amt .\n"
            '  FILTER(?sr = "EMEA" && ?amt >= 1000)\n'
            "}"
        ),
        "expected_count": 3,  # o1, o3, o6
        "summary": 'Order(shippingRegion="EMEA" && amount >= 1000) -> a :EmeaHighOrder',
    },
    {
        "name": "ComplexActiveAccount",
        "description": "Classify accounts with at least one active customer",
        "target_class": "ActiveAccount",
        "query": (
            f"PREFIX : <{_BASE_URI}>\n"
            "CONSTRUCT { ?a a :ActiveAccount }\n"
            "WHERE {\n"
            "  ?c a :Customer .\n"
            '  ?c :status "active" .\n'
            "  ?c :belongsToAccount ?a .\n"
            "  ?a a :Account .\n"
            "}"
        ),
        "expected_count": 3,  # a1, a2, a3
        "summary": 'Customer(status="active") -> belongsToAccount -> Account -> a :ActiveAccount',
    },
    {
        "name": "ComplexStandardOrder",
        "description": "Classify non-high-priority orders under 1000 as StandardOrder",
        "target_class": "StandardOrder",
        "query": (
            f"PREFIX : <{_BASE_URI}>\n"
            "CONSTRUCT { ?o a :StandardOrder }\n"
            "WHERE {\n"
            "  ?o a :Order .\n"
            "  ?o :amount ?amt .\n"
            "  ?o :priority ?p .\n"
            '  FILTER(?amt < 1000 && ?p != "high")\n'
            "}"
        ),
        "expected_count": 3,  # o2, o4, o5
        "summary": 'Order(amount < 1000 && priority != "high") -> a :StandardOrder',
    },
]

_EXPECTED_SIMPLE_TOTAL = sum(r["expected_count"] for r in _SIMPLE_RULES)  # 12
_EXPECTED_COMPLEX_TOTAL = sum(r["expected_count"] for r in _COMPLEX_RULES)  # 16
_EXPECTED_TOTAL_INFERRED = _EXPECTED_SIMPLE_TOTAL + _EXPECTED_COMPLEX_TOTAL  # 28

_step = make_step("scenario_7")
_csrf_headers = csrf_headers
_json = json_body
_poll_task = poll_task


def _open_warehouse():
    from back.core.databricks.DatabricksClient import DatabricksClient

    client = DatabricksClient()
    if not client.has_valid_auth() or not client.warehouse_id:
        pytest.skip(
            "No Databricks credentials/warehouse resolvable in this shell — "
            "source .env or export DATABRICKS_CONFIG_PROFILE + "
            "DATABRICKS_SQL_WAREHOUSE_ID."
        )
    return client


@pytest.fixture(scope="module")
def _scratch_tables():
    """Create deterministic scratch UC tables before the journey and drop them after."""
    wh = _open_warehouse()
    _step(f"creating scratch tables under {_CATALOG}.{_SCHEMA} ({_PREFIX}_*)")
    for fq in _ALL_SCRATCH_TABLES:
        wh.execute_statement(f"DROP TABLE IF EXISTS {fq}")

    wh.execute_statement(
        f"CREATE TABLE {_FQ_ACCOUNTS} "
        "(account_id STRING, account_name STRING, annual_revenue INT, region STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_ACCOUNTS} VALUES "
        "('a1', 'Acme Corp', 500000, 'EMEA'), "
        "('a2', 'Beta LLC', 80000, 'NA'), "
        "('a3', 'Gamma Inc', 1200000, 'NA')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_CUSTOMERS} "
        "(customer_id STRING, full_name STRING, loyalty_points INT, "
        "country STRING, status STRING, account_id STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_CUSTOMERS} VALUES "
        "('c1', 'Alice', 2500, 'FR', 'active', 'a1'), "
        "('c2', 'Bob', 1200, 'FR', 'active', 'a1'), "
        "('c3', 'Charlie', 600, 'US', 'active', 'a2'), "
        "('c4', 'Diana', 150, 'DE', 'inactive', 'a2'), "
        "('c5', 'Eve', 3000, 'US', 'active', 'a3')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_ORDERS} "
        "(order_id STRING, customer_id STRING, amount INT, "
        "priority STRING, shipping_region STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_ORDERS} VALUES "
        "('o1', 'c1', 1500, 'high', 'EMEA'), "
        "('o2', 'c1', 400, 'normal', 'NA'), "
        "('o3', 'c2', 2200, 'high', 'EMEA'), "
        "('o4', 'c3', 800, 'normal', 'NA'), "
        "('o5', 'c4', 100, 'low', 'EMEA'), "
        "('o6', 'c5', 5000, 'high', 'EMEA')"
    )

    try:
        yield wh
    finally:
        if os.environ.get("ONTOBRICKS_SCENARIO7_KEEP_TABLES") == "1":
            _step("keeping scratch tables (ONTOBRICKS_SCENARIO7_KEEP_TABLES=1)")
        else:
            _step("dropping scratch tables")
            for fq in _ALL_SCRATCH_TABLES:
                try:
                    wh.execute_statement(f"DROP TABLE IF EXISTS {fq}")
                except Exception as exc:  # noqa: BLE001
                    _step(f"warning: failed to drop {fq}: {exc}")


# ── Stats extraction & report helpers ────────────────────────────────────────


def _local_name(uri: str) -> str:
    s = str(uri or "")
    if "#" in s:
        return s.rsplit("#", 1)[-1]
    if "/" in s:
        return s.rsplit("/", 1)[-1]
    return s


def _fetch_graph_snapshot(page, base: str) -> dict[str, Any]:
    """Read fresh triple-store stats + inferred breakdown for the loaded context."""
    stats_resp = page.context.request.get(f"{base}/dtwin/sync/stats?refresh=true", timeout=120_000)
    assert stats_resp.status == 200, stats_resp.text()
    stats = _json(stats_resp)
    assert stats.get("success") is True, stats

    bd_resp = page.context.request.get(
        f"{base}/dtwin/reasoning/inferred/breakdown", timeout=120_000
    )
    breakdown = _json(bd_resp) if bd_resp.status == 200 else {}

    class_counts: dict[str, int] = {}
    for item in stats.get("entity_types") or []:
        name = _local_name(item.get("uri") or item.get("type_uri") or "")
        if name:
            class_counts[name] = int(item.get("count") or 0)

    pred_counts: dict[str, int] = {}
    for item in stats.get("top_predicates") or []:
        name = _local_name(item.get("uri") or item.get("predicate") or "")
        if name:
            pred_counts[name] = int(item.get("count") or 0)

    total = int(stats.get("total_triples") or 0)
    reported_inferred = int(stats.get("inferred_triples") or 0)
    gv = (stats.get("graph_cache") or {}).get("graph_versions") or {}
    orig = (gv.get("original") or {}).get("triples")
    asserted = int(orig) if orig is not None else max(total - reported_inferred, 0)
    # Inferred = what is actually in the graph (total - asserted). The stats
    # endpoint's own ``inferred_triples`` was observed to disagree (16 vs 0 on
    # the same total), so it is kept only as ``reported_inferred``.
    inferred = max(total - asserted, 0)

    return {
        "total_triples": total,
        "asserted_triples": asserted,
        "inferred_triples": inferred,
        "reported_inferred": reported_inferred,
        "distinct_subjects": int(stats.get("distinct_subjects") or 0),
        "distinct_predicates": int(stats.get("distinct_predicates") or 0),
        "class_counts": class_counts,
        "pred_counts": pred_counts,
        "breakdown": breakdown.get("categories") or [],
    }


def _wait_for_graph_snapshot(
    page,
    base: str,
    *,
    expect_inferred: bool = False,
    timeout_s: float = 20.0,
    poll_s: float = 2.0,
) -> dict[str, Any]:
    """Poll ``_fetch_graph_snapshot`` until cross-warehouse writes are visible.

    When the Lakehouse read warehouse is a ``REALTIME`` (Reyden) engine while
    writes run on the build SQL warehouse, Delta file-listing caches on the
    serving warehouse can lag by ~3–5 seconds after ``INSERT INTO ..._overrides``.
    Wait until both ``total - asserted`` and ``reported_inferred`` observe the
    post-write overrides (so all concurrent stats queries read the same version).
    """
    deadline = time.monotonic() + timeout_s
    snap = _fetch_graph_snapshot(page, base)
    if not expect_inferred:
        return snap
    while time.monotonic() < deadline:
        if (
            snap["inferred_triples"] > 0
            and snap["reported_inferred"] == snap["inferred_triples"]
        ):
            return snap
        time.sleep(poll_s)
        snap = _fetch_graph_snapshot(page, base)
    return snap


def _create_simple_rule_via_ui(page, rule: dict[str, Any]) -> None:
    """Create one Simple (IF-THEN) rule through ``#ifThenGraphEditorModal``."""
    page.locator("#br-tab-if-then").click()
    page.locator("#brAddBtn").click()
    modal = page.locator("#ifThenGraphEditorModal")
    modal.wait_for(state="visible", timeout=15_000)

    page.locator("#ifThenRuleName").fill(rule["name"])
    page.locator("#ifThenRuleDescription").fill(rule["description"])

    # Wait for the D3 ontology graph to render the target entity node, then add to IF.
    node_loc = page.locator(f'#ifThenGraphContainer g.map-node[data-node-id="{rule["entity"]}"]')
    node_loc.wait_for(state="attached", timeout=15_000)
    node_loc.dispatch_event("click")
    page.locator("#ifThenContextMenu .if-then-ctx-if").click()

    # Add attribute condition row
    page.locator('[data-if-then-action="addConditionRow"]').click()
    cond_row = page.locator("#ifThenConditions .if-then-condition-row").last
    cond_row.locator("select").nth(0).select_option(rule["entity"])
    cond_row.locator("select").nth(1).select_option(rule["cond_prop"])
    cond_row.locator("select").nth(2).select_option(rule["cond_op"])
    cond_row.locator("input").fill(rule["cond_val"])
    cond_row.locator("input").dispatch_event("change")

    # Add THEN attribute assignment row
    page.locator('[data-if-then-action="addAssignmentRow"]').click()
    assign_row = page.locator("#ifThenAssignments .if-then-condition-row").last
    assign_row.locator("select").nth(0).select_option(rule["entity"])
    assign_row.locator("select").nth(1).select_option(rule["assign_prop"])
    assign_row.locator("input").fill(rule["assign_val"])
    assign_row.locator("input").dispatch_event("change")

    # Save rule via UI button and wait for modal close
    page.locator("#ifThenSaveBtn").click()
    modal.wait_for(state="hidden", timeout=20_000)


def _create_complex_rule_via_ui(page, rule: dict[str, Any]) -> None:
    """Create and validate one Complex (SPARQL CONSTRUCT) rule via ``#sparqlEditorModal``."""
    page.locator("#br-tab-sparql").click()
    page.locator("#brAddBtn").click()
    modal = page.locator("#sparqlEditorModal")
    modal.wait_for(state="visible", timeout=15_000)

    page.locator("#sparqlName").fill(rule["name"])
    page.locator("#sparqlDescription").fill(rule["description"])
    page.locator("#sparqlQuery").fill(rule["query"])

    # Validate via UI button
    page.locator('[data-br-action="sparql-validate"]').click()
    val_msg = page.locator("#sparqlValidationMsg")
    val_msg.wait_for(state="visible", timeout=20_000)
    val_text = val_msg.inner_text()
    assert "error" not in val_text.lower() and "invalid" not in val_text.lower(), (
        f"Complex rule {rule['name']} failed UI validation: {val_text}"
    )

    # Two-step save: 1st click validates and asks to review Name/Description,
    # 2nd click ("Confirm & Save") performs the save and closes the modal.
    save_btn = page.locator("#sparqlSaveBtn")
    save_btn.click()
    page.wait_for_function(
        "() => document.getElementById('sparqlSaveBtn')?.classList.contains('cra-save-ready')",
        timeout=20_000,
    )
    save_btn.click()
    modal.wait_for(state="hidden", timeout=20_000)


def _build_report(
    initial: dict[str, Any],
    prep: dict[str, Any],
    published: dict[str, Any],
) -> str:
    """Render a detailed Markdown report comparing Initial -> Preparation -> Published."""
    lines: list[str] = [
        f"# Scenario 7 — Business Rules Report (`{_DOMAIN_NAME}`)",
        "",
        "Comparison of triple counts across all three lifecycle stages:",
        "1. **Initial Data** — freshly prepared context before any business rules run.",
        "2. **After Preparation (Draft)** — after running & materialising 5 Simple (IF-THEN) + 5 Complex (SPARQL CONSTRUCT) rules via the UI.",
        "3. **After Publishing (Serve)** — after publishing V1 with all 10 rules wired into Serve.",
        "",
        "## 1. Overall Triple Counts",
        "",
        "| Metric | Initial Data | After Preparation | After Publishing | Prep == Published |",
        "| --- | ---: | ---: | ---: | :---: |",
    ]
    for label, key in (
        ("Asserted (initial) triples", "asserted_triples"),
        ("Inferred triples (business rules)", "inferred_triples"),
        ("Total triples", "total_triples"),
        ("Distinct subjects", "distinct_subjects"),
        ("Distinct predicates", "distinct_predicates"),
    ):
        i_val = initial[key]
        p_val = prep[key]
        pub_val = published[key]
        match = "PASS" if p_val == pub_val else "FAIL"
        lines.append(f"| {label} | {i_val} | {p_val} | {pub_val} | {match} |")

    lines.extend(
        [
            "",
            "## 2. Simple Rules (IF-THEN) — 5 Rules",
            "",
            "| # | Rule Name | Rule Summary | Expected | Initial | Preparation | Published | Match |",
            "| --- | --- | --- | ---: | ---: | ---: | ---: | :---: |",
        ]
    )
    for idx, rule in enumerate(_SIMPLE_RULES, 1):
        prop = rule["assign_prop"]
        exp = rule["expected_count"]
        i_c = initial["pred_counts"].get(prop, 0)
        p_c = prep["pred_counts"].get(prop, 0)
        pub_c = published["pred_counts"].get(prop, 0)
        match = "PASS" if (p_c == exp and pub_c == p_c) else "FAIL"
        lines.append(
            f"| {idx} | `{rule['name']}` | `{rule['summary']}` | {exp} | {i_c} | {p_c} | {pub_c} | {match} |"
        )
    simple_prep_sum = sum(prep["pred_counts"].get(r["assign_prop"], 0) for r in _SIMPLE_RULES)
    simple_pub_sum = sum(published["pred_counts"].get(r["assign_prop"], 0) for r in _SIMPLE_RULES)
    lines.append(
        f"| | **Simple subtotal** | | **{_EXPECTED_SIMPLE_TOTAL}** | **0** | **{simple_prep_sum}** | **{simple_pub_sum}** | **{'PASS' if simple_prep_sum == simple_pub_sum == _EXPECTED_SIMPLE_TOTAL else 'FAIL'}** |"
    )

    lines.extend(
        [
            "",
            "## 3. Complex Rules (SPARQL CONSTRUCT) — 5 Rules",
            "",
            "| # | Rule Name | Rule Summary | Expected | Initial | Preparation | Published | Match |",
            "| --- | --- | --- | ---: | ---: | ---: | ---: | :---: |",
        ]
    )
    for idx, rule in enumerate(_COMPLEX_RULES, 1):
        cls = rule["target_class"]
        exp = rule["expected_count"]
        i_c = initial["class_counts"].get(cls, 0)
        p_c = prep["class_counts"].get(cls, 0)
        pub_c = published["class_counts"].get(cls, 0)
        match = "PASS" if (p_c == exp and pub_c == p_c) else "FAIL"
        lines.append(
            f"| {idx} | `{rule['name']}` | `{rule['summary']}` | {exp} | {i_c} | {p_c} | {pub_c} | {match} |"
        )
    complex_prep_sum = sum(prep["class_counts"].get(r["target_class"], 0) for r in _COMPLEX_RULES)
    complex_pub_sum = sum(
        published["class_counts"].get(r["target_class"], 0) for r in _COMPLEX_RULES
    )
    lines.append(
        f"| | **Complex subtotal** | | **{_EXPECTED_COMPLEX_TOTAL}** | **0** | **{complex_prep_sum}** | **{complex_pub_sum}** | **{'PASS' if complex_prep_sum == complex_pub_sum == _EXPECTED_COMPLEX_TOTAL else 'FAIL'}** |"
    )

    lines.extend(
        [
            "",
            "## 4. Entity Type Distribution Across Stages",
            "",
            "| Entity Class | Initial | Preparation | Published | Prep == Published |",
            "| --- | ---: | ---: | ---: | :---: |",
        ]
    )
    all_classes = sorted(
        set(initial["class_counts"]) | set(prep["class_counts"]) | set(published["class_counts"])
    )
    for cls in all_classes:
        i_c = initial["class_counts"].get(cls, 0)
        p_c = prep["class_counts"].get(cls, 0)
        pub_c = published["class_counts"].get(cls, 0)
        lines.append(
            f"| `{cls}` | {i_c} | {p_c} | {pub_c} | {'PASS' if p_c == pub_c else 'FAIL'} |"
        )

    return "\n".join(lines) + "\n"


# ── The journey ──────────────────────────────────────────────────────────────


@pytest.mark.scenario
class TestScenario7BusinessRulesPublish:
    """Create 5 Simple + 5 Complex rules via UI, Prepare, Publish, verify counts."""

    def test_business_rules_ui_prepare_publish_parity(
        self, scenario_base, scenario_page, _scratch_tables
    ):
        base = scenario_base
        page = scenario_page

        def headers() -> dict:
            return _csrf_headers(page.context)

        def post(path: str, body: dict, *, timeout: int = 120_000) -> dict:
            resp = page.context.request.post(
                f"{base}{path}",
                headers=headers(),
                data=json.dumps(body),
                timeout=timeout,
            )
            assert resp.status == 200, f"POST {path} -> {resp.status}: {resp.text()}"
            data = _json(resp)
            assert data.get("success", True) is not False, f"POST {path} failed: {data}"
            return data

        # ── 1. Prime session & clean slate ───────────────────────────────────
        _step(f"priming session at {base}")
        page.goto(base)
        page.wait_for_load_state("domcontentloaded")
        _step(f"ensuring clean slate for '{_DOMAIN_NAME}'")
        page.context.request.delete(
            f"{base}/settings/registry/domains/{_DOMAIN_FOLDER}",
            headers=headers(),
            timeout=60_000,
        )

        # ── 2. Create, map, and prepare the context (Draft V1) ───────────────
        _step(f"creating domain '{_DOMAIN_NAME}' and loading ontology + mapping")
        post("/domain/reset", {})
        post(
            "/domain/info",
            {
                "name": _DOMAIN_NAME,
                "description": (
                    "Scenario 7: 5 Simple (IF-THEN) + 5 Complex (SPARQL CONSTRUCT) "
                    "business rules created via UI, tested in Prepare, and verified after Publish."
                ),
                "base_uri": _BASE_URI,
                "graph_backend": "databricks",
                "lakehouse_materialization": "view",
            },
        )
        post(
            "/domain/metadata/initialize",
            {
                "catalog": _CATALOG,
                "schema": _SCHEMA,
                "selected_tables": [_TBL_CUSTOMERS, _TBL_ACCOUNTS, _TBL_ORDERS],
            },
        )
        post("/ontology/parse-owl", {"content": _ONTOLOGY_TTL})
        post("/mapping/save", {"config": _MAPPING})
        post("/domain/save-to-uc", {"comment": "Initial ontology + mapping (before rules)"})

        _step("preparing the context (Lakehouse zero-copy virtual graph)")
        build_start = post("/dtwin/databricks-build/start", {})
        build_task = _poll_task(
            page,
            base,
            build_start["task_id"],
            _BUILD_TIMEOUT_S,
            label="initial prepare",
            step=_step,
        )
        assert build_task.get("status") == "completed", build_task

        # ── 3. Stage 1: Capture Initial data counts ──────────────────────────
        _step("Stage 1 — capturing initial data counts (before business rules)")
        initial = _fetch_graph_snapshot(page, base)
        _step(
            f"Initial counts: total={initial['total_triples']}, "
            f"asserted={initial['asserted_triples']}, "
            f"inferred={initial['inferred_triples']}, "
            f"classes={initial['class_counts']}"
        )
        assert initial["total_triples"] > 0, initial
        assert initial["inferred_triples"] == 0, initial
        assert initial["class_counts"].get("Customer") == 5, initial["class_counts"]
        assert initial["class_counts"].get("Account") == 3, initial["class_counts"]
        assert initial["class_counts"].get("Order") == 6, initial["class_counts"]

        # ── 4. Create 5 Simple + 5 Complex rules via the UI ──────────────────
        _step("opening Ontology -> Business Rules UI (/ontology/?section=if-then)")
        page.goto(f"{base}/ontology/?section=if-then", wait_until="networkidle")
        page.locator("#brAddBtn").wait_for(state="visible", timeout=20_000)

        for rule in _SIMPLE_RULES:
            _step(f"UI: creating Simple rule '{rule['name']}'")
            _create_simple_rule_via_ui(page, rule)

        assert page.locator("#brBadgeIfThen").inner_text().strip() == str(len(_SIMPLE_RULES))

        for rule in _COMPLEX_RULES:
            _step(f"UI: creating Complex rule '{rule['name']}'")
            _create_complex_rule_via_ui(page, rule)

        assert page.locator("#brBadgeSparql").inner_text().strip() == str(len(_COMPLEX_RULES))

        _step("saving domain with all 10 UI-created business rules")
        post("/domain/save-to-uc", {"comment": "Added 5 Simple + 5 Complex rules via UI"})

        # ── 5. Test & materialise rules in Prepare (Draft) via the UI ────────
        _step("opening Prepare -> Business Rules UI (/dtwin/?section=reasoning)")
        page.goto(f"{base}/dtwin/?section=reasoning", wait_until="networkidle")
        page.locator("#runReasoningBtn").wait_for(state="visible", timeout=20_000)

        # Wait until the rule tree has populated both Simple and Complex rules
        page.wait_for_function(
            "() => typeof ReasoningModule !== 'undefined' && ReasoningModule._rulesLoaded === true",
            timeout=20_000,
        )

        # Run only Simple (if_then) and Complex (sparql_rules) — disable TBox & Graph
        for checkbox_id, want_checked in (
            ("#reasoningTbox", False),
            ("#reasoningGraph", False),
            ("#reasoningIfThen", True),
            ("#reasoningSparqlRules", True),
        ):
            cb = page.locator(checkbox_id)
            if cb.count() and cb.is_checked() != want_checked:
                cb.click()

        _step("UI: clicking Run (#runReasoningBtn) to execute all 10 business rules")
        page.locator("#runReasoningBtn").click()
        page.locator("#reasoningReportContent").wait_for(
            state="visible", timeout=_REASONING_TIMEOUT_S * 1000
        )
        page.locator("#runMaterializeBtn").wait_for(state="visible", timeout=30_000)

        # Materialise inferred triples into the graph via the UI
        mat_graph_cb = page.locator("#materializeGraph")
        if mat_graph_cb.count() and not mat_graph_cb.is_checked():
            mat_graph_cb.check()

        _step("UI: clicking Materialise (#runMaterializeBtn)")
        page.locator("#runMaterializeBtn").click()
        mat_area = page.locator("#materializeResultArea")
        mat_area.wait_for(state="visible", timeout=120_000)
        page.wait_for_function(
            "() => (document.getElementById('materializeResultArea')?.innerText || '').includes('OK')",
            timeout=120_000,
        )
        _step(f"Materialise result: {' '.join(mat_area.inner_text().split())!r}")

        # ── 6. Stage 2: Capture Preparation counts & verify per-rule counts ──
        _step("Stage 2 — capturing counts after Preparation (rules run & materialised)")
        prep = _wait_for_graph_snapshot(page, base, expect_inferred=True)
        _step(
            f"Preparation counts: total={prep['total_triples']}, "
            f"asserted={prep['asserted_triples']}, "
            f"inferred={prep['inferred_triples']}"
        )

        # Preparation expectations are collected, not asserted yet: the report
        # must still show the Published stage when Preparation is off.
        prep_issues: list[str] = []
        if prep["inferred_triples"] != _EXPECTED_TOTAL_INFERRED:
            prep_issues.append(
                f"Expected {_EXPECTED_TOTAL_INFERRED} inferred triples in Preparation, "
                f"got {prep['inferred_triples']}"
            )
        if prep["total_triples"] != initial["total_triples"] + _EXPECTED_TOTAL_INFERRED:
            prep_issues.append(
                f"Expected total {initial['total_triples'] + _EXPECTED_TOTAL_INFERRED} "
                f"in Preparation, got {prep['total_triples']}"
            )
        for rule in _SIMPLE_RULES:
            got = prep["pred_counts"].get(rule["assign_prop"], 0)
            if got != rule["expected_count"]:
                prep_issues.append(
                    f"Prep Simple rule {rule['name']} ({rule['assign_prop']}): "
                    f"expected {rule['expected_count']}, got {got}"
                )
        for rule in _COMPLEX_RULES:
            got = prep["class_counts"].get(rule["target_class"], 0)
            if got != rule["expected_count"]:
                prep_issues.append(
                    f"Prep Complex rule {rule['name']} ({rule['target_class']}): "
                    f"expected {rule['expected_count']}, got {got}"
                )
        for issue in prep_issues:
            _step(f"Preparation check failed: {issue}")

        # ── 7. Wire all 10 rules into Serve & Publish V1 ─────────────────────
        _step("configuring Serve business rules (all 5 Simple + 5 Complex rules)")
        post(
            f"/review/{_DOMAIN_FOLDER}/1/serve-rules",
            {
                "business_rules": {
                    "tbox": False,
                    "graph": False,
                    "if_then": [r["name"] for r in _SIMPLE_RULES],
                    "sparql": [r["name"] for r in _COMPLEX_RULES],
                }
            },
        )

        _step("publishing V1 (submit -> sign-off -> publish)")
        post(
            f"/review/{_DOMAIN_FOLDER}/1/submit",
            {"comment": "Submitting V1 with 5 Simple + 5 Complex rules."},
        )
        post(
            f"/review/{_DOMAIN_FOLDER}/1/signoff",
            {"decision": "approve", "comment": "Approved for publish parity check."},
        )
        pub = post(
            f"/review/{_DOMAIN_FOLDER}/1/publish",
            {"comment": "Publishing V1 with all 10 business rules."},
            timeout=180_000,
        )
        serve_task_id = pub.get("serve_task_id")
        if serve_task_id:
            _step(f"waiting for async publish Serve task {serve_task_id}")
            serve_task = _poll_task(
                page,
                base,
                serve_task_id,
                _SERVE_TIMEOUT_S,
                label="publish serve",
                step=_step,
            )
            assert serve_task.get("status") == "completed", serve_task

        # Reload published V1 into session so /dtwin/sync/stats reads the served graph
        post("/domain/load-from-uc", {"domain": _DOMAIN_FOLDER, "version": "1"})

        # ── 8. Stage 3: Capture Published counts & emit detailed report ──────
        _step("Stage 3 — capturing counts after Publishing (Serve)")
        published = _wait_for_graph_snapshot(page, base, expect_inferred=True)
        _step(
            f"Published counts: total={published['total_triples']}, "
            f"asserted={published['asserted_triples']}, "
            f"inferred={published['inferred_triples']}"
        )

        report_md = _build_report(initial, prep, published)
        _REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        _REPORT_PATH.write_text(report_md, encoding="utf-8")
        print("\n" + report_md, flush=True)
        _step(f"report written to {_REPORT_PATH}")

        # ── 9. Assert expected Preparation counts, then Preparation == Published
        assert not prep_issues, "Preparation counts differ from the rule engine:\n" + "\n".join(
            prep_issues
        )
        assert published["asserted_triples"] == initial["asserted_triples"], (
            f"Asserted triples mismatch: initial={initial['asserted_triples']}, "
            f"published={published['asserted_triples']}"
        )
        assert published["inferred_triples"] == prep["inferred_triples"], (
            f"Inferred triples mismatch: prep={prep['inferred_triples']}, "
            f"published={published['inferred_triples']}"
        )
        assert published["total_triples"] == prep["total_triples"], (
            f"Total triples mismatch: prep={prep['total_triples']}, "
            f"published={published['total_triples']}"
        )
        for rule in _SIMPLE_RULES:
            prop = rule["assign_prop"]
            assert published["pred_counts"].get(prop, 0) == prep["pred_counts"].get(prop, 0), (
                f"Published Simple rule {rule['name']} ({prop}) mismatch: "
                f"prep={prep['pred_counts'].get(prop, 0)}, "
                f"published={published['pred_counts'].get(prop, 0)}"
            )
        for rule in _COMPLEX_RULES:
            cls = rule["target_class"]
            assert published["class_counts"].get(cls, 0) == prep["class_counts"].get(cls, 0), (
                f"Published Complex rule {rule['name']} ({cls}) mismatch: "
                f"prep={prep['class_counts'].get(cls, 0)}, "
                f"published={published['class_counts'].get(cls, 0)}"
            )

        _step(
            f"DONE — '{_DOMAIN_NAME}' V1: Initial ({initial['total_triples']}) -> "
            f"Preparation ({prep['total_triples']}, +{prep['inferred_triples']} inferred) -> "
            f"Published ({published['total_triples']}, +{published['inferred_triples']} inferred) — EXACT MATCH."
        )
