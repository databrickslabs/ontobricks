"""
E2E (LIVE) — ``test_scenario_6``: Virtual entities (reference classes linked
from a source context), cross-context relationships, and IF-THEN business rules
on virtual entities.

One connected journey against a running app and a real SQL warehouse:

    1. create and prepare a **source context** (``ZzTestVirtualSource``) on the
       Lakehouse zero-copy backend with **4 entities** (``Customer``,
       ``Account``, ``Product``, ``Region``) and **3 relationships**
       (``belongsToAccount``, ``locatedInRegion``, ``subscribesTo``) backed by
       scratch UC tables
    2. create a **consumer context** (``ZzTestVirtualConsumer``) that extends
       the model with **3 local entities** (``SupportTicket``,
       ``SupportAgent``, ``Escalation``) plus ``PriorityTicket`` (subclass of
       ``SupportTicket``) and ``VipCustomer``
    3. **import all 4 source entities as virtual entities** (reference classes)
       from ``ZzTestVirtualSource`` via ``/ontology/entity-import``
       (``links``), verify every one is marked ``reference=True`` and that
       ``/ontology/entity-import/source-entity`` returns their inherited source
       attributes
    4. wire **6 relationships** in the consumer context — 4 cross-context links
       to the virtual entities (``reportedBy``, ``concernsProduct``,
       ``coversRegion``, ``impactsAccount``) and 2 local relationships
       (``assignedTo``, ``escalatesTicket``) — map them, and **prepare** the
       consumer graph
    5. verify the read-only guard rejects an IF-THEN rule writing to a virtual
       entity, then declare an **IF-THEN business rule** reading the virtual
       entity's inherited ``loyaltyPoints`` attribute:
       ``SupportTicket(?t) ^ reportedBy(?t, ?c) ^ Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ builtin:greaterThan(?lp, 1000) -> PriorityTicket(?t)``
    6. **run reasoning & materialise** on ``ZzTestVirtualConsumer``: verify the
       ticket reported by the high-loyalty virtual customer is inferred as
       ``PriorityTicket`` and materialised into consumer overrides

Like scenarios 4 and 5 this journey is self-contained: it builds its own source
and consumer domains over scratch Unity Catalog tables it creates and drops
itself, so it never touches ``zztestscenario1``.

Both domains (``ZzTestVirtualSource`` and ``ZzTestVirtualConsumer``) are
intentionally **not** deleted at the end so they can be inspected in the UI.

Run (against the local dev server, started separately via ``scripts/start.sh``):

    set -a && source .env && set +a
    ONTOBRICKS_SCENARIO_LIVE=1 \\
    uv run --frozen pytest tests/e2e/scenarios/test_scenario_06_virtual_entities.py \\
        -m scenario -v -s --no-cov
"""

from __future__ import annotations

import json
import os

import pytest

from tests.e2e.scenarios._harness import (
    VIRTUAL_CONSUMER_DOMAIN_NAME,
    VIRTUAL_SOURCE_DOMAIN_NAME,
    chain_marker,
    csrf_headers,
    json_body,
    make_step,
    poll_task,
    scenario_catalog,
    scenario_schema,
)

# ── Gate: this is a live, mutating journey against a real warehouse ─────────
pytestmark = [
    pytest.mark.skipif(
        os.environ.get("ONTOBRICKS_SCENARIO_LIVE") != "1",
        reason="live scenario — set ONTOBRICKS_SCENARIO_LIVE=1 to run "
        "(needs a running app + warehouse; writes durable domains + scratch "
        "UC tables it drops on teardown)",
    ),
    *chain_marker("scenario_6", depends=("scenario_0",)),
]

_SRC_NAME = VIRTUAL_SOURCE_DOMAIN_NAME
_SRC_FOLDER = _SRC_NAME.lower()
_SRC_BASE_URI = f"http://ontobricks.ai/{_SRC_NAME}#"

_DST_NAME = VIRTUAL_CONSUMER_DOMAIN_NAME
_DST_FOLDER = _DST_NAME.lower()
_DST_BASE_URI = f"http://ontobricks.ai/{_DST_NAME}#"

_CATALOG = scenario_catalog()
_SCHEMA = scenario_schema()
_PREFIX = os.environ.get("ONTOBRICKS_SCENARIO6_PREFIX", "virtual_scratch")

# Source scratch tables (4 entities)
_TBL_REGIONS = f"{_PREFIX}_regions"
_TBL_ACCOUNTS = f"{_PREFIX}_accounts"
_TBL_PRODUCTS = f"{_PREFIX}_products"
_TBL_CUSTOMERS = f"{_PREFIX}_customers"

# Consumer scratch tables (3 local entities)
_TBL_AGENTS = f"{_PREFIX}_agents"
_TBL_TICKETS = f"{_PREFIX}_tickets"
_TBL_ESCALATIONS = f"{_PREFIX}_escalations"

_FQ_REGIONS = f"{_CATALOG}.{_SCHEMA}.{_TBL_REGIONS}"
_FQ_ACCOUNTS = f"{_CATALOG}.{_SCHEMA}.{_TBL_ACCOUNTS}"
_FQ_PRODUCTS = f"{_CATALOG}.{_SCHEMA}.{_TBL_PRODUCTS}"
_FQ_CUSTOMERS = f"{_CATALOG}.{_SCHEMA}.{_TBL_CUSTOMERS}"
_FQ_AGENTS = f"{_CATALOG}.{_SCHEMA}.{_TBL_AGENTS}"
_FQ_TICKETS = f"{_CATALOG}.{_SCHEMA}.{_TBL_TICKETS}"
_FQ_ESCALATIONS = f"{_CATALOG}.{_SCHEMA}.{_TBL_ESCALATIONS}"

_ALL_SCRATCH_TABLES = (
    _FQ_ESCALATIONS,
    _FQ_TICKETS,
    _FQ_AGENTS,
    _FQ_CUSTOMERS,
    _FQ_PRODUCTS,
    _FQ_ACCOUNTS,
    _FQ_REGIONS,
)

_VIRTUAL_ENTITY_NAMES = ("Customer", "Account", "Product", "Region")

_BUILD_TIMEOUT_S = int(os.environ.get("ONTOBRICKS_SCENARIO6_BUILD_TIMEOUT", "420"))
_REASONING_TIMEOUT_S = int(os.environ.get("ONTOBRICKS_SCENARIO6_REASONING_TIMEOUT", "420"))

_SRC_OWL = f"""@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <{_SRC_BASE_URI}> .

<http://ontobricks.ai/{_SRC_NAME}> a owl:Ontology ;
    rdfs:label "{_SRC_NAME}" .

:Customer a owl:Class ;
    rdfs:label "Customer" .

:Account a owl:Class ;
    rdfs:label "Account" .

:Product a owl:Class ;
    rdfs:label "Product" .

:Region a owl:Class ;
    rdfs:label "Region" .

:fullName a owl:DatatypeProperty ;
    rdfs:label "fullName" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:loyaltyPoints a owl:DatatypeProperty ;
    rdfs:label "loyaltyPoints" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:integer .

:accountName a owl:DatatypeProperty ;
    rdfs:label "accountName" ;
    rdfs:domain :Account ;
    rdfs:range xsd:string .

:tier a owl:DatatypeProperty ;
    rdfs:label "tier" ;
    rdfs:domain :Account ;
    rdfs:range xsd:string .

:productName a owl:DatatypeProperty ;
    rdfs:label "productName" ;
    rdfs:domain :Product ;
    rdfs:range xsd:string .

:category a owl:DatatypeProperty ;
    rdfs:label "category" ;
    rdfs:domain :Product ;
    rdfs:range xsd:string .

:regionName a owl:DatatypeProperty ;
    rdfs:label "regionName" ;
    rdfs:domain :Region ;
    rdfs:range xsd:string .

:countryCode a owl:DatatypeProperty ;
    rdfs:label "countryCode" ;
    rdfs:domain :Region ;
    rdfs:range xsd:string .

:belongsToAccount a owl:ObjectProperty ;
    rdfs:label "belongsToAccount" ;
    rdfs:domain :Customer ;
    rdfs:range :Account .

:locatedInRegion a owl:ObjectProperty ;
    rdfs:label "locatedInRegion" ;
    rdfs:domain :Account ;
    rdfs:range :Region .

:subscribesTo a owl:ObjectProperty ;
    rdfs:label "subscribesTo" ;
    rdfs:domain :Customer ;
    rdfs:range :Product .
"""

_SRC_MAPPING = {
    "entities": [
        {
            "ontology_class": f"{_SRC_BASE_URI}Customer",
            "ontology_class_label": "Customer",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_CUSTOMERS,
            "id_column": "customer_id",
            "label_column": "full_name",
            "attribute_mappings": {
                "fullName": "full_name",
                "loyaltyPoints": "loyalty_points",
            },
        },
        {
            "ontology_class": f"{_SRC_BASE_URI}Account",
            "ontology_class_label": "Account",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_ACCOUNTS,
            "id_column": "account_id",
            "label_column": "account_name",
            "attribute_mappings": {
                "accountName": "account_name",
                "tier": "tier",
            },
        },
        {
            "ontology_class": f"{_SRC_BASE_URI}Product",
            "ontology_class_label": "Product",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_PRODUCTS,
            "id_column": "product_id",
            "label_column": "product_name",
            "attribute_mappings": {
                "productName": "product_name",
                "category": "category",
            },
        },
        {
            "ontology_class": f"{_SRC_BASE_URI}Region",
            "ontology_class_label": "Region",
            "catalog": _CATALOG,
            "schema": _SCHEMA,
            "table": _TBL_REGIONS,
            "id_column": "region_id",
            "label_column": "region_name",
            "attribute_mappings": {
                "regionName": "region_name",
                "countryCode": "country_code",
            },
        },
    ],
    "relationships": [
        {
            "property": f"{_SRC_BASE_URI}belongsToAccount",
            "property_label": "belongsToAccount",
            "source_class": f"{_SRC_BASE_URI}Customer",
            "source_class_label": "Customer",
            "target_class": f"{_SRC_BASE_URI}Account",
            "target_class_label": "Account",
            "source_table": _FQ_CUSTOMERS,
            "target_table": _FQ_ACCOUNTS,
            "sql_query": f"SELECT customer_id, account_id FROM {_FQ_CUSTOMERS}",
            "source_id_column": "customer_id",
            "target_id_column": "account_id",
            "direction": "forward",
        },
        {
            "property": f"{_SRC_BASE_URI}locatedInRegion",
            "property_label": "locatedInRegion",
            "source_class": f"{_SRC_BASE_URI}Account",
            "source_class_label": "Account",
            "target_class": f"{_SRC_BASE_URI}Region",
            "target_class_label": "Region",
            "source_table": _FQ_ACCOUNTS,
            "target_table": _FQ_REGIONS,
            "sql_query": f"SELECT account_id, region_id FROM {_FQ_ACCOUNTS}",
            "source_id_column": "account_id",
            "target_id_column": "region_id",
            "direction": "forward",
        },
        {
            "property": f"{_SRC_BASE_URI}subscribesTo",
            "property_label": "subscribesTo",
            "source_class": f"{_SRC_BASE_URI}Customer",
            "source_class_label": "Customer",
            "target_class": f"{_SRC_BASE_URI}Product",
            "target_class_label": "Product",
            "source_table": _FQ_CUSTOMERS,
            "target_table": _FQ_PRODUCTS,
            "sql_query": f"SELECT customer_id, product_id FROM {_FQ_CUSTOMERS}",
            "source_id_column": "customer_id",
            "target_id_column": "product_id",
            "direction": "forward",
        },
    ],
}

_DST_OWL = f"""@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix : <{_DST_BASE_URI}> .

<http://ontobricks.ai/{_DST_NAME}> a owl:Ontology ;
    rdfs:label "{_DST_NAME}" .

:SupportTicket a owl:Class ;
    rdfs:label "SupportTicket" .

:PriorityTicket a owl:Class ;
    rdfs:label "PriorityTicket" ;
    rdfs:subClassOf :SupportTicket .

:SupportAgent a owl:Class ;
    rdfs:label "SupportAgent" .

:Escalation a owl:Class ;
    rdfs:label "Escalation" .

:VipCustomer a owl:Class ;
    rdfs:label "VipCustomer" .

:subject a owl:DatatypeProperty ;
    rdfs:label "subject" ;
    rdfs:domain :SupportTicket ;
    rdfs:range xsd:string .

:severity a owl:DatatypeProperty ;
    rdfs:label "severity" ;
    rdfs:domain :SupportTicket ;
    rdfs:range xsd:string .

:agentName a owl:DatatypeProperty ;
    rdfs:label "agentName" ;
    rdfs:domain :SupportAgent ;
    rdfs:range xsd:string .

:reason a owl:DatatypeProperty ;
    rdfs:label "reason" ;
    rdfs:domain :Escalation ;
    rdfs:range xsd:string .

:assignedTo a owl:ObjectProperty ;
    rdfs:label "assignedTo" ;
    rdfs:domain :SupportTicket ;
    rdfs:range :SupportAgent .

:escalatesTicket a owl:ObjectProperty ;
    rdfs:label "escalatesTicket" ;
    rdfs:domain :Escalation ;
    rdfs:range :SupportTicket .
"""

_step = make_step("scenario_6")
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
    """Create scratch UC tables before the journey and drop them on teardown."""
    wh = _open_warehouse()
    _step(f"creating scratch tables under {_CATALOG}.{_SCHEMA} ({_PREFIX}_*)")
    for fq in _ALL_SCRATCH_TABLES:
        wh.execute_statement(f"DROP TABLE IF EXISTS {fq}")

    # Source tables (4 entities with FK columns for 3 relationships)
    wh.execute_statement(
        f"CREATE TABLE {_FQ_REGIONS} "
        "(region_id STRING, region_name STRING, country_code STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_REGIONS} VALUES "
        "('r1', 'EMEA West', 'FR'), "
        "('r2', 'North America', 'US')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_ACCOUNTS} "
        "(account_id STRING, account_name STRING, tier STRING, region_id STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_ACCOUNTS} VALUES "
        "('a1', 'Acme Global', 'Enterprise', 'r1'), "
        "('a2', 'Beta Retail', 'Standard', 'r2')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_PRODUCTS} "
        "(product_id STRING, product_name STRING, category STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_PRODUCTS} VALUES "
        "('p1', 'Lakehouse Pro', 'Platform'), "
        "('p2', 'Analytics Starter', 'BI')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_CUSTOMERS} "
        "(customer_id STRING, full_name STRING, loyalty_points INT, "
        "account_id STRING, product_id STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_CUSTOMERS} VALUES "
        "('c1', 'Alice VIP', 2500, 'a1', 'p1'), "
        "('c2', 'Bob Standard', 200, 'a2', 'p2')"
    )

    # Consumer tables (3 local entities with FK columns to virtual & local entities)
    wh.execute_statement(
        f"CREATE TABLE {_FQ_AGENTS} "
        "(agent_id STRING, agent_name STRING, region_id STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_AGENTS} VALUES "
        "('ag1', 'Claire Support', 'r1'), "
        "('ag2', 'David Ops', 'r2')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_TICKETS} "
        "(ticket_id STRING, customer_id STRING, product_id STRING, "
        "agent_id STRING, subject STRING, severity STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_TICKETS} VALUES "
        "('t1', 'c1', 'p1', 'ag1', 'Priority onboarding', 'High'), "
        "('t2', 'c2', 'p2', 'ag2', 'Password reset', 'Low')"
    )

    wh.execute_statement(
        f"CREATE TABLE {_FQ_ESCALATIONS} "
        "(escalation_id STRING, ticket_id STRING, account_id STRING, reason STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_ESCALATIONS} VALUES "
        "('e1', 't1', 'a1', 'Executive SLA breach risk')"
    )

    try:
        yield wh
    finally:
        _step("dropping scratch tables")
        for fq in _ALL_SCRATCH_TABLES:
            try:
                wh.execute_statement(f"DROP TABLE IF EXISTS {fq}")
            except Exception as exc:  # noqa: BLE001
                _step(f"warning: cleanup failed for DROP TABLE IF EXISTS {fq!r}: {exc}")


class TestScenario6VirtualEntities:
    """Source context (4 entities, 3 rels) → link 4 virtual entities → extend consumer → rule."""

    def test_virtual_entity_link_and_business_rule(
        self, scenario_page, scenario_base, _scratch_tables
    ):
        page = scenario_page
        base = scenario_base

        def headers() -> dict:
            return _csrf_headers(page.context)

        def post(path: str, body: dict | None = None, timeout: int = 60_000):
            return page.context.request.post(
                f"{base}{path}",
                headers=headers(),
                data=json.dumps(body if body is not None else {}),
                timeout=timeout,
            )

        def get(path: str, timeout: int = 60_000):
            return page.context.request.get(f"{base}{path}", timeout=timeout)

        def ok(resp) -> dict:
            assert resp.status == 200, resp.text()
            body = _json(resp)
            assert body.get("success") is True, body
            return body

        def delete_domain_if_exists(folder: str) -> None:
            listed = _json(get("/domain/list-projects")).get("domains", []) or []
            names = {
                (d if isinstance(d, str) else (d.get("name") or d.get("folder") or "")).lower()
                for d in listed
            }
            if folder in names:
                _step(f"'{folder}' exists — deleting it for a clean rebuild")
                resp = page.context.request.delete(
                    f"{base}/settings/registry/domains/{folder}",
                    headers=headers(),
                    timeout=60_000,
                )
                assert resp.status in (200, 204), resp.text()

        # ── 1. Prime session & clean slate ───────────────────────────────────
        _step(f"priming session at {base}")
        page.goto(base)
        page.wait_for_load_state("domcontentloaded")
        delete_domain_if_exists(_DST_FOLDER)
        delete_domain_if_exists(_SRC_FOLDER)

        # ── 2. Create & prepare source context (ZzTestVirtualSource) ─────────
        _step(f"creating source context '{_SRC_NAME}' (4 entities, 3 relationships)")
        assert post("/domain/reset").status == 200
        ok(
            post(
                "/domain/info",
                {
                    "name": _SRC_NAME,
                    "description": (
                        "Live scenario: source context with 4 entities and 3 relationships "
                        "for virtual entity tests"
                    ),
                    "base_uri": _SRC_BASE_URI,
                    "graph_backend": "databricks",
                    "lakehouse_materialization": "view",
                },
            )
        )
        ok(
            post(
                "/domain/metadata/initialize",
                {
                    "catalog": _CATALOG,
                    "schema": _SCHEMA,
                    "selected_tables": [
                        _TBL_CUSTOMERS,
                        _TBL_ACCOUNTS,
                        _TBL_PRODUCTS,
                        _TBL_REGIONS,
                    ],
                },
                timeout=120_000,
            )
        )
        assert post("/ontology/parse-owl", {"content": _SRC_OWL}).status == 200
        assert post("/mapping/save", {"config": _SRC_MAPPING}).status == 200
        ok(post("/domain/save-to-uc", timeout=120_000))

        _step(f"preparing source graph for '{_SRC_NAME}'")
        src_build = ok(post("/dtwin/databricks-build/start", {}, timeout=120_000))
        src_task = _poll_task(
            page, base, src_build["task_id"], _BUILD_TIMEOUT_S, label="source prepare"
        )
        assert src_task.get("status") == "completed", src_task

        # ── 3. Create consumer context (ZzTestVirtualConsumer) ───────────────
        _step(f"creating consumer context '{_DST_NAME}' (3 local entities + extensions)")
        assert post("/domain/reset").status == 200
        ok(
            post(
                "/domain/info",
                {
                    "name": _DST_NAME,
                    "description": (
                        "Live scenario: consumer context linking 4 virtual entities and "
                        "extending with local entities and cross-context relationships"
                    ),
                    "base_uri": _DST_BASE_URI,
                    "graph_backend": "databricks",
                    "lakehouse_materialization": "view",
                },
            )
        )
        ok(
            post(
                "/domain/metadata/initialize",
                {
                    "catalog": _CATALOG,
                    "schema": _SCHEMA,
                    "selected_tables": [
                        _TBL_TICKETS,
                        _TBL_AGENTS,
                        _TBL_ESCALATIONS,
                    ],
                },
                timeout=120_000,
            )
        )
        assert post("/ontology/parse-owl", {"content": _DST_OWL}).status == 200

        # ── 4. Link all 4 entities as virtual entities from ZzTestVirtualSource
        _step(f"listing versions and catalog of '{_SRC_FOLDER}' for entity import")
        versions_body = ok(get(f"/ontology/entity-import/domains/{_SRC_FOLDER}/versions"))
        versions = versions_body.get("versions") or []
        assert versions, f"No versions found for {_SRC_FOLDER}: {versions_body}"
        src_version = str(
            versions[0].get("version") if isinstance(versions[0], dict) else versions[0]
        )

        catalog_body = ok(
            get(f"/ontology/entity-import/domains/{_SRC_FOLDER}/catalog?version={src_version}")
        )
        catalog_names = {e.get("name") for e in (catalog_body.get("entities") or [])}
        for name in _VIRTUAL_ENTITY_NAMES:
            assert name in catalog_names, (name, catalog_body)

        _step(f"linking {len(_VIRTUAL_ENTITY_NAMES)} virtual entities: {_VIRTUAL_ENTITY_NAMES}")
        imp = ok(
            post(
                "/ontology/entity-import",
                {
                    "domain": _SRC_FOLDER,
                    "version": src_version,
                    "entities": [],
                    "links": list(_VIRTUAL_ENTITY_NAMES),
                },
            )
        )
        assert imp.get("success") is True, imp

        onto = _json(get("/ontology/load"))["config"]
        classes_by_name = {c.get("name"): c for c in onto.get("classes", [])}
        virtual_uris: dict[str, str] = {}
        for name in _VIRTUAL_ENTITY_NAMES:
            assert name in classes_by_name, sorted(classes_by_name)
            assert classes_by_name[name].get("reference") is True, classes_by_name[name]
            virtual_uris[name] = classes_by_name[name]["uri"]

        _step("verifying read-only source-entity views return inherited attributes")
        expected_attrs = {
            "Customer": "loyaltyPoints",
            "Account": "tier",
            "Product": "category",
            "Region": "countryCode",
        }
        for entity_name, attr_name in expected_attrs.items():
            src_view = ok(get(f"/ontology/entity-import/source-entity?name={entity_name}"))
            entity_view = src_view.get("entity") or {}
            inherited_attrs = {
                a.get("name") for a in (entity_view.get("dataProperties") or [])
            }
            assert attr_name in inherited_attrs, (entity_name, attr_name, src_view)

        # ── 5. Wire 4 cross-context relationships + 2 local relationships ────
        _step("adding cross-context relationships to all 4 virtual entities and preparing graph")
        cross_context_rels = (
            ("reportedBy", f"{_DST_BASE_URI}SupportTicket", virtual_uris["Customer"]),
            ("concernsProduct", f"{_DST_BASE_URI}SupportTicket", virtual_uris["Product"]),
            ("coversRegion", f"{_DST_BASE_URI}SupportAgent", virtual_uris["Region"]),
            ("impactsAccount", f"{_DST_BASE_URI}Escalation", virtual_uris["Account"]),
        )
        for rel_name, domain_uri, range_uri in cross_context_rels:
            ok(
                post(
                    "/ontology/property/add",
                    {
                        "name": rel_name,
                        "uri": f"{_DST_BASE_URI}{rel_name}",
                        "type": "object",
                        "domain": domain_uri,
                        "range": range_uri,
                    },
                )
            )

        dst_mapping = {
            "entities": [
                {
                    "ontology_class": f"{_DST_BASE_URI}SupportTicket",
                    "ontology_class_label": "SupportTicket",
                    "catalog": _CATALOG,
                    "schema": _SCHEMA,
                    "table": _TBL_TICKETS,
                    "id_column": "ticket_id",
                    "label_column": "subject",
                    "attribute_mappings": {
                        "subject": "subject",
                        "severity": "severity",
                    },
                },
                {
                    "ontology_class": f"{_DST_BASE_URI}SupportAgent",
                    "ontology_class_label": "SupportAgent",
                    "catalog": _CATALOG,
                    "schema": _SCHEMA,
                    "table": _TBL_AGENTS,
                    "id_column": "agent_id",
                    "label_column": "agent_name",
                    "attribute_mappings": {
                        "agentName": "agent_name",
                    },
                },
                {
                    "ontology_class": f"{_DST_BASE_URI}Escalation",
                    "ontology_class_label": "Escalation",
                    "catalog": _CATALOG,
                    "schema": _SCHEMA,
                    "table": _TBL_ESCALATIONS,
                    "id_column": "escalation_id",
                    "label_column": "reason",
                    "attribute_mappings": {
                        "reason": "reason",
                    },
                },
            ],
            "relationships": [
                {
                    "property": f"{_DST_BASE_URI}reportedBy",
                    "property_label": "reportedBy",
                    "source_class": f"{_DST_BASE_URI}SupportTicket",
                    "source_class_label": "SupportTicket",
                    "target_class": virtual_uris["Customer"],
                    "target_class_label": "Customer",
                    "source_table": _FQ_TICKETS,
                    "target_table": _FQ_CUSTOMERS,
                    "sql_query": f"SELECT ticket_id, customer_id FROM {_FQ_TICKETS}",
                    "source_id_column": "ticket_id",
                    "target_id_column": "customer_id",
                    "direction": "forward",
                },
                {
                    "property": f"{_DST_BASE_URI}concernsProduct",
                    "property_label": "concernsProduct",
                    "source_class": f"{_DST_BASE_URI}SupportTicket",
                    "source_class_label": "SupportTicket",
                    "target_class": virtual_uris["Product"],
                    "target_class_label": "Product",
                    "source_table": _FQ_TICKETS,
                    "target_table": _FQ_PRODUCTS,
                    "sql_query": f"SELECT ticket_id, product_id FROM {_FQ_TICKETS}",
                    "source_id_column": "ticket_id",
                    "target_id_column": "product_id",
                    "direction": "forward",
                },
                {
                    "property": f"{_DST_BASE_URI}assignedTo",
                    "property_label": "assignedTo",
                    "source_class": f"{_DST_BASE_URI}SupportTicket",
                    "source_class_label": "SupportTicket",
                    "target_class": f"{_DST_BASE_URI}SupportAgent",
                    "target_class_label": "SupportAgent",
                    "source_table": _FQ_TICKETS,
                    "target_table": _FQ_AGENTS,
                    "sql_query": f"SELECT ticket_id, agent_id FROM {_FQ_TICKETS}",
                    "source_id_column": "ticket_id",
                    "target_id_column": "agent_id",
                    "direction": "forward",
                },
                {
                    "property": f"{_DST_BASE_URI}coversRegion",
                    "property_label": "coversRegion",
                    "source_class": f"{_DST_BASE_URI}SupportAgent",
                    "source_class_label": "SupportAgent",
                    "target_class": virtual_uris["Region"],
                    "target_class_label": "Region",
                    "source_table": _FQ_AGENTS,
                    "target_table": _FQ_REGIONS,
                    "sql_query": f"SELECT agent_id, region_id FROM {_FQ_AGENTS}",
                    "source_id_column": "agent_id",
                    "target_id_column": "region_id",
                    "direction": "forward",
                },
                {
                    "property": f"{_DST_BASE_URI}escalatesTicket",
                    "property_label": "escalatesTicket",
                    "source_class": f"{_DST_BASE_URI}Escalation",
                    "source_class_label": "Escalation",
                    "target_class": f"{_DST_BASE_URI}SupportTicket",
                    "target_class_label": "SupportTicket",
                    "source_table": _FQ_ESCALATIONS,
                    "target_table": _FQ_TICKETS,
                    "sql_query": f"SELECT escalation_id, ticket_id FROM {_FQ_ESCALATIONS}",
                    "source_id_column": "escalation_id",
                    "target_id_column": "ticket_id",
                    "direction": "forward",
                },
                {
                    "property": f"{_DST_BASE_URI}impactsAccount",
                    "property_label": "impactsAccount",
                    "source_class": f"{_DST_BASE_URI}Escalation",
                    "source_class_label": "Escalation",
                    "target_class": virtual_uris["Account"],
                    "target_class_label": "Account",
                    "source_table": _FQ_ESCALATIONS,
                    "target_table": _FQ_ACCOUNTS,
                    "sql_query": f"SELECT escalation_id, account_id FROM {_FQ_ESCALATIONS}",
                    "source_id_column": "escalation_id",
                    "target_id_column": "account_id",
                    "direction": "forward",
                },
            ],
        }
        assert post("/mapping/save", {"config": dst_mapping}).status == 200
        ok(post("/domain/save-to-uc", timeout=120_000))

        dst_build = ok(post("/dtwin/databricks-build/start", {}, timeout=120_000))
        dst_task = _poll_task(
            page, base, dst_build["task_id"], _BUILD_TIMEOUT_S, label="consumer prepare"
        )
        assert dst_task.get("status") == "completed", dst_task

        # ── 6. IF-THEN business rules on the virtual entity ──────────────────
        _step("verifying a rule that writes to virtual Customer is rejected (read-only guard)")
        bad_resp = post(
            "/ontology/if-then/save",
            {
                "rule": {
                    "name": "InvalidVirtualWriteRule",
                    "description": "Must be rejected: cannot write to virtual entity",
                    "antecedent": (
                        "Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ "
                        "builtin:greaterThan(?lp, 1000)"
                    ),
                    "consequent": "VipCustomer(?c)",
                    "enabled": True,
                },
                "index": -1,
            },
        )
        assert bad_resp.status == 400, bad_resp.text()
        assert "virtual entity" in bad_resp.text().lower(), bad_resp.text()

        _step("saving IF-THEN rule reading virtual Customer.loyaltyPoints → local PriorityTicket")
        ok(
            post(
                "/ontology/if-then/save",
                {
                    "rule": {
                        "name": "VirtualVipTicketRule",
                        "description": "Escalate tickets reported by high-loyalty virtual customers",
                        "antecedent": (
                            "SupportTicket(?t) ^ reportedBy(?t, ?c) ^ "
                            "Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ "
                            "builtin:greaterThan(?lp, 1000)"
                        ),
                        "consequent": "PriorityTicket(?t)",
                        "enabled": True,
                    },
                    "index": -1,
                },
            )
        )
        ok(post("/domain/save-to-uc", timeout=120_000))

        _step("running reasoning on consumer context (virtual entity rule)")
        rsn_start = ok(
            post(
                "/dtwin/reasoning/start",
                {
                    "tbox": False,
                    "if_then": True,
                    "graph": False,
                    "sparql_rules": False,
                },
                timeout=120_000,
            )
        )
        rsn_task = _poll_task(
            page, base, rsn_start["task_id"], _REASONING_TIMEOUT_S, label="virtual reasoning"
        )
        assert rsn_task.get("status") == "completed", rsn_task
        result = rsn_task.get("result") or {}
        inferred_count = int(result.get("inferred_count", 0) or 0)
        assert inferred_count >= 1, f"Expected PriorityTicket inference for Alice VIP, got: {result}"
        _step(f"virtual entity reasoning inferred {inferred_count} triple(s)")

        # Materialise into consumer overrides
        mat = ok(
            post(
                "/dtwin/reasoning/materialize",
                {"task_id": rsn_start["task_id"], "materialize_graph": True},
                timeout=120_000,
            )
        )
        assert int(mat.get("materialize_graph_count", 0) or 0) >= 1, mat

        # ── 7. Optional live MCP cross-context question answering ────────────
        mcp_base = (os.environ.get("ONTOBRICKS_LIVE_MCP_BASE") or "").rstrip("/")
        if mcp_base:
            import json as json_mod
            import subprocess as _subprocess
            import uuid as _uuid

            import httpx

            def _publish_v1(folder: str) -> None:
                ok(post(f"/review/{folder}/1/submit", {"comment": "Scenario 6 MCP publish"}))
                ok(
                    post(
                        f"/review/{folder}/1/signoff",
                        {"decision": "approve", "comment": "Scenario 6 MCP approve"},
                    )
                )
                pub = ok(
                    post(
                        f"/review/{folder}/1/publish",
                        {"comment": "Scenario 6 MCP publish"},
                        timeout=180_000,
                    )
                )
                serve_tid = pub.get("serve_task_id")
                if serve_tid:
                    serve_task = _poll_task(
                        page, base, serve_tid, _BUILD_TIMEOUT_S, label=f"publish {folder}"
                    )
                    assert serve_task.get("status") == "completed", serve_task

            _step("publishing source and consumer contexts for live MCP cross-context queries")
            _publish_v1(_SRC_FOLDER)
            _publish_v1(_DST_FOLDER)

            dbx_cmd = ["databricks", "auth", "token", "-o", "json"]
            if os.environ.get("DATABRICKS_CONFIG_PROFILE"):
                dbx_cmd.extend(["--profile", os.environ["DATABRICKS_CONFIG_PROFILE"]])
            token = json_mod.loads(_subprocess.check_output(dbx_cmd, text=True)).get("access_token")
            assert token, "Could not mint Databricks bearer token for live MCP test"
            mcp_headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            }

            def _parse_mcp_body(resp: httpx.Response) -> dict:
                ctype = resp.headers.get("content-type", "")
                if "text/event-stream" in ctype:
                    for line in resp.text.splitlines():
                        if line.startswith("data:"):
                            chunk = line[5:].strip()
                            if chunk:
                                return json_mod.loads(chunk)
                    return {}
                return resp.json()

            with httpx.Client(base_url=mcp_base, timeout=60.0) as mcp_client:
                init_resp = mcp_client.post(
                    "/mcp",
                    headers=mcp_headers,
                    json={
                        "jsonrpc": "2.0",
                        "id": str(_uuid.uuid4()),
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {},
                            "clientInfo": {"name": "scenario-6-mcp", "version": "0.1"},
                        },
                    },
                )
                assert init_resp.status_code == 200, init_resp.text[:300]
                sid = init_resp.headers.get("mcp-session-id")
                if sid:
                    mcp_headers["Mcp-Session-Id"] = sid

                def _mcp_tool(name: str, arguments: dict) -> str:
                    r = mcp_client.post(
                        "/mcp",
                        headers=mcp_headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": str(_uuid.uuid4()),
                            "method": "tools/call",
                            "params": {"name": name, "arguments": arguments},
                        },
                    )
                    assert r.status_code == 200, f"MCP {name} HTTP {r.status_code}: {r.text[:300]}"
                    payload = _parse_mcp_body(r)
                    assert "error" not in payload, f"MCP {name} error: {payload}"
                    content = (payload.get("result") or {}).get("content") or []
                    return "\n".join(c.get("text", "") for c in content if isinstance(c, dict))

                _step("MCP: list_domains includes both published source & consumer contexts")
                domains_text = _mcp_tool("list_domains", {})
                assert _SRC_FOLDER in domains_text.lower(), domains_text[:400]
                assert _DST_FOLDER in domains_text.lower(), domains_text[:400]

                _step("MCP: describe_ontology on consumer exposes local + virtual entities")
                onto_text = _mcp_tool("describe_ontology", {"domain_name": _DST_FOLDER})
                assert "SupportTicket" in onto_text, onto_text[:400]
                assert "Customer" in onto_text, onto_text[:400]

                _step("MCP: describe_entity on consumer SupportTicket finds linked virtual Customer")
                ticket_text = _mcp_tool(
                    "describe_entity",
                    {"search": "SupportTicket", "domain_name": _DST_FOLDER},
                )
                assert "Customer" in ticket_text or "reportedBy" in ticket_text, ticket_text[:400]

                _step("MCP: describe_entity on source context resolves virtual Customer attributes")
                customer_text = _mcp_tool(
                    "describe_entity",
                    {"search": "Alice", "domain_name": _SRC_FOLDER},
                )
                assert "Alice" in customer_text, customer_text[:400]
                _step("MCP cross-context virtual entity queries passed")
        else:
            _step("skipping live MCP cross-context step (ONTOBRICKS_LIVE_MCP_BASE not set)")

        _step(
            f"virtual entity scenario passed (virtual_entities={list(virtual_uris)}, "
            f"materialized={mat.get('materialize_graph_count')})"
        )
