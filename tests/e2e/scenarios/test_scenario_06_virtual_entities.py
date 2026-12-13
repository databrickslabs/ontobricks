"""
E2E (LIVE) — ``test_scenario_6``: Virtual entities (reference classes linked
from a source context), cross-context relationships, and IF-THEN business rules
on virtual entities.

One connected journey against a running app and a real SQL warehouse:

    1. create and prepare a **source context** (``ZzTestVirtualSource``) on the
       Lakehouse zero-copy backend with a ``Customer`` entity (``fullName``,
       ``loyaltyPoints``) backed by a scratch UC table (one high-loyalty
       customer and one low-loyalty customer)
    2. create a **consumer context** (``ZzTestVirtualConsumer``) with a local
       ``SupportTicket`` entity (``subject``) and a ``VipCustomer`` class
    3. **import ``Customer`` as a virtual entity** (reference class) from
       ``ZzTestVirtualSource`` via ``/ontology/entity-import`` (``links``),
       verify it is marked ``reference=True`` and that
       ``/ontology/entity-import/source-entity`` returns its inherited source
       attributes
    4. wire a relationship ``reportedBy`` from local ``SupportTicket`` to
       virtual ``Customer``, map it, and **prepare** the consumer graph
    5. declare an **IF-THEN business rule** reading the virtual entity's
       inherited ``loyaltyPoints`` attribute:
       ``Customer(?c) ^ loyaltyPoints(?c, ?lp) ^ builtin:greaterThan(?lp, 1000) -> VipCustomer(?c)``
    6. **run reasoning & materialise** on ``ZzTestVirtualConsumer``: verify the
       high-loyalty customer is inferred as ``VipCustomer``, the low-loyalty
       customer is not, and the source context is untouched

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

_CATALOG = os.environ.get("ONTOBRICKS_SCENARIO_CATALOG", "benoit_cayla")
_SCHEMA = os.environ.get("ONTOBRICKS_SCENARIO_SCHEMA", "customer")
_PREFIX = os.environ.get("ONTOBRICKS_SCENARIO6_PREFIX", "virtual_scratch")
_TBL_CUSTOMERS = f"{_PREFIX}_customers"
_TBL_TICKETS = f"{_PREFIX}_tickets"
_FQ_CUSTOMERS = f"{_CATALOG}.{_SCHEMA}.{_TBL_CUSTOMERS}"
_FQ_TICKETS = f"{_CATALOG}.{_SCHEMA}.{_TBL_TICKETS}"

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

:fullName a owl:DatatypeProperty ;
    rdfs:label "fullName" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:string .

:loyaltyPoints a owl:DatatypeProperty ;
    rdfs:label "loyaltyPoints" ;
    rdfs:domain :Customer ;
    rdfs:range xsd:integer .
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
    ],
    "relationships": [],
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

:VipCustomer a owl:Class ;
    rdfs:label "VipCustomer" .

:subject a owl:DatatypeProperty ;
    rdfs:label "subject" ;
    rdfs:domain :SupportTicket ;
    rdfs:range xsd:string .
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
    wh.execute_statement(f"DROP TABLE IF EXISTS {_FQ_CUSTOMERS}")
    wh.execute_statement(f"DROP TABLE IF EXISTS {_FQ_TICKETS}")
    wh.execute_statement(
        f"CREATE TABLE {_FQ_CUSTOMERS} "
        "(customer_id STRING, full_name STRING, loyalty_points INT) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_CUSTOMERS} VALUES "
        "('c1', 'Alice VIP', 2500), "
        "('c2', 'Bob Standard', 200)"
    )
    wh.execute_statement(
        f"CREATE TABLE {_FQ_TICKETS} "
        "(ticket_id STRING, customer_id STRING, subject STRING) USING DELTA"
    )
    wh.execute_statement(
        f"INSERT INTO {_FQ_TICKETS} VALUES "
        "('t1', 'c1', 'Priority onboarding'), "
        "('t2', 'c2', 'Password reset')"
    )
    try:
        yield wh
    finally:
        _step("dropping scratch tables")
        for stmt in (
            f"DROP TABLE IF EXISTS {_FQ_TICKETS}",
            f"DROP TABLE IF EXISTS {_FQ_CUSTOMERS}",
        ):
            try:
                wh.execute_statement(stmt)
            except Exception as exc:  # noqa: BLE001
                _step(f"warning: cleanup failed for {stmt!r}: {exc}")


class TestScenario6VirtualEntities:
    """Source context → link virtual entity → cross-context rule → reasoning."""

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
        _step(f"creating source context '{_SRC_NAME}'")
        assert post("/domain/reset").status == 200
        ok(
            post(
                "/domain/info",
                {
                    "name": _SRC_NAME,
                    "description": "Live scenario: source context for virtual entity tests",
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
                    "selected_tables": [_TBL_CUSTOMERS],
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
        _step(f"creating consumer context '{_DST_NAME}'")
        assert post("/domain/reset").status == 200
        ok(
            post(
                "/domain/info",
                {
                    "name": _DST_NAME,
                    "description": "Live scenario: consumer context linking virtual Customer",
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
                    "selected_tables": [_TBL_TICKETS],
                },
                timeout=120_000,
            )
        )
        assert post("/ontology/parse-owl", {"content": _DST_OWL}).status == 200

        # ── 4. Link Customer as a virtual entity from ZzTestVirtualSource ────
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
        assert "Customer" in catalog_names, catalog_body

        _step("linking 'Customer' as a virtual entity")
        imp = ok(
            post(
                "/ontology/entity-import",
                {
                    "domain": _SRC_FOLDER,
                    "version": src_version,
                    "entities": [],
                    "links": ["Customer"],
                },
            )
        )
        assert imp.get("success") is True, imp

        onto = _json(get("/ontology/load"))["config"]
        classes_by_name = {c.get("name"): c for c in onto.get("classes", [])}
        assert "Customer" in classes_by_name, sorted(classes_by_name)
        assert classes_by_name["Customer"].get("reference") is True, classes_by_name["Customer"]
        customer_uri = classes_by_name["Customer"]["uri"]

        _step("verifying read-only source-entity view returns inherited attributes")
        src_view = ok(get("/ontology/entity-import/source-entity?name=Customer"))
        entity_view = src_view.get("entity") or {}
        inherited_attrs = {
            a.get("name")
            for a in (entity_view.get("dataProperties") or [])
        }
        assert "loyaltyPoints" in inherited_attrs, src_view

        # ── 5. Wire reportedBy (SupportTicket → virtual Customer) & prepare ─
        _step("adding reportedBy relationship to virtual Customer and preparing consumer graph")
        ok(
            post(
                "/ontology/property/add",
                {
                    "name": "reportedBy",
                    "type": "object",
                    "domain": f"{_DST_BASE_URI}SupportTicket",
                    "range": customer_uri,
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
                    },
                },
            ],
            "relationships": [
                {
                    "property": f"{_DST_BASE_URI}reportedBy",
                    "property_label": "reportedBy",
                    "source_class": f"{_DST_BASE_URI}SupportTicket",
                    "source_class_label": "SupportTicket",
                    "target_class": customer_uri,
                    "target_class_label": "Customer",
                    "source_table": _FQ_TICKETS,
                    "target_table": _FQ_CUSTOMERS,
                    "sql_query": f"SELECT ticket_id, customer_id FROM {_FQ_TICKETS}",
                    "source_id_column": "ticket_id",
                    "target_id_column": "customer_id",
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
        assert inferred_count >= 1, f"Expected VipCustomer inference for Alice VIP, got: {result}"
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
        _step(
            f"virtual entity scenario passed (customer_uri={customer_uri}, "
            f"materialized={mat.get('materialize_graph_count')})"
        )
