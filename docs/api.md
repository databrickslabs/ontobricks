# OntoBricks External REST API

The OntoBricks REST API provides stateless endpoints for external applications to query ontologies and retrieve domain metadata.

<!-- toc -->
**Contents**

- [Base URL](#base-url)
- [Interactive references](#interactive-references)
- [Authentication](#authentication)
- [CSRF Protection](#csrf-protection)
- [App liveness vs readiness](#app-liveness-vs-readiness)
- [Response Format](#response-format)
- [Endpoints](#endpoints)
- [GraphQL API](#graphql-api)
- [Knowledge Graph API](#knowledge-graph-api)
- [Example Usage](#example-usage)
- [Error Codes](#error-codes)
- [Notes](#notes)
- [Internal REST API reference (merged)](#internal-rest-api-reference-merged)
- [OntoBricks API Reference](#ontobricks-api-reference)
<!-- /toc -->

## Base URL

```
http://localhost:8000/api/v1
```

## Interactive references

Use **Settings → Developer → API** for the curated endpoint catalog and
interactive Try-it controls. Its selectors list registry domains and every
version (DRAFT, IN-REVIEW, and PUBLISHED). The selected-domain status distinguishes
ontology-only domains, graph-backed domains awaiting their first build, and
graph-ready domains; controls that require graph data are disabled until a
graph exists while ontology operations remain available.

The generated references remain available at `/api/docs` (Swagger UI),
`/api/redoc` (ReDoc), and `/api/openapi.json` (OpenAPI JSON).

## Authentication

All endpoints that access [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) require Databricks authentication. Credentials can be provided via:

### HTTP Headers (Recommended)
```
X-Databricks-Host: https://your-workspace.cloud.databricks.com
X-Databricks-Token: dapi...your-token
```

### Request Body
```json
{
    "databricks_host": "https://your-workspace.cloud.databricks.com",
    "databricks_token": "dapi...your-token"
}
```

## CSRF Protection

State-changing requests (POST, PUT, PATCH, DELETE) to internal endpoints require a valid CSRF token:

1. The server sets a `csrf_token` cookie on first visit.
2. Include the cookie value in the `X-CSRF-Token` request header.
3. The `fetch()` wrapper in the frontend attaches this header automatically.
4. External API endpoints (`/api/v1/`) and GraphQL are exempted.
5. A request with no cookie, no header, or mismatching values is rejected with `403`.

## App liveness vs readiness

These are **not** the same as `GET /api/v1/health`.

| Endpoint | Who | What it returns |
|----------|-----|-----------------|
| `GET /health` | Public | Cheap liveness: `{status, version, service, timestamp}`. Always HTTP 200. No catalog names, paths, or exception text. |
| `GET /settings/diagnostics/readiness` | Admin | Full readiness: Databricks auth, [SQL warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/), registry DDL, [Lakebase](https://docs.databricks.com/aws/en/oltp/) USAGE, … as `{status, summary, checks}`. Settings → Health → Databricks calls this. |

Probes that only need HTTP 200 should keep calling `/health`. Anything that parsed the old `checks` list from `/health` must switch to the readiness endpoint.

## Response Format

All endpoints return JSON responses with a standard format:

### Success Response
```json
{
    "success": true,
    "data": { ... },
    "message": "Optional message"
}
```

### Error Response
```json
{
    "success": false,
    "error": "Error description"
}
```

---

## Endpoints

### Health Check

#### `GET /api/v1/health`

Check if the API is running.

**Response:**
```json
{
    "status": "healthy",
    "version": "<APP_VERSION>",
    "service": "OntoBricks API"
}
```

---

### Domain endpoints

URLs use `/api/v1/domains` and `/api/v1/domain/…` for **domain** operations (saved ontology + mappings).

#### `POST /api/v1/domains/list`

List domains in the [Lakebase](https://docs.databricks.com/aws/en/oltp/) registry identified by the catalog / schema / volume triplet (the volume name is the registry key, not a JSON-on-Volume store).

**Request:**
```json
{
    "catalog": "my_catalog",
    "schema": "my_schema",
    "volume": "my_volume"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "domains": [
            {
                "name": "my_domain.json",
                "path": "/Volumes/my_catalog/my_schema/my_volume/my_domain.json",
                "size": 15234
            }
        ],
        "count": 1
    }
}
```

---

#### `POST /api/v1/domain/info`

Get domain information and statistics.

**Request:**
```json
{
    "domain_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "name": "My Ontology Domain",
        "description": "Domain description",
        "uri": "https://example.com/ontology#",
        "author": "John Doe",
        "version": "1.0.0",
        "status": "PUBLISHED",
        "graph_backend": "none",
        "statistics": {
            "classes": 5,
            "properties": 3,
            "entities": 0,
            "relationships": 0,
            "has_r2rml": false
        }
    }
}
```

`graph_backend` is normalized to `none`, `lakebase`, `databricks`, or
`neo4j`. Legacy documents without the field report `lakebase`.

---

#### `POST /api/v1/domain/ontology`

Get full ontology details including classes and properties.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "base_uri": "http://example.org/ontology/",
        "prefix": "ont",
        "title": "My Ontology",
        "description": "Ontology description",
        "classes": [...],
        "properties": [...],
        "class_count": 5,
        "property_count": 3
    }
}
```

---

#### `POST /api/v1/domain/ontology/classes`

Get list of ontology classes with their URIs.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "classes": [
            {
                "name": "Person",
                "uri": "http://example.org/ontology/Person",
                "attributes": [
                    {"name": "firstName", "type": "string"},
                    {"name": "lastName", "type": "string"}
                ],
                "description": "A person entity"
            }
        ],
        "count": 1
    }
}
```

---

#### `POST /api/v1/domain/ontology/properties`

Get list of ontology properties (relationships) with their URIs.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "properties": [
            {
                "name": "worksFor",
                "uri": "http://example.org/ontology/worksFor",
                "domain": "Person",
                "range": "Company",
                "attributes": [],
                "description": "Employment relationship"
            }
        ],
        "count": 1
    }
}
```

---

#### `POST /api/v1/domain/mappings`

Get mapping details (entity and relationship mappings).

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "data_source_mappings": [...],
        "relationship_mappings": [...],
        "has_r2rml": true,
        "entity_mapping_count": 4,
        "relationship_mapping_count": 2
    }
}
```

---

#### `POST /api/v1/domain/r2rml`

Get the R2RML mapping content from a domain.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "r2rml": "@prefix rr: <http://www.w3.org/ns/r2rml#> ...",
        "format": "turtle"
    }
}
```

---

### Query Endpoints

#### `POST /api/v1/query`

Execute a SPARQL query against a domain's ontology.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json",
    "query": "SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 10",
    "limit": 100,
    "engine": "local",
    "output_format": "rows"
}
```

**Parameters:**
- `project_path` (required): Path to the domain JSON file in [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- `query` (required): SPARQL query string
- `limit` (optional): Maximum number of results (default: 100). For `CONSTRUCT`/`DESCRIBE` with `output_format=json-ld`, this truncates triples (not complete subgraphs).
- `engine` (optional): Query engine - `local` (RDFLib) or `spark` (default: `local`)
- `output_format` (optional): `rows` (default tabular bindings) or `json-ld` (`CONSTRUCT`/`DESCRIBE` only; rejected for `SELECT`/`ASK`)

**Response (rows):**
```json
{
    "success": true,
    "data": {
        "results": [
            {"s": "http://example.org/entity1", "p": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type", "o": "http://example.org/Person"}
        ],
        "columns": ["s", "p", "o"],
        "count": 1,
        "engine": "local"
    }
}
```

**Response (`output_format=json-ld` on CONSTRUCT/DESCRIBE):**
```json
{
    "success": true,
    "data": {
        "results": [],
        "columns": [],
        "count": 3,
        "engine": "local",
        "format": "json-ld",
        "jsonld": {
            "@context": {"ex": "http://example.org/"},
            "@graph": [{"@id": "ex:entity1", "@type": "ex:Person"}]
        }
    }
}
```

---

#### `POST /api/v1/query/validate`

Validate SPARQL query syntax.

**Request:**
```json
{
    "query": "SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 10"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "valid": true,
        "error": null
    }
}
```

---

#### `POST /api/v1/query/samples`

Get sample SPARQL queries generated for a domain.

**Request:**
```json
{
    "project_path": "/Volumes/catalog/schema/volume/domain.json"
}
```

**Response:**
```json
{
    "success": true,
    "data": {
        "queries": [
            {
                "name": "List all entity types",
                "description": "Returns all distinct entity types (classes) in the ontology",
                "query": "PREFIX ont: <http://example.org/> ..."
            }
        ],
        "count": 4
    }
}
```

---

## GraphQL API

OntoBricks auto-generates a typed GraphQL schema from each domain's ontology. Ontology classes become GraphQL types, data properties become scalar fields, and object properties become typed relationship fields with nested traversal.

**URL choice:** The same router is mounted twice on the main app: **in-app / browser** paths below use ``/graphql/...``. For the **mounted external API** (OpenAPI at ``/api/docs``), use ``/api/v1/graphql/...`` instead — same handlers and payloads, different prefix (see ``api.constants.EXTERNAL_GRAPHQL_PUBLIC_PREFIX``).

### Base URL (main UI server)

```
http://localhost:8000/graphql
```

For programmatic access via the external sub-application:

```
http://localhost:8000/api/v1/graphql
```

---

### List GraphQL-enabled domains

#### `GET /graphql`

Returns all domains in the configured registry that have a materialized triple store.

**Response:**
```json
{
    "success": true,
    "domains": [
        {
            "name": "my_domain",
            "description": ""
        }
    ],
    "message": null
}
```

---

### GraphiQL Playground

#### `GET /graphql/{project_name}`

Opens the interactive GraphiQL IDE for a specific domain. The playground provides auto-complete, documentation explorer, and query history.

**Parameters:**
- `project_name` (path, required): Name of the domain in the registry

---

### Execute GraphQL Query

#### `POST /graphql/{project_name}`

Execute a GraphQL query against the domain's auto-generated schema.

**Request:**
```json
{
    "query": "{ allCustomer(limit: 5) { id label hasInteraction { label } } }",
    "variables": {},
    "operationName": null,
    "depth": 2
}
```

**Parameters:**
- `project_name` (path, required): Name of the domain in the registry
- `query` (body, required): GraphQL query string
- `variables` (body, optional): Query variables
- `operationName` (body, optional): Operation name for multi-operation documents

**Response:**
```json
{
    "data": {
        "allCustomer": [
            {
                "id": "Customer/C001",
                "label": "Alice Smith",
                "hasInteraction": [
                    { "label": "Call 2024-01-15" }
                ]
            }
        ]
    }
}
```

---

### Schema Introspection (SDL)

#### `GET /graphql/{project_name}/schema`

Returns the full GraphQL Schema Definition Language (SDL) for the domain.

**Parameters:**
- `project_name` (path, required): Name of the domain in the registry

**Response:**
```graphql
type Customer {
  id: String!
  label: String
  hasInteraction: [Interaction]
}

type Interaction {
  id: String!
  label: String
  date: String
}

type Query {
  allCustomer(limit: Int = 50, offset: Int = 0, search: String): [Customer!]!
  customer(id: String!): Customer
  allInteraction(limit: Int = 50, offset: Int = 0, search: String): [Interaction!]!
  interaction(id: String!): Interaction
}
```

---

### Notes on GraphQL API

1. **Schema is auto-generated**: The schema is built dynamically from the ontology. Each ontology class becomes a GraphQL type; data properties become `String` fields; object properties become typed relationship fields.
2. **Per-domain schemas**: Different domains may have completely different schemas, reflecting their ontology.
3. **Caching**: Schemas are cached per domain and invalidated on ontology changes.
4. **Relationship depth**: Nested relationships are resolved to a configurable depth (default 2, max 5). The depth can be set via the `depth` field in the request body or the depth selector in the GraphiQL playground.
5. **Triple store required**: The domain must have a materialized triple store (synced via Knowledge Graph) for GraphQL queries to return data.

---

## Knowledge Graph API

The Knowledge Graph API provides stateless, programmatic access to the graph viewer — triple store status, entity search, ontology artifacts, and build triggers. All endpoints accept an optional `project_name` query parameter to load a domain from the registry instead of the browser session.

Pass `simulation_id` on `GET /digitaltwin/triples`, `GET /digitaltwin/triples/find`, `GET /digitaltwin/stats`, and GraphQL to read a **ready** what-if sandbox — the same inferred overlay Explorer uses (`include_inferred` only switches the Original Graph). Create and run scenarios with [`/api/v1/simulations`](#simulation-api).

### Base URL

```
http://localhost:8000/api/v1/digitaltwin
```

---

### Registry

#### `GET /api/v1/digitaltwin/registry`

Returns the domain registry location (catalog, schema, volume).

---

### List domains

#### `GET /api/v1/domains`

List all domains that have at least one version in the registry.

**Response:**
```json
{
    "success": true,
    "domains": [
        {
            "name": "customer360",
            "description": "Customer 360 ontology",
            "graph_backend": "lakebase",
            "has_graph": true,
            "mcp_policy": {
                "disabled_tools": ["query_graphql"],
                "context": {"bridges": "preferred", "actions": "disabled"}
            }
        },
        {
            "name": "finance",
            "description": "Contracts and payments",
            "graph_backend": "none",
            "has_graph": false,
            "mcp_policy": {}
        }
    ]
}
```

`mcp_policy` is the domain's [per-domain MCP policy](mcp.md#per-domain-mcp-policy),
authored in **Context → Configuration → MCP**. Only non-default entries are
stored, so `{}` means "every tool exposed, every ontology attachment surfaced
normally" — the pre-0.8 behaviour. `disabled_tools` never contains a
registry-level tool, and a missing `context` key defaults to `normal`.

The MCP server reads this field to decide which tools to publish for the
session; it is informational for other clients, since the disabling itself is
also enforced server-side on the endpoints below.

`graph_backend` is the backend configured on the numeric-latest version
(any lifecycle status): `none`, `lakebase`, `databricks`, or `neo4j`. `has_graph` reports
runtime availability, not configuration: it is `true` only after that version
has a successful graph build. Clients can therefore distinguish an
ontology-only domain (`graph_backend: "none"`) from a graph-backed domain that
has not been built yet.

> **Lifecycle & API access.** Each domain version has a lifecycle status —
> `DRAFT` → `IN-REVIEW` → `PUBLISHED`. The external API, GraphQL, and MCP
> serve **every** version. Pass `domain_version` to target one; when omitted
> the **numeric-latest** version is used regardless of status. Lifecycle
> still locks **design edits** on non-DRAFT versions.

---

### Class attachments

#### `GET /api/v1/domain/classes`

Return per-class **dataset**, **bridge**, [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) **action** and **virtual
attribute** metadata for every class in the domain's published ontology, without
loading the full OWL. This is what the MCP server caches on `select_domain` to
build its `[Context]` blocks. Only non-empty values are included, and virtual
attributes are declarations only — their values come from
[`/nodes/context`](#get-apiv1digitaltwinnodescontext).

A class bound to a Databricks dashboard also carries `dashboard` (its base embed URL)
and `dashboardParams` (each dashboard parameter → `__ID__` or an attribute). See
[Dashboards](#dashboards).

**Parameters:**
- `domain_name` (query, optional): Domain name in the registry (session domain if omitted)
- `domain_version` (query, optional): Version to load (latest if omitted)
- `registry_catalog` / `registry_schema` / `registry_volume` (query, optional): Registry overrides

**Response:**
```json
{
    "success": true,
    "domain_name": "customer360",
    "classes": [
        {
            "name": "Customer",
            "uri": "https://ontobricks.com/ontology#Customer",
            "dataset": {"fullName": "main.crm.customers", "key_column": "customer_id"},
            "bridges": [
                {"target_domain": "finance", "target_class_name": "Contract",
                 "label": "Owns contracts",
                 "target_domain_description": "Contracts and payments"}
            ],
            "actions": [
                {"fullName": "main.crm.churn_score", "description": "Churn risk"}
            ],
            "virtualAttributes": [
                {"fullName": "main.kg.customer_risk", "function": "customer_risk",
                 "description": "Live credit risk", "returns_table": true,
                 "attributes": [
                     {"name": "risk_score", "column": "risk_score",
                      "label": "Risk score", "dataType": "DOUBLE"}
                 ]}
            ]
        }
    ]
}
```

> **Policy filtering.** Attachments set to **Disabled** in the domain's MCP
> policy are withheld here: `dataset` comes back `null`, `bridges`, `actions`
> and `virtualAttributes` come back empty. Bridges are additionally filtered to
> targets that are themselves API/MCP-visible. The authoring UI does not go
> through this endpoint and always sees the full ontology.

---

### Dashboards

Databricks AI/BI dashboards linked to the ontology classes of a context. Both
routes need an explicit `domain_name`: without it, the session context could be
returned, and an explicit `domain_version` that is not PUBLISHED is refused. Dashboard parameters are
bound to the entity through the class's `dashboardParams`; the embed URL the
browser opens is built on the server, so the UI and external callers get the same URL.

#### `GET /api/v1/domain/dashboards`

Lists every class of the context that has a dashboard.

**Parameters:**
- `domain_name` (query, **required**): Context name in the registry
- `domain_version` (query, optional): Version to load (latest if omitted)
- `registry_catalog` / `registry_schema` / `registry_volume` (query, optional): Registry overrides

**Response:**
```json
{
    "success": true,
    "domain_name": "customer360",
    "dashboards": [
        {
            "class_name": "Customer",
            "class_uri": "https://ontobricks.com/ontology#Customer",
            "dashboard_id": "01ef5a2b3c4d",
            "base_url": "https://adb-123.azuredatabricks.net/embed/dashboardsv3/01ef5a2b3c4d?o=123",
            "embed_url": "https://adb-123.azuredatabricks.net/embed/dashboardsv3/01ef5a2b3c4d?o=123",
            "name": "Customer 360",
            "parameters": [{"keyword": "customer_id", "name": "Customer ID", "pageId": "p1", "widgetId": "w1"}],
            "dashboardParams": {"customer_id": {"attribute": "__ID__", "pageId": "p1", "widgetId": "w1"}},
            "datasets": [{"name": "customers_gold", "displayName": "Customers Gold"}]
        }
    ]
}
```

`embed_url` is the base URL with no entity bound. For the URL of one entity, use
[`/nodes/context`](#get-apiv1digitaltwinnodescontext) with `include_dashboard=true`.
`name`, `parameters` and `datasets` come from one Databricks call per dashboard; if
that call fails they are left empty and the list is still returned.

#### `GET /api/v1/dashboards/{dashboard_id}`

Detail of one dashboard, only when it is linked to a class of the context.

**Parameters:**
- `dashboard_id` (path, required): Databricks dashboard ID
- `domain_name` (query, **required**): Context that links the dashboard
- `domain_version` (query, optional) and registry overrides, as above

**Response:** `success`, `id`, `name`, `path`, `embed_url`, `parameters`, `datasets`.

Returns `404` when the dashboard is not linked to a class of the context.

**Parameter binding.** A `dashboardParams` value of `__ID__` binds the entity's
local ID. An attribute name is matched against the entity's attributes
case-insensitively, ignoring `_` and `-` (`first_name` matches `FirstName`). It is
never matched by substring, so a filter cannot receive another attribute's value.
A parameter with no value is left out of the URL.

---

### Versions

#### `GET /api/v1/domain/versions`

Returns all versions for a domain in the registry, latest first. Each version is
annotated with its lifecycle `status` and an `is_published` flag. Every
version is data-accessible via the API/MCP.

**Parameters:**
- `domain_name` (query, required): Domain name in the registry

---

### Design Status

#### `GET /api/v1/domain/design-status`

Returns a comprehensive readiness status including ontology, metadata, and mapping completeness.

**Parameters:**
- `domain_name` (query, optional): Domain name in the registry
- `domain_version` (query, optional): Specific version to load (any
  lifecycle status; numeric-latest if omitted)

**Response:**
```json
{
    "success": true,
    "ontology": {
        "ready": true,
        "class_count": 10,
        "property_count": 9,
        "base_uri": "https://ontobricks.com/ontology#"
    },
    "metadata": {
        "ready": true,
        "table_count": 5
    },
    "assignment": {
        "ready": true,
        "entity_total": 10,
        "entity_mapped": 10,
        "relationship_total": 9,
        "relationship_mapped": 9,
        "progress_percent": 100
    },
    "build_ready": true
}
```

---

### Triple Store Status

#### `GET /api/v1/digitaltwin/status`

Check backend type, table name, data availability, and triple count. The response includes `count_kind`: `exact` (`count` is the real triple count), `exists_only` (the graph has rows but no count is available, for example the search cache is not built yet; `count` is `0` and should not be shown as a number) or `empty` (no rows). `has_data` is `true` for `exact` and `exists_only`.

**Parameters:**
- `project_name` (query, optional): Domain name in the registry

---

### Ontology (OWL)

#### `GET /api/v1/domain/ontology`

Return the domain's OWL ontology. Defaults to Turtle; pass `format=json-ld` for JSON-LD.

**Parameters:**
- `domain_name` (query, optional): Context name in the registry
- `domain_version` (query, optional): Context version (latest if omitted)
- `format` (query, optional): `turtle` (default) or `json-ld`

---

### R2RML Mapping

#### `GET /api/v1/domain/r2rml`

Return the domain's R2RML mapping document in Turtle format.

**Parameters:**
- `project_name` (query, optional): Domain name in the registry

---

### Generated Spark SQL

#### `GET /api/v1/domain/sparksql`

Return the Spark SQL that produces triples from the source tables.

**Parameters:**
- `project_name` (query, optional): Domain name in the registry

---

### Simulation API

#### `GET /api/v1/simulations`

List what-if scenarios for the domain (`domain_name` / `domain_version` like the Knowledge Graph API). Ready rows can be passed as `simulation_id` on graph queries.

#### `POST /api/v1/simulations`

Create a draft scenario. Body: `label`, `description`, `scope` (`type`, `focus`, `hops`), `patches`, `phases`.

#### `POST /api/v1/simulations/{id}/run`

Seed the sandbox, apply hypothetical facts, reason. Returns `{task_id}`. Poll `GET /api/v1/simulations/tasks/{task_id}` until the scenario `status` is `ready`.

Also: `GET /{id}`, `PUT /{id}`, `DELETE /{id}`, `POST /{id}/abort`, `POST /{id}/purge`, `GET /{id}/diff`, `GET /runs`.

---

### Statistics

#### `GET /api/v1/digitaltwin/stats`

Aggregated statistics: total triples, entity types, predicates, labels.

**Parameters:**
- `project_name` (query, optional): Domain name in the registry

---

### Build (Sync)

#### `POST /api/v1/digitaltwin/build`

Trigger a triple store build (sync). Returns a task_id for progress polling.

---

### Entity Search (BFS Traversal)

#### `GET /api/v1/digitaltwin/triples/find`

BFS-based entity search with depth control.

**Parameters:**
- `project_name` (query, optional): Domain name in the registry
- `search` (query): Search text
- `entity_type` (query, optional): Filter by type
- `depth` (query, optional): BFS depth (default: 1)

**Behavior notes:**
- Page ordering is deterministic: `(subject, predicate, object)`.
- `total` is exact for the current query; `entity_count` includes URI-alias expansion.
- `has_more` is additive and indicates whether another page exists beyond the current `limit`/`offset`.
- For broad type scans, start with `depth=1`, then deepen only when needed.

#### `GET /api/v1/digitaltwin/nodes/context`

Resolve the ontology class for an entity URI and return its external context:
linked Unity Catalog dataset (optionally with rows), cross-domain bridges, the
Unity Catalog function actions declared on the class, and its virtual attributes
(optionally computed). No action is executed here.

**Parameters:**
- `entity_uri` (query): Full URI of the entity node
- `domain_name` (query, optional): Domain name in the registry
- `fetch_dataset_rows` (query, optional): Fetch rows from the linked table/view
- `dataset_row_limit` (query, optional): Max rows to return, 1–20 (default: 5)
- `follow_bridges` (query, optional): Traverse bridge target domains
- `compute_virtual_attributes` (query, optional): Run the class's virtual
  attribute functions and return their values
- `include_dashboard` (query, optional): Resolve the class's dashboard with an embed URL bound to this entity

**Dashboard.** With `include_dashboard=true`, `dashboard` carries `id`, `name`,
`base_url`, `embed_url` (bound to this entity through `dashboardParams`),
`parameters` and `datasets`. The key is absent when the class has no dashboard.
The embed URL does not need Databricks; `name`, `parameters` and `datasets` do, so
the default (`false`) keeps the call cost unchanged.

**Virtual attributes.** Declarations always ride along, so a caller knows what
is available for the cost of the class lookup. Each function costs a warehouse
round-trip, so `values` only appears when `compute_virtual_attributes=true` —
the difference between *not computed* and *computed as null* is preserved by
omitting the key entirely. A group whose function fails carries an `error` and
leaves the others intact; only the first returned row is used, and a function
returning several sets `message` instead of aggregating.

```json
"virtual_attributes": [
    {"fullName": "main.kg.customer_risk", "function": "customer_risk",
     "returns_table": true,
     "attributes": [{"name": "risk_score", "column": "risk_score",
                     "label": "Risk score", "dataType": "DOUBLE"}],
     "values": {"risk_score": 0.82}}
]
```

> **Policy filtering.** Each attachment set to **Disabled** in the domain's
> [MCP policy](mcp.md#per-domain-mcp-policy) is withheld from the response, and
> the work behind it is skipped: a disabled dataset is not queried even with
> `fetch_dataset_rows=true`, disabled bridges are not traversed even with
> `follow_bridges=true`, and disabled virtual attributes are neither listed nor
> computed even with `compute_virtual_attributes=true`. The flags are simply
> ignored rather than raising.

**Virtual entities.** When the entity's class is a
[virtual entity](user-guide.md#virtual-entities) (mapped in another context),
`bridges` also carries a derived entry computed at read time and never stored:
`target_domain` = the source context, `target_class_name` / `target_class_uri`
= the source class, `label` = `"Mapped in <context>"`. An authored bridge to
the same context and class replaces it, and it is dropped like any bridge
when the source context is not API/MCP-visible. With `follow_bridges=true` the
target traversal starts from the entity's exact IRI in the source graph. The
node-context response carries no `auto` flag; the derived entry of
[`GET /api/v1/domain/classes`](#get-apiv1domainclasses) carries `auto: true`.

**Inherited bridges.** For a virtual entity, `bridges` also carries the bridges
its source context authored on the same class (read from the source's latest
published version). They keep the authored `label`; an authored bridge of the
context to the same target replaces them.

`GET /ontology/bridges/inherited` (internal UI route) returns
`{"success": true, "classes": {"<class name>": [bridge, ...]}}` for the
loaded context's virtual classes; the Graph Explorer merges it into its
right-click and entity-panel bridge lists.

#### `POST /api/v1/digitaltwin/nodes/action`

Invoke a class action on a node: a Unity Catalog function or a Databricks Job
(`job:<job_id>`). UC functions receive **exactly one argument: the entity's
local ID**, extracted from `entity_uri`. Jobs must declare an `entity_id`
parameter; OntoBricks calls Jobs `run_now`, reads the run state once to verify
it started, and returns immediately with a `task_id` (navbar Background Tasks),
`run_id`, `run_state` (Databricks life-cycle state such as `RUNNING` or
`PENDING`, or `UNKNOWN` if it could not be read) and `run_page_url`. The
`message` reports the verified state (for example "Job enrich-customer is
running"). Spark still uses the Job's run-as
identity. On Lakehouse domains in App mode the trigger uses the caller's
forwarded token (OBO).

**Body:**
- `entity_uri`: Instance URI of the node to act on
- `action_full_name`: UC function FQN (`catalog.schema.function`) or `job:<job_id>`
- `domain_name` / `domain_version` (optional): Registry domain and version

Only actions declared in the resolved class's `actions` list may be invoked —
the ontology is the allow-list. Requests for any other name are rejected
with `success: false` and nothing is executed. Table-valued UC functions run as
`SELECT * FROM fn('<id>')`; scalar functions run as
`SELECT fn('<id>') AS result`. Job responses set `kind: job` and omit result rows.

> **Policy filtering.** If the domain sets **Actions** to **Disabled**, every
> invocation is refused here, whatever the function name — a caller that
> learned a name before the attachment was disabled cannot keep using it. This
> is deliberately independent of whether the `invoke_entity_action` MCP tool is
> still published.

#### `POST /api/v1/digitaltwin/nodes/business-rule`

Run one of the IF-THEN business rules attached to the node's class (Ontology →
Studio → Behaviour → **Inference rules (IF-THEN)**), **scoped to that entity**, and
materialise the inferred triples into the graph.

**Body:**
- `entity_uri`: Instance URI of the node the rule is triggered on
- `rule`: Name of an IF-THEN rule declared in the class's `business_rules` list
- `domain_name` / `domain_version` (optional): Registry domain and version

Only rules declared on the resolved class (and still present and enabled in the
domain's IF-THEN rules) can be run — the ontology is the allow-list. The rule's
antecedent gets an extra predicate binding the class variable(s) to
`entity_uri`, so only facts involving that entity are inferred. Re-running is
idempotent: facts already in the graph are not inserted twice.

**Response:** `success`, `entity_uri`, `class_name`, `rule`, `inferred_count`,
`materialized_count`, `triples` (capped at 200) and `truncated`.

> **Permissions.** This route writes to the graph: in app mode the caller needs
> the **Builder** role (or higher) on the domain; viewers get `403`. If the
> domain sets **Business rules** to **Disabled** in its MCP policy, every call
> is refused.
>
> **Neo4j.** The Cypher translation of IF-THEN rules is not implemented yet, so on
> a Neo4j-backed domain the call succeeds with `inferred_count: 0`.

The Graph Explorer uses a confirm-gated internal flow instead:
`POST /dtwin/nodes/business-rule/request` mints a short-lived token,
`POST /dtwin/nodes/business-rule/confirm` runs the rule, and
`POST /dtwin/nodes/business-rule/cancel` discards the token. These routes also require Builder.

#### `GET /api/v1/digitaltwin/nodes/virtual-attributes`

Compute the virtual attributes declared on an entity's ontology class by running
their bound Unity Catalog functions. Each function receives **exactly one
argument: the entity's local ID**, extracted from `entity_uri`.

**Parameters:**
- `entity_uri` (query): Full URI of the entity node
- `function` (query, optional): Fully qualified function name
  (`catalog.schema.function`). When omitted, every group declared on the class
  is computed.
- `domain_name` / `domain_version` (optional): Registry domain and version

Only functions declared in the resolved class's `virtualAttributes` list may be
invoked — the ontology is the allow-list. The response carries one group per
function, with `values` populated from the warehouse result. A group whose
function fails carries an `error` and leaves the others intact.

> **Policy filtering.** If the domain sets **Virtual attributes** to
> **Disabled**, every computation is refused here, whatever the function name.
> This is deliberately independent of whether the `compute_virtual_attributes`
> MCP tool is still published.

#### `GET /api/v1/digitaltwin/nodes/shacl`

Check one entity against every enabled SHACL shape that applies to it: shapes
targeting the entity's class, any of its ancestor classes (`parent` chain), or
no class at all. Read-only.

**Parameters:**
- `entity_uri` (query): Full URI of the entity node
- `domain_name` / `domain_version` (optional): Registry domain and version

Each shape is translated to SQL and restricted to the entity; all of them run
as one `UNION ALL` batch, with a per-shape retry when the batch fails. The
response carries the entity header (`entity_local_id`, `entity_label`,
`classes`, `lineage`), a `summary` (count per status plus `fail_by_severity`)
and one `facets` entry per shape with its `status`:

| Status | Meaning |
|--------|---------|
| `pass` | Checked; the entity conforms |
| `fail` | Checked; the entity violates the shape (see `severity`, `details`) |
| `not_applicable` | The shape's guard condition does not hold for this entity |
| `not_evaluated` | The shape has no SQL translation (e.g. `sh:closed`) |
| `error` | The SQL failed; `message` carries the engine error |

`values` lists what the entity carries on the constrained property (at most
20, `values_truncated` beyond). Inherited shapes name their ancestor in
`inherited_from`. A graph that cannot be read (typically never built) returns
502 with a readable `message`.

`/api/v1/digitaltwin/nodes/context` and `/api/v1/domain/classes` expose the
matching `shacl_shape_count`. The Graph Explorer starts the same check on the
session domain with `POST /dtwin/nodes/shacl/start` and polls `/tasks/{id}`
so the popup can show a live activity log; `GET /dtwin/nodes/shacl` remains
for MCP and other synchronous callers.

---

## Example Usage

### Python

```python
import requests

# Configuration
API_BASE = "http://localhost:8000/api/v1"
HEADERS = {
    "Content-Type": "application/json",
    "X-Databricks-Host": "https://your-workspace.cloud.databricks.com",
    "X-Databricks-Token": "dapi..."
}

# List domains
response = requests.post(
    f"{API_BASE}/domains/list",
    headers=HEADERS,
    json={
        "catalog": "main",
        "schema": "default",
        "volume": "ontologies"
    }
)
payload = response.json()

# Execute SPARQL query
response = requests.post(
    f"{API_BASE}/query",
    headers=HEADERS,
    json={
        "project_path": "/Volumes/main/default/ontologies/my_domain.json",
        "query": "SELECT ?type (COUNT(?s) as ?count) WHERE { ?s a ?type } GROUP BY ?type",
        "limit": 50
    }
)
results = response.json()
print(results['data']['results'])
```

### cURL

```bash
# Health check
curl http://localhost:8000/api/v1/health

# List domains
curl -X POST http://localhost:8000/api/v1/domains/list \
  -H "Content-Type: application/json" \
  -H "X-Databricks-Host: https://your-workspace.cloud.databricks.com" \
  -H "X-Databricks-Token: dapi..." \
  -d '{"catalog": "main", "schema": "default", "volume": "ontologies"}'

# Execute query
curl -X POST http://localhost:8000/api/v1/query \
  -H "Content-Type: application/json" \
  -H "X-Databricks-Host: https://your-workspace.cloud.databricks.com" \
  -H "X-Databricks-Token: dapi..." \
  -d '{
    "project_path": "/Volumes/main/default/ontologies/my_domain.json",
    "query": "SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 10"
  }'
```

---

## Error Codes

| HTTP Code | Description |
|-----------|-------------|
| 200 | Success |
| 400 | Bad Request - Missing or invalid parameters |
| 401 | Unauthorized - Invalid or missing credentials |
| 404 | Not Found - Domain or resource not found |
| 500 | Internal Server Error |

---

## Notes

1. **Stateless**: The API is stateless - each request loads the domain fresh from [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/).
2. **Engine**: Currently, only the `local` engine (RDFLib) is fully supported. The `spark` engine requires additional setup.
3. **R2RML Required**: SPARQL queries require the domain to have an R2RML mapping generated. Use the web interface to generate mappings first.
4. **Security**: Never share your Databricks token. Consider using environment variables or secure credential management.



---

## Internal REST API reference (merged)

## OntoBricks API Reference

This document describes the REST API endpoints available in OntoBricks.

### Base URL

- **Local Development**: `http://localhost:8000`
- **[Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/)**: `https://<workspace>.databricks.com/apps/<app-id>/`

---

### API Overview by Module

| Module | Base Path | Purpose |
|--------|-----------|---------|
| Domain API | `/api/v1/domains`, `/api/v1/domain` | Registry list, versions, design status, OWL/R2RML/SQL artifacts |
| Knowledge Graph API | `/api/v1/digitaltwin` | Stateless access to triple store, builds, triple search, quality, reasoning |
| Core/Navbar | `/` | Session status, file browsing |
| Settings | `/settings` | Databricks connection, settings |
| GitHub mirror | `/settings/github` | Instance repository config, test/claim, sync-all, OBX rebuild (admin) |
| Scheduler | `/settings/schedules` | Scheduled refreshes of published contexts (serve, cohort, analytics, cache refresh) |
| Ontology | `/ontology` | Ontology design, OWL operations |
| IF-THEN Rules | `/ontology/if_then` | IF-THEN rule management |
| Constraints | `/ontology/constraints` | Property constraints |
| Axioms | `/ontology/axioms` | OWL expressions & axioms |
| SHACL Data Quality | `/ontology/dataquality` | SHACL shape CRUD, Turtle import/export |
| Mapping | `/mapping` | Entity/relationship mapping, R2RML |
| SQL Wizard | `/mapping/wizard` | LLM-assisted SQL generation for mappings |
| Knowledge Graph | `/dtwin` | Sync, graph viewer, quality checks, internal query execution |
| Data Quality Execution | `/dtwin/dataquality` | Run SHACL checks against triple store |
| Reasoning | `/dtwin/reasoning` | OWL 2 RL + IF-THEN inference, inferred triples |
| GraphQL | `/graphql` (UI); `/api/v1/graphql` (external API mount) | Auto-generated typed GraphQL schema from ontology |
| Domain | `/domain` | Domain save/load operations (UI route) |
| Evolve | `/evolution` | Question coverage, assisted intent and fix proposals, paired candidate evaluation, accept as DRAFT version |

---

### Evolve Endpoints (`/evolution`)

Requires Ontology → Evolve to be turned on by an admin in **Settings → Global → Experimental features** (off by default; requests are refused while it is off) and the Lakebase registry. Every request names the loaded context folder as `domain` (409 if it differs from the session) and, for runs, the run `revision` (409 on a stale revision). Mutations require domain Builder. Writes on a run never change the parent version.

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/evolution/capabilities` | Feature flag, graph backend support, `assistant` (an LLM is selected) |
| POST | `/evolution/intent/suggest` | Body `domain`, `parent_version`, `question`. Returns a suggested `intent`, `citations` (verified page quotes), `ambiguities`, `notes`, and `agent` (model, usage, pages read). Nothing is stored |
| GET / POST | `/evolution/runs` | List runs (also marks runs whose worker stopped as INTERRUPTED and starts a background sweep that drops the temporary tables they left; the call does not wait for the drops); create a run (`parent_version`, `intent`, `question`, `idempotency_key`, optional `suggestion` to record whether the intent was kept as suggested) |
| GET / DELETE | `/evolution/runs/{id}` | Run state; delete a run and its run-owned graph tables |
| PATCH | `/evolution/runs/{id}/intent` | Replace the intent (clears coverage, proposal and evaluation) |
| POST | `/evolution/runs/{id}/assess` | Coverage check |
| POST | `/evolution/runs/{id}/proposal` | Rule-based proposal; `source: "agent"` for assistant alternatives; `operations` to validate a builder's edit; `selected: i` to switch alternative (and confirm the join when several are valid) |
| POST | `/evolution/runs/{id}/evaluate` | 202; builds both arms and compares answers (`expected_ids`, or `gold_table` + `target_question_id`, optional `checks`), then drops the arm tables. Poll the run |
| GET | `/evolution/runs/{id}/results` | Per-question, per-arm results |
| POST | `/evolution/runs/{id}/accept` | Next DRAFT version from a PASS run (idempotent) |
| POST | `/evolution/runs/{id}/cleanup` | Drop run-owned graph tables, keep the run. A cleanup claim older than 10 minutes (dead worker) can be taken over |
| POST | `/evolution/runs/{id}/cancel` | Cancel |

---

### Core Endpoints

These endpoints provide shared functionality used across the application.

#### Get Session Status

Get current session statistics for the home page dashboard.

```http
GET /session-status
```

**Response:**
```json
{
  "has_config": true,
  "has_taxonomy": true,
  "taxonomy_name": "MyOrganization",
  "class_count": 3,
  "has_mappings": true,
  "entity_mappings": 3,
  "relationship_mappings": 2,
  "has_r2rml": true,
  "has_rdf": false,
  "triple_count": 0
}
```

#### Get Ontology Status

Get the current ontology load status (for navbar indicators).

```http
GET /ontology-status
```

**Response:**
```json
{
  "loaded": true,
  "has_r2rml": true,
  "has_taxonomy": true,
  "name": "MyOrganization",
  "taxonomy_classes": 3,
  "taxonomy_properties": 5
}
```

#### Reset Session

Clear all session data (ontology, mappings, R2RML).

```http
POST /reset-session
```

**Response:**
```json
{
  "success": true,
  "message": "Session reset successfully"
}
```

#### Browse Volume Files

List files in a [Unity Catalog volume](https://docs.databricks.com/aws/en/volumes/).

```http
POST /browse-volume
```

**Request Body:**
```json
{
  "catalog": "main",
  "schema": "default",
  "volume": "ontologies",
  "path": ""
}
```

**Response:**
```json
{
  "success": true,
  "files": [
    {
      "name": "taxonomy.ttl",
      "path": "/Volumes/main/default/ontologies/taxonomy.ttl",
      "size": 2048,
      "is_directory": false
    }
  ],
  "path": "/Volumes/main/default/ontologies"
}
```

#### Read Volume File

Read a file from a [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) volume.

```http
POST /read-volume-file
```

**Request Body:**
```json
{
  "file_path": "/Volumes/main/default/ontologies/taxonomy.ttl"
}
```

**Response:**
```json
{
  "success": true,
  "content": "@prefix owl: <http://www.w3.org/2002/07/owl#> ...",
  "filename": "taxonomy.ttl",
  "path": "/Volumes/main/default/ontologies/taxonomy.ttl"
}
```

---

### Configuration Endpoints

Shared Databricks configuration lives under `/settings`. Warehouse
selection and every Settings **write** remain **admin-only** (`CAN_MANAGE`).
Read-only discovery used by the domain **Data Assets** picker
(`GET /settings/catalogs`, `GET /settings/schemas`,
`GET /settings/schemas/<catalog>`) is available to any signed-in app user;
Editors and Builders then persist tables via `/domain/metadata/*`.
Viewers can list catalogs but cannot import or remove data sources.

#### Get Current Configuration

```http
GET /settings/current
```

**Response:**
```json
{
  "host": "https://your-workspace.databricks.com",
  "token": "********",
  "warehouse_id": "abc123",
  "catalog": "main",
  "schema": "default",
  "volume_path": "/Volumes/system/ontobricks/mappings",
  "from_env": true,
  "has_config": true
}
```

#### Test Connection

```http
POST /settings/test-connection
```

**Request Body:**
```json
{
  "host": "https://your-workspace.databricks.com",
  "token": "dapi...",
  "warehouse_id": "abc123"
}
```

**Response:**
```json
{
  "success": true,
  "message": "Connection successful"
}
```

#### Get Warehouses

```http
GET /settings/warehouses
```

**Response:**
```json
{
  "warehouses": [
    {"id": "abc123", "name": "Starter Warehouse"},
    {"id": "def456", "name": "Production Warehouse"}
  ]
}
```

#### Get Catalogs

```http
GET /settings/catalogs
```

**Response:**
```json
{
  "catalogs": ["main", "samples", "system"]
}
```

#### Get Schemas

```http
GET /settings/schemas/<catalog>
```

**Response:**
```json
{
  "schemas": ["default", "information_schema"]
}
```

#### Get Volumes

```http
GET /settings/volumes/<catalog>/<schema>
```

**Response:**
```json
{
  "volumes": ["data", "ontologies", "mappings"]
}
```

#### Save Configuration

```http
POST /settings/save
```

**Request Body:**
```json
{
  "warehouse_id": "abc123",
  "catalog": "main",
  "schema": "default"
}
```

#### GitHub repository mirror (admin)

Instance-wide mirror of the registry into one GitHub repository. The PAT is
never stored — only a [Databricks secret](https://docs.databricks.com/aws/en/security/secrets/) scope/key (or `ONTOBRICKS_GITHUB_TOKEN`
locally). See [User Guide — GitHub](user-guide.md#configuration--github-repository-mirror).

```http
GET /settings/github
POST /settings/github
POST /settings/github/test
POST /settings/github/sync-all
GET /settings/github/obx
```

| Endpoint | Role |
|----------|------|
| `GET /settings/github` | Current `github_config` plus **Last sync** status |
| `POST /settings/github` | Save owner/repo/branch/base path/secret refs/author/enable flags |
| `POST /settings/github/test` | Optional body `{"take_over": true}`. Checks push permission and writes `.ontobricks/instance.json` |
| `POST /settings/github/sync-all` | Rewrite every domain/version into the repository in one commit |
| `GET /settings/github/obx` | Rebuild an `.obx` envelope from the repository JSON (feeds **Import → Load from GitHub**) |

All five routes require the Administrator role (`CAN_MANAGE`).

#### Get/Set Default Emoji

```http
GET /settings/get-default-emoji
POST /settings/set-default-emoji
```

Persists `default_emoji` in the registry `global_config` document (admin write).

#### Get/Save UI Branding

Admin-only. Title, primary color, and logo are stored as one `ui_branding`
object in the same registry `global_config` document.

```http
GET /settings/ui-branding
POST /settings/ui-branding
```

**GET response:**

```json
{
  "success": true,
  "branding": {
    "app_title": "OntoBricks",
    "primary_color": "#737373",
    "logo_url": "/static/global/img/favicon.svg",
    "is_custom_logo": false,
    "palette": {
      "primary_rgb": "115, 115, 115",
      "primary_dark": "#4338CA",
      "on_primary": "#FFFFFF"
    }
  }
}
```

**POST** is `multipart/form-data` with `app_title`, `primary_color`, optional
`logo_file`, and optional `reset_logo=true`. The three branding fields are
written atomically; validation failure writes nothing.

#### Get/Save Base URI

```http
GET /settings/get-base-uri
POST /settings/save-base-uri
```

#### Get/Save Registry Cache TTL

```http
GET /settings/get-registry-cache-ttl
POST /settings/save-registry-cache-ttl
```

How long (seconds, min 10) the registry domain list is cached before refreshing.
Admin only; stored globally. Save body: `{ "registry_cache_ttl": 300 }`.

#### Get/Save Data Assets Import Limit

```http
GET /settings/data-assets-import-limit
POST /settings/save-data-assets-import-limit
```

Maximum Unity Catalog tables, views, and metric views a domain may import
(default **40**, range 1–500). Admin only; stored globally. Save body:
`{ "data_assets_import_limit": 40 }`.

**Response (GET):**
```json
{ "success": true, "data_assets_import_limit": 40 }
```

#### Get/Save Explorer Per-Type Cap

```http
GET /settings/explorer-per-type-cap
POST /settings/save-explorer-per-type-cap
```

Default **Per type** value of the Explorer (default **20**, range 0–1000,
`0` = no cap). Stored globally; any user can read it, only admins save it.
Save body: `{ "explorer_per_type_cap": 20 }`.

#### Get/Save Edit-Lock Lease TTL

```http
GET /settings/edit-lock-ttl
POST /settings/save-edit-lock-ttl
```

The DRAFT single-editor lock lease TTL in **seconds** (`0` disables the lease →
hold-until-close). The `GET` returns the effective value (**Settings › Global**
override → `ONTOBRICKS_EDIT_LOCK_TTL_S` env → default `600`). Save is admin-only
and stored globally. Save body: `{ "edit_lock_ttl_s": 600 }`.

**Response (GET):**
```json
{ "success": true, "edit_lock_ttl_s": 600 }
```

---

### Ontology Endpoints

#### Get Ontology Page

```http
GET /ontology/
```

Returns the ontology designer HTML page.

#### Save Ontology to Session

```http
POST /ontology/save
```

**Request Body:**
```json
{
  "name": "MyOrganization",
  "base_uri": "https://databricks-ontology.com/MyOrganization#",
  "classes": [
    {
      "name": "Person",
      "label": "Person",
      "emoji": "👤",
      "description": "Represents a person",
      "dataProperties": [
        {"name": "email", "type": "string"}
      ]
    }
  ],
  "properties": [
    {
      "name": "name",
      "type": "DatatypeProperty",
      "domain": "Person",
      "range": "xsd:string"
    },
    {
      "name": "worksIn",
      "type": "ObjectProperty",
      "domain": "Person",
      "range": "Department",
      "direction": "forward",
      "properties": [
        {"id": "attr1", "name": "startDate", "type": "date"}
      ]
    }
  ]
}
```

**Response:**
```json
{
  "success": true,
  "message": "Ontology configuration saved to session"
}
```

#### Design checks (sanity)

```http
GET /ontology/design-checks
```

Runs the advisory ontology design catalog against the session ontology (classes, properties, groups). Does not persist anything and does not change `ontology_valid`.

**Response:**
```json
{
  "success": true,
  "findings": [
    {
      "rule": "DC-E01",
      "severity": "error",
      "kind": "class",
      "uri": "http://example.org#Child",
      "name": "Child",
      "message": "Parent 'Missing' is not a class in this ontology."
    }
  ],
  "summary": { "error": 1, "warning": 0, "info": 0 }
}
```

#### Load Ontology from Session

```http
GET /ontology/load
```

**Response:**
```json
{
  "success": true,
  "config": {
    "name": "MyOrganization",
    "base_uri": "https://databricks-ontology.com/MyOrganization#",
    "classes": [...],
    "properties": [...]
  }
}
```

#### Generate OWL

```http
POST /ontology/generate-owl
```

**Request Body:**
```json
{
  "name": "MyOrganization",
  "base_uri": "https://databricks-ontology.com/MyOrganization#",
  "classes": [...],
  "properties": [...]
}
```

**Response:**
```json
{
  "success": true,
  "owl": "@prefix owl: <http://www.w3.org/2002/07/owl#> ..."
}
```

#### Parse OWL

```http
POST /ontology/parse-owl
```

**Request Body:**
```json
{
  "content": "@prefix owl: <http://www.w3.org/2002/07/owl#> ..."
}
```

**Response:**
```json
{
  "success": true,
  "message": "Parsed successfully: 3 classes, 5 properties",
  "ontology": {
    "info": {...},
    "classes": [...],
    "properties": [...]
  },
  "stats": {
    "classes": 3,
    "properties": 5
  }
}
```

#### Reset Ontology

```http
POST /ontology/reset
```

**Response:**
```json
{
  "success": true,
  "message": "Ontology reset successfully"
}
```

#### Get Loaded Ontology

```http
GET /ontology/get-loaded-ontology
```

#### Import entities from another context

Backs the Studio **Add Entity** modal ([Virtual entities](user-guide.md#virtual-entities),
[architecture](architecture.md#virtual-entities-reference-classes)). The source is the
latest registry version of another context; the loaded context is refused.

```http
GET /ontology/entity-import/sources
```

Lists the standard vocabularies (SKOS, DCTERMS, PROV-O). It does not use the registry. Only this metadata
ships with OntoBricks: `available` tells whether the user loaded the file in this session, and `verified`
whether that file has the expected `sha256`.

**Response:**
```json
{
  "success": true,
  "sources": [
    {"id": "provo", "kind": "vocabulary", "label": "PROV-O", "title": "The PROV Ontology",
     "description": "…", "namespace": "http://www.w3.org/ns/prov#", "prefix": "prov",
     "version": "2013-04-30", "source_url": "https://www.w3.org/ns/prov-o.ttl",
     "sha256": "7d203989…", "license": "W3C Document License (2023)",
     "license_url": "https://www.w3.org/copyright/document-license-2023/",
     "available": false, "verified": false, "read_only": true, "versioned": false}
  ]
}
```

```http
POST /ontology/entity-import/vocabularies/{vocabulary_id}/upload
POST /ontology/entity-import/vocabularies/{vocabulary_id}/fetch
```

Load the vocabulary file into the session; both return `{"success": true, "source": {…}}` with the
updated metadata. `vocabulary_id` is `skos`, `dcterms` or `provo` (unknown id → 404).

- `upload` takes a multipart `file`: Turtle or RDF/XML, UTF-8, at most 2 MB. A file that cannot be read
  or that defines no term of the vocabulary is refused (400). A file whose checksum is not the official
  one is accepted with `verified: false`, and its `version` is then `sha256:<first 12 digits>`.
- `fetch` takes no body. The server downloads `source_url` and keeps the file only if its SHA-256 matches;
  a download failure or a mismatch is a 502.

```http
GET /ontology/entity-import/vocabularies/{vocabulary_id}/catalog
```

The vocabulary must be loaded first (400 otherwise).
Returns the same `entities` and `relationships` as a context catalog, each entity with its `uri` and
`curie`, plus `properties` (every property of the vocabulary with `kind` = `object`, `datatype`,
`annotation` or `unspecified`, `importable` (object properties only), `domain`/`range`, the
`domain_includes`/`range_includes` hints, and the `exists` / `name_taken` flags), `prefixes` and `source`.

```http
GET /ontology/entity-import/domains/{domain_name}/catalog
```

**Response:**
```json
{
  "success": true,
  "domain": "customer360",
  "version": "3",
  "entities": [
    {"name": "Customer", "label": "Customer", "emoji": "👤", "description": "",
     "parent": "", "attributes": 4, "exists": true, "existing_mapped": false}
  ],
  "relationships": [{"name": "owns", "domain": "Customer", "range": "Contract"}]
}
```

`exists` flags a same-named class in the loaded context; `existing_mapped` says
that class already has an active entity mapping.

```http
POST /ontology/entity-import
```

**Request Body:**
```json
{
  "domain": "customer360",
  "entities": ["Contract"],
  "links": ["Customer"],
  "renames": {"Contract": "CustomerContract"}
}
```

To copy from a loaded vocabulary, send `vocabulary` instead of `domain`:
`{"vocabulary": "provo", "entities": ["Activity"], "properties": ["wasGeneratedBy"]}`. Terms
keep their official IRIs. `links` and `renames` are refused (400), as are properties that are not
object properties.

`entities` are copied (mapped in this context); `links` become virtual entities
(`reference: true` plus an `importedFrom` snapshot). An entity cannot be in both
lists, and linked entities cannot be renamed.

**Response:**
```json
{
  "success": true,
  "imported": ["CustomerContract"],
  "linked": ["Customer"],
  "skipped": [],
  "relationships": ["owns"],
  "skipped_relationships": []
}
```

```http
POST /ontology/entity-import/unlink
```

**Request Body:** `{"entity": "Customer"}` — turns a virtual entity back into a
local class (provenance is kept). **Response:** `{"success": true, "name": "Customer"}`.

#### Save to Unity Catalog

```http
POST /ontology/save-to-uc
```

**Request Body:**
```json
{
  "content": "@prefix owl: ...",
  "path": "/Volumes/main/default/ontologies/taxonomy.ttl"
}
```

#### Ontology Assistant Chat

```http
POST /ontology/assistant/chat
```

Conversational ontology editing used by **Ontology → Studio**. The request
does not include an LLM target; the route uses the LLM saved on the domain
(`llm_endpoint` + `llm_endpoint_kind`, [AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/) or [Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/)). An empty
target (**No LLM**) returns HTTP 400.

**Request Body:**
```json
{
  "message": "Show me all relationships",
  "history": []
}
```

**Response:**
```json
{
  "success": true,
  "reply": "...",
  "ontology_changed": false
}
```

When the agent mutates the ontology, `ontology_changed` is `true` and `config`
contains the updated classes and properties.

#### Ontology Assistant Invoke

```http
POST /ontology/assistant/invoke
```

OpenAI Responses-compatible wrapper around the same agent. The route injects
the saved domain LLM target into `custom_inputs` (`endpoint_name`,
`endpoint_kind`) and hands the credentials to the agent constructor, so they
never appear in the MLflow-traced request. Request-supplied host, token, or
endpoint fields are ignored.

---

### IF-THEN Rules Endpoints

IF-THEN rules for automatic inference.

#### List IF-THEN Rules

```http
GET /ontology/if-then/list
```

**Response:**
```json
{
  "success": true,
  "rules": [
    {
      "name": "InferGrandparent",
      "description": "Infers grandparent relationship",
      "antecedent": "Person(?x) ∧ hasParent(?x, ?y) ∧ hasParent(?y, ?z)",
      "consequent": "hasGrandparent(?x, ?z)"
    }
  ]
}
```

#### Save IF-THEN Rule

```http
POST /ontology/if-then/save
```

**Request Body:**
```json
{
  "rule": {
    "name": "InferGrandparent",
    "description": "Infers grandparent relationship",
    "antecedent": "Person(?x) ∧ hasParent(?x, ?y) ∧ hasParent(?y, ?z)",
    "consequent": "hasGrandparent(?x, ?z)"
  },
  "index": -1
}
```

**Note:** Set `index` to -1 for new rules, or the rule index to update existing.

`rule.action` is optional: `"assert"` (default, infers the THEN triples) or
`"retract"` (removes the triples the IF part matches through the removal
overlay). A retraction's THEN part may be a class membership (`Class(?x)`, removes
the `rdf:type` triple), a relationship (`prop(?x, ?y)`) or an attribute value
(`prop(?x, "value")`), each with variables bound by the IF part; built-ins and
negation are rejected. `POST /ontology/shacl-rules/preview` accepts the same `action` and
returns the SPARQL `DELETE` form for a retraction.

#### Export Rules

```http
GET /ontology/rules/export
```

Downloads all Simple (`if_then_rules`) and Complex (`sparql_rules`) rules of the active domain as one JSON document (`Content-Disposition: attachment; filename="<domain>_rules.json"`):

```json
{
  "format": "ontobricks-rules",
  "version": 1,
  "exported_at": "2026-11-10T09:00:00Z",
  "domain": "MyDomain",
  "if_then_rules": [
    {"name": "InferGrandparent", "description": "", "antecedent": "...", "consequent": "...", "enabled": true}
  ],
  "sparql_rules": [
    {"name": "CustomerHasClaim", "description": "", "query": "CONSTRUCT { ... } WHERE { ... }", "enabled": true}
  ]
}
```

#### Import Rules

```http
POST /ontology/rules/import
```

**Request Body:** a document in the format above. Files with another `format`, or a `version` above `1`, are rejected with a 4xx error and nothing is saved.

**Behaviour:** upsert by name. A rule with a known name replaces the existing one in place; a new name is appended. Each rule is validated with the same checks as the single-rule save routes (Simple: `Rules.validate_if_then_rule`; enabled Complex: `SPARQLRuleEngine.validate_rule`). Invalid rules are skipped and reported; the valid ones are still saved.

**Response:**
```json
{
  "success": true,
  "added": ["NewRule"],
  "replaced": ["InferGrandparent"],
  "rejected": [{"type": "if_then_rules", "name": "Broken", "reason": "Rule antecedent is required"}]
}
```

#### Preview a Removal Rule

```http
POST /ontology/rules/sparql_rules/removal-preview
```

Counts the triples a removal rule (SPARQL `DELETE`) would hide, without writing anything. The rule type comes from the query: a query that is not a `DELETE` (for example a `CONSTRUCT`) returns `success: false` with the error `Only a DELETE rule has a removal preview`.

**Request Body:**
```json
{
  "rule": {
    "name": "drop_meters",
    "query": "PREFIX : <http://ex.org/onto#> DELETE WHERE { ?m :meterOf :Customer_42 . ?m :status ?o }"
  }
}
```

**Response (valid rule):**
```json
{"success": true, "count": 3, "requires_confirmation": false, "errors": []}
```

`requires_confirmation` is `true` when `count` is above 10,000; the editor then asks for the confirmation box before the rule can be saved. An invalid rule returns `success: false` with `errors` and HTTP 200.

#### Delete IF-THEN Rule

```http
POST /ontology/if-then/delete
```

**Request Body:**
```json
{
  "index": 0
}
```

#### Validate IF-THEN Rule

```http
POST /ontology/if-then/validate
```

**Request Body:**
```json
{
  "rule": {
    "antecedent": "Person(?x) ∧ hasParent(?x, ?y)",
    "consequent": "hasGrandparent(?x, ?z)"
  }
}
```

**Response:**
```json
{
  "success": false,
  "valid": false,
  "errors": ["Undefined variables in consequent: ?z"]
}
```

---

### Property Constraints Endpoints

Manage cardinality constraints, value restrictions, and property characteristics.

#### List Constraints

```http
GET /ontology/constraints/list
```

**Response:**
```json
{
  "success": true,
  "constraints": [
    {
      "type": "exactCardinality",
      "className": "Employee",
      "property": "hasManager",
      "cardinalityValue": 1
    },
    {
      "type": "functional",
      "property": "hasBirthDate"
    }
  ]
}
```

#### Save Constraint

```http
POST /ontology/constraints/save
```

**Request Body:**
```json
{
  "constraint": {
    "type": "maxCardinality",
    "className": "Person",
    "property": "hasPhone",
    "cardinalityValue": 3
  },
  "index": -1
}
```

**Constraint Types:**

| Category | Types |
|----------|-------|
| Cardinality | `minCardinality`, `maxCardinality`, `exactCardinality` |
| Value Restrictions | `allValuesFrom`, `someValuesFrom`, `hasValue` |
| Property Characteristics | `functional`, `inverseFunctional`, `transitive`, `symmetric`, `asymmetric`, `reflexive`, `irreflexive` |

#### Delete Constraint

```http
POST /ontology/constraints/delete
```

**Request Body:**
```json
{
  "index": 0
}
```

#### Get Constraints by Property

```http
GET /ontology/constraints/get-by-property/<property_uri>
```

#### Get Constraints by Class

```http
GET /ontology/constraints/get-by-class/<class_uri>
```

---

### SHACL Data Quality Endpoints

Manage SHACL shapes for data quality validation. Shapes define constraints (cardinality, datatype, pattern, custom SPARQL) that are checked against the triple store.

#### List Shapes

```http
GET /ontology/dataquality/list
```

**Query Parameters:** `category` (optional) — filter by category (completeness, conformance, cardinality, structural, uniqueness)

**Response:**
```json
{
  "success": true,
  "shapes": [
    {
      "id": "shape_1",
      "name": "Customer.email must exist",
      "target_class": "Customer",
      "property": "email",
      "constraint_type": "sh:minCount",
      "constraint_value": "1",
      "category": "completeness",
      "severity": "Violation"
    }
  ]
}
```

#### Save Shape

```http
POST /ontology/dataquality/save
```

**Request Body:**
```json
{
  "shape": {
    "id": "shape_1",
    "name": "Customer.email must exist",
    "target_class": "Customer",
    "property": "email",
    "constraint_type": "sh:minCount",
    "constraint_value": "1",
    "category": "completeness",
    "severity": "Violation"
  }
}
```

#### Delete Shape

```http
POST /ontology/dataquality/delete
```

**Request Body:**
```json
{
  "id": "shape_1"
}
```

#### Export Shapes as Turtle

```http
GET /ontology/dataquality/export
```

Returns all SHACL shapes as a Turtle (.ttl) file download.

#### Import Shapes from Turtle

```http
POST /ontology/dataquality/import
```

**Request Body:**
```json
{
  "content": "@prefix sh: <http://www.w3.org/ns/shacl#> ..."
}
```

#### Migrate Legacy Constraints to SHACL

```http
POST /ontology/dataquality/migrate
```

Converts legacy ontology constraints to SHACL shapes.

#### Suggest Shapes from the Ontology

```http
GET /ontology/dataquality/suggest
```

Read-only. Builds candidate SHACL shapes from the current session ontology and
`domain.constraints` (the list produced by `OntologyParser.get_constraints()`).
Does not persist anything. Suggestions whose `id` already exists in
`domain.shacl_shapes` are filtered out.

**Example — what is generated**

- Completeness (`sh:minCount`) for data properties listed on a class, plus
  `owl:minCardinality` / `owl:cardinality` / `owl:someValuesFrom` (including
  object properties). A bare object property with no restriction is **not**
  treated as required.
- Cardinality (`sh:maxCount`) from `owl:FunctionalProperty` and
  `owl:maxCardinality` / `owl:cardinality`.
- Uniqueness (`sh:sparql` duplicate-value select) from
  `owl:InverseFunctionalProperty`.
- Datatype (`sh:datatype`) and relationship (`sh:class`) from property ranges.

**Response:**
```json
{
  "success": true,
  "suggestions": [
    {
      "id": "auto_completeness_Trade_status_ab12cd34",
      "category": "completeness",
      "target_class": "Trade",
      "property_path": "status",
      "shacl_type": "sh:minCount",
      "parameters": {"sh:minCount": 1},
      "source": "auto"
    }
  ],
  "total": 1
}
```

---

### OWL Axioms Endpoints

Manage OWL class expressions and axioms.

#### List Axioms

```http
GET /ontology/axioms/list
```

**Response:**
```json
{
  "success": true,
  "axioms": [
    {
      "type": "equivalentClass",
      "subject": "Employee",
      "objects": ["Person"],
      "description": "Employee is equivalent to Person with a job"
    },
    {
      "type": "disjointWith",
      "subject": "Person",
      "objects": ["Organization"]
    },
    {
      "type": "propertyChain",
      "subject": "hasGrandparent",
      "chain": ["hasParent", "hasParent"]
    }
  ]
}
```

#### Save Axiom

```http
POST /ontology/axioms/save
```

**Request Body (Equivalent Class):**
```json
{
  "axiom": {
    "type": "equivalentClass",
    "subject": "Employee",
    "objects": ["Person"],
    "description": "Employee equals Person with job"
  },
  "index": -1
}
```

**Request Body (Property Chain):**
```json
{
  "axiom": {
    "type": "propertyChain",
    "subject": "hasGrandparent",
    "chain": ["hasParent", "hasParent"]
  },
  "index": -1
}
```

**Request Body (OneOf Enumeration):**
```json
{
  "axiom": {
    "type": "oneOf",
    "subject": "TrafficLight",
    "individuals": "Red, Yellow, Green"
  },
  "index": -1
}
```

**Axiom Types:**

| Category | Types |
|----------|-------|
| Class Relationships | `equivalentClass`, `disjointWith`, `disjointUnion` |
| Class Expressions | `unionOf`, `intersectionOf`, `complementOf`, `oneOf` |
| Property Relationships | `equivalentProperty`, `inverseOf`, `propertyChain`, `disjointProperties` |

#### Delete Axiom

```http
POST /ontology/axioms/delete
```

**Request Body:**
```json
{
  "index": 0
}
```

#### Get Axioms by Class

```http
GET /ontology/axioms/get-by-class/<class_uri>
```

#### Get Axioms by Type

```http
GET /ontology/axioms/get-by-type/<axiom_type>
```

---

### Mapping Endpoints

#### Get Mapping Page (redirect)

```http
GET /mapping/
```

Legacy HTML entry point. Redirects (303) into **Graph → Management → Prepare**
(`/dtwin/?section=sync&tab=build` by default; `section=design&tab=visual|list` and
`section=manual` map to the matching Prepare tab; the rest of the query string, such as
`?open=automap`, is preserved). Mapping JSON APIs remain under
`/mapping/*` (see below).

#### Get Tables

```http
POST /mapping/tables
```

**Request Body:**
```json
{
  "catalog": "main",
  "schema": "default"
}
```

**Response:**
```json
{
  "tables": ["person", "department", "project"]
}
```

#### Get Table Columns

```http
POST /mapping/table-columns
```

**Request Body:**
```json
{
  "catalog": "main",
  "schema": "default",
  "table": "person"
}
```

**Response:**
```json
{
  "columns": [
    {"name": "person_id", "type": "STRING"},
    {"name": "name", "type": "STRING"},
    {"name": "email", "type": "STRING"}
  ]
}
```

#### Test SQL Query

```http
POST /mapping/test-query
```

**Request Body:**
```json
{
  "query": "SELECT person_id, dept_id FROM person_department"
}
```

**Response:**
```json
{
  "success": true,
  "columns": ["person_id", "dept_id"],
  "rows": [
    {"person_id": "P001", "dept_id": "D001"}
  ],
  "row_count": 1
}
```

#### Save Mapping

```http
POST /mapping/save
```

**Request Body:**
```json
{
  "data_source_mappings": [
    {
      "ontology_class": "https://example.org/ontology#Person",
      "ontology_class_label": "Person",
      "sql_query": "SELECT person_id, name, email FROM main.default.person",
      "id_column": "person_id",
      "label_column": "name",
      "attribute_mappings": {
        "email": "email"
      }
    }
  ],
  "relationship_mappings": [
    {
      "property": "https://example.org/ontology#worksIn",
      "property_label": "worksIn",
      "source_entity": "Person",
      "target_entity": "Department",
      "sql_query": "SELECT person_id, dept_id FROM person_department",
      "source_column": "person_id",
      "target_column": "dept_id",
      "direction": "forward",
      "attribute_mappings": {
        "startDate": "start_date"
      }
    }
  ]
}
```

#### Load Mapping

```http
GET /mapping/load
```

#### Generate R2RML

```http
POST /mapping/generate
```

**Response:**
```json
{
  "success": true,
  "r2rml": "@prefix rr: <http://www.w3.org/ns/r2rml#> ...",
  "stats": {
    "entity_mappings": 3,
    "relationship_mappings": 2
  }
}
```

#### Parse R2RML

```http
POST /mapping/parse-r2rml
```

**Request Body:**
```json
{
  "content": "@prefix rr: <http://www.w3.org/ns/r2rml#> ..."
}
```

**Response:**
```json
{
  "success": true,
  "message": "R2RML parsed successfully",
  "entity_mappings": [...],
  "relationship_mappings": [...],
  "stats": {
    "entity_count": 3,
    "relationship_count": 2
  }
}
```

#### Reset Mappings

```http
POST /mapping/reset?keep_exclusions=false
```

Deletes every entity and relationship mapping and the generated R2RML. `POST /mapping/clear` is an alias with the same query parameter.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `keep_exclusions` | `false` | When `true`, hidden (excluded) entities/relationships and excluded attributes survive as exclusion-only entries; only the mappings are removed. The Studio's **Unmap all** sends `true`. |

#### Download R2RML

```http
GET /mapping/download
```

Returns `mapping.ttl` file download.

#### Save to Unity Catalog

```http
POST /mapping/save-to-uc
```

---

### Knowledge Graph Endpoints

#### Get Knowledge Graph Page

```http
GET /dtwin
```

Returns the Knowledge Graph HTML page (sync, quality, triples, graph viewer).

#### Execute Query (Internal)

Used internally by the sync and graph viewer features to generate and execute SQL from the ontology mappings.

```http
POST /dtwin/execute
```

**Request Body:**
```json
{
  "query": "PREFIX ont: <https://example.org/ontology#>\nSELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 100",
  "engine": "sansa",
  "limit": 100
}
```

**Response:**
```json
{
  "success": true,
  "columns": ["subject", "predicate", "object"],
  "results": [
    {
      "subject": "https://example.org/Person/P001",
      "predicate": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
      "object": "https://example.org/ontology#Person"
    },
    {
      "subject": "https://example.org/Person/P001",
      "predicate": "http://www.w3.org/2000/01/rdf-schema#label",
      "object": "John Doe"
    },
    {
      "subject": "https://example.org/Person/P001",
      "predicate": "https://example.org/ontology#worksIn",
      "object": "https://example.org/Department/D001"
    }
  ],
  "count": 3,
  "engine": "spark",
  "generated_sql": "SELECT DISTINCT subject, predicate, object FROM (...) LIMIT 100",
  "tables_queried": ["person", "department"]
}
```

**Engine Options:**
- `sansa` - Execute via Spark SQL on Databricks (translates SPARQL to SQL)
- `local` - Execute locally using RDFLib (for small datasets or testing)

#### Build Knowledge Graph

> **Status gate.** `POST /dtwin/sync/start` and `POST /dtwin/sync/load` are
> blocked when the loaded domain version is `IN-REVIEW` or `PUBLISHED`. All
> read-only sync operations (filter, stats, status, etc.) remain accessible
> regardless of lifecycle status.

```http
POST /dtwin/sync/start
```

Start an async Knowledge Graph build (CREATE VIEW then populate the graph store).
Always performs a full rebuild. Returns a `task_id` for progress polling via
`GET /tasks/{task_id}`.

**Response:**
```json
{
  "success": true,
  "task_id": "abc123",
  "message": "Sync started"
}
```

---

#### Load Knowledge Graph Triples

```http
POST /dtwin/sync/load
```

Load all triples from the graph database and return them as query results.

**Request Body (optional):**
```json
{ "include_inferred": true }
```

**Response:**
```json
{
  "success": true,
  "results": [{"subject": "...", "predicate": "...", "object": "..."}],
  "columns": ["subject", "predicate", "object"],
  "count": 1500
}
```

---

#### Filter / Explorer Query

```http
POST /dtwin/sync/filter
```

Two-phase endpoint used by the Graph Explorer. Accessible on any lifecycle status.

**Phase `"preview"` (default)** — seed search, returns a flat list of matching
entities with their type and label so the user can pick which ones to explore.

**Phase `"expand"`** — accepts `selected_uris` and runs depth BFS + triple fetch.

**Request Body:**
```json
{
  "phase": "preview",
  "entity_type": "Person",
  "field": "any",
  "match_type": "contains",
  "value": "John",
  "include_inferred": true
}
```

**Response (preview):**
```json
{
  "success": true,
  "entities": [
    {"uri": "https://example.org/Person/P001", "type": "Person", "label": "John Doe"}
  ]
}
```

With `per_type_cap` (0-1000), the expand keeps at most that many neighbours
per (seed, type, predicate, direction) at each hop and adds `type_counts`:
one `{seed, entity_type, predicate, direction, count}` row with the true
count per group. Without it the expand is uncapped.

```http
POST /dtwin/sync/filter/expand-type
```

Next page of one `Type (N)` group. Body: `seed_uri`, `entity_type`,
`predicate`, `direction` (`out` or `in`), `offset`, `limit`. Returns the
triples of the page members with `total`, `next_offset` and `has_more`.
Viewers can call it, like `/dtwin/sync/filter`.

---

#### Get Triple Store Status

```http
GET /dtwin/sync/status
```

**Response:**
```json
{
  "success": true,
  "has_data": true,
  "count": 1500,
  "count_kind": "exact",
  "last_modified": "2026-02-15 14:32:10"
}
```

The `last_modified` field is retrieved from the Unity Catalog Delta table metadata (`DESCRIBE DETAIL`) and indicates the last time the triple store table was updated.

#### Auto-Map Entity Icons (LLM)

Use the LLM saved in **Context → Configuration → AI** to suggest emoji icons for entity names.

```http
POST /dtwin/auto-assign-icons
```

**Request Body:**
```json
{
  "entity_names": ["Customer", "Order", "Product", "Invoice"]
}
```

**Response:**
```json
{
  "success": true,
  "icons": {
    "Customer": "🧑",
    "Order": "📋",
    "Product": "📦",
    "Invoice": "🧾"
  }
}
```

> **Note**: Requires a saved LLM on the domain (`llm_endpoint`). An empty target (**No LLM**) returns HTTP 400 with guidance to select a model in Context → Configuration → AI.

---

### Data Quality Execution Endpoints

Execute SHACL data quality checks against the triple store (Delta view or the active Graph DB engine — [Lakebase Postgres](https://docs.databricks.com/aws/en/oltp/)).

#### Execute Quality Checks (Synchronous)

```http
POST /dtwin/dataquality/execute
```

**Request Body:**
```json
{
  "backend": "delta",
  "table_name": "catalog.schema.triples"
}
```

**Response:**
```json
{
  "success": true,
  "results": [
    {
      "shape_name": "Customer.email must exist",
      "category": "completeness",
      "severity": "Violation",
      "total_entities": 150,
      "violations": 3,
      "pass_rate": 98.0,
      "details": "3 violations found — 98.0% pass on 150 entities"
    }
  ],
  "summary": {
    "total_checks": 12,
    "passed": 10,
    "failed": 2
  }
}
```

**Backend Options:**
- `delta` — Execute checks as Spark SQL against the Delta triple store view
- `graph` — Execute checks via the configured Graph DB engine (currently Lakebase Postgres)

#### Start Quality Checks (Async)

```http
POST /dtwin/dataquality/start
```

Returns a `task_id` for progress polling via `GET /tasks/{task_id}/status`.

---

### Reasoning Endpoints

Run OWL 2 RL inference and IF-THEN rule execution against the triple store.

#### Start Reasoning (Async)

```http
POST /dtwin/reasoning/start
```

**Request Body:**
```json
{
  "phases": ["tbox", "if_then", "structural"],
  "materialize": true,
  "target_table": "catalog.schema.triples_inferred"
}
```

Returns a `task_id`. Reasoning runs OWL 2 RL T-Box closure, IF-THEN rules, and optional structural reasoning (transitivity, symmetry).

#### Get Inferred Triples

```http
GET /dtwin/reasoning/inferred
```

**Response:**
```json
{
  "success": true,
  "inferred_count": 42,
  "triples": [
    {
      "subject": "https://example.org/Person/P001",
      "predicate": "https://example.org/ontology#hasGrandparent",
      "object": "https://example.org/Person/P003",
      "rule": "InferGrandparent",
      "phase": "if_then"
    }
  ]
}
```

#### Purge Overrides

```http
DELETE /dtwin/reasoning/inferred
```

Starts a background task that deletes the derived overrides (reasoning, cohorts,
communities); mapped source triples and user overrides are kept. Returns a
`task_id`; the completed task's `result` is `{"graph_name", "purged_count"}`.

---

### GraphQL Endpoints

OntoBricks auto-generates a typed GraphQL schema from the ontology. Each class becomes a GraphQL type, data properties become scalar fields, and object properties become typed relationship fields.

#### List GraphQL-enabled domains

```http
GET /graphql
```

Returns all domains in the configured registry that have a materialized triple store and can be queried via GraphQL.

**Response:**
```json
{
  "success": true,
  "domains": [
    {
      "name": "my_domain",
      "description": ""
    }
  ],
  "message": null
}
```

#### GraphiQL Playground

```http
GET /graphql/{project_name}
```

Opens the interactive GraphiQL IDE for the domain. Provides auto-complete, documentation explorer, and query history.

#### Get GraphQL Depth Settings

```http
GET /graphql/settings/depth
```

**Response:**
```json
{
  "default": 2,
  "max": 5
}
```

#### Execute GraphQL Query

```http
POST /graphql/{project_name}
```

**Request Body:**
```json
{
  "query": "{ allCustomer(limit: 5) { id label hasInteraction { label } } }",
  "variables": {},
  "operationName": null,
  "depth": 2
}
```

**Response:**
```json
{
  "data": {
    "allCustomer": [
      {
        "id": "Customer/C001",
        "label": "Alice Smith",
        "hasInteraction": [
          { "label": "Call 2024-01-15" }
        ]
      }
    ]
  }
}
```

#### Schema Introspection (SDL)

```http
GET /graphql/{project_name}/schema
```

Returns the full GraphQL Schema Definition Language (SDL) for the domain.

**Response (text/plain):**
```graphql
type Customer {
  id: String!
  label: String
  hasInteraction: [Interaction]
}

type Query {
  allCustomer(limit: Int = 50, offset: Int = 0, search: String): [Customer!]!
  customer(id: String!): Customer
}
```

> **Note**: The GraphQL schema is auto-generated at runtime from the domain's ontology. Each domain has its own schema, cached and invalidated on ontology changes.

---

### External REST API (`/api/v1`)

**Domain** routes (`/api/v1/domains`, `/api/v1/domain/...`) and **Knowledge Graph** routes (`/api/v1/digitaltwin/...`). Most accept an optional `project_name` (and often `project_version`) to load a domain from the registry instead of the browser session.

**Knowledge Graph base URL:** `http://localhost:8000/api/v1/digitaltwin`

#### Registry

```http
GET /api/v1/digitaltwin/registry
```

Returns the domain registry location (catalog, schema, volume).

#### List domains

```http
GET /api/v1/domains
```

List all domains that have at least one version in the registry. The
API/MCP serves the numeric-latest version of any status (see the lifecycle note
above). Each entry carries the domain's `mcp_policy`, configured
`graph_backend` (`none`, `lakebase`, `databricks`, or `neo4j`), and `has_graph`
availability flag.

#### Class attachments

```http
GET /api/v1/domain/classes
```

**Query Parameters:** `domain_name`, `domain_version` (both optional)

Per-class dataset, bridge and UC action metadata, filtered by the domain's MCP
context policy.

#### Versions

```http
GET /api/v1/domain/versions
```

**Query Parameters:** `domain_name` (required)

Returns all versions for the domain, latest first.

#### Design Status

```http
GET /api/v1/domain/design-status
```

**Query Parameters:** `domain_name` (optional), `domain_version` (optional)

Returns a comprehensive readiness status including ontology, metadata, and mapping completeness.

**Response:**
```json
{
  "success": true,
  "ontology": {
    "ready": true,
    "class_count": 10,
    "property_count": 9,
    "base_uri": "https://ontobricks.com/ontology#"
  },
  "metadata": {
    "ready": true,
    "table_count": 5
  },
  "assignment": {
    "ready": true,
    "entity_total": 10,
    "entity_mapped": 10,
    "relationship_total": 9,
    "relationship_mapped": 9,
    "progress_percent": 100
  },
  "build_ready": true
}
```

#### Triple Store Status

```http
GET /api/v1/digitaltwin/status
```

**Query Parameters:** `project_name` (optional)

Check backend type, table name, data availability, and triple count. The response includes `count_kind`: `exact` (`count` is the real triple count), `exists_only` (the graph has rows but no count is available, for example the search cache is not built yet; `count` is `0` and should not be shown as a number) or `empty` (no rows). `has_data` is `true` for `exact` and `exists_only`.

#### Ontology (OWL)

```http
GET /api/v1/domain/ontology
```

**Query Parameters:** `domain_name` (optional), `domain_version` (optional), `format` (`turtle` default, or `json-ld`)

Return the domain's OWL ontology in Turtle or JSON-LD.

#### R2RML Mapping

```http
GET /api/v1/domain/r2rml
```

**Query Parameters:** `project_name` (optional)

Return the domain's R2RML mapping document in Turtle format.

#### Generated Spark SQL

```http
GET /api/v1/domain/sparksql
```

**Query Parameters:** `project_name` (optional)

Return the Spark SQL that produces triples from the source tables.

#### Statistics

```http
GET /api/v1/digitaltwin/stats
```

**Query Parameters:** `project_name` (optional)

Aggregated statistics: total triples, entity types, predicates, labels.

#### Build (Sync)

```http
POST /api/v1/digitaltwin/build
```

Trigger a triple store build (sync). Returns a task_id for progress polling.

#### Entity Search (BFS Traversal)

```http
GET /api/v1/digitaltwin/triples/find
```

**Query Parameters:**
- `project_name` (optional): Domain name in the registry
- `search` (required): Search text
- `entity_type` (optional): Filter by type
- `depth` (optional): BFS depth (default: 1)

BFS-based entity search with depth control.

Response pages are emitted in deterministic `(subject, predicate, object)` order
and include exact `total`, alias-expanded `entity_count`, and additive
`has_more`. Prefer `depth=1` for large type-wide scans before increasing depth.

---

### Scheduler Endpoints

Recurring refreshes of **published** contexts (requires APScheduler). One generic surface covers every task type: `serve_refresh` (default), `cohort`, `analytics` and `cache_refresh`. Builds and publishes are never scheduled. The task type travels in the path or body, and type-specific options travel in `config`.

#### List Schedules

```http
GET /settings/schedules
```

Returns every schedule, of every task type, plus the task-type catalogue.

#### Create/Update Schedule

```http
POST /settings/schedules
```

**Request Body:**
```json
{
  "task_type": "serve_refresh",
  "domain_name": "my_domain",
  "target_key": "",
  "interval_minutes": 60,
  "enabled": true,
  "config": {}
}
```

The target is always the context's PUBLISHED version, so the body cannot pin a version. The request is refused when the context has no PUBLISHED version or is ontology-only. `task_type` defaults to `serve_refresh`; `target_key` is the cohort rule id for `cohort`.

#### Scheduler Status

```http
GET /settings/schedules/status
```

Diagnostic: APScheduler state (running, jobs, next-run times).

#### Cohort Rules for a Context

```http
GET /settings/schedules/rules/{domain_name}
```

Lists the saved cohort rules of a context, for the schedule modal.

#### Run History

```http
GET /settings/schedules/{task_type}/{domain_name}/history?target=
```

#### Delete Schedule

```http
DELETE /settings/schedules/{task_type}/{domain_name}?target=
```

#### Run Now

```http
POST /settings/schedules/{task_type}/{domain_name}/run-now?target=
```

Fires the schedule immediately, off its own clock.

---

### Run History Endpoints

Read the registry's build-run trace (`build_runs`), analytics-run history
(`graph_analytics_runs`), community-detection history (`community_runs`) and
pattern-detection history (`pattern_runs`). **All of them are admin-only**, like
every other `/settings` path. The cross-domain readers back **Settings →
Automation → Runs**; the per-domain readers are kept for programmatic use.

#### List Build Runs (every domain, paginated)

```http
GET /settings/runs/build?domain=&limit=25&offset=0
```

Newest-first, spanning every domain unless `domain` is given (an empty value
means every domain). `limit` is 1–200; `offset` is ≥ 0.

**Response:**
```json
{
  "success": true,
  "domain": null,
  "runs": [{"id": 41, "domain": "hr", "version": "2", "status": "success", "triple_count": 18240, "started_at": "2026-08-04T07:12:03"}],
  "total": 137,
  "limit": 25,
  "offset": 0
}
```

`total` is the full match count, not the page length — page through with
`offset` until `offset + len(runs) == total`. Every row carries the `domain` it
belongs to.

#### List Analytics Runs (every domain, paginated)

```http
GET /settings/runs/analytics?domain=&limit=25&offset=0
```

Same contract and same response envelope as above, over analytics runs
(`status`, `class_filter`, `node_count`, `edge_count`,
`connected_components`, `avg_degree`, `density`, `duration_ms`,
`computed_at`). Spans every version of every domain.

#### List Community Runs (every domain, paginated)

```http
GET /settings/runs/community?domain=&limit=25&offset=0
```

Same contract and envelope. One row per community-detection run that finished,
completed or failed (`status`, `class_filter`, `node_count`, `cluster_count`,
`converged`, `duration_ms`, `error`, `run_page_url`, `computed_at`). Only Detect
runs are recorded; Materialize is not.

#### List Pattern Runs (every domain, paginated)

```http
GET /settings/runs/patterns?domain=&limit=25&offset=0
```

Same contract and envelope. One row per pattern-detection run that finished,
completed or failed (`status`, `anchor_type`, `hop_count`, `min_support`,
`detail_level`, `anchor_count`, `pattern_count`, `duration_ms`, `error`,
`run_page_url`, `computed_at`). Saving a pattern is not recorded.

#### Build Runs for One Domain

```http
GET /settings/build-runs/{domain_name}?version=&limit=100
```

Newest-first, optionally scoped to one `version`. Not paginated (`limit` is
1–1000).

#### Build Statistics for One Domain

```http
GET /settings/build-analytics/{domain_name}?version=
```

Aggregates over that domain's build runs: totals, success rate, duration
min/avg/max, the latest triple count, the currently active build (the most
recent successful run) and a per-version breakdown.

---

### Mapping SQL Wizard Endpoints

LLM-assisted SQL generation for mapping queries. Generation uses the LLM saved
on the current domain. Request `endpoint_name` / `endpoint_kind` fields are
ignored. An empty domain target (**No LLM**) returns HTTP 400.

#### List LLM Targets

```http
GET /mapping/wizard/llm-endpoints
```

Returns executable Unity AI Gateway model services first (`kind: "ai_gateway"`),
then legacy Model Serving endpoints (`kind: "serving"`). Context → Configuration →
**Browse** and New Context use this same list. Gateway rows require Unity Catalog
`EXECUTE` or an effective `ALL_PRIVILEGES` grant for the application service
principal. Saving a row on the domain is what Ontology Assistant, Wizard,
Auto-Map, and the other in-app agents actually call.

#### Get Schema Context

```http
GET /mapping/wizard/schema-context
```

Returns table/column metadata for LLM context.

#### Generate SQL

```http
POST /mapping/wizard/generate-sql
```

**Request Body:**
```json
{
  "entity_name": "Customer",
  "attributes": ["email", "name", "phone"],
  "schema_context": {...}
}
```

**Response:**
```json
{
  "success": true,
  "sql": "SELECT customer_id, email, name, phone FROM main.default.customers",
  "explanation": "Maps Customer entity to the customers table..."
}
```

#### Validate SQL

```http
POST /mapping/wizard/validate-sql
```

**Request Body:**
```json
{
  "sql": "SELECT customer_id FROM main.default.customers"
}
```

---

### Data Structures

#### Entity (Class) Object

```json
{
  "name": "Person",
  "localName": "Person",
  "label": "Person",
  "emoji": "👤",
  "description": "Represents a person in the organization",
  "dataProperties": [
    {"name": "email", "type": "string"},
    {"name": "salary", "type": "decimal"}
  ]
}
```

#### Relationship (Object Property) Object

```json
{
  "name": "worksIn",
  "localName": "worksIn",
  "type": "ObjectProperty",
  "domain": "Person",
  "range": "Department",
  "direction": "forward",
  "properties": [
    {"id": "attr1", "name": "startDate", "type": "date"},
    {"id": "attr2", "name": "role", "type": "string"}
  ]
}
```

#### Direction Values

| Value | Description |
|-------|-------------|
| `forward` | Relationship goes from domain to range (→) |
| `reverse` | Relationship goes from range to domain (←) |
| `bidirectional` | Relationship goes both ways (↔) |

---

### Error Responses

All endpoints return errors in a consistent format:

```json
{
  "success": false,
  "message": "Error description",
  "error": "Detailed error (optional)"
}
```

**HTTP Status Codes:**

| Code | Meaning |
|------|---------|
| 200 | Success |
| 400 | Bad request (missing/invalid parameters) |
| 401 | Unauthorized (invalid token) |
| 404 | Resource not found |
| 500 | Internal server error |

---

### Authentication

OntoBricks uses Databricks authentication for all data operations:

1. Credentials loaded from environment variables (`.env`)
2. Stored in session during use
3. Never persisted to disk in plain text

**Required Environment Variables:**
- `DATABRICKS_HOST`: Workspace URL (with `https://`)
- `DATABRICKS_TOKEN`: [Personal access token](https://docs.databricks.com/aws/en/dev-tools/auth/pat) or [service principal](https://docs.databricks.com/aws/en/admin/users-groups/service-principals) token
- `DATABRICKS_SQL_WAREHOUSE_ID`: [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) identifier

---

### Rate Limiting

OntoBricks does not implement rate limiting directly. Limits are determined by:
- Databricks API rate limits
- SQL Warehouse query concurrency

**Best Practices:**
- Use `LIMIT` clauses in queries
- Avoid very large result sets
- Monitor SQL Warehouse utilization

---

### Service Layer

HTML routes are thin; they call **domain objects** under `back/objects/*` and **core** libraries under `back/core/*` directly. A few modules (`home`, `settings`) retain a thin service module under `back/services/` for page-level helpers.

| Route module | Primary domain/core | Purpose |
|--------------|---------------------|---------|
| `front/routes/home.py`, `api/routers/internal/home.py` | `back/services/home.py`, `back/objects/session/DomainSession.py` | Home / session overview |
| `front/routes/home.py` (settings page served from home), `api/routers/internal/settings.py` | `back/services/settings.py`, `shared/config/settings.py`, `shared/config/constants.py` | Settings & environment UI |
| `front/routes/ontology.py`, `api/routers/internal/ontology.py` | `back/objects/ontology/ontology.py`, `back/core/w3c/*` | Ontology design & import |
| `front/routes/mapping.py`, `api/routers/internal/mapping.py` | `back/objects/mapping/mapping.py`, `back/core/w3c/r2rml/*` | Table mapping & R2RML |
| `front/routes/dtwin.py`, `api/routers/internal/dtwin.py` | `back/objects/digitaltwin/digitaltwin.py`, `back/core/w3c/sparql/SparqlTranslator.py` | Knowledge Graph, SPARQL, query UI |
| `front/routes/domain.py`, `api/routers/internal/domain.py` | `back/objects/domain/Domain.py`, `back/objects/session/DomainSession.py` | Domain save/load & registry UX |
| `api/routers/internal/tasks.py` | `back/core/task_manager` | Task status / cancel. Owner-scoped: users see their own and system tasks, admins see all; `clear-completed` is admin-only |
| `api/routers/v1.py`, `api/routers/domains.py`, `api/routers/digitaltwin.py` | `api/service.py` | External stateless REST |
| `back/fastapi/graphql_routes.py` | `back/core/graphql/GraphQLSchemaBuilder.py`, `back/core/graphql/ResolverFactory.py` | GraphQL (also mounted under `/api/v1/graphql`) |

This separation ensures:
- Routes are thin HTTP handlers only
- Business logic lives in domain objects (`back/objects/`) and is testable and reusable
- Clear separation of concerns
- Simplified session management with single-key pattern per module

---

### Session management pattern

Session state lives on ``request.state.session`` (see ``back/objects/session``). The **ontology** and **mapping** HTML routes read and write structured payloads (often keyed as ``ontology_config`` / mapping data) via ``SessionManager`` and the domain classes:

- ``back/objects/ontology/ontology.py`` — ``Ontology`` class for the ontology UI.
- ``back/objects/mapping/mapping.py`` — ``Mapping`` class for mapping UI and session merge helpers.

Prefer inspecting those domain modules and the corresponding ``front/routes/`` and ``api/routers/internal/`` modules for the exact keys and JSON shapes; they are the supported extension points for new UI flows.
