# OntoBricks MCP Server

OntoBricks exposes its Knowledge Graph knowledge-graph capabilities via the
[Model Context Protocol (MCP)](https://modelcontextprotocol.io/), allowing
LLM-based tools to browse domains, discover entity types, look up specific
entities with full-text descriptions, and check triple-store health — all
through a standardised interface.

The MCP server lives in the **`src/mcp-server/`** directory as a self-contained
Python package deployed separately from the main OntoBricks web application.

<!-- toc -->
**Contents**

- [Workflow](#workflow)
- [Available Tools](#available-tools)
- [Per-domain MCP policy](#per-domain-mcp-policy)
- [Available Resources](#available-resources)
- [Databricks Playground (Custom MCP Server)](#databricks-playground-custom-mcp-server)
- [Standalone / Local Usage](#standalone--local-usage)
- [Client Configuration](#client-configuration)
- [Client Optimization](#client-optimization)
- [Testing with MCP Inspector](#testing-with-mcp-inspector)
- [Text Formatting Pipeline](#text-formatting-pipeline)
- [Dependencies (src/mcp-server/pyproject.toml)](#dependencies-srcmcp-serverpyprojecttoml)
- [Register the MCP in Unity Catalog and Genie One](#register-the-mcp-in-unity-catalog-and-genie-one)
<!-- /toc -->

---

## Workflow

The MCP server follows a **two-step workflow** on a **persistent MCP session**:

1. **Choose a domain** — call `list_domains` to see available graph viewers with descriptions, then `select_domain` to activate one. Only **published** domains are served: a domain with the **API / MCP** flag enabled but no PUBLISHED version is not listed, and naming it is refused. See [Published contexts only](#published-contexts-only).
2. **Query the graph viewer** — use `list_entity_types`, `describe_entity`, or `get_status` on the selected domain.

Clients that open a **new Streamable HTTP session per tool call** (Databricks
AI Playground) cannot reuse `select_domain`. Pass optional `domain_name` on
every domain-scoped tool, or set `MCP_DEFAULT_DOMAIN`, or publish a single
MCP domain (the server then uses that one).

**Which version?** For each domain folder, the registry stores exactly one **Active** (MCP/API-enabled) version at a time. Operators set that version in the main OntoBricks app under **Registry → Browse** (expand the domain, then **Set as Active** on a row). **Context → Versions** shows the outcome as a read-only badge but does not change it.

**Advanced — GraphQL querying:**

After selecting a domain, the LLM can also leverage GraphQL for structured data retrieval:
1. Call `get_graphql_schema` to discover the typed schema (types, fields, relationships).
2. Call `query_graphql` with a GraphQL query to retrieve data with nested traversal, specific field selection, and filtering.

The LLM is instructed (via the MCP `instructions` field) to resolve a domain
before querying entities — `select_domain` on a sticky session, or
`domain_name` on each call when the session is not reused. If the user's
question clearly refers to a topic covered by one of the listed domains, the
LLM picks it automatically.

---

## Available Tools

| Tool | Description |
|------|-------------|
| `list_domains` | Lists the published domains (graph viewers) in the registry with their names and descriptions |
| `select_domain` | Activates a domain by name — all subsequent queries operate on this domain's triple store |
| `list_domain_versions` | Lists registry versions for a named domain (latest first) |
| `get_design_status` | Design pipeline readiness (ontology, metadata, assignment, build_ready) for a domain |
| `describe_ontology` | Returns the selected domain's ontology **structure** — a class inventory (with dataset/bridge/action/virtual-attribute tags) plus the raw OWL document in **JSON-LD** that carries the full attribute and relationship (domain/range) detail. Reads the ontology schema only, so it works without a built graph and is the sole domain tool an ontology-only domain exposes |
| `list_entity_types` | Returns a human-readable overview of the selected domain's graph viewer: total triples, distinct entities, every entity type with instance count, and predicate usage breakdown |
| `describe_entity` | Searches for an entity by name/type and returns a **full-text description** — identity, attributes, relationships, and related entities discovered hop-by-hop (BFS traversal). Pages with `limit` (default 100, max 500 triples) and `offset`; the matching entities come first, then neighbours by hop |
| `get_entity_context` | Returns a node's external context: linked Unity Catalog dataset (optionally with rows), cross-domain bridges, the Unity Catalog function **actions** configured on its class, and its **virtual attributes** (declared always; values via `compute_virtual_attributes` or the inline `compute_virtual_attributes=True` flag). With `include_dashboard=True`, also the entity-bound embed URL of its class's dashboard |
| `list_dashboards` | Lists the Databricks AI/BI dashboards linked to the domain's classes, with their embed URLs, parameters and linked datasets. Uses [`GET /api/v1/domain/dashboards`](api.md#dashboards) |
| `compute_virtual_attributes` | Runs the Unity Catalog functions that compute an entity's **virtual attributes** and returns their live values. Call this when the user asks about a virtual attribute — those values are not stored in the graph. Only functions declared on the entity's class can be invoked |
| `invoke_entity_action` | Runs a class action: a Unity Catalog function (one argument: the entity ID) or a Databricks Job (`job:<job_id>`, must declare `entity_id`). Jobs start asynchronously and are tracked in Background Tasks. Only actions declared on the entity's ontology class can be invoked |
| `run_entity_business_rule` | Runs one of the IF-THEN **business rules** attached to the entity's class, scoped to that entity, and materialises the inferred triples into the graph (no confirmation step). Requires the Builder role on the domain; only rules declared on the class can be run. On Neo4j-backed domains it currently infers nothing |
| `check_entity_shacl_facets` | Checks one entity against every enabled **SHACL shape** that targets its class, one of its ancestor classes, or the whole graph. Each shape is evaluated as SQL restricted to that entity and reported as PASS, FAIL (with its severity), NOT APPLICABLE (guard condition false), NOT EVALUATED (no SQL translation, e.g. `sh:closed`) or ERROR, with the values the entity carries on the constrained property. Read-only. `get_entity_context` and `describe_entity` advertise it as `SHACL shapes (N)` when shapes apply and the tool is enabled |
| `get_status` | Compact diagnostic: domain name, view table, graph name, data availability, triple count |
| `get_graphql_schema` | Returns the auto-generated GraphQL schema (SDL) for the selected domain — shows types, fields, and relationships |
| `query_graphql` | Executes a GraphQL query against the selected domain's graph viewer with structured, nested results |

The first four tools are **registry-level**: they run before a domain is
resolved, so they are always exposed. The other tools are **domain-scoped**
and can be switched off per domain — see [Per-domain MCP policy](#per-domain-mcp-policy).
A domain published with an ontology but no Knowledge Graph build exposes only
`describe_ontology` among the domain-scoped tools — see
[Ontology-only domains](#ontology-only-domains).

### Tool Details

#### `list_domains`

No arguments. Always call this first.

> **Note**: Only domains with a **PUBLISHED** version and the **API / MCP**
> flag enabled (in Domain → General → Global tab) are listed. Domains without
> this flag are hidden from both the REST API and MCP tools.

Returns formatted text:

```
Available Domains (3)
========================================
  • customer360
    Customer 360 graph viewer with interactions, contracts, and claims
  • supply_chain
    Supply chain ontology covering suppliers, products, and logistics
  • hr_analytics
    HR data model with employees, departments, and org structure

No domain selected yet — call select_domain(<name>) next.
```

#### `select_domain`

| Parameter | Type | Description |
|-----------|------|-------------|
| `domain_name` | string | Exact domain name as shown by `list_domains` |

Returns a confirmation with domain status. When the graph exists but its triple
count is unavailable (for example a Lakehouse Virtual Graph domain whose search
cache is not built yet), the data line reads `Data:  Yes (count not available)`:

```
Domain 'customer360' selected.
View:  catalog.schema.triplestore
Graph: customer360_graph
Data:  Yes (12,030 triples)

You can now use list_entity_types and describe_entity.
```

When the domain's MCP policy switches tools off, selecting it also reports
what will not be there — the client's tool list is updated at the same time:

```
Domain 'customer360' selected.
View:  catalog.schema.triplestore
Graph: customer360_graph
Data:  Yes (12,030 triples)

Not available for this domain: invoke_entity_action, query_graphql

You can now use list_entity_types and describe_entity.
```

#### `list_entity_types`

No arguments. Requires a domain to be selected first.

Returns formatted text:

```
Graph Viewer — customer360
========================================
Total triples:       12,030
Distinct entities:   1,301
Distinct predicates: 41
Labels:              1,301
Type assertions:     1,301
Relationships:       900

Entity Types
----------------------------------------
  • Customer  (100 instances)
    URI: https://ontobricks.com/ontology#Customer
  • Call  (300 instances)
    URI: https://ontobricks.com/ontology#Call
  ...

Predicates (attributes & relationships)
----------------------------------------
  • hasinteraction  (100 usages)
  • lastname  (100 usages)
  ...
```

#### `describe_entity`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `search` | string | — | Text to search in entity names/labels/URIs (e.g. `"Jacob Martinez"`) |
| `entity_type` | string | — | Filter by type local name (e.g. `"Customer"`) |
| `depth` | int | 1 | BFS traversal depth (1–10). Use `depth=1` first for broad type-wide scans. |

Requires a domain to be selected first.
At least one of `search` or `entity_type` is required.

Returns formatted text:

```
Found 1 matching entity (33 triples across 3 entities, depth=2)

── Matching Entities ──
■ Jacob Martinez  (Customer)
  URI: https://ontobricks.com/ontology/Customer/CUST00094
  Attributes:
    • firstname: Jacob
    • lastname: Martinez
    • email: customer00094@email.fr
    • phone: 33624261017
    • city: Aix-en-Provence
    • country: France
    • dateofbirth: 1988-12-07
    • segment: professional
    • loyaltypoints: 823
  Relationships:
    → hasinteraction: INT000019

── Related Entities (neighbors) ──
■ INT000019  (Interaction)
  URI: https://ontobricks.com/ontology/Interaction/INT000019
  Attributes:
    • label: Service_Activation via in_person

  [Context — class: Customer]
  Dataset: main.crm.customers  (key: customer_id = 'CUST00094')
    → call get_entity_context(fetch_dataset_rows=True) to retrieve rows
  Bridges:
    → finance / Contract  "Owns contracts"
      Target domain: Finance ontology with contracts and payments
    → to query the target domain, call select_domain(<target_domain>) then re-run describe_entity or GraphQL there. get_entity_context(follow_bridges=True) only peeks — it does NOT switch the session.

(Showing 100 of 420 triples — call describe_entity again with offset=100 for more)
```

Key features of the text output:
- **URI alias merging** — if an entity has multiple URI patterns (e.g. `…/Customer/CUST00094` and `…/CUST00094`), triples are merged into a single block
- **Predicate prettifying** — URIs like `ontologylastname` become `lastname`, camelCase is split
- **Hop-by-hop structure** — matching entities first, then related entities (neighbors)
- **Bridges expose target domain descriptions** so the agent can decide to hop with `select_domain(<target>)` — bridges to non-MCP-visible domains are hidden
- **Pagination hint fidelity** — truncation text appears only when backend `has_more=true`; `total` remains exact, and the hint names the next `offset`
- **Matches first** — each page is ordered by BFS level, so the matching entities (level 0) fill the first page before any neighbour; a page with `offset > 0` lists its entities under a `Continued` heading

#### `get_status`

No arguments. Requires a domain to be selected first.

Returns compact text:

```
Domain: customer360
View:    catalog.schema.triplestore
Graph:   customer360_graph
Status:  OK
Data:    Yes (12,030 triples)
```

#### `get_graphql_schema`

No arguments. Requires a domain to be selected first.

Returns the auto-generated GraphQL schema in SDL format. The schema is derived from the domain's ontology — each class becomes a GraphQL type, each data property becomes a field, and each object property becomes a typed relationship.

Use this to discover available types and fields before calling `query_graphql`.

```
GraphQL Schema — customer360
==================================================

type Customer {
  id: String!
  label: String
  firstname: String
  lastname: String
  email: String
  city: String
  hasInteraction: [Interaction]
}

type Interaction {
  id: String!
  label: String
  date: String
  channel: String
}

type Query {
  allCustomer(limit: Int = 50, offset: Int = 0, search: String): [Customer!]!
  customer(id: String!): Customer
  allInteraction(limit: Int = 50, offset: Int = 0, search: String): [Interaction!]!
  interaction(id: String!): Interaction
}

Use query_graphql to execute queries against this schema.
```

#### `query_graphql`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `query` | string | — | A valid GraphQL query string |
| `variables` | string | — | Optional JSON string of query variables |

Requires a domain to be selected first.

Executes a GraphQL query against the graph viewer and returns structured, formatted results. Ideal for:
- Fetching specific fields without over-fetching
- Nested relationship traversal in a single request
- Filtering with `search`, pagination with `limit`/`offset`

**Example call:**

```
query_graphql(
  query: "{ allCustomer(limit: 3, search: \"Martinez\") { id label email hasInteraction { label date } } }"
)
```

**Returns:**

```
GraphQL Result — customer360
==================================================

allCustomer (1 results)
----------------------------------------
  id: Customer/CUST00094
  label: Jacob Martinez
  email: customer00094@email.fr
  hasInteraction:
      label: Service_Activation via in_person
      date: 2024-01-15
      ---
```

**When to use `query_graphql` vs `describe_entity`:**

| Use case | Recommended tool |
|----------|-----------------|
| Look up an entity by name with full traversal | `describe_entity` |
| Fetch specific fields across many entities | `query_graphql` |
| Get all attributes and relationships for one entity | `describe_entity` |
| Nested relationship queries (2+ levels) | `query_graphql` |
| Explore an unfamiliar domain | `get_graphql_schema` → `query_graphql` |

### Hopping across domains

Ontology classes can declare **bridges** to related classes in other
domains (e.g. `Customer` in `customer360` bridges to `Contract` in
`finance`). MCP exposes bridges in two places:

1. `describe_entity` — the `[Context]` block lists each bridge with the
   target domain's **name** and **description** (pulled from the
   registry), plus the target class.
2. `get_entity_context` — the `Cross-domain Bridges:` section same shape,
   with `follow_bridges=True` optionally peeking at matching entities on
   the target graph.

**Only bridges whose target is API/MCP-enabled are shown.** Bridges to
private / non-published domains are hidden so the LLM never proposes a
hop it cannot perform.

**Virtual entities.** For an entity of a
[virtual entity](user-guide.md#virtual-entities) class (mapped in another
context), `get_entity_context` also lists a derived bridge labelled
`Mapped in <context>` to the source context and class, computed at read
time (an authored bridge to the same context and class replaces it). It
follows the visibility rule above, and `follow_bridges=True` peeks at the
entity's exact IRI in the source graph. The `describe_entity` `[Context]`
block lists the same bridges, the derived one included. The bridges the
source context authored on that class (read from its latest published version)
are listed as well, under their authored label.

To actually query the target domain, the agent must hop:

```
list_domains
   ↓
select_domain("customer360")
   ↓
describe_entity(search="Jacob Martinez")
   ↓  (sees a bridge → finance / Contract with description)
select_domain("finance")     ← ACTUAL hop; previous domain is replaced
   ↓
describe_entity(search="CUST00094", entity_type="Contract")
```

`get_entity_context(follow_bridges=True)` is a **peek only** — it reads
the target graph in a single request and returns the matching triples,
but `_selected_domain` is unchanged. Any subsequent `describe_entity`,
GraphQL, or `list_entity_types` still runs on the origin domain. Prefer
`select_domain(<target>)` whenever the user's question requires more
than a lookup.

## Per-domain MCP policy

Each domain decides what it publishes over MCP, from **Context → Configuration
→ MCP**. A domain that has never been configured behaves exactly as before
0.8: every tool exposed, every attachment surfaced normally.

### Exposed tools

The nine domain-scoped tools have one checkbox each. Unchecking one removes
it from `tools/list` for any session that selects the domain, and refuses the
call if a client tries it anyway.

The four registry-level tools (`list_domains`, `select_domain`,
`list_domain_versions`, `get_design_status`) are shown read-only. They run
before a domain is resolved, so no per-domain policy can govern them —
hiding `select_domain` would make the domain unusable *and* unrecoverable.

### Ontology context

`Datasets`, `Bridges`, `Actions` and `Virtual attributes` each take one of
three states:

| State | Effect |
|---|---|
| **Preferred** | The follow-up hint becomes a directive instruction ("ALWAYS follow these bridges…") instead of a neutral mention. Nothing is reordered and no payload changes |
| **Normal** | Today's behaviour |
| **Disabled** | The element is withheld from every MCP and external REST response |

Disabling is enforced server-side, not by the MCP process: the element never
leaves `/api/v1/digitaltwin/nodes/context` or `/api/v1/domain/classes`. The
authoring UI is unaffected and always shows the ontology designer everything.

> **Overlap to know about.** The `invoke_entity_action` **tool** and the
> `Actions` **context element** are separate switches over the same feature.
> Disabling the element also refuses invocation, even when the tool is still
> checked — otherwise a client that already knew a function name could run it
> after the names were hidden. `Virtual attributes` works the same way: with
> the element disabled, `compute_virtual_attributes(entity_uri)` is refused
> (and so is `get_entity_context(compute_virtual_attributes=True)`) rather than
> silently returning nothing. `Business rules` follows the same rule:
> disabled, `run_entity_business_rule` is refused.

### Switching domains switches the tool set

The tool list is recomputed inside `select_domain`, using FastMCP's
session-scoped component visibility, and the client receives a
`ToolListChangedNotification` — no MCP server restart. Selecting a second
domain resets the previous domain's rules first, so a tool hidden by domain A
comes back in domain B.

> **Concurrent sessions.** The selected domain and its label/action caches are
> isolated by MCP session ID for every request, including tool calls and
> resource reads. Two clients connected to one server process can therefore
> select and query different domains without changing each other's state.
> The in-process session store retains at most 512 recently used sessions; an
> evicted client must call `select_domain` again. This state is process-local,
> so a future multi-worker deployment will require a shared session store.
>
> **Clients without a persistent session** (Databricks Playground opens a new
> transport per tool call) never see a previous `select_domain`. Those clients
> must pass `domain_name` on each domain-scoped tool, set `MCP_DEFAULT_DOMAIN`
> on the MCP app, or publish exactly one MCP-visible domain.

Clients that ignore the notification (or replay a cached list) can still emit
a call for a hidden tool. Every domain-scoped tool therefore re-checks the
policy on entry and returns a refusal naming the domain.

### Published contexts only

The MCP server reads a context **only through its PUBLISHED version**. Every
domain-scoped tool and resource goes through one guard:

- A context with no PUBLISHED version is not listed by `list_domains`, cannot
  be selected, and every domain-scoped call against it returns
  *"Context '<name>' has no published version"*. Draft and in-review versions
  are never read, even when they are the numeric-latest version.
- Every read is **pinned** to the highest-numbered PUBLISHED version
  (`domain_version`), so the backend never falls back to a newer draft.
- A published context is served from its serve backend (Lakebase, Neo4j, or the
  Lakehouse in place), like the Explorer. Its data-quality and business-rule
  tools (`check_entity_shacl_facets`, `run_entity_business_rule`) are hidden and
  refused: they run on the prepared graph, which a published version no longer
  exposes.
- The published listing is cached for 30 seconds, so a publish or unpublish is
  seen within that window. When the registry cannot be read, no context is
  served (fail closed).

`GET /api/v1/domains?published_only=true` returns this set, with each
context's `published_version`. The MCP server always calls it this way.

### Ontology-only domains

A domain can be published with an ontology but **no Knowledge Graph build**
(no mapping, no graph). The lifecycle allows it: `DRAFT → IN-REVIEW` now
requires *either* a build *or* a valid ontology, so an ontology-only version
goes through the same `DRAFT → IN-REVIEW → PUBLISHED` workflow.

`GET /api/v1/domains` flags such a domain with `has_graph: false` (the
published version has never been built). When a client selects
it, the MCP server hides **every** graph tool and leaves `describe_ontology`
as the only domain-scoped tool — on top of, and independent from, the
per-domain policy. `describe_ontology` reads the ontology schema (not the
graph), so it is always usable; the call-time guard refuses the graph tools
for that domain even if a stale client calls them. `list_domains` marks these
domains `(ontology-only)`.

This restriction is computed from `has_graph`, not stored in `mcp_policy`: a
domain automatically regains its graph tools once its published version is
built.

### Storage

The policy lives in the registry, in the `domains.mcp_policy` JSONB column,
and is published on `GET /api/v1/domains`:

```json
{
  "name": "customer360",
  "description": "Customer 360 ontology",
  "mcp_policy": {
    "disabled_tools": ["query_graphql"],
    "context": {"bridges": "preferred", "actions": "disabled",
                "virtual_attributes": "preferred"}
  }
}
```

Only non-default entries are stored, so an unconfigured domain is `{}`. The
column sits on `domains`, not `domain_versions`: the policy is a property of
the domain and applies to all of its versions.

Upgrading an existing registry needs
`scripts/migrations/upgrade_0.7_to_0.8.sql` (or `make bootstrap-lakebase`);
the app also self-heals the column lazily.

---

## Available Resources

| URI | Description |
|-----|-------------|
| `ontobricks://domains` | List of domains in the registry (JSON) |
| `ontobricks://status` | Current triple store status for the selected domain (JSON) |
| `ontobricks://stats` | Triple store content statistics for the selected domain (JSON) |
| `ontobricks://graphql-schema` | GraphQL schema (SDL) for the selected domain (JSON) |

---

## Databricks Playground (Custom MCP Server)

The MCP server is deployed as **`mcp-ontobricks`**, a separate Databricks
App whose name starts with `mcp-` so it is automatically discoverable in
the Databricks Playground.

### How it works

```
Databricks Playground / Agent
    │
    │  Streamable HTTP (Databricks OAuth)
    ▼
mcp-ontobricks  (Databricks App)
    │
    │  httpx  →  ONTOBRICKS_URL
    ▼
OntoBricks  (Databricks App)
    ├── /api/v1/digitaltwin/*    (REST — entity search, stats, status)
    └── /graphql/{domain}        (GraphQL — typed queries, nested traversal; path segment is the registry domain name)
    │
    ▼
Triple Store (Delta Lake via SQL Warehouse)
```

`mcp-ontobricks` is a lightweight FastAPI + FastMCP application that
forwards every tool call to the main OntoBricks REST API via `httpx`.
Authentication between the two apps uses Databricks OAuth (service principal).

### Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `ONTOBRICKS_URL` | Yes | `http://localhost:8000` | URL of the main OntoBricks app |
| `REGISTRY_CATALOG` | Yes (deployed) | — | Unity Catalog catalog containing the domain registry |
| `REGISTRY_SCHEMA` | Yes (deployed) | — | Schema within the catalog |
| `REGISTRY_VOLUME` | No | `OntoBricksRegistry` | Volume name for domain registry storage |
| `MCP_DEFAULT_DOMAIN` | No | — | Domain used when the call omits `domain_name` and this MCP session has not called `select_domain`. For Playground and other one-shot sessions. |

The registry variables are passed as query parameters to every
`/api/v1/digitaltwin/*` call, letting the MCP server operate without a
browser session.  Set them in `src/mcp-server/app.yaml` to match the
registry you configured in the OntoBricks Settings UI.

### MCP server layout

```
src/mcp-server/
├── app.yaml                 # Databricks App config (command + env vars)
│                            #   ONTOBRICKS_URL, REGISTRY_CATALOG/SCHEMA/VOLUME
├── deploy-mcp-server.sh     # One-command deployment script
├── requirements.txt         # "uv" — dependency manager
├── pyproject.toml           # Python dependencies
└── server/
    ├── __init__.py
    ├── app.py               # MCP tools, domain selection, text formatting,
    │                        #   URI helpers, combined FastAPI+MCP app factory
    └── main.py              # Entry point: uv run --frozen mcp-ontobricks
```

### Deployment

The MCP server ships in the **same Databricks Asset Bundle** as the main app
(`databricks.yml` → `mcp_ontobricks_app`). Prefer the DAB path:

```bash
# Deploy both app definitions (from repo root)
make deploy
# or: scripts/deploy.sh -t <DAB_TARGET>

# Start the MCP app if it is not already running
databricks bundle run mcp_ontobricks_app -t <DAB_TARGET>
```

Legacy wrapper (still under `src/mcp-server/` for compatibility; it delegates
to the repository DAB deployment):

```bash
cd src/mcp-server
./deploy-mcp-server.sh
```

See `docs/deployment.md` §7 for Playground wiring and `app.yaml` env.

To register the deployed MCP app as a **Unity Catalog HTTP connection** and
attach it to **Genie One** (plus Playground / Genie Code), follow
[Register the MCP in Unity Catalog and Genie One](#register-the-mcp-in-unity-catalog-and-genie-one)
at the end of this guide.

### Using in Playground

Playground opens a **new MCP session for every tool call**, so `select_domain`
does not stick. Pass `domain_name` on graph tools, set `MCP_DEFAULT_DOMAIN` on
the MCP app, or publish a single MCP domain.

1. Go to your Databricks workspace
2. Navigate to **Playground**
3. **mcp-ontobricks** appears in the MCP Servers list (apps starting with `mcp-` are shown automatically)
4. Select it — you now have access to `list_entity_types`, `describe_entity`, and `get_status`
5. Ask questions like *"What entity types are in the graph viewer?"* or *"Tell me about Jacob Martinez"*
6. If several domains are published and `MCP_DEFAULT_DOMAIN` is unset, name the domain in the prompt so the model passes `domain_name` on each call.

---

## Standalone / Local Usage

### stdio (for Cursor, Claude Desktop, etc.)

Run the standalone entry point from the repository root:

```bash
python src/mcp-server/mcp_server.py              # stdio transport
python src/mcp-server/mcp_server.py --http       # streamable-http on port 9100
```

Or from the `mcp-server` directory:

```bash
cd mcp-server
uv run --frozen python -c "from server.app import create_mcp_server; create_mcp_server('standalone').run(transport='stdio')"
```

By default the server connects to `http://localhost:8000`. Override with:

```bash
ONTOBRICKS_URL=http://your-host:8000 python src/mcp-server/mcp_server.py
```

If the main app's registry is configured only in the browser session
(not via env vars), pass the registry explicitly:

```bash
REGISTRY_CATALOG=my_catalog REGISTRY_SCHEMA=my_schema python src/mcp-server/mcp_server.py
```

## Client Configuration

### Cursor

Add to your `.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "ontobricks": {
      "command": "python",
      "args": ["src/mcp-server/mcp_server.py"],
      "cwd": "/path/to/OntoBricks"
    }
  }
}
```

### Claude Desktop

Add to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "ontobricks": {
      "command": "python",
      "args": ["src/mcp-server/mcp_server.py"],
      "cwd": "/path/to/OntoBricks",
      "env": {
        "ONTOBRICKS_URL": "http://localhost:8000",
        "REGISTRY_CATALOG": "my_catalog",
        "REGISTRY_SCHEMA": "my_schema"
      }
    }
  }
}
```

### Remote HTTP Client

For MCP clients that support Streamable HTTP transport, point to the
deployed Databricks App:

```json
{
  "mcpServers": {
    "ontobricks": {
      "type": "streamable-http",
      "url": "https://<mcp-ontobricks-app-url>/mcp"
    }
  }
}
```

## Client Optimization

Five optimizations that cut latency by **51%** and token use by **52%** without any
loss of answer quality, verified on a Databricks-hosted Claude deployment (Haiku 4.5).

See [`resources/examples/mcp_client.py`](../resources/examples/mcp_client.py) for a reference implementation
and [`resources/examples/mcp_bench.py`](../resources/examples/mcp_bench.py) to reproduce the numbers.

### Why it matters

An MCP client talking to OntoBricks runs an agentic loop: the LLM calls tools,
receives results, and reasons over them across several rounds. Without optimizations,
a single question can:

- Spend **2 of its first 3 rounds** just warming up (discovering domains and selecting one)
- Re-fetch the GraphQL schema on **every question** even though it never changes
- Append raw tool results of **14–76k chars** to the growing message history
- Reach a **34:1 prompt:completion token ratio** — 34 tokens in for every 1 out

On six representative questions against a ~984k-triple sales domain (Databricks Claude Haiku 4.5):

| Metric | Baseline | Optimized | Δ |
|--------|----------|-----------|---|
| avg total time | 17 022 ms | **8 379 ms** | −51 % |
| avg rounds | 5.5 | **2.8** | −49 % |
| prompt tokens | 251 798 | **120 357** | −52 % |
| completion tokens | 7 437 | 3 450 | −54 % |
| LLM time | 83 630 ms | 41 031 ms | −51 % |
| MCP time | 18 503 ms | 9 240 ms | −50 % |

### OPT 1 — Curated tool descriptions

**Problem.** The MCP server exposes full multi-paragraph docstrings on each tool.
Every LLM call includes the complete tool-definition block in the prompt. With 13+
tools and long descriptions, this adds ~2 000 tokens to every round. Multiplied
across 5.5 avg rounds and 6 questions, that's ~66 000 tokens wasted on routing
information the model already internalized after round 1.

**Fix.** Replace each tool's description with a single action-oriented sentence.
Routing accuracy is unchanged — the key verbs are still there.

```python
_TOOL_DESCRIPTIONS = {
    "describe_entity":
        "PRIMARY tool for any specific named item. "
        "BFS traversal — returns ALL attributes, relationships, and inferred triples. "
        "Pass search='<name>'.",
    "query_graphql":
        "Typed, filtered GraphQL query. Use for bulk queries on entity types. "
        "NOT for finding a specific named item — use describe_entity for that.",
    # ... one line per tool
}
```

**Gain.** Reduces per-call prompt tokens by ~15–20 %. Effect compounds with more rounds.

### OPT 2 — Domain pre-selection

**Problem.** Every question starts with the same two-round warm-up:

```
Round 1: list_domains  →  "salesdomain, supplychain, ..."
Round 2: select_domain →  "Domain selected. 984 000 triples."
```

These rounds add ~1.5 s and ~1 200 tokens to every question even when the target
domain is known at client start-up.

This only works when the client **reuses** the MCP session. Databricks
Playground does not; use `domain_name` on each tool or `MCP_DEFAULT_DOMAIN`
instead.

**Fix.** Call `select_domain` once before the first question (sticky session). Tell the system prompt
to skip the warm-up.

```python
def warm_domain(mcp, domain, preload_schema=True):
    mcp.call_tool("select_domain", {"domain_name": domain})
    if preload_schema:
        return mcp.call_tool("get_graphql_schema", {})  # OPT 3
    return None
```

```
# System prompt when domain is pre-selected:
"Domain already selected: **salesdomain**.
Do NOT call list_domains or select_domain — the session is ready."
```

**Gain.** −2 rounds per question (5.5 → 2.8 avg), −~1.5 s, −~1 200 tokens.

### OPT 3 — GraphQL schema pre-load

**Problem.** `get_graphql_schema` (avg 490 ms, ~9 859 chars) was called on 4 of 6
questions in the baseline. Each call adds ~2 000 tokens to that round's context and
takes another network round-trip to the MCP server.

**Fix.** Fetch the schema once at startup (as part of `warm_domain`). Inject it into
the system prompt. Tell the model not to call the tool.

```
# System prompt injection:
"GraphQL schema (do NOT call get_graphql_schema — already loaded):
```graphql
type Order {
  id: ID!
  customerId: String
  totalAmount: String
  ...
}
```"
```

**Gain.** `get_graphql_schema` calls drop from 4 to 0, saving ~490 ms × N calls and
~9 859 chars × N from message history growth.

### OPT 4 — Per-tool result cap

**Problem.** Raw tool results can be very large: `query_graphql` averaged 14 166 chars
(worst case 76 770 chars) per call. At 8 rounds, that fills message history with ~100k
chars of serialized data most of which repeats context the model already has.

**Fix.** Apply a hard character cap per tool before appending to message history.

```python
_RESULT_CAPS = {
    "query_graphql":      3 500,   # was avg 14 166 chars
    "get_graphql_schema":  6 000,   # was avg  9 859 chars
    "list_entity_types":   2 000,   # was avg  6 247 chars
    "describe_entity":     5 000,
}
```

**Gain.** Each capped call reduces its contribution to subsequent-round prompt tokens.
Cumulative effect on a 6-round question: −60–80k chars of context.

### OPT 5 — Entity-block summarization

**Problem.** A char cap cuts at an arbitrary byte boundary — it may truncate the middle
of an entity block or keep 8 irrelevant entities and discard the one that matters.

**Fix.** Parse the OntoBricks `_format_graphql_response` entity-block structure, score
each block by keyword overlap with the question, keep the top-N most relevant, then
apply the char cap as a safety net.

The format produced by OntoBricks is:
```
GraphQL Result — <domain>
==================================================
<TypeName> (<N> results)
----------------------------------------
  key: value
  key: value

  key: value         ← next entity, blank-line separated
  ...
```

```python
def _summarize_graphql(text, question, max_rows=8):
    # 1. Split into entity blocks (blank-line separated)
    # 2. Score each block: count question keywords that appear in the block
    # 3. Keep top max_rows by score; preserve original order within tied scores
    # 4. Zero-score guard: if NO block matches any keyword (indirect FK
    #    references, e.g. customerId vs customer name), skip
    #    entity-level filtering — fall back to char cap only
    ...
```

**Zero-score guard** is the critical correctness property. Without it, a question
about "Acme" would score 0 on all `Order` blocks (which store
`customerId: C_XXX` not the name) and cut the right data. The guard ensures
the summarizer is conservative: it only filters when it can determine relevance.

**Gain.** `query_graphql` results compressed from avg 14 166 to ~2 500 chars, with
the most relevant entities retained. Token ratio improves from 34:1 to ~31:1.

### Using the reference implementation

```bash
# Install deps (httpx only)
pip install httpx

# Environment
export OBX_MCP_URL="https://mcp-<id>.<workspace>.databricksapps.com/mcp"
export DATABRICKS_HOST="https://<workspace>.cloud.databricks.com"
export OBX_LLM_ENDPOINT="databricks-claude-haiku-4-5"   # or sonnet-5
export OBX_PROFILE="default"

# Ask a question with all optimizations (default)
python3 resources/examples/mcp_client.py --domain <domain-name> -q "your question"

# Disable specific optimizations for comparison
python3 resources/examples/mcp_client.py --domain <name> --no-compress -q "..."

# Benchmark: baseline vs optimized
python3 resources/examples/mcp_bench.py --baseline --output before.json \
    --questions "What entity types exist?" "Show me 5 recent orders"
python3 resources/examples/mcp_bench.py --domain <name> --output after.json \
    --questions "What entity types exist?" "Show me 5 recent orders"
```

### Which optimization to apply when

| Situation | Apply |
|-----------|-------|
| Always | OPT 1 (curated descriptions) |
| Domain known at client start | OPT 2 + 3 (pre-select + schema preload) |
| Results are large (ratio > 15:1) | OPT 4 + 5 (cap + summarization) |
| Multiple questions in one session | OPT 2 + 3 are especially valuable (one-time cost) |
| Single query, domain unknown | OPT 1 + 4 + 5 only |
| Agent with `sonnet-5` (extended thinking) | Strip `reasoning` blocks from assistant messages before appending to history (see `mcp_client.py` `ask()`) |

### Notes on extended-thinking models

Databricks Claude Sonnet 5 returns `content` as a list of blocks:

```json
[{"type": "reasoning", "summary": [...]}, {"type": "text", "text": "..."}]
```

The `reasoning` blocks must be stripped before appending the assistant message to
history — they are internal to the model and will cause errors if echoed back.
The reference client handles this:

```python
raw_c = msg.get("content")
clean_c = (
    [b for b in raw_c if isinstance(b, dict) and b.get("type") == "text"] or None
    if isinstance(raw_c, list) else raw_c
)
messages.append({"role": "assistant", "content": clean_c, "tool_calls": tc_list})
```

## Testing with MCP Inspector

```bash
npx -y @modelcontextprotocol/inspector
```

Then connect to `https://<mcp-ontobricks-app-url>/mcp` (HTTP) or launch
the stdio server and point the inspector at it.

---

## Text Formatting Pipeline

The MCP server transforms raw JSON API responses into LLM-friendly text:

### REST API responses (`describe_entity`, `list_entity_types`)

1. **URI local-name extraction** — `https://…/Customer/CUST00094` → `CUST00094`
2. **Predicate prettifying** — strips `ontology` prefix, splits camelCase, replaces underscores
3. **Triple classification** — each triple is classified as type assertion, label, attribute (literal object), or relationship (URI object)
4. **URI alias merging** — triples from different URI patterns for the same entity ID are merged into a single block
5. **Entity block formatting** — each entity shows name, type, URI, attributes, and relationships
6. **Seed vs. neighbor grouping** — matching entities are shown first, then related entities discovered by BFS

### GraphQL responses (`query_graphql`)

1. **Top-level field grouping** — each root field in the response is rendered with a header and result count
2. **Recursive entity formatting** — nested objects are indented, with key-value pairs rendered inline
3. **List handling** — relationship lists are rendered with `---` separators between items
4. **Error reporting** — GraphQL errors are formatted as bullet-pointed warning lists

---

## Dependencies (src/mcp-server/pyproject.toml)

- `fastmcp >= 2.3.1` — MCP server SDK
- `httpx >= 0.25.0` — Async HTTP client for calling the OntoBricks REST API
- `fastapi >= 0.115.0` — Web framework (health endpoint + combined app)
- `uvicorn >= 0.34.0` — ASGI server
- `pydantic >= 2` — Data validation
- `databricks-sdk >= 0.20.0` — OAuth authentication in Databricks mode

---

## Register the MCP in Unity Catalog and Genie One

The deployed OntoBricks MCP Databricks App is exposed to **Genie One** through a
**Unity Catalog HTTP connection** flagged as an MCP connection. Genie One will not
list a custom MCP until that connection exists.

Follow the official Databricks documentation for the connection setup and for
attaching it to a Genie One chat:

- [Connect to external tools and sources (Genie One)](https://docs.databricks.com/aws/en/genie-one/external-sources)
- [Connect to external HTTP services](https://docs.databricks.com/aws/en/query-federation/http)
- [Register an external MCP server](https://docs.databricks.com/aws/en/ai-gateway/register-mcp-service)

Use the following OntoBricks-specific values when following that guide:

| Setting | Value |
|---------|-------|
| MCP endpoint | `https://<mcp-app-url>/mcp` (streamable HTTP) |
| Connection type / auth | HTTP, OAuth machine-to-machine (M2M) |
| Connection flag | `is_mcp_connection = true` |
| Base path / port | `/mcp` / `443` |
| OAuth scope | `all-apis` |
| Token endpoint | `https://<workspace-host>/oidc/v1/token` (workspace OIDC URL, not the Apps URL) |
| Service principal | Dedicated principal, **not** the MCP app's own service principal |
| App access | That principal has **CAN_USE** on the MCP app (`users` CAN_USE is not enough) |
| Workspace preview | **Third Party Connectors for Agents**, in a Model Serving region |
| Domains | **API / MCP** enabled in OntoBricks, otherwise `list_domains` is empty |

Genie One's picker lists the **connection** name. Users need `USE CONNECTION` on it.

`make deploy` automates this Legacy MCP connection by default (`ONTOBRICKS_MCP_LEGACY=true` in `scripts/deploy.config.sh`): it creates/reuses a dedicated OAuth M2M service principal, grants it `CAN_USE` on the MCP app, creates/updates the UC HTTP connection with `is_mcp_connection = true` without registering a Unity Gateway MCP Service, and grants `USE CONNECTION` to `account users`. To skip it, run:

```bash
ONTOBRICKS_MCP_LEGACY=false make deploy
```

Optional overrides: `MCP_LEGACY_CONNECTION_NAME` (default `ontobricks_mcp_<instance_id>`), `MCP_LEGACY_SP_NAME`, and `MCP_LEGACY_GRANT_PRINCIPAL` (default `account users`).

---

### What you end up with

```
Genie One chat  (or AI Playground / Genie Code)
        │
        │  Unity Catalog HTTP proxy  (managed credentials)
        ▼
UC connection  ontobricks_mcp_<instance>
        │
        │  Streamable HTTP  POST …/mcp
        ▼
mcp-ontobricks-<instance>   Databricks App
        │
        │  ONTOBRICKS_URL
        ▼
ontobricks-<instance>       main FastAPI app + graph viewer
```

Databricks recommends **OAuth M2M** for custom MCP connections used from
Genie One. User-to-machine (U2M) OAuth works but needs an extra OAuth app and
redirect URI. This setup uses M2M.

---

### Optional: register an MCP Service

Needed for **AI Gateway** governance and Playground **External MCP servers**.
Genie One’s picker uses the **connection** name; the MCP Service is still useful
for grants and tool selection.

```bash
databricks api post \
  "/api/2.1/unity-catalog/mcp-services?parent=schemas/${UC_CATALOG}.${UC_SCHEMA}&mcp_service_id=${MCP_SERVICE_ID}" \
  --json "{
    \"comment\": \"OntoBricks MCP companion server\",
    \"config\": {
      \"source_connection\": { \"name\": \"connections/${CONN_NAME}\" },
      \"include_tool_selectors\": []
    }
  }" \
  -p "$PROFILE"
```

An empty `include_tool_selectors` exposes every tool. The three-level name is:

```text
<catalog>.<schema>.<mcp_service_id>
```

Example: `benoit_cayla.ontobricks_demo_08x_sc.ontobricks_mcp`

---

### Grants

| Who | Privilege | On |
|-----|-----------|----|
| Colleagues who will use Genie One | `USE CONNECTION` | the HTTP connection |
| Colleagues who will invoke via AI Gateway | `EXECUTE` | the MCP Service |
| Do **not** grant `USE CONNECTION` to end users if you only want them going through the MCP Service | — | they could bypass tool policies |

---

### Verify in Genie One

Attach the connection to a Genie One chat as described in the official guide
(preview, `More connections`, and per-user sign-in are covered there).

Genie One does not always pick a custom MCP on the first message. Prompt it
explicitly until you see tool traces:

```text
Use the OntoBricks MCP server. Call list_domains and list every domain.
```

Then:

```text
Select the domain <name> and describe entity types in the graph viewer.
```

```text
In domain <name>, tell me about <entity>.
```

If search “doesn’t start”, Databricks’s own guidance is to name the tool or
source in the prompt (`use OntoBricks`, `use list_domains`).

#### What “good” looks like

- The conversation lists the OntoBricks connection as an attached source.
- A question about domains triggers `list_domains` (only API/MCP-enabled
  domains appear).
- A follow-up that names a person or ID triggers `select_domain` then
  `describe_entity` or GraphQL.
- Errors that mention 401 / Apps OAuth almost always mean the M2M principal
  lacks **CAN_USE** on `mcp-ontobricks-*`.
- Empty domain lists mean the registry flag **API / MCP** is off, or
  `ONTOBRICKS_URL` on the MCP app is wrong.

---

### Optional: same connection in Playground and Genie Code

**AI Playground**

1. Playground → model with **Tools**.
2. **Tools → + Add tool → MCP Servers → External MCP servers**.
3. Select the MCP Service (`catalog.schema.ontobricks_mcp`) or the HTTP
   connection, depending on the picker.

**Genie Code** (coding agent, not Genie One chat)

1. Open the Genie Code pane → **Settings**.
2. **MCP Servers → Add Server**.
3. Either:
   - **External MCP server** → the Unity Catalog connection (login first if U2M), or
   - **Custom MCP server** → the Databricks App `mcp-ontobricks-*` directly
     (same workspace, endpoint `/mcp`, stateless HTTP). Same-workspace Apps
     do not need the UC connection; Genie One custom MCP **does**.

---

### Troubleshooting

| Symptom | Check |
|---------|--------|
| Connection create fails on token endpoint | `WORKSPACE_HOST` must be the workspace URL (`https://….cloud.databricks.com/oidc/v1/token`), not the Apps hostname |
| `ACTIVE` but Genie One 401 | `databricks apps get-permissions $MCP_APP` — principal `applicationId` must have CAN_USE |
| Connection missing in Genie One | `is_mcp_connection` true; you have `USE CONNECTION`; preview **Third Party Connectors for Agents** on; Model Serving region |
| Tools never run | Prompt with the server/tool name; confirm domains have API/MCP enabled |
| U2M “must log in” | Expected for per-user OAuth. For Genie One, prefer M2M (see the values table above) |
| Schema-level `parent` ignored by `connections create` | Current CLI treats HTTP connections as metastore-level; MCP Services still live under a schema |

---

### Security notes

- The OAuth client secret lives only in Unity Catalog. Do not put it in
  `app.yaml`, `.env`, or this repo.
- M2M means **every Genie One user shares the service principal identity**
  toward the MCP app. OntoBricks domain ACL still applies inside the app using
  that identity. For per-user graph ACL, switch the connection to OAuth U2M
  Per User (extra OAuth app + redirect
  `https://<databricks-region>.cloud.databricks.com/api/2.0/http/oauth/redirect`).
- Do not grant `USE CONNECTION` broadly if you rely on MCP Service tool
  selectors and policies.
