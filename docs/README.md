# OntoBricks Documentation

OntoBricks is a **Graph Viewer Builder** for the Databricks platform. Design
ontologies visually, map them to Unity Catalog tables, materialize a triple
store, and explore the result as an interactive graph — all from one Databricks
App.

Markdown in this folder is the **single source of truth**. The in-app Help
Center and the Sphinx site include the same files, grouped the same way.

**New here?** [Get Started](getting-started.md) → [Examples](examples.md) →
[User Guide](user-guide.md).

## What's new in 0.9.5

Patch on 0.9.4. Full details:
[Release notes V0.9.5](../releases/ReleaseNotes_V0.9.5.md).
Product direction: [Roadmap December 2026](../releases/Roadmap_2026-12.md).

| Feature | Where it is documented |
|---------|------------------------|
| Cohort live previews: shared cache, concurrency gate, fail-closed size guard, `counters` endpoint | [Advanced features](advanced_features.md) |
| Lakebase Autoscaling: synced tables via the Postgres API, bare branch resolution, schema privilege check | [Backend](backend.md), [Deployment](deployment.md) |
| Graph Chat loopback headers for non-ASCII display names | [Release notes](../releases/ReleaseNotes_V0.9.5.md) |
| Deploy restores app self-permissions before the apps start | [Deployment](deployment.md) |
| Explorer expand cap keeps searched entities; Find defaults to *Contains* | [User Guide](user-guide.md) |
| `DESCRIBE` clustering and partition sections no longer read as columns | [Release notes](../releases/ReleaseNotes_V0.9.5.md) |
| Global-config read resilience on Lakebase wake-up; saves refuse failed reads (#313 / #319) | [Release notes](../releases/ReleaseNotes_V0.9.5.md) |
| `TaskManager` cleanup safe under active-task bursts (#337) | [Release notes](../releases/ReleaseNotes_V0.9.5.md) |
| Transitive `filelock>=4.3.0` security floor (30 Dependabot alerts cleared) and code-review fixes | [Release notes](../releases/ReleaseNotes_V0.9.5.md) |

## What's new in 0.9.4

Patch on 0.9.3. Full details:
[Release notes V0.9.4](../releases/ReleaseNotes_V0.9.4.md).
Product direction: [Roadmap December 2026](../releases/Roadmap_2026-12.md).

| Feature | Where it is documented |
|---------|------------------------|
| Axiom-driven graph reasoning (`propertyChain` transitivity, `owl:inverseOf` expansion) | [User Guide](user-guide.md), [Architecture](architecture.md), [Backend](backend.md) |
| Rule outputs with literal objects; Aggregate result class; no double write on Lakehouse | [User Guide](user-guide.md) |
| Cohort live previews bounded on large graphs (100k triples) | [Advanced features](advanced_features.md) |
| Graph Chat Depth is a hard limit; truncation reported | [User Guide](user-guide.md) |
| Views-only triple count read from `_props`; `count_kind` on the status endpoint | [User Guide](user-guide.md), [API](api.md), [MCP](mcp.md) |
| Search cache off by default on Lakehouse Views only | [User Guide](user-guide.md) |
| `MCP_LEGACY_CONNECTION` switch | [MCP](mcp.md) |

## What's new in 0.9.3

Patch on 0.9.2. Full details:
[Release notes V0.9.3](../releases/ReleaseNotes_V0.9.3.md).
Product direction: [Roadmap November 2026](../releases/Roadmap_2026-11.md).

| Feature | Where it is documented |
|---------|------------------------|
| Hierarchy instance IRI scope (opt-in root-class URIs) | [User Guide](user-guide.md), [Advanced features](advanced_features.md#ontology-specifics), [Architecture](architecture.md) |
| Registry import Add missing / Rename / DRAFT newest | [User Guide](user-guide.md), [Advanced features](advanced_features.md#registry-import-and-export) |
| Graph Chat `ONTOBRICKS_DTWIN_CHAT_MAX_TOKENS` (default 8192) | [Getting Started](getting-started.md) |
| OBX + GitHub only (no `registry_transfer` CLI) | [Advanced features](advanced_features.md#registry-import-and-export) |

## What's new in 0.9.2

Patch on 0.9.1. Full details:
[Release notes V0.9.2](../releases/ReleaseNotes_V0.9.2.md).

| Feature | Where it is documented |
|---------|------------------------|
| Several datasets per class, metric views included | [User Guide](user-guide.md#ontology-studio-map-full-graph), [Advanced features](advanced_features.md#ontology-specifics), [MCP](mcp.md#available-tools) |
| MCP end-user identity forward (`X-OntoBricks-Acting-*`) | [Architecture](architecture.md#agents--mcp-server), [Deployment](deployment.md#e-permission-layers) |
| MCP stateless domain resolution (`domain_name`) | [User Guide](user-guide.md#available-mcp-tools), [MCP](mcp.md#available-tools) |
| SPARQL typed value `FILTER` compilation to SQL | [Architecture](architecture.md#query-engines) |
| Apps deployment user API scopes reduced to `[sql]` | [Deployment](deployment.md#appyaml-configuration--full-reference) |
| Local setup interpreter fallback on macOS (Python 3.9) | [Deployment](deployment.md#prerequisites) |

## What's new in 0.9.1

Patch on 0.9.0. Full details:
[Release notes V0.9.1](../releases/ReleaseNotes_V0.9.1.md).

| Feature | Where it is documented |
|---------|------------------------|
| Viewer Explorer search and Graph Chat (read-only POSTs) | [Development](development.md#enforcement-rules) |
| SWRL `swrlb:` builtins on inference and materialization | [User Guide](user-guide.md#feature-inventory) |
| Auto-Map Metric View SQL (`MEASURE` + `GROUP BY`) | [User Guide](user-guide.md#auto-map-sidebar), [Architecture](architecture.md) |
| Bulk / entity Data Quality snapshot and live activity log | [User Guide](user-guide.md#data-quality-sidebar), [API](api.md) |
| Lakebase quality SQL on the Build warehouse | [Graph backends](backend.md) |

## What's new in 0.9.0

Operator guides for this version. Full details:
[Release notes V0.9.0](../releases/ReleaseNotes_V0.9.0.md).

| Feature | Where it is documented |
|---------|------------------------|
| Lakehouse//RT query warehouse, SEA, CloudFetch | [Get Started](getting-started.md#sql-warehouses-and-explorer-timing), [User Guide](user-guide.md#lakehouse-sql-warehouses-and-cloudfetch), [Deployment](deployment.md) |
| Three-stage Ontology Generate (detect → review → complete) | [User Guide](user-guide.md#option-c-ai-powered-wizard) |
| Knowledge Store (parsed text in Lakebase, no Volume) | [User Guide](user-guide.md#knowledge-store), [Get Started](getting-started.md#upload-documents-to-the-knowledge-store-optional) |
| Ontology Studio (renamed Designer), entity panel tabs | [User Guide](user-guide.md#ontology-studio-map-full-graph) |
| Entity Data Quality Checks, SWRL on an entity, Jobs as class actions | [User Guide](user-guide.md#feature-inventory), [MCP](mcp.md) |
| SPARQL playground | [User Guide](user-guide.md#sparql-playground) |
| GitHub domain mirror | [User Guide](user-guide.md#github-mirror), [Advanced features](advanced_features.md#load-from-github-repository) |
| Load opens Domain → General | [User Guide](user-guide.md#domain-saveload) |
| No LLM, AI Gateway picker, OBO / MCP Team gate | [User Guide](user-guide.md#no-llm-mode), [Deployment](deployment.md) |
| App `/health` vs readiness, CSRF | [API](api.md#csrf-protection), [Deployment](deployment.md) |

The in-app Help Center serves these same files. [ontobricks.org](https://ontobricks.org/)
mirrors the last published `master` snapshot and stays on the previous
release until this documentation is published.

---

## Start here

| Guide | What you'll find |
|-------|------------------|
| [Get Started](getting-started.md) | Install, first run, Databricks setup, environment variables |
| [Examples](examples.md) | Family-tree and customer-journey walkthroughs |

## Using OntoBricks

| Guide | What you'll find |
|-------|------------------|
| [User Guide](user-guide.md) | Domain cockpit, Studio, Knowledge Store, staged Generate, mapping, Explorer quality/rules/jobs, SPARQL, GitHub mirror. Ends with the [feature inventory](user-guide.md#feature-inventory) |
| [Advanced features](advanced_features.md) | [Ontology specifics](advanced_features.md#ontology-specifics) (`name` vs `label`, URI minting, `ontobricks:` vocabulary), [registry import and export](advanced_features.md#registry-import-and-export) (OBX, GitHub mirror), [cohort discovery](advanced_features.md#cohort-discovery) |
| [MCP](mcp.md) | MCP server, Playground, clients, [Unity Catalog + Genie One registration](mcp.md#register-the-mcp-in-unity-catalog-and-genie-one) |

## Platform

Each domain picks a graph engine (Lakebase, Lakehouse / Delta, Neo4j, or none).

| Guide | What you'll find |
|-------|------------------|
| [Graph backends](backend.md) | [Lakebase graph store](backend.md#lakebase-graph-store) (Postgres schema, write modes, bootstrap), [Neo4j backend](backend.md#neo4j-backend) (Aura / Community / Enterprise), [engine integration](backend.md#engine-integration) (backend contract, UC layout, [query optimizations](backend.md#graph-query-optimizations)) |
| [Architecture](architecture.md) | System design, standards, agents, OntoViz, [Lakehouse UC objects](architecture.md#lakehouse-unity-catalog-objects), [data access engine map](architecture.md#data-access-engine-map) |
| [API](api.md) | External REST & GraphQL, internal REST |

## Deploy & develop

| Guide | What you'll find |
|-------|------------------|
| [Deployment](deployment.md) | Local dev, Databricks Apps, grants, MCP deploy, plus the [deployment checklist](deployment.md#deployment-checklist), [Asset Bundle reference](deployment.md#asset-bundle-reference) and [sizing questionnaire](deployment.md#production-sizing-questionnaire) |
| [Development](development.md) | Dependencies, tests, permissions, [code map](development.md#code-map) |

## About

| Guide | What you'll find |
|-------|------------------|
| [Product](product.md) | Value proposition and slide-ready GTM material |

---

## Outside the Help Center

The Databricks App bundle excludes these (`databricks.yml` / `.databricksignore`):

- `sphinx/` — Sphinx build (local)
- `diagrams/` — diagram sources (local)
- `superpowers/` — agent planning scratch (gitignored, not published)
- `pr47-neo4j-demo/` — historical Neo4j demo notes (local)

Reviewer process: [`.github/PR_REVIEW_CHECKLIST.md`](../.github/PR_REVIEW_CHECKLIST.md).
Project overview: root [README](../README.md).

## Assets

| Path | Purpose |
|------|---------|
| [images/](images/) | Architecture and standards diagrams (SVG) |
| [screenshots/](screenshots/) | UI screenshots |

## Sphinx site

- **Build:** `ci/build_docs.sh` from the repository root (Sphinx + myst-parser;
  see `pyproject.toml` extras).
- **Output:** `docs/sphinx/_build/html/index.html` — topic guides are MyST
  `{include}`s of the Markdown above.

## Quick links

- [Main README](../README.md)
- [Release notes V0.9.5](../releases/ReleaseNotes_V0.9.5.md)
- [Release notes V0.9.4](../releases/ReleaseNotes_V0.9.4.md)
- [Release notes V0.9.3](../releases/ReleaseNotes_V0.9.3.md)
- [Release notes V0.9.2](../releases/ReleaseNotes_V0.9.2.md)
- [Roadmap December 2026](../releases/Roadmap_2026-12.md)
- [Swagger UI](http://localhost:8000/docs) (local run)
