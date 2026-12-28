# OntoBricks — Product Roadmap

> **Version:** 0.10.0 (this release) → next line<br>
> **Last updated:** 2026-12-28<br>
> **Status:** Living vision — direction of travel, not a delivery contract<br>
> **Scheduling policy:** themes and sequencing are directional. This document
> contains no delivery-date commitments.

> **Disclaimer:** This roadmap represents the current product direction and
> planned investments as of the date above. It is provided for informational
> purposes only and is subject to change at any time without notice. The
> features, ordering, and priorities described here are aspirational and do
> not constitute a commitment, promise, or legal obligation to deliver any
> specific functionality. Actual releases may differ materially from what is
> described here.

---

## Executive Summary

OntoBricks is a Databricks-native semantic engineering platform, now branded
**Context Forge**. Teams design OWL ontologies, map Unity Catalog data, build
interchangeable Lakehouse / Lakebase / Neo4j graphs, apply rules and reasoning,
simulate what-if changes, and publish governed graph capabilities through REST,
GraphQL, Graph Chat, and MCP.

**v0.10.0 is the current release.** It delivered the Intelligence
workspace (Analytics, Communities, Cohorts, Patterns, what-if Scenarios),
SHACL-AF business rules, the Initialize and Publish & Serve redesign, virtual
entities, JSON-LD interoperability, the Marketplace packaging, and the
experimental Ontology Evaluate assistant. See
`releases/ReleaseNotes_V0.10.0.md`.

The next line is about closing the gaps in finding, modelling, and governing
knowledge: attribute-value search in the Explorer, deeper ontology modelling
(enumerations, controlled vocabularies, standard vocabularies), mapping
diagnostics that propose repairs, and the governance and integration surfaces
needed for enterprise rollout.

1. **Find what the business means** — attribute-value search and a single
   free-text box, on top of the class-name and synonym search now delivered.
2. **Model with standards and reuse** — enumerations, controlled vocabularies,
   foundational vocabularies, and reusable terms across contexts.
3. **Repair, not just report** — mapping diagnostics that explain and propose fixes.
4. **Govern and integrate** — admin model allow-list, durable overrides, storage
   isolation, Genie Pages write-back, and external connectors.
5. **Toward GA** — stable REST API, identity, and Marketplace distribution.

---

## Market Context

### Why the semantic layer matters

- **AI grounding** — agents need governed entities, relationships, actions,
  and live attributes rather than unstructured prompt stuffing.
- **Data-product semantics** — Unity Catalog governs physical assets;
  ontologies add business meaning, constraints, inheritance, and cross-domain
  relationships.
- **Open standards** — OWL, RDFS, SKOS, SHACL, SWRL, R2RML, JSON-LD, SPARQL,
  REST, GraphQL, and MCP reduce proprietary lock-in.
- **Graph choice without redesign** — the same ontology and mapping model can
  target Lakehouse, Lakebase, or Neo4j, or publish as ontology-only.
- **Databricks-native operations** — source data remains governed in Unity
  Catalog while OntoBricks provides design, build, reasoning, exploration,
  simulation, and AI publication in one Databricks App.

---

## How to read this document

- **Available now** — shipped in v0.10.0 (including the v0.9.x line).
- **Next** — the intended next product line: attribute-value discovery, modelling
  depth, mapping repair, and governance and integration.
- **Toward GA** — identity, a stable API, Marketplace distribution, and
  additional graph stores.
- **Exploring** — capabilities under evaluation. They inform the vision; they
  are not assigned to a release.

---

## Available now — v0.10.0

### Intelligence and simulation

- **Intelligence workspace** — Analytics (PageRank, betweenness, degree,
  closeness, clustering), Communities, Cohorts, Patterns with Coverage KPIs,
  and run history under Settings → Runs.
- **What-if Scenarios (sandboxes)** — hypothetical facts, a natural-language
  fact proposer, Live vs Sandbox comparison, a Business insights agent, and a
  public Simulation API (`/api/v1/simulations`). Delivered in
  [#293](https://github.com/databrickslabs/ontobricks/issues/293) and
  [#292](https://github.com/databrickslabs/ontobricks/issues/292).
- **Community detection and patterns at scale** — Databricks jobs for large
  graphs ([#300](https://github.com/databrickslabs/ontobricks/issues/300),
  [#297](https://github.com/databrickslabs/ontobricks/issues/297)).

### Modelling and rules

- **Ontology Studio** — groups with exclusive membership, Business Views, the
  single Add Entity modal (create or reuse across contexts), the floating AI
  Assistant, and Sanity Checks with a propose-then-apply Auto-fix
  ([#302](https://github.com/databrickslabs/ontobricks/issues/302),
  [#283](https://github.com/databrickslabs/ontobricks/issues/283)).
- **Business rules on SHACL-AF** — Simple (IF-THEN) and Complex (SPARQL
  `CONSTRUCT` / `DELETE`) rules, delivered in
  [#291](https://github.com/databrickslabs/ontobricks/issues/291).
- **Virtual entities and reference classes** — copy or virtual import, bridges
  derived automatically, inherited attributes in Mapping
  ([#283](https://github.com/databrickslabs/ontobricks/issues/283)).
- **Experimental Ontology Evaluate** — question coverage, proposed fixes,
  holdout validation, and acceptance as a DRAFT version (behind an admin toggle;
  [#244](https://github.com/databrickslabs/ontobricks/pull/244),
  [#326](https://github.com/databrickslabs/ontobricks/pull/326)).

### Mapping, graph, and publication

- **Mapping consolidation and Initialize** — Mapping lives under Initialize;
  metric-view Auto-Map and FQN rewriting ([#296](https://github.com/databrickslabs/ontobricks/issues/296),
  [#295](https://github.com/databrickslabs/ontobricks/issues/295)).
- **Graph backend cloisonnement** — capability interfaces per engine family
  (Delta, Lakebase, Neo4j) ([#298](https://github.com/databrickslabs/ontobricks/issues/298)).
- **Overrides layer and Publish & Serve** — overrides replace the inferred
  layer; one PUBLISHED version per context; Lakehouse build and serve
  ([#306](https://github.com/databrickslabs/ontobricks/issues/306)).
- **JSON-LD interoperability** — OWL import and export, SPARQL
  `CONSTRUCT`/`DESCRIBE`, and the MCP `describe_ontology` tool
  ([#303](https://github.com/databrickslabs/ontobricks/issues/303)).
- **Genie Pages** — browse and feed Unity Catalog Knowledge Pages into Generate
  ([#299](https://github.com/databrickslabs/ontobricks/issues/299)).
- **Live Data Quality** — VIEW-sourced bulk snapshot with a live activity log
  ([#294](https://github.com/databrickslabs/ontobricks/issues/294)).

### Experience, deployment, and governance

- **Context Forge** — the user-facing "Domain" is now "Context"
  ([#301](https://github.com/databrickslabs/ontobricks/issues/301)); Home as the
  Registry with a Context ecosystem canvas
  ([#304](https://github.com/databrickslabs/ontobricks/issues/304),
  [#305](https://github.com/databrickslabs/ontobricks/issues/305)).
- **Marketplace packaging** — fixed `marketplace/app.yaml` install with
  first-run registry setup
  ([#235](https://github.com/databrickslabs/ontobricks/pull/235),
  [#284](https://github.com/databrickslabs/ontobricks/pull/284)).
- **Opt-in enterprise deploy options** — private PyPI, service principals, and
  an unbound warehouse ([#345](https://github.com/databrickslabs/ontobricks/pull/345)).
- **Clone a context**, example context `example_customer`, and Lakebase
  Autoscaling fixes.
- **Dependency and security floors** across the MCP server and the main app.

### Delivered (recent, on the board)

- [#332](https://github.com/databrickslabs/ontobricks/issues/332) Find by class name and label, and synonyms from [#334](https://github.com/databrickslabs/ontobricks/issues/334) (phase 1, [#389](https://github.com/databrickslabs/ontobricks/pull/389))
- [#331](https://github.com/databrickslabs/ontobricks/issues/331) Explorer neighbours grouped by type with a per-type cap ([#369](https://github.com/databrickslabs/ontobricks/pull/369))
- [#285](https://github.com/databrickslabs/ontobricks/issues/285) Studio term picker ([#380](https://github.com/databrickslabs/ontobricks/pull/380))
- [#143](https://github.com/databrickslabs/ontobricks/issues/143) Bulk **Exclude unmapped**, and [#142](https://github.com/databrickslabs/ontobricks/issues/142) labels in the Manual mapping tree
- [#362](https://github.com/databrickslabs/ontobricks/issues/362) Claude 5.x endpoints ([#384](https://github.com/databrickslabs/ontobricks/pull/384))
- [#173](https://github.com/databrickslabs/ontobricks/issues/173) Ontology Generate on wide schemas ([#355](https://github.com/databrickslabs/ontobricks/pull/355), [#363](https://github.com/databrickslabs/ontobricks/pull/363))
- [#309](https://github.com/databrickslabs/ontobricks/issues/309) Graph Chat `max_tokens`
- [#307](https://github.com/databrickslabs/ontobricks/issues/307) Single Add Data Assets dialog
- [#308](https://github.com/databrickslabs/ontobricks/issues/308) Graph Build Objects tab
- [#310](https://github.com/databrickslabs/ontobricks/issues/310) Ontology Evolve scope split, cleanup, and eval gating
- [#319](https://github.com/databrickslabs/ontobricks/issues/319) Global-config read safety
- [#356](https://github.com/databrickslabs/ontobricks/issues/356) Durable overrides preserved before Delta writes agent and action outcomes ([#367](https://github.com/databrickslabs/ontobricks/pull/367))
- [#359](https://github.com/databrickslabs/ontobricks/issues/359) GraphQL validation errors, and [#357](https://github.com/databrickslabs/ontobricks/issues/357) MCP `describe_entity` paging
- [#258](https://github.com/databrickslabs/ontobricks/issues/258) Sanity Checks Auto-fix is in v0.10.0; the issue is still open on the board and should be closed with this release

---

## Gaps we are closing

These are the honest limits of v0.10.0. They are the spine of the next line.

- Knowledge Graph search matches class names, labels and synonyms, but not
  attribute values ([#333](https://github.com/databrickslabs/ontobricks/issues/333)), and there is no
  single free-text box yet ([#334](https://github.com/databrickslabs/ontobricks/issues/334)).
- Enumeration is not a first-class attribute type
  ([#261](https://github.com/databrickslabs/ontobricks/issues/261)).
- Mapping Diagnostics lists errors without repairs
  ([#212](https://github.com/databrickslabs/ontobricks/issues/212),
  [#213](https://github.com/databrickslabs/ontobricks/issues/213)).
- Administrators cannot yet restrict which Gateway models OntoBricks may use
  ([#254](https://github.com/databrickslabs/ontobricks/issues/254)).
- Unsaved changes are only guarded in Studio
  ([#259](https://github.com/databrickslabs/ontobricks/issues/259)).
- Fine-grained API credentials, durable audit events, and per-domain Unity
  Catalog RBAC are not yet available.
- Databricks Ontos, Genie Pages, and Databricks Domains are not yet
  bidirectional ontology sources and targets.
- Amazon Neptune and Azure Cosmos DB connectors are not implemented.
- Internationalisation is in review ([#196](https://github.com/databrickslabs/ontobricks/pull/196)).

---

## Next — the line after 0.10.0

### Find what the business means

Attribute-value search ([#333](https://github.com/databrickslabs/ontobricks/issues/333)) and a
single free-text box ([#334](https://github.com/databrickslabs/ontobricks/issues/334)). In
Explorer, collapse an ontology group into one super-node
([#388](https://github.com/databrickslabs/ontobricks/issues/388)).

### Model with standards and reuse

- Enumerations as a first-class attribute type, and controlled vocabularies
  (SKOS ConceptScheme) as reusable sources
  ([#261](https://github.com/databrickslabs/ontobricks/issues/261),
  [#364](https://github.com/databrickslabs/ontobricks/issues/364)).
- Foundational vocabularies (SKOS, DCTERMS, PROV-O) and a first batch of
  industry standards (QUDT, PROV-O)
  ([#287](https://github.com/databrickslabs/ontobricks/issues/287),
  [#263](https://github.com/databrickslabs/ontobricks/issues/263),
  [#279](https://github.com/databrickslabs/ontobricks/issues/279)). The foundational
  vocabularies are in review ([#381](https://github.com/databrickslabs/ontobricks/pull/381)).
- One property across several domain/range pairs, with reused IRIs locked
  against rename ([#286](https://github.com/databrickslabs/ontobricks/issues/286)).
- Multi-level domain hierarchy ([#329](https://github.com/databrickslabs/ontobricks/issues/329)).
- Promotion of a virtual attribute to a build-computed data property, so
  rules, conditions and simulations can read it
  ([#266](https://github.com/databrickslabs/ontobricks/issues/266)).
- Plain-language authoring and document-based generation for rules and Data
  Quality ([#251](https://github.com/databrickslabs/ontobricks/issues/251)).

### Repair, not just report

- Mapping Diagnostics that propose and explain repairs, and a jump from a
  diagnostic to the errored concept in Studio
  ([#213](https://github.com/databrickslabs/ontobricks/issues/213),
  [#212](https://github.com/databrickslabs/ontobricks/issues/212)).
- Ontology Evolve follow-ups: ontology and mapping split, holdout validation,
  eval gates, and Genie Pages scope
  ([#365](https://github.com/databrickslabs/ontobricks/issues/365)). The closed-loop
  engine PRs [#340](https://github.com/databrickslabs/ontobricks/pull/340) to
  [#343](https://github.com/databrickslabs/ontobricks/pull/343) are waiting for
  the author.

### Agents and large schemas

- Ontology Generate on wide schemas (100+ tables): the Stage-1 paging
  ([#355](https://github.com/databrickslabs/ontobricks/pull/355)) and the
  source-grounded attributes ([#363](https://github.com/databrickslabs/ontobricks/pull/363),
  tracked by [#173](https://github.com/databrickslabs/ontobricks/issues/173)) are in v0.10.0.
- Admin-only LLM allow-list ([#254](https://github.com/databrickslabs/ontobricks/issues/254)).

### Platform, governance, and integration

- Unsaved-change guard across all workspaces
  ([#259](https://github.com/databrickslabs/ontobricks/issues/259)).
- Governance and access control ([#271](https://github.com/databrickslabs/ontobricks/issues/271)),
  domain storage isolation ([#274](https://github.com/databrickslabs/ontobricks/issues/274),
  design spike [#262](https://github.com/databrickslabs/ontobricks/issues/262)),
  and scale, deploy, and federation ([#270](https://github.com/databrickslabs/ontobricks/issues/270)).
- Incremental triple materialisation
  ([#255](https://github.com/databrickslabs/ontobricks/issues/255)) and incremental
  Lakeflow sync of the served pivot
  ([#339](https://github.com/databrickslabs/ontobricks/pull/339), draft).
- Genie Pages write-back from the ontology design
  ([#282](https://github.com/databrickslabs/ontobricks/issues/282)), bulk catalog
  remapping for promotion ([#231](https://github.com/databrickslabs/ontobricks/issues/231)),
  and sharing a Graph Chat conversation ([#219](https://github.com/databrickslabs/ontobricks/issues/219)).
- Platform UX and localisation ([#278](https://github.com/databrickslabs/ontobricks/issues/278),
  [#196](https://github.com/databrickslabs/ontobricks/pull/196),
  [#335](https://github.com/databrickslabs/ontobricks/issues/335)).

---

## Toward GA

These investments follow the authoring and platform-exchange work. They
define how OntoBricks is consumed as an enterprise product.

### Identity and a stable contract

- Stable REST API v1 with SemVer and a documented deprecation policy, and an
  external surface that adds dashboards, actions, and datasets
  ([#264](https://github.com/databrickslabs/ontobricks/issues/264),
  [#277](https://github.com/databrickslabs/ontobricks/issues/277)).
- SSO/SCIM provisioning for enterprise identity lifecycle.

Draft and agentic write operations should not ship before authentication,
authorization, idempotency, and deprecation rules are defined.

### Distribution

- Databricks Marketplace listing, review, and one-click installation. The
  packaging is in v0.10.0; the listing and integration are tracked in
  [#256](https://github.com/databrickslabs/ontobricks/issues/256).
- OntoBricks Hub for community ontologies and mapping templates.

### Additional graph stores and ecosystem connectors

- Amazon Neptune and Azure Cosmos DB connectors, plus the wider ecosystem
  connector work ([#267](https://github.com/databrickslabs/ontobricks/issues/267)).
- Ontos integration ([#268](https://github.com/databrickslabs/ontobricks/issues/268))
  once the external API is validated.
- Collibra metadata import ([#275](https://github.com/databrickslabs/ontobricks/issues/275)).

---

## Exploring

Capabilities we are evaluating. They shape the longer vision; they are not
scheduled.

- **Trust and provenance** — a change plan and impact report before publishing
  ([#370](https://github.com/databrickslabs/ontobricks/issues/370)), PROV-O provenance
  ([#374](https://github.com/databrickslabs/ontobricks/issues/374)), graph time travel
  ([#375](https://github.com/databrickslabs/ontobricks/issues/375)), and cross-source conflict
  detection ([#376](https://github.com/databrickslabs/ontobricks/issues/376)).
- **Grounded agents** — verified analytical Q&A
  ([#372](https://github.com/databrickslabs/ontobricks/issues/372)), data-verified ontology and
  mapping generation ([#373](https://github.com/databrickslabs/ontobricks/issues/373)), ontology
  module retrieval ([#378](https://github.com/databrickslabs/ontobricks/issues/378)), and
  published agent skills ([#379](https://github.com/databrickslabs/ontobricks/issues/379)).
- **Semantic model interchange** with Apache Ossie YAML
  ([#377](https://github.com/databrickslabs/ontobricks/issues/377)).
- **Relationship prediction** as an Intelligence capability
  ([#265](https://github.com/databrickslabs/ontobricks/issues/265)).
- **Unstructured document ingestion** that extracts structured facts into the
  graph ([#281](https://github.com/databrickslabs/ontobricks/issues/281)).
- **Selecting existing ontologies** instead of redefining them
  ([#126](https://github.com/databrickslabs/ontobricks/issues/126)), and
  integration ontologies ([#42](https://github.com/databrickslabs/ontobricks/issues/42)).
- **Industry catalogs** — evaluate candidate ontology catalogs (QUDT, BFO/CCO,
  CIM, Brick, RealEstateCore, Allotrope, AAS, GS1, OMOP, DCAT-AP, PROV-O) with a
  go/no-go checklist per standard.
- **Arrows.app schema import** ([#257](https://github.com/databrickslabs/ontobricks/issues/257)).
- **Multi-language UI** scope ([#335](https://github.com/databrickslabs/ontobricks/issues/335)).

---

## How the pieces depend on each other

1. **Attribute-value search → single search box.** Both rely on the same
   entity search index and entity identity.
2. **Enumerations and controlled vocabularies → entity-first mapping.** Shared
   value sets feed both modelling and mapping diagnostics.
3. **Stable identity and RBAC → federation.** Cross-workspace access requires
   durable domain identity, authorization, and audit semantics.
4. **Stable graph-store contract → Neptune and Cosmos.** Connectors preserve the
   same capabilities and declare gaps explicitly.
5. **External API write design → API keys and stable v1.** Draft and agentic
   operations wait on authentication, authorization, idempotency, and
   deprecation rules.
6. **Genie, Domain, and Ontos boundaries.** Overlapping platform ontology
   surfaces need one asset and conflict model before bidirectional write.

---

## Feature Matrix

| Capability | v0.9.0 | v0.10.0 | Direction |
| --- | --- | --- | --- |
| Intelligence workspace (Analytics, Communities, Patterns) | Partial | Delivered | Operate and scale |
| What-if Scenarios and Simulation API | — | Delivered | Extend fact sources |
| SHACL-AF business rules (Simple and Complex) | Partial | Delivered | Virtual attributes in rules |
| Virtual entities and bridges | — | Delivered | Stabilise |
| Ontology Evaluate (experimental) | — | Experimental | Promote after eval gates |
| Publish & Serve and one PUBLISHED version | Partial | Delivered | Refresh automation |
| Business-term Knowledge Graph search | Not available | Partial (class name, label and synonyms) | **Next**: attribute values and one search box |
| Enumeration attribute type | Not available | Not available | **Next** |
| Mapping Diagnostics with repairs | Not available | Not available | **Next** |
| Admin LLM allow-list | Partial | Partial | **Next** |
| Genie / Databricks Domain exchange | Partial | Partial | Write-back next |
| Ontos integration | Not available | Not available | After API validation |
| Fine-grained API / RBAC / audit | Partial | Partial | Toward GA |
| Marketplace one-click | Packaging closed | Packaging delivered | Toward GA |
| Stable REST API v1 policy | Partial | Partial | Toward GA |

---

## Graph Engine Comparison

| Capability | Lakehouse | Lakebase | Neo4j | No Backend |
| --- | --- | --- | --- | --- |
| Storage | Delta table or live UC view | Postgres graph tables | Native property graph | None |
| Source governance | Full Unity Catalog | UC source + managed Postgres | UC source + external graph | Ontology in registry |
| Graph query | SQL/SPARQL translation, GraphQL | SQL/SPARQL subset, GraphQL | Cypher adapter, GraphQL | Not available |
| Reasoning materialisation | Generated Delta companion | Generated Postgres companion | Backend-dependent; purge unsupported | Not available |
| Graph Analytics | UC snapshot/job | UC snapshot/job | UC snapshot/job | Not available |
| Best fit | Governed/live Lakehouse data | Databricks-native graph persistence | Existing graph-database estates | Semantic contracts and MCP ontology |

---

## Open product questions

These are the decisions that still shape the vision. They are not a backlog.

1. **Business-term search scope** — which attribute values to index, and how the user's business vocabulary is captured
   ([#333](https://github.com/databrickslabs/ontobricks/issues/333)).
2. **Enumerations versus controlled vocabularies** — one attribute type with two
   sources, or two distinct concepts ([#261](https://github.com/databrickslabs/ontobricks/issues/261),
   [#364](https://github.com/databrickslabs/ontobricks/issues/364)).
3. **Genie / Domain / Ontos boundaries** — one asset and conflict model across
   platform ontology surfaces.
4. **Domain storage naming and migration** — fixed generated schema names versus
   operator selection, plus safe adoption for existing multi-domain installations.
5. **External write authentication** — whether DRAFT and agentic APIs wait for
   scoped API keys or use a narrower Databricks-authenticated contract first.
6. **Virtual attributes in rules** — live evaluation versus explicit
   materialisation, with deterministic audit and performance limits
   ([#266](https://github.com/databrickslabs/ontobricks/issues/266)).
7. **LLM availability policy** — global allow-list, feature-specific
   compatibility matrix, and fallback behaviour
   ([#254](https://github.com/databrickslabs/ontobricks/issues/254)).
8. **Internationalisation** — target languages, source-key extraction,
   translation review, and release validation.

---

## Share feedback

The most useful input is a concrete use case, not a feature request in the
abstract.

- **Business-term search** — the questions your users ask and the terms they use.
- **Modelling with standards** — the standard or vocabulary you need, and its
  licence and canonical source.
- **Genie Pages, Databricks Domains, or Ontos** — the desired direction of
  exchange and conflict behaviour.
- **New graph stores** — the required query, reasoning, and governance
  capabilities versus Lakehouse / Lakebase / Neo4j.
- **Enterprise governance** — API credential, RBAC, audit retention, and
  cross-workspace requirements.

Describe the domain, expected outcome, security boundary, scale, and how you
would know it worked. That is what turns a vision item into a release.
