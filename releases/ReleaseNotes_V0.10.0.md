# OntoBricks — Release Notes V0.10.0

**Release window:** October 22 – December 30, 2026<br>
**Test status:** architecture suite (`tests/units/architecture`): 11 passed, 0 failed; non-scenario suite (`uv run --frozen pytest -q -m "not scenario"`): 14693 passed, 336 skipped, 10 deselected, 0 failed; Sphinx docs build: 0 warnings; Help Center sync tests: 22 passed. Validated on the deployed app (`https://ontobricks-10x-2508734981122804.aws.databricksapps.com`) on December 30, 2026: scenario campaign (scenarios 0 to 7 and validation, including virtual entities) 9 passed, 0 failed; live integration app and MCP smoke tests 17 passed, 0 failed; browser E2E suite (`tests/e2e`, dev sandbox) 317 passed, 1 skipped (Auto-Map requires an LLM serving endpoint), 0 failed after fixing the flaky visual map click test (10/10 isolated runs passed).

---

## Highlights

- **Intelligence workspace** — a new top-level **Intelligence** menu groups graph analysis into **Configuration**, **Discovery**, and **Simulation**: Communities, Cohorts, Patterns, and what-if Sandbox scenarios, with Simulation, Community, and Pattern run history under **Settings → Runs**.
- **What-if Simulation sandbox** — assert hypothetical facts on a sandbox copy of a graph slice, re-run reasoning there, and compare **Live vs Sandbox** before and after. The Original Graph is never written. Sandboxes work on Lakebase, Lakehouse Delta, and Neo4j.
- **Pattern detection** — discover recurring typed neighbourhoods for an entity type on a dedicated serverless job, then save, reopen, and explore them with layered diagrams, KPIs (Patterns, Entities, Coverage), and a Matching-entities modal.
- **SHACL-AF rule engine** — business rules now execute as canonical SHACL-AF rules (`sh:TripleRule` / `sh:SPARQLRule`) while keeping SQL-at-scale execution. The editor offers two rule families, **Simple** (IF/THEN) and **Complex** (SPARQL CONSTRUCT), with a fail-closed SPARQL-to-SQL compiler and a conversational SPARQL assistant.
- **Ontology Sanity Checks** — advisory schema lint (integrity, hygiene, naming, hierarchy) with click-through to the offending entity or attribute and a propose-then-apply **Auto-fix**.
- **JSON-LD interoperability** — OWL export/import, SPARQL `CONSTRUCT`/`DESCRIBE`, and the MCP `describe_ontology` tool can use W3C JSON-LD next to Turtle.
- **Genie Pages and Documents** — browse and select Unity Catalog Knowledge Pages under **Context → Pages** (search-first Genie picker) and feed them into **Ontology → Generate**.
- **Home as the Registry** — the Home page is now the Registry (Browse · Bridges · My tasks), with a feature selector and per-workspace Home pages made of launch tiles.
- **Databricks-style chrome** — unified navbar, Activity panel, user menu, feature selector, Du Bois tabs, buttons, and kebab menus, with configurable Create / Share button colours.
- **Graph backend cloisonnement** — the graph database layer is split into a shared read root, a materialized hat, and capability interfaces per engine family (Delta, Lakebase, Neo4j).
- **Context terminology** — the user-facing "Domain" is now **Context**. Routes, API fields, and stored formats are unchanged.
- **Faster Context open** — loads land on **Context → Home**, skip simulations and OWL generation, and hydrate the Configuration section lazily.
- **Ready-made example context** — `examples/example_customer` is a customer-journey context for an energy provider (ontology and R2RML mapping, graph not built). It is created in the registry at app startup and deploy when missing, and `make install-example` creates its Delta tables and Unity Catalog functions and views.
- **Lakebase Autoscaling fixes** — synced tables go through the Postgres API, a bare branch name resolves against the project, and a missing schema privilege fails fast with the exact grant command.
- **Dependabot security floors** — Pillow, certifi, authlib, dnspython, docutils, msgpack, nltk, pyasn1, graphql-core, joserfc, oauthlib, and opentelemetry-api raised to patched releases, and sqlparse raised to 0.6.1.
- **Forced DRAFT on export and import** — exporting contexts (`.obx` envelopes and single-context `/domain/export`) always writes `status: "DRAFT"`, and importing contexts (`.obx` and `/domain/import`) forces every imported version to `DRAFT`.
- **Context Forge** — the product term "Context Factory" is now **Context Forge**, with the tagline "build, adjust and evolve your contexts".
- **Initialize and Publish & Serve** — the Context sidebar is reorganised around **Context → Setup → Initialize** (Informations, Mapping, Status), the step that initializes the ontology over the mapped tables as a live virtual graph so it can be refined before publishing. Publishing loads the clean mapped data onto the chosen **Context Backend**, runs the enabled business rules, and keeps **one PUBLISHED version per context**.
- **Ontology Evaluate (experimental)** — check whether the ontology can answer a business question, get a proposed fix, test it on a candidate, and accept it as a new DRAFT version. Off by default; enable it in **Settings → Global → Experimental features**.
- **Studio AI Assistant and Add Entity** — one **Add Entity** modal creates an entity from scratch (with a name check across contexts) or reuses one from another context as a Copy or a Link. The floating AI Assistant explains and validates each proposal before it is applied.
- **Clone a context** — administrators can duplicate a context from **Registry → Browse**, starting from a single DRAFT version.
- **Databricks Marketplace packaging** — a fixed `marketplace/app.yaml` install with first-run registry setup and prerequisite checks.
- **Opt-in enterprise deploy options** — private PyPI, service-principal deploys, and an unbound SQL warehouse, for locked-down workspaces. The default deploy is unchanged.
- **Find by business term** — a Find value equal to a class name, label, or synonym also returns that class's instances, on Lakehouse, Lakebase, and Neo4j (#332, #334).
- **Explorer grouping by type** — neighbours that share a type and a relationship fold into one `Type (N)` node with the true count, loaded in batches (#331).
- **Studio term picker** — reuse existing classes and relationships with their original IRI (#285).
- **MCP serves published contexts only** — the MCP server lists and reads only contexts that have a PUBLISHED version.

This release is additive on v0.9.x for data and external contracts. Several UI surfaces were removed or moved; see **Upgrade Notes**.

---

## Intelligence workspace

### Menu and navigation

- **Simulation → Intelligence.** The top-level menu is **Intelligence** (`/intelligence/`), organised as **Configuration / Discovery / Simulation**. Backend packages in `back/core/graph_analysis` are split by analysis type (community, cohort, pattern, metrics). The old `/simulation/` page URL now returns 404; external contracts (`/api/v1/simulations`, MCP tools) keep their names.
- **Cohorts and Runs** share one page with **Design / Runs** tabs; Analytics moved under Intelligence.
- **Communities, Patterns, and Scenarios** each have a **How it works** tab with business-friendly diagrams and a **Discuss** button.
- Write CTAs are disabled in read-only mode.
- The Help Center, Starter Guide, Sphinx docs, and User Guide cover every Intelligence feature.

### What-if Simulation (Sandbox)

- **Scenarios and workbench.** Scenarios list and editor share one URL; the workbench has **General**, **Hypothetical facts**, and **Reasoning** tabs, with Results shown on the workbench. Scope can be an entity neighbourhood (with a search picker) or a cohort; individual inference rules can be ticked per scenario.
- **Hypothetical facts.** A fact wizard scopes subject, predicate, and value to the selected entity type, previews the outcome triple, and shows operation and type icons. Facts can be edited, multi-selected, and purged.
- **Propose facts agent.** A natural-language agent (**Describe the facts**) proposes facts, streams its steps into the workbench, appends to existing facts, and remembers the last prompt on the scenario.
- **Explorer overlay.** Open a sandbox in Graph Explorer as the same view retargeted at **Live UNION sandbox**; Explorer defaults to the live inferred graph except for deep links.
- **Reasoning in the sandbox.** Ticked business rules fire after hypotheses, including entity-scoped rules and claim-removal facts generated from live relationships.
- **Compare → Evaluate.** A **Business insights** agent compares the Live and Sandbox answers against the scenario's fact changes and writes four short business sections; a printable report is available.
- **Public Simulation API.** `/api/v1/simulations` offers scenario CRUD and run, and every query surface (SPARQL playground, Knowledge Graph reads, MCP) can use a sandbox as a graph source. Simulation endpoints are listed under **Settings → API**.
- **Lifecycle.** Scenarios and runs persist with the context version (branch, delete, GitHub/OBX export), runs appear in Background Tasks, and Lakebase sandbox objects are grouped under the context card and deleted as a block.

### Patterns and Communities

- **Pattern detection** runs on a dedicated serverless DAB job (`<app>-pattern-detection`) with egocentric signatures, attribute bins, `min_support`, automatic signature detail levels, and forward-only walks. Detect and catalog save run as one background task and auto-save the run.
- **Details view.** Pattern picker with ordinal names, run-level KPIs (Patterns, Entities, Coverage against the true type population), a per-pattern bar chart showing each bar's share of the population, and a full-height layered neighbourhood diagram with hover lineage highlight, relationship tooltips (min/max/count/avg), and a Matching entities modal linked to Graph Explorer.
- **Saved patterns** mirror the Scenarios list, snapshot KPIs and diagrams, and reopen in Discover.
- **Community detection** adds a preview with entity label, type, and class icon, detection duration, Purge and Materialize actions, and run history under **Settings → Automation → Runs**.

---

## Business rules and reasoning

- **Engine swap.** SWRL execution is replaced by SHACL-AF rules. Authoring, the stored model, provenance (`swrl:<rule>`), and result stats are preserved; SQL execution on Delta and Lakebase stays byte-for-byte compatible.
- **Naming.** SWRL naming is removed from the UI, docs, code, and routes in favour of **IF-THEN**; legacy persisted keys and `swrlb:` prefixes are still read.
- **Removal rules.** A Complex rule written as a SPARQL 1.1 Update `DELETE` (`DELETE DATA`, `DELETE WHERE`, or `DELETE {…} WHERE {…}`, with no `INSERT` and no `GRAPH`) hides the stored triples its pattern matches. On Lakebase and Delta the hidden triples are recorded as overrides and the source tables are not changed; on Neo4j the matching triples are deleted from the property graph.
- **Two rule families.** Decision Tables and Aggregate rules are removed. The former If-Then family is **Simple**; the former SPARQL family is **Complex**.
- **Set-attribute consequents.** IF/THEN rules can set data-property values; numeric literals are materialised correctly on Postgres Lakebase.
- **Complex rules.** A compiler built on rdflib's SPARQL algebra accepts an explicit subset and refuses anything else, on save and at run time (no more silent zero-triple results). Typed SPARQL value `FILTER`s compile to SQL (#210).
- **SPARQL assistant.** A conversational agent builds Complex rules with Graph-chat look and feel, a draft view, and fullscreen mode.
- **Editor polish.** Collapsible generated-code panes; Explorer shows IF/THEN text instead of raw rule code; business-rule, Data Quality, and scenario lists share one card style.

---

## Ontology and Mapping

### Sanity Checks

- **Design checks** `DC-E01` to `DC-I05` run on the session ontology and surface advisory counts on the Context Home.
- **Orphan attributes** can be attached to or removed from an entity from the findings list.
- **Auto-fix** proposes changes, then applies them on confirmation. Wording uses entity / attribute.
- Sanity Checks moves to the end of the **Design** group of the Ontology menu.

### Ontology Studio

- **Business Views and groups.** OntoViz is removed; Studio (D3) is the only canvas and owns Business Views (View dropdown, rename) and group collapse/expand with exact layout preservation. Groups are managed from the Studio context menu with exclusive membership, coloured badges, and a minus badge on expanded members.
- **IDs and URIs.** "Name" labels are renamed "ID"; renaming an entity or relationship re-derives its URI (DC-E06). Studio entity import keeps source URIs.
- **Hierarchy instance IRI scope.** An opt-in setting mints root-class URIs so a parent class and its subclass mapped with the same business id land on one graph node (#228).
- **Multiple datasets per class.** A class can map to several Unity Catalog datasets, including metric views.
- **Auto-Map** teaches the agent to emit `MEASURE()` and `GROUP BY` for Unity Catalog metric views, with a submit-time guard, and is proposed when Build mapping is not ready.

### Virtual entities

- **Import as Copy or Virtual.** Ontology → Studio → **Import entity** lets you choose, per entity, **Copy** (labelled **Keep existing** when the name already exists) or **Virtual**; **Rename** stays available on name conflicts. A virtual entity stays in its source context and is referenced here (issue #283).
- **Read-only here, mapped in its source context.** The Studio panel shows a green *Virtual entity* notice and freezes every field; the node carries a ↗ badge. Auto-Map and icon auto-assign skip it.
- **Relationships stay mappable.** Relationships to and from a virtual entity are created on import and mapped in this context. Relationship endpoints use the source context's instance IRIs, so the same entity has one IRI in both graphs.
- **Automatic bridge.** A read-only *Mapped in \<context\>* bridge is derived when the entity is read (never stored); a manual bridge to the same target takes precedence. It appears in the Model tab, Bridges section.
- **Unlink.** Turns a virtual entity back into a local class (its `importedFrom` snapshot is kept), so it can be edited and mapped here.
- **Explorer.** Attributes are read on demand from the source context (**Retrieve from \<context\>** / **Refresh from \<context\>**, read-only, at its highest PUBLISHED version or latest draft). **Open in \<context\>** switches to the owning context.
- **Home.** The Context ecosystem canvas draws virtual links as dashed arrows to the source context.
- **Stale-snapshot check.** Diagnostics warns when a source context's base URI or identity scope changed after a virtual entity was linked, when the source entity is gone, or when the source cannot be read.
- **Inherited attributes.** A class that inherits from a virtual entity now sees the attributes of that entity in Mapping and Auto-Map. The source attributes are overlaid when the ontology loads (flagged *inherited*), and nothing is stored locally. An unreadable source is logged and skipped.
- **Known limits.** No *referenced by* view on the source context, and no `rdf:type` triple for referenced instances (they do not count in type statistics or SHACL class targets).

### Mapping moves under Graph

- The top-level **Mapping** menu is removed. **Graph → Build → Mapping** hosts the Mapping Studio with **Visual**, **List**, and **Informations** tabs, an **Import R2RML** button, Batch Auto-Map in a modal, and a Mapping Diagnostics popup. The Spark SQL page is removed and legacy `/mapping/` URLs redirect to `/dtwin/?section=…`.
- Hidden entities and relationships are kept when unmapping; ghost "Not Mapped" paths no longer appear on the Visual diagram.

### Genie Pages and Documents

- **Context → Pages** lets operators search Genie Knowledge Pages, preview them in a modal (rendered as HTML), and persist the selection on the context. Ontology → Generate adds a **Pages** tab where each page can be unselected, and the Generate detect step allowlists the selected pages.
- **Context → Knowledge Store** is renamed **Documents** and lists supported import types.
- **Add Data Assets** replaces three stacked popups with one dialog (catalog, schema, tables, Import). Already-loaded assets have no checkbox and the action becomes Refresh.

### Interoperability

- **JSON-LD** is an opt-in format for `GET /export-owl?format=json-ld`, `output_format=json-ld` on SPARQL `CONSTRUCT`/`DESCRIBE`, the external `/api/v1` query model, and MCP `describe_ontology`. Default Turtle and tabular behaviour is unchanged.
- **Ontology Generate.** Paged Stage-3 completion is hardened against truncation loops (issue #173), with constant-size page requests, duplicate-page stall detection, user-visible paging failures, and a large-schema stress harness.

---

## Graph, Build, and Explorer

- **Build page.** New **Runs**, **Overrides**, and **Cache** tabs. **Overrides** shows a breakdown of materialized inferred triples with **Purge**; **Cache** shows status, companions, and an Activate link. A header **⋮** menu holds **Purge overrides** and **Refresh cache**; the header Refresh button is removed.
- **Graph DB cloisonnement.** The god-class `GraphDBBackend` is replaced by a read root (`GraphBackend`), a `MaterializedGraphBackend` hat, and capability interfaces per family, with a guardrail test and updated architecture docs. `DeltaFlatStore` is split into materialized and virtual stores.
- **Explorer.** Entity behaviour is grouped into one section, a groups toggle is added, canvas toggles move under **View** and **Graph**, and neighbourhoods stay connected when the entity cap hits.
- **Search and chat.** Viewers can search the graph and use Graph Chat; Graph Chat shows the full, collapsible thinking process.
- **Data Quality.** Bulk Data Quality uses a VIEW-sourced snapshot, and entity checks show a live, scrollable activity log. Entity checks started from the Explorer right-click menu run in the background: a notification confirms the start, and the node's **Details** pane opens with its **Data quality** section expanded so the progress is visible there. Lakebase quality SQL stays on the Build warehouse.
- **Settings → Lakebase & Lakehouse** groups the `__smb_`, `__smo_`, and `_entity_search_asserted` objects.

---

## Home, navigation, and chrome

- **Home is the Registry.** One card with **Browse · Bridges · My tasks**; the navbar Registry popup and icon are removed. Launch tiles (Databricks Jobs create-tile style) show live counts and open an 80% Registry modal; the Home page also carries Help, Website, and GitHub resources and a *Databricks Labs project* credit.
- **Workspace Home pages** for Context, Ontology, Graph, and Intelligence group tiles by sidebar section.
- **Feature selector** (Databricks-style app switcher) replaces the workspace dropdown rail. **Settings** moves into the user menu, and **Activity** combines tasks and notifications into one panel.
- **Navbar.** Unified chrome bar, Databricks-style user avatar, name and email header, Help and Report issue in the user menu, and Save / Close / Resume editing styled as Genie Code chips. The Settings gear and the SQL Warehouse status icon are removed.
- **Context menu.** Governance (Versions, Publication), Collaboration (Audit trail), Metadata (Unity Catalog, Genie Pages); Genie and Unity Catalog use official icons.
- **Context loading.** Loads land on **Context → Home**; the loading overlay persists across open, create, and validate navigation; Configuration data hydrates per section with spinners.
- **Versions list** is redesigned in the Intelligence / Patterns card style with a left status badge, and the workspace map combines Switch Version.
- **Design system.** Du Bois tabs, buttons, and kebab menus (shared `.ob-dbx-menu` component), reduced corner rounding, tighter spacing, and configurable **Create** (filled) and **Share** (outlined) colours under **Settings → Configuration → UI → Theme**.
- **Context ecosystem canvas** (Home). Canvas tools (zoom in, zoom out, fit, expand) sit at the top right, and **expand** opens the canvas in a fullscreen window. The canvas loads in a single registry query.
- **Close context** returns to the Home **Contexts** popup directly (no **My tasks** tab), so the next context is one click away.
- **Dates** display as `YYYY/MM/DD HH:MM:SS` everywhere in the UI. The JSON API is unchanged.

---

## Registry, identity, and MCP

- **Registry import consistency (#229).** Renamed contexts rewrite namespaces fully, Published copies import as Draft, existing versions are skipped unless overwritten, and **Add missing versions** is exposed in the UI.
- **Every version on the external API.** API, MCP, and GraphQL can target DRAFT, IN-REVIEW, and PUBLISHED versions.
- **MCP end-user identity (#208).** The MCP app forwards the end-user identity past the Apps proxy overwrite, so graph tools authorise the real caller instead of the app service principal. MCP graph tools no longer need a sticky session.
- **Graph Chat `max_tokens`** fix ported from PR #223.

---

## Initialize, publication, and Studio (December)

- **Initialize.** **Context → Setup → Initialize** (formerly *Prepare*) replaces the former Graph → Mapping page. It has Informations, Mapping (Visual), and Status tabs, and Mapping Diagnostics shows *nothing mapped* instead of green zeros. Virtual entities get an automatic `…_virtual` view at Initialize, and business rules read virtual attributes live without writing them.
- **Build and Serve.** Every build runs through the unified Delta builder, including scheduled builds, and the Lakehouse serve is a `…_served` pivot table. The legacy build and serve authoring code is removed. **Refresh Backend** in the Publication header runs the same action as **Refresh serve** on the Context Backend page.
- **Publication Workflow.** Workflow and Objects tabs, lifecycle actions in the page header, an Audit tab, a Graph initialized check, and a Purge overrides menu. Submitting for review keeps the backend shown in DRAFT. Publishing is blocked until every external context that a virtual entity references is itself PUBLISHED.
- **Context General.** The Context Stage accordions show the four-step lifecycle, and the Publication process box shows the served backend.
- **Navigation.** Graph and Intelligence are merged into **Playground**. Cohorts move under Playground → Management, and Ontology is regrouped into Sources, Model, Rules & constraints, and Validate. Context → Serve is renamed **Context Backend**.
- **Virtual entities.** Reference entities inherit the bridges of their source context, Explorer shows their pinned source version, and the MCP server labels them with their source context and version.
- **Business rules.** A Simple (IF-THEN) rule can remove triples, and a Complex rule can delete class membership. Explorer reloads the canvas after a rule runs.
- **Studio.** Hide Tooltips is a toolbar toggle (off by default). The AI Assistant sits on the canvas with a resizable left chat pane, and the Audit trail shows named attribute diffs with before and after values.
- **Operations.** Settings → Global holds the Parameters and Experimental features tabs. Pattern detection is an experimental feature, on by default. Cohort Builder counters are bounded so they cannot exhaust app memory.

### Discovery, reuse and mapping (late December)

- **Find by class name, label, or synonym.** Searching `Study` or its synonym `Trial` lists the instances of the class even when their labels are only IDs such as `ABC-301`. The whole term must match; case, spaces, hyphens, and underscores are ignored, and subclasses are not expanded. The 500-row preview limit is unchanged (#332, #334 phase 1; PRs #382 and #389 by @Suchi-BITS and @tatsat3mutee).
- **Explorer grouping by type.** After **Explore selected**, a `Type (N)` node expands on click, **Show more** loads the next batch, and **Per type** sets the batch size. **View → Show all instances** draws every entity. The default (20) is set in **Settings → Global → Explorer entities per type** (#331; PR #369 by @ashishsinha1602).
- **Studio term picker.** Add Entity, Add Relationship, and the canvas Create Relationship dialog search the ontology by label, local name, IRI, or `prefix:localName`. An existing entity is opened or used as a parent, never duplicated. A relationship already bound to another pair is refused (#285; PR #380 by @Suchi-BITS).
- **Exclude unmapped.** One action excludes every class without a mapping, and the relationships attached to them, after a confirmation with the counts. **Include excluded** reverses it (#143; PR #383 by @CactusQuill).
- **Labels in the Manual mapping tree.** Rows show the label first, then the local name (#142; PR #387 by @tatsat3mutee).

---

## Example context

`examples/` ships ready-made contexts. Today it holds **`example_customer`**, the customer journey of an energy provider (customers, contracts, subscriptions, meters, readings, invoices, payments, calls, claims and interactions).

- **What it contains.** The OWL ontology and the R2RML mapping, in a **DRAFT** version. The graph is not built: open the context and build it from the UI once the tables exist. The Customer class references the UC function `customer_churn_risk` (an action) and `customer_data_quality_kpis` (a virtual attribute), and the data sources include the metric views `call_metrics`, `invoice_metrics`, `subscription_metrics` and the view `vw_customer_360`.
- **Install.** `make install-example` (or `examples/example_customer/install.sh`) creates the 10 Delta tables (about 4,700 rows by default; `--size medium` and `--size large` scale up), the functions, metric views and view, then imports the context. It is idempotent: tables that hold rows are kept and an existing context is left alone. The import calls the app's admin API, so the CLI user must be an app admin.
- **Automatic seeding.** The app imports the context at startup when it is missing, and the deploy runs the same step on Lakebase deployments (step 10c, best effort: a failure only warns). An existing `example_customer` context is never overwritten. Settings: `EXAMPLE_SEED_ENABLED` (default `true`), `EXAMPLE_CATALOG`, `EXAMPLE_SCHEMA`, and `EXAMPLE_LOAD_DATA` (default `false`, also creates the tables during deploy).
- **Rebuilding the example.** `examples/example_customer/build_example_obx.py` regenerates the shipped `.obx` from a full OntoBricks export, tokenising the catalog and schema and failing if workspace-specific names survive.

See [`examples/README.md`](../examples/README.md) and [Example context](../docs/deployment.md#example-context).

---

## Documentation

- `docs/user-guide.md` — full Intelligence coverage, Purge overrides in the Build ⋮ menu, Load lands on Context → Home.
- `docs/intelligence.md` and the Sphinx Intelligence guide — operator guide for Communities, Cohorts, Patterns, and Simulation.
- `docs/architecture.md` and `.cursor` rules — graph backend cloisonnement and the minimal-surface checklist for agents.
- `examples/README.md` and `docs/examples.md` — the `example_customer` context, its install options and its UC objects; `docs/deployment.md` — the **Example context** section and the new deploy steps.
- `docs/mcp.md` — Genie One connection setup delegated to official Databricks documentation, plus MCP example scripts moved to `resources/examples`.
- Help Center — new **What's new in 0.10** page under Welcome.
- Help Center, Starter Guide, `docs/api.md`, and `README.md` (Ontology Studio screenshot) refreshed; third-party licenses updated; `CONTRIBUTORS.md` credits @rickynho-rccl.
- `docs/` removes the undocumented `registry_transfer` CLI (issue #227).
- `docs/user-guide.md`, `docs/api.md`, and `docs/mcp.md` — where the Build triple count comes from, `count_kind` on the status endpoint, and the *count not available* wording (#250).
- The frontend rules (`.cursor/11-frontend-design.mdc`) document the shared kebab menu, sidebar section card layout, and the Databricks button styles.

---

## Bug Fixes (selected)

- Fixed Ontology Generate and SQL Wizard failing on Claude 5.x endpoints: rejected optional parameters are dropped and retried one at a time, and list-style responses are joined (#362; PR #384 by @CactusQuill).
- Fixed IF-THEN data-quality rules reporting false violations: an entity that matches only the first link of a multi-step IF part is no longer counted. Expect fewer violations on rules that chain two or more relationships.
- Fixed deleted or renamed entities leaving a broken parent on their children: deleting a parent clears the link, and renaming it is followed. Broken parents that were already saved are not repaired automatically: use Sanity Checks → DC-E01 → **Auto-fix**.
- Fixed SHACL datatypes: export writes the full XSD IRI, and imported XSD datatypes can be checked by the data quality run (PR #390 by @iwang-1).
- Fixed Auto-Exclude reporting success when the server refused the change, for example when another user holds the edit lock (PR #383 by @CactusQuill).
- Fixed the app landing on `/access-denied?reason=bootstrap` after a deploy: the app and MCP service-principal self-permissions are restored right after `bundle deploy`, before the apps start (ported from 0.9.5, #312).
- Fixed Explorer dropping the searched entities when the expand cap is hit: the cap keeps the seeds and the closest hop (ported from 0.9.5, #314).
- Fixed Unity Catalog table columns including the `# Clustering Information` and `# Partition Information` sections of `DESCRIBE` (ported from 0.9.5, #315).
- Fixed the Lakebase synced-table registration on Autoscaling projects, which used the Provisioned-only database API (`Database instance is not found`). Synced tables now go through the Postgres API; Provisioned instances keep the previous behaviour (ported from 0.9.5, #316).
- Fixed a bare Lakebase branch name (pre-filled from `LAKEBASE_BRANCH`) being used as-is. It is joined with the saved or form project for the Graph DB settings, the health probes and the schema picker (ported from 0.9.5, #324).
- Fixed the misleading `permission denied for schema public` when the app role lacks `USAGE` or `CREATE` on the graph schema. The check runs before any table DDL and names the schema and the `lakebase-perms` command (ported from 0.9.5, #325).
- Fixed classes inheriting from a virtual entity not listing its attributes in Mapping and Auto-Map.
- Fixed the views-only Lakehouse status showing `Triples: 1` after a build that wrote the full triple count. The status now reads the `…_props` count, degrades to *count not available* instead of a placeholder number, and never raises on a failed count (#250; guard from PR #288 by @gem3match-dev).
- Fixed the ontology Generate truncation loop in paged Stage-3 completion (#173).
- Fixed SWRL / IF-THEN built-in atoms over datatype properties in inference, materialization, and Lakebase.
- Fixed the Studio Group and View dropdown edit-pencil border alignment.
- Fixed Explorer sandbox load SQL, stuck simulation progress at 30%, and the Save lock after a stuck run.
- Fixed pattern detection failing on Spark ANSI casts and returning "0 patterns".
- Fixed the Analytics ranked chart crashing by bucketing the metric series on the warehouse.
- Fixed a shared Contract wrongly inventing a reverse `hasContract` relationship in patterns.
- Fixed numeric set-attribute literals for Postgres Lakebase.
- Fixed collapsed Unity Catalog FQNs in mapping SQL.
- Fixed the Mapping Visual spinner that never stopped.
- Fixed the sidebar expand-then-collapse flash on page load.
- Fixed the Home `Illegal invocation` error from Bootstrap Tab on a button group.
- Fixed `uv.lock` package URLs by rewriting them onto the public CDN.

---

## Security (Dependabot)

Raised dependency floors to patched releases for Pillow, certifi, authlib, dnspython, msgpack, nltk, pyasn1, graphql-core, joserfc, oauthlib, and opentelemetry-api, and aligned `uv.lock` with the public package index.

MLflow is pinned to `>=3.18.0` (3.18.1 in `uv.lock`), the patched release for Dependabot #360 (high: MLflow FileStore trace IDs allow path traversal and arbitrary file writes). The alert is still open on `master` (0.9.5, MLflow 3.17.2) and closes once 0.10.0 is merged to the default branch.

sqlparse is raised to `>=0.6.1` for Dependabot #367 (medium, GHSA-xmww-55xg-h3vc). Pillow 13.0.0 remains affected by #366 (medium, GHSA-rr9w-vmjp-9cg9): no patched version is available yet. Alert #365 (transformers) does not apply to 0.10.0, whose lock no longer contains that package.

---

## Upgrade Notes

### December behaviour changes

- **MCP and published contexts.** The MCP server only exposes contexts with a PUBLISHED version. Drafts are no longer listed or read through MCP.
- **One PUBLISHED version per context.** Publishing a version automatically demotes the previously published version to DRAFT.
- **Search cache off by default.** New contexts start with the Search cache off and read the live triple relation until you turn it on in **Context → Configuration → Backend**. Existing contexts and imports keep their current setting.
- **Ontology Evaluate toggle.** The `ONTOBRICKS_EVOLUTION_ENABLED` deployment variable is replaced by **Settings → Global → Experimental features** (admin only, off by default).
- **Renamed menus.** Build is **Initialize** (formerly *Prepare*), Context → Serve is **Context Backend**, Graph and Intelligence are merged into **Playground**, and Mapping lives under Initialize. The product term is **Context Forge**.
- **Enterprise deploy options** are opt-in. Existing `scripts/deploy.config.sh` files keep working without changes.
- **Class and property names are unique regardless of case.** The API now refuses `agent` when `Agent` exists. Changing the case of an item's own name is still allowed.
- **Explorer groups neighbours by default.** Use **View → Show all instances** for the previous display.

### Removed or moved features

- **Intelligence URL.** `/simulation/` returns 404; use `/intelligence/`. `/api/v1/simulations` and the MCP tools are unchanged.
- **Mapping menu.** The top-level Mapping menu and the Spark SQL page are gone. `/mapping/` URLs redirect into Graph.
- **Decision Tables and Aggregate rules** are removed. Saved data is no longer read or written but older versioned files are left untouched.
- **Ontology Pitfalls** is removed, with its REST routes, the `check_pitfalls` / `check_owl_pitfalls` agent tools, and the optional `[pitfalls]` extra. `sentence-transformers`, NLTK, torch, and transformers are no longer pulled by that extra.
- **OntoViz and the Groups sidebar** are removed; use Ontology Studio.
- **Registry popup and navbar Registry icon** are removed; use Home.
- **Studio Export (OWL)** toolbar button is removed.

### Naming and behaviour

- **Context vs Domain.** Only user-visible text changed. Routes, `domain_name` fields, the GitHub `domains/<Domain>/` layout, MCP tools, and agent prompts are unchanged.
- **SWRL naming.** New writes use IF-THEN names; legacy persisted keys and `swrlb:` prefixes are still accepted on read.
- **Load navigation.** Open, Load, Registry Load, and Versions reload now land on **Context → Home** (previously **Context → General**).
- **Backend class names.** Graph backend classes are renamed (`GraphDBBackend` → `GraphBackend`, Lakebase/Neo4j prefixes dropped). No compatibility shims; update any custom code that imports them.
- **Dates** in the UI use `YYYY/MM/DD HH:MM:SS` in browser local time.

### Deploy steps and the example context

`scripts/deploy.sh` has two new steps: **6c** restores the app and MCP service-principal self-permissions before the apps start (a failure only warns; `--no-bootstrap` skips it), and **10c** imports `example_customer` on Lakebase deployments (best effort). To keep the example out of an environment, set `EXAMPLE_SEED_ENABLED=false` in `scripts/deploy.config.sh`. Note that a deleted example comes back at the next start unless seeding is disabled.

### Lakebase bootstrap

Run the Lakebase bootstrap on upgrade (the standard `make deploy` does this). It now creates the `community_runs` and `pattern_runs` tables and their indexes explicitly; the app still creates them lazily if the bootstrap is skipped.

On Autoscaling projects, a synced table registered through the Postgres API cannot be deleted with `purge_data=false`: the delete is refused with a clear error instead of dropping the table with only a warning. Deleting it with the purge option is unchanged.

### Pattern detection job

Pattern detection runs on a dedicated serverless job `<app>-pattern-detection`, deployed by the bundle and gated by the same analytics toggle as Community detection.

### Databricks Apps deployment

`user_api_scopes` now declares only `sql`. Databricks Apps rejects `iam.current-user:read` and `iam.access-control:read` when listed explicitly, because they are platform defaults. Fresh instances now deploy cleanly; the platform still applies the identity defaults automatically.

### Hierarchy instance IRI scope

The new scope is opt-in and off by default. Enabling it regenerates R2RML for the context, and rebuilding the graph is required for parent and subclass instances to merge.

### Simulation sandboxes

Sandbox objects (`__smb_`, `__smo_`, simulation views and marker graphs) are listed under Settings → Lakebase & Lakehouse, where each sandbox block can be dropped in a single action.
